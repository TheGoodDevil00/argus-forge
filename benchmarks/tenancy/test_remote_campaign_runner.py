#!/usr/bin/env python3
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import benchmarks.tenancy.remote_campaign_runner as R


class FakeAws(R.AwsClients):
    def __init__(self, instance_types=None):
        super().__init__("ap-south-1", runner=self._fake_run)
        self.calls = []
        self.instance_types = instance_types or {
            "i-db": "m7i-flex.large",
            "i-be": "c7i-flex.large",
            "i-lg": "c7i-flex.large",
        }
        self.deleted_stacks = []
        self.emptied_buckets = []
        self._versions_calls = 0

    def _fake_run(self, cmd, check=True, timeout=300):
        self.calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    def account_id(self):
        return "123456789012"

    def stack_exists(self, stack_name):
        return stack_name == "argus-go-tenancy"

    def get_stack_outputs(self, stack_name):
        return {
            "ArtifactBucketName": "argus-tenancy-test-bucket",
            "DbInstanceId": "i-db",
            "DbPrivateIp": "10.0.0.10",
            "BackendInstanceId": "i-be",
            "BackendPrivateIp": "10.0.0.11",
            "LoadGenInstanceId": "i-lg",
            "LoadGenPrivateIp": "10.0.0.12",
        }

    def describe_instance_types(self, instance_ids):
        return {iid: self.instance_types[iid] for iid in instance_ids if iid in self.instance_types}

    def empty_bucket(self, bucket):
        self.emptied_buckets.append(bucket)

    def delete_stack_and_wait(self, stack_name, bucket_name=""):
        if bucket_name:
            self.empty_bucket(bucket_name)
        self.deleted_stacks.append(stack_name)


class TestRemoteCampaignRunner(unittest.TestCase):
    def test_parity_instance_check_passes_for_c7_m7(self):
        cfg = R.CampaignConfig()
        aws = FakeAws()
        R.assert_parity_instances(cfg, aws.get_stack_outputs("argus-go-tenancy"), aws)

    def test_parity_instance_check_rejects_non_parity_config(self):
        cfg = R.CampaignConfig(backend_instance_type="t3.small")
        aws = FakeAws()
        with self.assertRaises(R.CampaignError):
            R.assert_parity_instances(cfg, aws.get_stack_outputs("argus-go-tenancy"), aws)

    def test_parity_instance_check_rejects_mismatched_ec2_actual(self):
        cfg = R.CampaignConfig()
        aws = FakeAws(instance_types={"i-db": "m7i-flex.large", "i-be": "t3.small", "i-lg": "c7i-flex.large"})
        with self.assertRaises(R.CampaignError):
            R.assert_parity_instances(cfg, aws.get_stack_outputs("argus-go-tenancy"), aws)

    def test_empty_bucket_deletes_versions_and_markers(self):
        responses = [
            json.dumps({
                "Versions": [{"Key": "a", "VersionId": "v1"}],
                "DeleteMarkers": [{"Key": "b", "VersionId": "m1"}],
            }),
            "",
            json.dumps({}),
        ]
        seen = []

        def fake_run(cmd, check=True, timeout=300):
            seen.append(cmd)
            if "list-object-versions" in cmd:
                return subprocess.CompletedProcess(cmd, 0, stdout=responses.pop(0), stderr="")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        cli = R.AwsClients("ap-south-1", runner=fake_run)
        cli.empty_bucket("my-bucket")
        del_cmds = [c for c in seen if "delete-objects" in c]
        self.assertEqual(len(del_cmds), 1)

    def test_spend_guard_still_reports_uploads_and_tears_down(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            temp_dir = td_path / "temp" / "tenancy"
            results_dir = td_path / "results"
            report_path = td_path / "TENANCY-TEST-RESULTS.md"
            results_dir.mkdir(parents=True, exist_ok=True)
            report_path.write_text("# Report\n", encoding="utf-8")
            (results_dir / "summary.json").write_text('{"ok":true}', encoding="utf-8")

            aws = FakeAws()
            cfg = R.CampaignConfig(
                ctrl_bucket="argus-tenancy-ctrl-bucket",
                suites=("A",),
                max_campaign_hours=0.0,
                self_teardown=True,
            )

            published = []
            with mock.patch.multiple(
                R,
                TEMP_DIR=temp_dir,
                STATE_PATH=temp_dir / "campaign_state.json",
                LEDGER_PATH=temp_dir / "ledger.jsonl",
                PROGRESS_PATH=temp_dir / "runner_progress.json",
                RESULTS_DIR=results_dir,
                REPORT_PATH=report_path,
            ), mock.patch.object(R, "run_cmd", return_value=subprocess.CompletedProcess([], 0, "OK", "")), \
               mock.patch.object(R, "load_json", return_value=[{"id": "A00", "suite": "A"}]), \
               mock.patch.object(R.subprocess, "Popen") as popen_mock:
                runner = R.RemoteCampaignRunner(cfg, aws_cli=aws)
                runner._publish = lambda *a, **kw: published.append((a, kw)) or True
                rc = runner.run()

            self.assertEqual(rc, 1)
            self.assertEqual(published[-1][0][0], "final_bundle")
            self.assertEqual(published[-1][1]["status"], "PARTIAL_SPEND_LIMIT")
            self.assertIn("argus-tenancy-ctrl-bucket", aws.emptied_buckets)
            self.assertTrue(any("delete-stack" in c and "argus-go-tenancy-ctrl" in c for c in aws.calls))
            popen_mock.assert_called_once()

    def test_suite_b_rejects_invalid_and_zero_npass(self):
        cfg = R.CampaignConfig(suites=("B",), self_teardown=False)
        runner = R.RemoteCampaignRunner(cfg, aws_cli=FakeAws())

        # Case 1: N=40 FAIL, fine N=10 INVALID -> must raise CampaignError instead of treating INVALID as FAIL
        calls = []

        def fake_fine_invalid(out, entry_id, actual_id="", n_override=0):
            calls.append((entry_id, actual_id, n_override))
            if entry_id == "E2-N040":
                return {"verdict": "FAIL", "failed_criteria": ["w_p99"]}
            return {"verdict": "INVALID", "invalid_reasons": ["loadgen"]}

        runner.run_test_with_retry = fake_fine_invalid
        with self.assertRaises(R.CampaignError) as ctx:
            runner._run_suite_b(runner.aws.get_stack_outputs("argus-go-tenancy"))
        self.assertIn("INVALID", str(ctx.exception))

        # Case 2: N=40 FAIL, fine N=10 FAIL -> n_pass stays 0 -> must refuse confirmation (never run E2C with n_override=0)
        seen_e2c = []

        def fake_all_fail(out, entry_id, actual_id="", n_override=0):
            if entry_id == "E2C-TEMPLATE":
                seen_e2c.append((actual_id, n_override))
            return {"verdict": "FAIL", "failed_criteria": ["w_p99"]}

        runner.run_test_with_retry = fake_all_fail
        with self.assertRaises(R.CampaignError) as ctx2:
            runner._run_suite_b(runner.aws.get_stack_outputs("argus-go-tenancy"))
        self.assertIn("n_pass=0", str(ctx2.exception))
        self.assertEqual(seen_e2c, [])

        # Case 3: Bisect step returns INVALID -> must raise CampaignError
        def fake_bisect_invalid(out, entry_id, actual_id="", n_override=0):
            if entry_id == "E2-N040":
                return {"verdict": "PASS"}
            if entry_id == "E2-N080":
                return {"verdict": "FAIL", "failed_criteria": ["w_p99"]}
            return {"verdict": "INVALID", "invalid_reasons": ["noise"]}

        runner.run_test_with_retry = fake_bisect_invalid
        with self.assertRaises(R.CampaignError) as ctx3:
            runner._run_suite_b(runner.aws.get_stack_outputs("argus-go-tenancy"))
        self.assertIn("Bisect", str(ctx3.exception))

        # Case 4: Confirmation step returns INVALID -> must raise CampaignError
        def fake_confirm_invalid(out, entry_id, actual_id="", n_override=0):
            if entry_id == "E2-N040":
                return {"verdict": "PASS"}
            if entry_id == "E2-N080":
                return {"verdict": "FAIL", "failed_criteria": ["w_p99"]}
            if entry_id == "E2F-TEMPLATE":
                return {"verdict": "FAIL", "failed_criteria": ["w_p99"]}
            return {"verdict": "INVALID", "invalid_reasons": ["drift"]}

        runner.run_test_with_retry = fake_confirm_invalid
        with self.assertRaises(R.CampaignError) as ctx4:
            runner._run_suite_b(runner.aws.get_stack_outputs("argus-go-tenancy"))
        self.assertIn("Confirmation", str(ctx4.exception))

    def test_retry_tracks_attempt_and_cleans_stale_artifacts(self):
        cfg = R.CampaignConfig(suites=("A",), self_teardown=False)
        runner = R.RemoteCampaignRunner(cfg, aws_cli=FakeAws())
        recorded = []

        def fake_run_test(out, entry_id, actual_id="", n_override=0, attempt=1):
            recorded.append((entry_id, attempt))
            if attempt == 1:
                return {"verdict": "INVALID", "invalid_reasons": ["noise"]}
            return {"verdict": "PASS"}

        runner.run_test = fake_run_test
        v = runner.run_test_with_retry(runner.aws.get_stack_outputs("argus-go-tenancy"), "E1-N0001")
        self.assertEqual(recorded, [("E1-N0001", 1), ("E1-N0001", 2)])
        self.assertEqual(v["verdict"], "PASS")
        self.assertEqual(v["_attempt"], 2)

    def test_aws_retries_transient_error_and_stops_on_permanent(self):
        attempts = []

        def fake_run(cmd, check=False, timeout=300):
            attempts.append(cmd)
            if len(attempts) == 1:
                return subprocess.CompletedProcess(cmd, 255, stdout="", stderr="ThrottlingException: Rate exceeded")
            return subprocess.CompletedProcess(cmd, 0, stdout='{"ok":true}', stderr="")

        cli = R.AwsClients("us-east-1", runner=fake_run)
        with mock.patch.object(R.time, "sleep"):
            out = cli.aws_json(["ec2", "describe-vpcs"])
        self.assertEqual(out, {"ok": True})
        self.assertEqual(len(attempts), 2)

        def perm_fail(cmd, check=False, timeout=300):
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="ValidationError: bad parameter")

        cli_perm = R.AwsClients("us-east-1", runner=perm_fail)
        with self.assertRaises(R.CampaignError):
            cli_perm.aws(["cloudformation", "describe-stacks"])

    def test_ssm_shell_recovers_via_list_command_invocations_fallback(self):
        fake_clock = [0.0]

        def fake_time():
            fake_clock[0] += 6.0
            return fake_clock[0]

        def fake_run(cmd, check=False, timeout=300):
            if "send-command" in cmd:
                return subprocess.CompletedProcess(cmd, 0, stdout="cmd-123\n", stderr="")
            if "get-command-invocation" in cmd:
                return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps({"Status": "InProgress"}), stderr="")
            if "list-command-invocations" in cmd:
                payload = {
                    "CommandInvocations": [
                        {
                            "Status": "Success",
                            "CommandPlugins": [
                                {"Status": "Success", "ResponseCode": 0, "Output": "DONE\n"}
                            ],
                        }
                    ]
                }
                return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        cli = R.AwsClients("us-east-1", runner=fake_run)
        with mock.patch.object(R.time, "time", side_effect=fake_time), mock.patch.object(R.time, "sleep"):
            res = cli.ssm_shell("i-lg", ["echo hi"], timeout_seconds=60)
        self.assertEqual(res["Status"], "Success")
        self.assertIn("DONE", res["StandardOutputContent"])

    def test_suite_b_steps_down_from_10_to_5_on_confirmation_fail(self):
        with tempfile.TemporaryDirectory() as td:
            with mock.patch.object(R, "STATE_PATH", Path(td) / "campaign_state.json"):
                cfg = R.CampaignConfig(suites=("B",), self_teardown=False)
                runner = R.RemoteCampaignRunner(cfg, aws_cli=FakeAws())
                seen = []

                def fake_run(out, entry_id, actual_id="", n_override=0):
                    seen.append((entry_id, actual_id, n_override))
                    if entry_id == "E2-N040":
                        return {"verdict": "FAIL", "failed_criteria": ["RES-IOW:36.5"]}
                    if actual_id == "E2F-N010":
                        return {"verdict": "PASS"}
                    if actual_id == "E2F-N020":
                        return {"verdict": "FAIL", "failed_criteria": ["RES-IOW:24.8"]}
                    if actual_id == "E2C-N010":
                        return {"verdict": "FAIL", "failed_criteria": ["RES-IOW:15.1"]}
                    return {"verdict": "PASS"}

                runner.run_test_with_retry = fake_run
                runner._run_suite_b(runner.aws.get_stack_outputs("argus-go-tenancy"))
                st = R.load_state("argus-go-tenancy")
                self.assertEqual(st["N_CAP"], 5)
                self.assertEqual(st["R_CAP"], 125)
                self.assertIn(("E2C-TEMPLATE", "E2C-N005", 5), seen)

    def test_ctrl_private_ip_parses_and_sets_vm_url(self):
        cfg = R.parse_args(["--ctrl-private-ip", "10.0.1.55", "--no-self-teardown"])
        self.assertEqual(cfg.ctrl_private_ip, "10.0.1.55")
        runner = R.RemoteCampaignRunner(cfg, aws_cli=FakeAws())
        self.assertEqual(runner.ctrl_ip, "10.0.1.55")
        self.assertEqual(runner.vm_url, "http://127.0.0.1:8428")


if __name__ == "__main__":
    unittest.main()
