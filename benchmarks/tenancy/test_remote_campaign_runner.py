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
            "i-lg": "m7i-flex.large",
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
        aws = FakeAws(instance_types={"i-db": "m7i-flex.large", "i-be": "t3.small", "i-lg": "m7i-flex.large"})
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


if __name__ == "__main__":
    unittest.main()
