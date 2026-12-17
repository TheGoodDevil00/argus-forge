#!/usr/bin/env python3
"""Autonomous remote orchestrator for the Argus Forge multi-tenancy benchmark campaign.

Designed to run inside the ephemeral AL2023 controller EC2 instance (`argus-go-tenancy-ctrl`)
so the user's laptop can disconnect or shut down immediately after launch. Executes Suites A-E
using fresh parity-locked c7i-flex.large / m7i-flex.large benchmark stacks, streams 30-minute
checkpoints and verdicts to Cloudflare, compiles final reports remotely, uploads the complete
deliverable bundle to Cloudflare KV, and tears down all billable AWS resources unconditionally.
"""
import argparse
import dataclasses
import datetime
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request
from collections.abc import Callable
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
TEMP_DIR = ROOT / "temp" / "tenancy"
STATE_PATH = TEMP_DIR / "campaign_state.json"
LEDGER_PATH = TEMP_DIR / "ledger.jsonl"
PROGRESS_PATH = TEMP_DIR / "runner_progress.json"
MATRIX_PATH = ROOT / "benchmarks" / "tenancy" / "test_matrix.json"
GEN_MATRIX_PY = ROOT / "benchmarks" / "tenancy" / "gen_matrix.py"
ANALYZE_PY = ROOT / "benchmarks" / "tenancy" / "analyze_tenancy.py"
PUBLISH_PY = ROOT / "benchmarks" / "tenancy" / "publish_summary.py"
CTRL_MON_SH = ROOT / "benchmarks" / "tenancy" / "remote" / "ctrl_monitoring.sh"
VM_REDUCE_PY = ROOT / "benchmarks" / "tenancy" / "remote" / "vm_to_reduced.py"
RESULTS_DIR = ROOT / "benchmarks" / "tenancy" / "results"
REPORT_PATH = ROOT / "docs" / "TENANCY-TEST-RESULTS.md"

PARITY_INSTANCE_TYPES = {
    "db": "m7i-flex.large",
    "backend": "c7i-flex.large",
    "loadgen": "c7i-flex.large",
}

SESSION_FAILSAFE_HOURS = {
    "A": 5.5,
    "B": 5.0,
    "C": 5.5,
    "D": 4.0,
    "E": 3.5,
}


class CampaignError(RuntimeError):
    """Fatal campaign failure (parity mismatch, gate failure, hard fail, or unrecoverable infra error)."""


def log(msg: str) -> None:
    ts = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{ts}] {msg}", flush=True)


def run_cmd(cmd: list[str], check: bool = True, timeout: int = 300, cwd: Path | None = None) -> subprocess.CompletedProcess:
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, cwd=str(cwd or ROOT))
    if check and proc.returncode != 0:
        raise CampaignError(
            f"Command failed (rc={proc.returncode}): {' '.join(cmd)}\n"
            f"STDOUT: {proc.stdout[-1200:]}\nSTDERR: {proc.stderr[-1200:]}"
        )
    return proc


def load_json(path: Path, default: Any = None) -> Any:
    if not path.exists():
        return default
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def save_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, path)


def append_ledger(entry: dict[str, Any]) -> None:
    LEDGER_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(LEDGER_PATH, "a", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(entry, separators=(",", ":")) + "\n")


def default_state(stack_name: str) -> dict[str, Any]:
    return {
        "stack": stack_name,
        "bucket": "",
        "C": None,
        "R_HIGH": None,
        "R_LOW": None,
        "N_CAP": None,
        "R_CAP": None,
        "limiting_criterion": None,
        "current_profile": "",
        "current_image": "",
        "parity_instances": dict(PARITY_INSTANCE_TYPES),
        "sessions": [],
    }


def load_state(stack_name: str) -> dict[str, Any]:
    st = load_json(STATE_PATH)
    if isinstance(st, dict):
        return st
    return default_state(stack_name)


def save_state(st: dict[str, Any]) -> None:
    save_json(STATE_PATH, st)


def load_progress() -> dict[str, Any]:
    prog = load_json(PROGRESS_PATH)
    if isinstance(prog, dict):
        return prog
    return {"completed_suites": [], "completed_tests": {}, "started_epoch": time.time(), "status": "RUNNING"}


def save_progress(prog: dict[str, Any]) -> None:
    save_json(PROGRESS_PATH, prog)


@dataclasses.dataclass
class CampaignConfig:
    region: str = "ap-south-1"
    stack_name: str = "argus-go-tenancy"
    ctrl_stack_name: str = "argus-go-tenancy-ctrl"
    ctrl_bucket: str = ""
    vpc_id: str = ""
    subnet_id: str = ""
    db_instance_type: str = PARITY_INSTANCE_TYPES["db"]
    backend_instance_type: str = PARITY_INSTANCE_TYPES["backend"]
    loadgen_instance_type: str = PARITY_INSTANCE_TYPES["loadgen"]
    db_volume_gib: int = 60
    loadgen_volume_gib: int = 40
    suites: tuple[str, ...] = ("A", "B", "C", "D", "E")
    telemetry_interval_min: int = 30
    max_campaign_hours: float = 25.0
    self_teardown: bool = True
    keep_on_hard_fail: bool = False
    resume: bool = False
    ctrl_private_ip: str = ""


def _detect_imds_private_ip() -> str:
    """Detect EC2 IMDSv2 local-ipv4 when running on the controller instance; empty off-EC2."""
    try:
        tok_req = urllib.request.Request(
            "http://169.254.169.254/latest/api/token",
            method="PUT",
            headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"},
        )
        with urllib.request.urlopen(tok_req, timeout=1.0) as r:
            token = r.read().decode("utf-8").strip()
        ip_req = urllib.request.Request(
            "http://169.254.169.254/latest/meta-data/local-ipv4",
            headers={"X-aws-ec2-metadata-token": token},
        )
        with urllib.request.urlopen(ip_req, timeout=1.0) as r:
            return r.read().decode("utf-8").strip()
    except Exception:
        return ""


_TRANSIENT_AWS_ERRS = (
    "throttling",
    "requestlimitexceeded",
    "toomanyrequests",
    "serviceunavailable",
    "internalerror",
    "read timed out",
    "connect timeout",
    "could not connect",
    "connection reset",
    "temporary failure",
    "incompleteread",
    "ssl",
    "eof occurred",
)


def _is_transient_aws_error(text: str) -> bool:
    low = (text or "").lower()
    return any(tok in low for tok in _TRANSIENT_AWS_ERRS)


class AwsClients:
    """Thin wrapper over AWS CLI for CloudFormation, SSM, EC2, and S3."""

    def __init__(self, region: str, runner: Callable[..., subprocess.CompletedProcess] = run_cmd):
        self.region = region
        self._run = runner

    def aws(self, args: list[str], check: bool = True, timeout: int = 300, retries: int = 3) -> subprocess.CompletedProcess:
        cmd = ["aws", "--region", self.region, *args]
        attempts = max(1, retries if check else 1)
        last_exc: Exception | None = None
        for att in range(1, attempts + 1):
            try:
                proc = self._run(cmd, check=False, timeout=timeout)
            except subprocess.TimeoutExpired as exc:
                last_exc = exc
                if att < attempts:
                    time.sleep(min(2 * att, 10))
                    continue
                raise CampaignError(f"AWS CLI timed out after {timeout}s: {' '.join(cmd)}") from exc
            if proc.returncode == 0 or not check:
                return proc
            err_text = f"{proc.stdout}\n{proc.stderr}"
            if att < attempts and _is_transient_aws_error(err_text):
                time.sleep(min(2 * att, 10))
                continue
            raise CampaignError(
                f"Command failed (rc={proc.returncode}): {' '.join(cmd)}\n"
                f"STDOUT: {proc.stdout[-1200:]}\nSTDERR: {proc.stderr[-1200:]}"
            )
        raise CampaignError(f"AWS CLI failed after {attempts} attempts: {' '.join(cmd)} ({last_exc})")

    def aws_json(self, args: list[str], timeout: int = 120) -> Any:
        proc = self.aws([*args, "--output", "json"], check=True, timeout=timeout)
        return json.loads(proc.stdout) if proc.stdout.strip() else {}

    def account_id(self) -> str:
        return self.aws(["sts", "get-caller-identity", "--query", "Account", "--output", "text"]).stdout.strip()

    def get_stack_outputs(self, stack_name: str) -> dict[str, str]:
        data = self.aws_json(["cloudformation", "describe-stacks", "--stack-name", stack_name])
        stacks = data.get("Stacks") or []
        if not stacks:
            raise CampaignError(f"Stack '{stack_name}' not found")
        return {o["OutputKey"]: o["OutputValue"] for o in (stacks[0].get("Outputs") or [])}

    def stack_exists(self, stack_name: str) -> bool:
        proc = self.aws(["cloudformation", "describe-stacks", "--stack-name", stack_name], check=False, timeout=60)
        return proc.returncode == 0

    def describe_instance_types(self, instance_ids: list[str]) -> dict[str, str]:
        if not instance_ids:
            return {}
        data = self.aws_json(["ec2", "describe-instances", "--instance-ids", *instance_ids])
        out: dict[str, str] = {}
        for res in data.get("Reservations") or []:
            for inst in res.get("Instances") or []:
                out[inst["InstanceId"]] = inst.get("InstanceType", "")
        return out

    def empty_bucket(self, bucket: str) -> None:
        if not bucket:
            return
        log(f"[S3] Emptying bucket s3://{bucket} (all versions and delete markers)...")
        while True:
            proc = self.aws(
                ["s3api", "list-object-versions", "--bucket", bucket, "--max-items", "900", "--output", "json"],
                check=False,
                timeout=120,
            )
            if proc.returncode != 0 or not proc.stdout.strip():
                break
            vers = json.loads(proc.stdout)
            objs = []
            for v in vers.get("Versions") or []:
                objs.append({"Key": v["Key"], "VersionId": v["VersionId"]})
            for m in vers.get("DeleteMarkers") or []:
                objs.append({"Key": m["Key"], "VersionId": m["VersionId"]})
            if not objs:
                break
            with tempfile.NamedTemporaryFile("w", encoding="utf-8", suffix=".json", delete=False) as tf:
                json.dump({"Objects": objs, "Quiet": True}, tf)
                tmp_path = tf.name
            try:
                self.aws(["s3api", "delete-objects", "--bucket", bucket, "--delete", f"file://{tmp_path}"], timeout=120)
            finally:
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass

    def delete_stack_and_wait(self, stack_name: str, bucket_name: str = "") -> None:
        for attempt in range(3):
            if bucket_name:
                self.empty_bucket(bucket_name)
            if not self.stack_exists(stack_name):
                return
            log(f"[CFN] Deleting stack '{stack_name}' (attempt {attempt + 1})...")
            self.aws(["cloudformation", "delete-stack", "--stack-name", stack_name], check=False, timeout=120)
            self.aws(["cloudformation", "wait", "stack-delete-complete", "--stack-name", stack_name], check=False, timeout=900)
            if not self.stack_exists(stack_name):
                return
            status_proc = self.aws(
                ["cloudformation", "describe-stacks", "--stack-name", stack_name, "--query", "Stacks[0].StackStatus", "--output", "text"],
                check=False,
                timeout=60,
            )
            st = status_proc.stdout.strip()
            log(f"[CFN-WARN] Stack '{stack_name}' still in status '{st}'; retrying cleanup...")
            if not bucket_name:
                try:
                    outs = self.get_stack_outputs(stack_name)
                    bucket_name = outs.get("ArtifactBucketName") or outs.get("CtrlBucketName") or ""
                except Exception:
                    pass

    def _list_invocation_fallback(self, cmd_id: str, instance_id: str) -> dict[str, Any] | None:
        """Query ListCommandInvocations when GetCommandInvocation lags or desyncs."""
        proc = self.aws(
            [
                "ssm", "list-command-invocations",
                "--command-id", cmd_id,
                "--instance-id", instance_id,
                "--details",
                "--output", "json",
            ],
            check=False,
            timeout=60,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            return None
        try:
            invs = (json.loads(proc.stdout) or {}).get("CommandInvocations") or []
        except ValueError:
            return None
        if not invs:
            return None
        ci = invs[0]
        plugins = ci.get("CommandPlugins") or []
        p0 = plugins[0] if plugins else {}
        status = p0.get("Status") or ci.get("Status") or ""
        if status in ("Success", "Failed", "Cancelled", "TimedOut"):
            return {
                "Status": status,
                "ResponseCode": p0.get("ResponseCode", 0 if status == "Success" else 1),
                "StandardOutputContent": p0.get("Output", ""),
                "StandardErrorContent": "",
            }
        return None

    def ssm_shell(self, instance_id: str, commands: list[str], timeout_seconds: int = 300) -> dict[str, Any]:
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", suffix=".json", delete=False) as tf:
            json.dump({"commands": commands}, tf)
            tmp_path = tf.name
        try:
            cmd_id = ""
            for disp in range(1, 4):
                try:
                    cmd_id = self.aws(
                        [
                            "ssm", "send-command",
                            "--instance-ids", instance_id,
                            "--document-name", "AWS-RunShellScript",
                            "--timeout-seconds", str(timeout_seconds),
                            "--parameters", f"file://{tmp_path}",
                            "--query", "Command.CommandId",
                            "--output", "text",
                        ],
                        timeout=60,
                    ).stdout.strip()
                    if cmd_id:
                        break
                except CampaignError as exc:
                    if disp >= 3:
                        raise
                    log(f"[SSM-WARN] send-command retry {disp}/3 on {instance_id}: {exc}")
                    time.sleep(5)
        finally:
            try:
                os.remove(tmp_path)
            except OSError:
                pass

        start_poll = time.time()
        deadline = start_poll + timeout_seconds + 60
        last_list_check = 0.0
        while time.time() < deadline:
            time.sleep(3)
            proc = self.aws(
                [
                    "ssm", "get-command-invocation",
                    "--command-id", cmd_id,
                    "--instance-id", instance_id,
                    "--output", "json",
                ],
                check=False,
                timeout=60,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                inv = json.loads(proc.stdout)
                if inv.get("Status") in ("Success", "Failed", "Cancelled", "TimedOut"):
                    return inv
            now = time.time()
            if (now - start_poll) >= 15 and (now - last_list_check) >= 12:
                last_list_check = now
                fb = self._list_invocation_fallback(cmd_id, instance_id)
                if fb is not None:
                    return fb
        fb = self._list_invocation_fallback(cmd_id, instance_id)
        if fb is not None:
            return fb
        raise CampaignError(f"SSM command {cmd_id} on {instance_id} timed out after {timeout_seconds}s")


def assert_parity_instances(cfg: CampaignConfig, out: dict[str, str], aws_cli: AwsClients) -> None:
    """Guarantee c7/m7 hardware parity on all 3 SUT/LoadGen EC2 instances."""
    role_to_id = {
        "db": out["DbInstanceId"],
        "backend": out["BackendInstanceId"],
        "loadgen": out["LoadGenInstanceId"],
    }
    expected = {
        "db": cfg.db_instance_type,
        "backend": cfg.backend_instance_type,
        "loadgen": cfg.loadgen_instance_type,
    }
    for role, inst_type in expected.items():
        if inst_type != PARITY_INSTANCE_TYPES[role]:
            raise CampaignError(
                f"Parity lock violation for {role}: got {inst_type}, required {PARITY_INSTANCE_TYPES[role]}"
            )
    actual = aws_cli.describe_instance_types(list(role_to_id.values()))
    for role, inst_id in role_to_id.items():
        got = actual.get(inst_id, "")
        if got != expected[role]:
            raise CampaignError(
                f"EC2 instance {inst_id} ({role}) has type '{got}', expected parity type '{expected[role]}'"
            )
    log(
        f"[PARITY-OK] db={actual[role_to_id['db']]} "
        f"backend={actual[role_to_id['backend']]} loadgen={actual[role_to_id['loadgen']]}"
    )


class RemoteCampaignRunner:
    """Executes all multi-tenancy benchmark suites autonomously on EC2."""

    def __init__(self, cfg: CampaignConfig, aws_cli: AwsClients | None = None):
        self.cfg = cfg
        self.aws = aws_cli or AwsClients(cfg.region)
        self.ctrl_ip = (cfg.ctrl_private_ip or "").strip() or os.environ.get("ARGUS_CTRL_PRIVATE_IP", "").strip()
        if not self.ctrl_ip and os.path.exists("/sys/hypervisor/uuid"):
            self.ctrl_ip = _detect_imds_private_ip()
        self.vm_url = os.environ.get("ARGUS_VM_URL", "").strip() or ("http://127.0.0.1:8428" if self.ctrl_ip else "")
        self.sut_buckets_created: list[str] = []
        self.active_sut_out: dict[str, str] | None = None
        self.prog = load_progress() if cfg.resume else {
            "completed_suites": [],
            "completed_tests": {},
            "started_epoch": time.time(),
            "status": "RUNNING",
        }
        if not cfg.resume:
            save_progress(self.prog)

    def _node_id(self, out: dict[str, str], role: str) -> str:
        mapping = {"db": "DbInstanceId", "backend": "BackendInstanceId", "loadgen": "LoadGenInstanceId"}
        if role not in mapping:
            raise CampaignError(f"Unknown node role: {role}")
        return out[mapping[role]]

    def _elapsed_hours(self) -> float:
        return (time.time() - float(self.prog.get("started_epoch", time.time()))) / 3600.0

    def _publish(
        self,
        event: str,
        test_id: str = "",
        suite: str = "",
        note: str = "",
        verdict_file: str = "",
        bundle_file: str = "",
        status: str = "",
        be_tail: str = "",
        db_tail: str = "",
        lg_tail: str = "",
        vm_url: str = "",
        failsafe_epoch: int = 0,
    ) -> bool:
        if not PUBLISH_PY.exists():
            return False
        cmd = [sys.executable, str(PUBLISH_PY), "--event", event, "--state", str(STATE_PATH)]
        if test_id:
            cmd.extend(["--test", test_id])
        if suite:
            cmd.extend(["--suite", suite])
        if note:
            cmd.extend(["--note", note])
        if verdict_file:
            cmd.extend(["--verdict-file", verdict_file])
        if bundle_file:
            cmd.extend(["--bundle-file", bundle_file])
        if status:
            cmd.extend(["--status", status])
        if be_tail:
            cmd.extend(["--be-tail", be_tail])
        if db_tail:
            cmd.extend(["--db-tail", db_tail])
        if lg_tail:
            cmd.extend(["--lg-tail", lg_tail])
        if vm_url:
            cmd.extend(["--vm-url", vm_url])
        if failsafe_epoch > 0:
            cmd.extend(["--failsafe-epoch", str(failsafe_epoch)])
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        if proc.stdout.strip():
            log(proc.stdout.strip())
        if proc.returncode != 0 and proc.stderr.strip():
            log(f"[CF-WARN] publish_summary failed (non-fatal): {proc.stderr.strip()}")
        return proc.returncode == 0 and ("[CF-OK]" in proc.stdout or not (TEMP_DIR / "cf_config.json").exists())

    def _publish_checkpoint(self, out: dict[str, str], actual_id: str, suite: str, note: str = "") -> None:
        if not (TEMP_DIR / "cf_config.json").exists():
            return
        if self.vm_url:
            fs_epoch = 0
            try:
                lg_inv = self.aws.ssm_shell(
                    self._node_id(out, "loadgen"),
                    ["cat /opt/argus/deadline 2>/dev/null || echo 0"],
                    timeout_seconds=30,
                )
                fs_epoch = int((lg_inv.get("StandardOutputContent") or "0").strip().splitlines()[-1])
            except Exception:
                fs_epoch = 0
            try:
                self._publish(
                    "checkpoint",
                    test_id=actual_id,
                    suite=suite,
                    note=note,
                    vm_url=self.vm_url,
                    failsafe_epoch=fs_epoch,
                )
            except Exception as exc:
                log(f"[CF-WARN] VM checkpoint failed (non-fatal): {exc}")
            return
        be_tmp = tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=False)
        db_tmp = tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=False)
        lg_tmp = tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=False)
        try:
            be_inv = self.aws.ssm_shell(
                self._node_id(out, "backend"),
                ["tail -n 12 /var/log/argus/backend_metrics.jsonl 2>/dev/null || true"],
                timeout_seconds=30,
            )
            db_inv = self.aws.ssm_shell(
                self._node_id(out, "db"),
                ["tail -n 12 /var/log/argus/db_metrics.jsonl 2>/dev/null || true"],
                timeout_seconds=30,
            )
            lg_inv = self.aws.ssm_shell(
                self._node_id(out, "loadgen"),
                [
                    "cat /opt/argus/deadline 2>/dev/null || echo 0",
                    "echo '---TAIL---'",
                    "tail -n 12 /var/log/argus/loadgen_metrics.jsonl 2>/dev/null || true",
                ],
                timeout_seconds=30,
            )
            be_tmp.write(be_inv.get("StandardOutputContent", ""))
            db_tmp.write(db_inv.get("StandardOutputContent", ""))
            parts = lg_inv.get("StandardOutputContent", "").replace("\r", "").split("---TAIL---", 1)
            fs_epoch = 0
            try:
                fs_epoch = int(parts[0].strip())
            except ValueError:
                fs_epoch = 0
            lg_tmp.write(parts[1] if len(parts) > 1 else "")
            be_tmp.close()
            db_tmp.close()
            lg_tmp.close()
            self._publish(
                "checkpoint",
                test_id=actual_id,
                suite=suite,
                note=note,
                be_tail=be_tmp.name,
                db_tail=db_tmp.name,
                lg_tail=lg_tmp.name,
                failsafe_epoch=fs_epoch,
            )
        except Exception as exc:
            log(f"[CF-WARN] Checkpoint failed (non-fatal): {exc}")
        finally:
            for tf in (be_tmp, db_tmp, lg_tmp):
                try:
                    tf.close()
                except Exception:
                    pass
                try:
                    os.remove(tf.name)
                except OSError:
                    pass

    def _backup_checkpoint_to_ctrl_bucket(self) -> None:
        if not self.cfg.ctrl_bucket:
            return
        self.aws.aws(
            [
                "s3", "cp", str(TEMP_DIR), f"s3://{self.cfg.ctrl_bucket}/checkpoint/tenancy/",
                "--recursive", "--exclude", "k6.csv.gz", "--exclude", "*/k6.csv.gz", "--quiet",
            ],
            check=False,
            timeout=180,
        )

    def _ssm_shell_retry(
        self,
        instance_id: str,
        commands: list[str],
        timeout_seconds: int = 300,
        attempts: int = 3,
        label: str = "",
    ) -> dict[str, Any]:
        """Execute an idempotent SSM shell command with retries on transient SSM/CLI failures."""
        tag = label or instance_id
        for att in range(1, max(1, attempts) + 1):
            try:
                inv = self.aws.ssm_shell(instance_id, commands, timeout_seconds=timeout_seconds)
                if inv.get("Status") == "Success" or att >= attempts:
                    return inv
                log(f"[SSM-WARN] {tag} status={inv.get('Status')} (attempt {att}/{attempts}); retrying...")
            except CampaignError as exc:
                if att >= attempts:
                    raise
                log(f"[SSM-WARN] {tag} attempt {att}/{attempts} failed ({exc}); retrying...")
            time.sleep(5)
        raise CampaignError(f"SSM retry exhausted for {tag}")

    def _invoke_remote(
        self,
        out: dict[str, str],
        role: str,
        script: str,
        args: list[str] = (),
        timeout_seconds: int = 300,
        sync: bool = False,
    ) -> str:
        node_id = self._node_id(out, role)
        bucket = out["ArtifactBucketName"]
        arg_str = " ".join(shlex.quote(str(a)) for a in args)
        cmds: list[str] = []
        if sync:
            cmds.extend([
                "mkdir -p /opt/argus/remote /var/log/argus",
                f"aws s3 cp s3://{bucket}/tenancy/remote/ /opt/argus/remote/ --recursive --quiet",
                "find /opt/argus/remote -type f \\( -name '*.sh' -o -name '*.py' -o -name '*.sql' -o -name '*.env' \\) -exec sed -i 's/\\r$//' {} +",
                "find /opt/argus/remote -type f -name '*.sh' -exec chmod +x {} +",
            ])
        cmds.append(f"bash /opt/argus/remote/{script} {arg_str}".strip())
        inv = self._ssm_shell_retry(node_id, cmds, timeout_seconds=timeout_seconds, attempts=3, label=f"{role}/{script}")
        if inv.get("Status") != "Success":
            raise CampaignError(
                f"Remote {role}/{script} failed ({inv.get('Status')}):\n"
                f"STDERR: {inv.get('StandardErrorContent', '')}\n"
                f"STDOUT: {inv.get('StandardOutputContent', '')}"
            )
        return inv.get("StandardOutputContent", "").strip()

    def _set_profile(self, out: dict[str, str], profile: str, image: str) -> None:
        st = load_state(self.cfg.stack_name)
        log(f"[PROFILE] Switching Go backend -> profile={profile} image={image}")
        res = self._invoke_remote(
            out, "backend", "go_run.sh", [profile, image, out["DbPrivateIp"], out["ArtifactBucketName"]], timeout_seconds=300
        )
        log(res)
        st["current_profile"] = profile
        st["current_image"] = image
        save_state(st)

    def _extend_failsafes(self, out: dict[str, str], hours: float) -> None:
        for role in ("db", "backend", "loadgen"):
            dl = self._invoke_remote(out, role, "extend_failsafe.sh", [str(hours)], timeout_seconds=60)
            log(f"[FAILSAFE] {role} deadline={dl} (+{hours}h)")

    def _stage_sut_bucket_from_ctrl(self, sut_bucket: str) -> None:
        remote_dir = ROOT / "benchmarks" / "tenancy" / "remote"
        with tempfile.TemporaryDirectory() as stage_dir:
            stage = Path(stage_dir)
            for p in remote_dir.rglob("*"):
                if p.is_file():
                    rel = p.relative_to(remote_dir)
                    dst = stage / rel
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    dst.write_bytes(p.read_bytes().replace(b"\r\n", b"\n"))
            for k6_name in ("tenancy_bench.js", "orders_bench.js"):
                k6_src = ROOT / "benchmarks" / "k6" / k6_name
                k6_dst = stage / "k6" / k6_name
                k6_dst.parent.mkdir(parents=True, exist_ok=True)
                k6_dst.write_bytes(k6_src.read_bytes().replace(b"\r\n", b"\n"))
            self.aws.aws(["s3", "cp", str(stage), f"s3://{sut_bucket}/tenancy/remote/", "--recursive", "--quiet"], timeout=180)

        for tag in ("parity", "tenancy"):
            obj = f"go/argus-go-bench-{tag}.tar.gz"
            if self.cfg.ctrl_bucket:
                self.aws.aws(["s3", "cp", f"s3://{self.cfg.ctrl_bucket}/{obj}", f"s3://{sut_bucket}/{obj}", "--quiet"], timeout=300)
            else:
                local_img = TEMP_DIR / "images" / f"argus-go-bench-{tag}.tar.gz"
                self.aws.aws(["s3", "cp", str(local_img), f"s3://{sut_bucket}/{obj}", "--quiet"], timeout=300)

    def _up_sut_stack(self, suite: str, profile: str, image: str, hours: float) -> dict[str, str]:
        acct = self.aws.account_id()
        stamp = datetime.datetime.now(datetime.UTC).strftime("%Y%m%d%H%M%S")
        sut_bucket = f"argus-tenancy-{acct}-{self.cfg.region}-{suite.lower()}-{stamp}"
        self.sut_buckets_created.append(sut_bucket)
        tpl = ROOT / "deploy" / "aws" / "ec2-go-spike.yaml"

        log(
            f"[UP] Deploying stack '{self.cfg.stack_name}' for Suite {suite} "
            f"(DB={self.cfg.db_instance_type} {self.cfg.db_volume_gib}G, "
            f"BE={self.cfg.backend_instance_type}, "
            f"LG={self.cfg.loadgen_instance_type} {self.cfg.loadgen_volume_gib}G)..."
        )
        if self.ctrl_ip and CTRL_MON_SH.exists():
            log(f"[CTRL-MON] Ensuring VictoriaMetrics & Grafana (ctrl_ip={self.ctrl_ip})...")
            run_cmd(["bash", str(CTRL_MON_SH), "ensure"], timeout=300)
        param_overrides = [
            f"VpcId={self.cfg.vpc_id}",
            f"SubnetId={self.cfg.subnet_id}",
            f"DbInstanceType={self.cfg.db_instance_type}",
            f"BackendInstanceType={self.cfg.backend_instance_type}",
            f"LoadGenInstanceType={self.cfg.loadgen_instance_type}",
            f"DbVolumeSizeGiB={self.cfg.db_volume_gib}",
            f"LoadGenVolumeSizeGiB={self.cfg.loadgen_volume_gib}",
            "AmiId=/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64",
            f"ArtifactBucketName={sut_bucket}",
        ]
        if self.ctrl_ip:
            param_overrides.append(f"MonitorCidr={self.ctrl_ip}/32")
        self.aws.aws(
            [
                "cloudformation", "deploy",
                "--stack-name", self.cfg.stack_name,
                "--template-file", str(tpl),
                "--capabilities", "CAPABILITY_IAM",
                "--no-fail-on-empty-changeset",
                "--parameter-overrides",
                *param_overrides,
            ],
            timeout=900,
        )
        out = self.aws.get_stack_outputs(self.cfg.stack_name)
        self.active_sut_out = out
        assert_parity_instances(self.cfg, out, self.aws)

        self._stage_sut_bucket_from_ctrl(out["ArtifactBucketName"])

        boot_meta: dict[str, str] = {}
        for role in ("db", "backend", "loadgen"):
            inst_id = self._node_id(out, role)
            self.aws.aws(
                ["ec2", "modify-instance-attribute", "--instance-id", inst_id, "--instance-initiated-shutdown-behavior", "terminate"],
                timeout=60,
            )
            online = False
            for _ in range(48):
                ping = self.aws.aws(
                    [
                        "ssm", "describe-instance-information",
                        "--filters", f"Key=InstanceIds,Values={inst_id}",
                        "--query", "InstanceInformationList[0].PingStatus",
                        "--output", "text",
                    ],
                    check=False,
                    timeout=30,
                ).stdout.strip()
                if ping == "Online":
                    online = True
                    break
                time.sleep(5)
            if not online:
                raise CampaignError(f"SSM agent on {role} ({inst_id}) did not come online")
            boot_meta[role] = self._invoke_remote(
                out, role, "common_bootstrap.sh", [role, out["ArtifactBucketName"], str(hours)], timeout_seconds=300, sync=True
            )
            log(f"[{role}] {boot_meta[role]}")

        log("[UP] Bootstrapping DB...")
        log(self._invoke_remote(out, "db", "db_bootstrap.sh", [], timeout_seconds=600))

        log("[UP] Ensuring grafana/k6:2.4.0 on LoadGen...")
        k6_pull = self.aws.ssm_shell(
            out["LoadGenInstanceId"],
            [
                "if ! docker image inspect grafana/k6:2.4.0 >/dev/null 2>&1; then docker pull grafana/k6:2.4.0 >/dev/null; fi",
                "mkdir -p /opt/k6/tests /opt/k6/out",
            ],
            timeout_seconds=300,
        )
        if k6_pull.get("Status") != "Success":
            raise CampaignError(f"Failed pulling k6 on LoadGen: {k6_pull}")

        st = load_state(self.cfg.stack_name)
        st["stack"] = self.cfg.stack_name
        st["bucket"] = out["ArtifactBucketName"]
        st["parity_instances"] = {
            "db": self.cfg.db_instance_type,
            "backend": self.cfg.backend_instance_type,
            "loadgen": self.cfg.loadgen_instance_type,
        }
        st["sessions"] = list(st.get("sessions") or []) + [{
            "suite": suite,
            "start": datetime.datetime.now(datetime.UTC).isoformat(),
            "boot": boot_meta,
        }]
        save_state(st)

        self._set_profile(out, profile, image)
        for role in ("db", "backend", "loadgen"):
            self._invoke_remote(out, role, "samplers.sh", ["start", role], timeout_seconds=180)
        if self.ctrl_ip and CTRL_MON_SH.exists():
            run_cmd(
                [
                    "bash", str(CTRL_MON_SH), "set-targets",
                    out["DbPrivateIp"], out["BackendPrivateIp"], out["LoadGenPrivateIp"],
                ],
                timeout=60,
            )

        log(
            f"[UP] Suite {suite} stack ready: DB={out['DbPrivateIp']} "
            f"BE={out['BackendPrivateIp']} LG={out['LoadGenPrivateIp']}"
        )
        self._publish("session", suite=suite, note=f"Stack ready ({profile}/{image}; c7/m7 parity locked; failsafe +{hours}h)")
        return out

    def _teardown_sut_stack(self, reason: str) -> None:
        bucket = ""
        try:
            if self.active_sut_out and self.active_sut_out.get("ArtifactBucketName"):
                bucket = self.active_sut_out["ArtifactBucketName"]
            elif self.aws.stack_exists(self.cfg.stack_name):
                out = self.aws.get_stack_outputs(self.cfg.stack_name)
                bucket = out.get("ArtifactBucketName", "")
        except Exception as exc:
            log(f"[TEARDOWN-WARN] Could not resolve SUT bucket before delete: {exc}")

        if bucket:
            log(f"[COLLECT] Final sync s3://{bucket}/soak/tenancy/ -> {TEMP_DIR} (excluding k6.csv.gz)...")
            self.aws.aws(
                [
                    "s3", "cp", f"s3://{bucket}/soak/tenancy/", str(TEMP_DIR),
                    "--recursive", "--exclude", "k6.csv.gz", "--exclude", "*/k6.csv.gz", "--quiet",
                ],
                check=False,
                timeout=300,
            )

        if self.ctrl_ip and CTRL_MON_SH.exists():
            run_cmd(["bash", str(CTRL_MON_SH), "clear-targets"], check=False, timeout=60)
        self.aws.delete_stack_and_wait(self.cfg.stack_name, bucket)
        self.active_sut_out = None
        st = load_state(self.cfg.stack_name)
        st["current_profile"] = ""
        st["current_image"] = ""
        save_state(st)

        rem_inst = self.aws.aws(
            [
                "ec2", "describe-instances",
                "--filters", "Name=tag:aws:cloudformation:stack-name,Values=" + self.cfg.stack_name,
                "Name=instance-state-name,Values=pending,running,stopping,stopped",
                "--query", "Reservations[*].Instances[*].InstanceId",
                "--output", "text",
            ],
            check=False,
            timeout=60,
        ).stdout.strip()
        log(f"[TEARDOWN] {reason} -> NonTerminatedSUT='{rem_inst}'")
        self._publish("teardown", note=f"{reason}; NonTerminatedSUT={rem_inst}")

    def run_test(
        self, out: dict[str, str], entry_id: str, actual_id: str = "", n_override: int = 0, attempt: int = 1
    ) -> dict[str, Any]:
        actual = actual_id or entry_id
        st = load_state(self.cfg.stack_name)
        bucket = out["ArtifactBucketName"]
        db_ip = out["DbPrivateIp"]
        be_ip = out["BackendPrivateIp"]
        lg_id = out["LoadGenInstanceId"]
        run_id = f"{actual}-{datetime.datetime.now(datetime.UTC).strftime('%Y%m%d%H%M%S')}"
        test_local = TEMP_DIR / actual
        if attempt > 1:
            shutil.rmtree(test_local, ignore_errors=True)
            self.aws.aws(["s3", "rm", f"s3://{bucket}/soak/tenancy/{actual}/", "--recursive", "--quiet"], check=False, timeout=120)
        test_local.mkdir(parents=True, exist_ok=True)

        cmd = [
            sys.executable, str(GEN_MATRIX_PY),
            "--resolve-entry", entry_id,
            "--new-id", actual,
            "--state", str(STATE_PATH),
            "--target-url", f"http://{be_ip}:9001",
            "--run-id", run_id,
            "--out-dir", str(test_local),
        ]
        if n_override > 0:
            cmd.extend(["--n-override", str(n_override)])
        run_cmd(cmd, timeout=60)
        manifest = load_json(test_local / "manifest.json")

        st = load_state(self.cfg.stack_name)
        if st.get("current_profile") != manifest["profile"] or st.get("current_image") != manifest["image"]:
            self._set_profile(out, manifest["profile"], manifest["image"])

        start_utc = datetime.datetime.now(datetime.UTC).isoformat()
        script = manifest["script"]
        if script == "smoke":
            sm_out = self._invoke_remote(out, "loadgen", "smoke_functional.sh", [be_ip], timeout_seconds=180)
            log(sm_out)
            (test_local / "smoke.log").write_text(sm_out, encoding="utf-8")
            (test_local / "exit_code").write_text("0\n", encoding="utf-8")
        elif script == "calibration":
            self._invoke_remote(out, "loadgen", "run_calibration.sh", [actual, be_ip, bucket], timeout_seconds=300)
            self.aws.aws(["s3", "cp", f"s3://{bucket}/soak/tenancy/{actual}/", str(test_local), "--recursive", "--quiet"], timeout=120)
        else:
            if manifest.get("reset"):
                r1 = self._ssm_shell_retry(
                    lg_id, [f"curl -fsS -X POST http://{be_ip}:9001/admin/reset"], timeout_seconds=60, attempts=3, label=f"{actual}/reset"
                )
                if r1.get("Status") != "Success":
                    raise CampaignError(f"Reset failed: {r1.get('StandardErrorContent')}")
                r2 = self._ssm_shell_retry(
                    out["DbInstanceId"],
                    ["docker exec argus-postgres psql -U argus -d argus_forge -c 'CHECKPOINT;' >/dev/null"],
                    timeout_seconds=120,
                    attempts=3,
                    label=f"{actual}/checkpoint",
                )
                if r2.get("Status") != "Success":
                    raise CampaignError(f"Postgres CHECKPOINT failed: {r2.get('StandardErrorContent')}")
                time.sleep(20)

            self.aws.aws(["s3", "cp", str(test_local / "manifest.json"), f"s3://{bucket}/tenancy/tests/{actual}/manifest.json", "--quiet"], timeout=60)
            self.aws.aws(["s3", "cp", str(test_local / "env"), f"s3://{bucket}/tenancy/tests/{actual}/env", "--quiet"], timeout=60)
            dl = self._ssm_shell_retry(
                lg_id,
                [
                    f"mkdir -p /opt/k6/tests/{actual} /opt/k6/out/{actual}",
                    f"aws s3 cp s3://{bucket}/tenancy/tests/{actual}/ /opt/k6/tests/{actual}/ --recursive --quiet",
                ],
                timeout_seconds=60,
                attempts=3,
                label=f"{actual}/stage",
            )
            if dl.get("Status") != "Success":
                raise CampaignError(f"Failed staging test files on LoadGen: {dl}")

            for fault in manifest.get("faults") or []:
                fnid = self._node_id(out, fault["host"])
                fcmd = (
                    f"rm -f /var/log/argus/faults_{actual}.jsonl; "
                    f"setsid nohup bash /opt/argus/remote/fault.sh {fault['kind']} {fault['start_delay']} "
                    f"{fault['duration']} {db_ip} /var/log/argus/faults_{actual}.jsonl "
                    f">/var/log/argus/fault_{actual}.err 2>&1 < /dev/null &"
                )
                fr = self._ssm_shell_retry(fnid, [fcmd], timeout_seconds=60, attempts=2, label=f"{actual}/fault")
                if fr.get("Status") != "Success":
                    raise CampaignError(f"Failed arming fault {fault['kind']} on {fault['host']}")

            pre_clean = f"rm -rf /opt/k6/out/{actual} && mkdir -p /opt/k6/out/{actual}" if attempt > 1 else f"rm -f /opt/k6/out/{actual}/DONE"
            ctrl_vm_addr = f"{self.ctrl_ip}:8428" if self.ctrl_ip else ""
            launch = self._ssm_shell_retry(
                lg_id,
                [
                    pre_clean,
                    f"setsid nohup bash /opt/argus/remote/run_test.sh {actual} {script} {bucket} {ctrl_vm_addr} "
                    f">/opt/k6/out/{actual}.runner.log 2>&1 < /dev/null &",
                ],
                timeout_seconds=60,
                attempts=2,
                label=f"{actual}/launch",
            )
            if launch.get("Status") != "Success":
                raise CampaignError(f"Failed launching run_test.sh for {actual}: {launch}")

            poll_end = time.time() + int(manifest["timeout_s"]) + 900
            last_ckpt = time.time()
            poll_err_streak = 0
            done = False
            while time.time() < poll_end:
                time.sleep(30)
                try:
                    chk = self.aws.ssm_shell(
                        lg_id,
                        [f"if [ -f /opt/k6/out/{actual}/DONE ]; then echo DONE; else tail -n 2 /opt/k6/out/{actual}/k6.log 2>/dev/null || echo RUNNING; fi"],
                        timeout_seconds=60,
                    )
                    if chk.get("Status") != "Success":
                        raise CampaignError(f"poll returned status={chk.get('Status')}")
                    poll_err_streak = 0
                    txt = chk.get("StandardOutputContent", "").strip()
                    log(f"  {actual} -> {txt.splitlines()[-1] if txt else 'RUNNING'}")
                    if "DONE" in txt.splitlines():
                        done = True
                        break
                except Exception as exc:
                    poll_err_streak += 1
                    log(f"[WARN] {actual} progress poll error ({poll_err_streak}/10): {exc}")
                    if poll_err_streak >= 10:
                        raise CampaignError(f"LoadGen polling failed 10 consecutive times on {actual}: {exc}") from exc
                if self.cfg.telemetry_interval_min > 0 and (time.time() - last_ckpt) >= self.cfg.telemetry_interval_min * 60:
                    self._publish_checkpoint(out, actual, str(manifest.get("suite", "")), "Half-hourly live checkpoint")
                    last_ckpt = time.time()
            if not done:
                self.aws.ssm_shell(lg_id, ["docker rm -f k6-run >/dev/null 2>&1 || true"], timeout_seconds=60)
                raise CampaignError(f"Test {actual} timed out")

            ep = self._ssm_shell_retry(
                lg_id,
                [f"cat /opt/k6/out/{actual}/start_epoch; echo '|'; cat /opt/k6/out/{actual}/end_epoch"],
                timeout_seconds=60,
                attempts=3,
                label=f"{actual}/epochs",
            )
            if ep.get("Status") != "Success":
                raise CampaignError(f"Failed fetching epochs for {actual}: {ep}")
            ep_parts = ep.get("StandardOutputContent", "").replace("\r", "").split("|")
            if len(ep_parts) < 2 or not ep_parts[0].strip() or not ep_parts[1].strip():
                raise CampaignError(f"Invalid start/end epoch output for {actual}: {ep.get('StandardOutputContent')!r}")
            try:
                s_ep = float(ep_parts[0].strip()) - 30.0
                e_ep = float(ep_parts[1].strip()) + 90.0
            except ValueError as exc:
                raise CampaignError(f"Unparseable start/end epoch output for {actual}: {ep_parts!r}") from exc

            match_flag = "1" if manifest.get("audit_tenant_match") else "0"
            self._invoke_remote(out, "db", "audit_db.sh", [actual, bucket, match_flag], timeout_seconds=300)
            self._invoke_remote(out, "backend", "audit_go.sh", [actual, bucket], timeout_seconds=120)

            for fault in manifest.get("faults") or []:
                fnid = self._node_id(out, fault["host"])
                self._ssm_shell_retry(
                    fnid,
                    [f"if [ -f /var/log/argus/faults_{actual}.jsonl ]; then aws s3 cp /var/log/argus/faults_{actual}.jsonl s3://{bucket}/soak/tenancy/{actual}/faults.jsonl --quiet; fi"],
                    timeout_seconds=60,
                    attempts=3,
                    label=f"{actual}/faults_up",
                )

            if self.vm_url:
                time.sleep(6)
                self.aws.aws(
                    ["s3", "cp", f"s3://{bucket}/soak/tenancy/{actual}/", str(test_local), "--recursive", "--exclude", "k6.csv.gz", "--quiet"],
                    timeout=300,
                )
                run_cmd(
                    [
                        sys.executable, str(VM_REDUCE_PY),
                        "--vm-url", self.vm_url,
                        "--out-dir", str(test_local),
                        "--tid", actual,
                        "--start", f"{s_ep:.3f}",
                        "--end", f"{e_ep:.3f}",
                    ],
                    timeout=300,
                )
                for fn in ("reduced.json", "backend_metrics.jsonl", "db_metrics.jsonl", "loadgen_metrics.jsonl"):
                    fp = test_local / fn
                    if fp.exists():
                        self.aws.aws(["s3", "cp", str(fp), f"s3://{bucket}/soak/tenancy/{actual}/{fn}", "--quiet"], check=False, timeout=120)
            else:
                for role, fn in (
                    ("db", "db_metrics.jsonl"),
                    ("backend", "backend_metrics.jsonl"),
                    ("backend", "tenant_stats.jsonl"),
                    ("loadgen", "loadgen_metrics.jsonl"),
                ):
                    nid = self._node_id(out, role)
                    self._ssm_shell_retry(
                        nid,
                        [
                            f"python3 /opt/argus/remote/slice_jsonl.py /var/log/argus/{fn} /tmp/{actual}_{fn} {s_ep} {e_ep}",
                            f"aws s3 cp /tmp/{actual}_{fn} s3://{bucket}/soak/tenancy/{actual}/{fn} --quiet && rm -f /tmp/{actual}_{fn}",
                        ],
                        timeout_seconds=240,
                        attempts=3,
                        label=f"{actual}/slice_{fn}",
                    )
                self.aws.aws(
                    ["s3", "cp", f"s3://{bucket}/soak/tenancy/{actual}/", str(test_local), "--recursive", "--exclude", "k6.csv.gz", "--quiet"],
                    timeout=300,
                )

        an_proc = run_cmd([sys.executable, str(ANALYZE_PY), "--test", actual, "--verdict"], timeout=180)
        v_lines = [ln for ln in an_proc.stdout.splitlines() if ln.startswith("VERDICT_JSON:")]
        if not v_lines:
            raise CampaignError(f"Analyzer did not emit VERDICT_JSON for {actual}:\n{an_proc.stdout}")
        verdict = json.loads(v_lines[-1].replace("VERDICT_JSON:", "", 1))
        v_file = test_local / "verdict.json"
        save_json(v_file, verdict)

        k6_exit = 0
        ec_path = test_local / "exit_code"
        if ec_path.exists():
            try:
                k6_exit = int(ec_path.read_text(encoding="utf-8").strip())
            except ValueError:
                k6_exit = 0

        append_ledger({
            "id": actual,
            "attempt": attempt,
            "start_utc": start_utc,
            "end_utc": datetime.datetime.now(datetime.UTC).isoformat(),
            "profile": manifest["profile"],
            "image": manifest["image"],
            "k6_exit": k6_exit,
            "verdict": verdict["verdict"],
            "invalid_reasons": verdict.get("invalid_reasons", []),
            "failed_criteria": verdict.get("failed_criteria", []),
            "artifacts_dir": f"temp/tenancy/{actual}",
        })
        log(
            f"[VERDICT] {actual} => {verdict['verdict']} | "
            f"failed={verdict.get('failed_criteria', [])} | invalid={verdict.get('invalid_reasons', [])}"
        )
        self._publish("verdict", test_id=actual, suite=str(manifest.get("suite", "")), verdict_file=str(v_file))
        self.prog["completed_tests"][actual] = verdict["verdict"]
        save_progress(self.prog)
        self._backup_checkpoint_to_ctrl_bucket()

        if verdict.get("hard_fail"):
            self.prog["status"] = "HARD_FAIL"
            save_progress(self.prog)
            raise CampaignError(f"HARD FAIL (isolation breach or lost write) on {actual}")
        return verdict

    def run_test_with_retry(
        self, out: dict[str, str], entry_id: str, actual_id: str = "", n_override: int = 0, max_invalid_retries: int = 1
    ) -> dict[str, Any]:
        att = 1
        v = self.run_test(out, entry_id, actual_id, n_override, attempt=att)
        while v.get("verdict") == "INVALID" and att <= max_invalid_retries:
            log(f"[WARN] {entry_id} was INVALID ({v.get('invalid_reasons')}); re-running (retry {att}/{max_invalid_retries})...")
            att += 1
            v = self.run_test(out, entry_id, actual_id, n_override, attempt=att)
        v["_attempt"] = att
        return v

    def _run_suite_a(self, out: dict[str, str], matrix: list[dict[str, Any]]) -> None:
        done = self.prog.get("completed_tests") or {}
        st = load_state(self.cfg.stack_name)
        if not (self.cfg.resume and done.get("A00") == "PASS"):
            v0 = self.run_test(out, "A00")
            if v0.get("verdict") != "PASS":
                raise CampaignError("A00 functional smoke FAILED")
        else:
            log("[SKIP] A00 already completed on resume.")

        if not (self.cfg.resume and st.get("C") and all(f"A0{k}-{i}" in done for k in (1, 2) for i in (1, 2, 3))):
            a01c, a02c, a02ceil = [], [], []
            for i in (1, 2, 3):
                v1 = self.run_test(out, f"A01-{i}")
                a01c.append(float(v1["calibration"]["c128_rps"]))
                v2 = self.run_test(out, f"A02-{i}")
                a02c.append(float(v2["calibration"]["c128_rps"]))
                a02ceil.append(float(v2["calibration"]["ceiling_rps"]))
            med1 = sorted(a01c)[1]
            med2 = sorted(a02c)[1]
            ceiling = sorted(a02ceil)[1]
            delta_pct = abs(med2 - med1) / med1 * 100.0
            log(f"[GATE G-PARITY-1] A01_med={med1:.1f} A02_med={med2:.1f} delta={delta_pct:.2f}%")
            if delta_pct > 3.0:
                raise CampaignError(f"G-PARITY-1 FAILED (delta={delta_pct:.2f}% > 3.0%)")

            st = load_state(self.cfg.stack_name)
            st["C"] = round(ceiling, 1)
            st["R_HIGH"] = int(round((ceiling * 0.5) / 100.0) * 100)
            st["R_LOW"] = int(round((ceiling * 0.2) / 100.0) * 100)
            save_state(st)
        else:
            log(f"[SKIP] A01/A02 parity calibration already completed on resume (C={st.get('C')}).")

        if not (self.cfg.resume and "A03" in done):
            try:
                v3 = self.run_test_with_retry(out, "A03")
                if v3.get("verdict") != "PASS":
                    log("[WARN] A03 failed G-PARITY-3; re-running once...")
                    self.run_test(out, "A03", attempt=int(v3.get("_attempt", 1)) + 1)
            except Exception as exc:
                if "HARD FAIL" in str(exc):
                    raise
                log(f"[WARN] A03 encountered error (continuing to E1): {exc}")
        else:
            log("[SKIP] A03 already completed on resume.")

        err_streak = 0
        for e in matrix:
            if e.get("suite") == "A" and str(e.get("id", "")).startswith("E1"):
                if self.cfg.resume and e["id"] in done:
                    log(f"[SKIP] {e['id']} already completed on resume.")
                    continue
                try:
                    self.run_test_with_retry(out, e["id"], max_invalid_retries=2)
                    err_streak = 0
                except Exception as exc:
                    err_streak += 1
                    log(f"[WARN] Error on {e['id']}: {exc}")
                    if err_streak >= 3 or "HARD FAIL" in str(exc):
                        raise
                    time.sleep(5)

    def _run_suite_b(self, out: dict[str, str]) -> None:
        coarse = [40, 80, 120, 160, 200, 240, 280, 320]
        n_pass, n_fail, fail_verdict = 0, None, None
        for n in coarse:
            tid = f"E2-N{n:03d}"
            v = self.run_test_with_retry(out, tid)
            if v.get("verdict") == "PASS":
                n_pass = n
            elif v.get("verdict") == "FAIL":
                n_fail, fail_verdict = n, v
                break
            else:
                raise CampaignError(f"Coarse step {tid} INVALID twice (check loadgen capacity).")

        if n_fail is None:
            raise CampaignError("Capacity >= 320 tenants (8000 rps); exceeds single-loadgen envelope.")

        if n_pass == 0:
            for n in (10, 20, 30):
                v = self.run_test_with_retry(out, "E2F-TEMPLATE", f"E2F-N{n:03d}", n)
                if v.get("verdict") == "PASS":
                    n_pass = n
                elif v.get("verdict") == "FAIL":
                    n_fail, fail_verdict = n, v
                    break
                else:
                    raise CampaignError(f"Fine step E2F-N{n:03d} INVALID twice.")

        while (n_fail - n_pass) > 10:
            mid = n_pass + int(round((n_fail - n_pass) / 20.0) * 10)
            if mid <= n_pass:
                mid = n_pass + 10
            if mid >= n_fail:
                break
            v = self.run_test_with_retry(out, "E2F-TEMPLATE", f"E2F-N{mid:03d}", mid)
            if v.get("verdict") == "PASS":
                n_pass = mid
            elif v.get("verdict") == "FAIL":
                n_fail, fail_verdict = mid, v
            else:
                raise CampaignError(f"Bisect step E2F-N{mid:03d} INVALID twice.")

        if n_pass <= 0:
            raise CampaignError("Capacity < 10 tenants (n_pass=0); cannot run confirmation.")

        retries = 0
        vc: dict[str, Any] = {}
        while True:
            vc = self.run_test_with_retry(out, "E2C-TEMPLATE", f"E2C-N{n_pass:03d}", n_pass)
            if vc.get("verdict") == "PASS":
                break
            if vc.get("verdict") != "FAIL":
                raise CampaignError(f"Confirmation step E2C-N{n_pass:03d} INVALID twice.")
            step = 5 if n_pass <= 10 else 10
            n_pass -= step
            retries += 1
            if retries > 2 or n_pass <= 0:
                raise CampaignError("Capacity unstable after 2 confirmation retries.")

        st = load_state(self.cfg.stack_name)
        st["N_CAP"] = n_pass
        st["R_CAP"] = 25 * n_pass
        fc = (fail_verdict or {}).get("failed_criteria") or []
        st["limiting_criterion"] = fc[0] if fc else "unknown"
        save_state(st)

        for tid in ("E2T-090", "E2T-100", "E2T-110"):
            self.run_test_with_retry(out, tid)

    def _run_generic_suite(self, out: dict[str, str], matrix: list[dict[str, Any]], suite: str) -> None:
        done = self.prog.get("completed_tests") or {}
        err_streak = 0
        for e in matrix:
            if e.get("suite") == suite and not e.get("template"):
                if self.cfg.resume and e["id"] in done:
                    log(f"[SKIP] {e['id']} already completed on resume.")
                    continue
                try:
                    self.run_test_with_retry(out, e["id"], max_invalid_retries=2)
                    err_streak = 0
                except Exception as exc:
                    err_streak += 1
                    log(f"[WARN] Error on {e['id']}: {exc}")
                    if err_streak >= 3 or "HARD FAIL" in str(exc):
                        raise
                    time.sleep(5)

    def build_final_bundle(self, status: str) -> Path:
        results_files: dict[str, Any] = {}
        if RESULTS_DIR.exists():
            for p in sorted(RESULTS_DIR.glob("*.json")):
                results_files[p.name] = load_json(p, {})

        verdicts: dict[str, Any] = {}
        if TEMP_DIR.exists():
            for vf in sorted(TEMP_DIR.glob("*/verdict.json")):
                verdicts[vf.parent.name] = load_json(vf, {})

        runner_log_path = ROOT / "runner.log"
        runner_log_tail = ""
        if runner_log_path.exists():
            lines = runner_log_path.read_text(encoding="utf-8", errors="replace").splitlines()
            runner_log_tail = "\n".join(lines[-120:])

        bundle = {
            "status": status,
            "parity_instances": dict(PARITY_INSTANCE_TYPES),
            "report_md": REPORT_PATH.read_text(encoding="utf-8") if REPORT_PATH.exists() else "",
            "campaign_state": load_state(self.cfg.stack_name),
            "ledger_jsonl": LEDGER_PATH.read_text(encoding="utf-8") if LEDGER_PATH.exists() else "",
            "results_files": results_files,
            "verdicts": verdicts,
            "progress": self.prog,
            "runner_log_tail": runner_log_tail,
        }
        bundle_path = TEMP_DIR / "final_bundle.json"
        save_json(bundle_path, bundle)
        return bundle_path

    def run(self) -> int:
        run_cmd([sys.executable, str(GEN_MATRIX_PY), "--check", "--out", str(MATRIX_PATH)], timeout=60, cwd=ROOT)
        matrix = load_json(MATRIX_PATH, [])
        if not matrix:
            raise CampaignError(f"Empty or missing test matrix at {MATRIX_PATH}")
        status = "COMPLETED"
        try:
            for suite in self.cfg.suites:
                if suite in (self.prog.get("completed_suites") or []):
                    log(f"[SKIP] Suite {suite} already completed.")
                    continue
                if self._elapsed_hours() >= self.cfg.max_campaign_hours:
                    log(f"[SPEND-GUARD] Elapsed {self._elapsed_hours():.2f}h >= {self.cfg.max_campaign_hours}h; stopping early.")
                    status = "PARTIAL_SPEND_LIMIT"
                    break

                init_profile = "P0" if suite in ("A", "C") else "P2"
                init_image = "parity" if suite == "A" else "tenancy"
                failsafe_h = SESSION_FAILSAFE_HOURS.get(suite, 4.0)

                try:
                    out = self._up_sut_stack(suite, init_profile, init_image, failsafe_h)
                    if suite == "A":
                        self._run_suite_a(out, matrix)
                    elif suite == "B":
                        self._run_suite_b(out)
                    else:
                        self._run_generic_suite(out, matrix, suite)
                    self.prog["completed_suites"].append(suite)
                    save_progress(self.prog)
                    self._backup_checkpoint_to_ctrl_bucket()
                finally:
                    self._teardown_sut_stack(f"End of Suite {suite}")
        except Exception as exc:
            log(f"[FATAL] Campaign interrupted: {exc}")
            status = "HARD_FAIL" if "HARD FAIL" in str(exc) else "FAILED"
        finally:
            try:
                log("[REPORT] Running analyze_tenancy.py --report...")
                proc = run_cmd([sys.executable, str(ANALYZE_PY), "--report"], check=False, timeout=300)
                if proc.stdout.strip():
                    log(proc.stdout.strip())
                if proc.stderr.strip():
                    log(f"[REPORT-STDERR] {proc.stderr.strip()}")
            except Exception as exc:
                log(f"[REPORT-WARN] Report generation failed: {exc}")

            self.prog["status"] = status
            save_progress(self.prog)
            bundle_path = self.build_final_bundle(status)
            for attempt in range(3):
                try:
                    ok = self._publish(
                        "final_bundle",
                        bundle_file=str(bundle_path),
                        status=status,
                        note=f"Campaign finished with status={status}",
                    )
                    if ok:
                        break
                except Exception as exc:
                    log(f"[CF-WARN] final_bundle attempt {attempt+1} failed: {exc}")
                time.sleep(5)

            if self.cfg.self_teardown and not (status == "HARD_FAIL" and self.cfg.keep_on_hard_fail):
                log("[CTRL-TEARDOWN] Deleting controller S3 bucket and controller stack...")
                if self.cfg.ctrl_bucket:
                    try:
                        self.aws.empty_bucket(self.cfg.ctrl_bucket)
                    except Exception as exc:
                        log(f"[CTRL-WARN] empty_bucket failed: {exc}")
                self.aws.aws(["cloudformation", "delete-stack", "--stack-name", self.cfg.ctrl_stack_name], check=False, timeout=60)
                subprocess.Popen(["/bin/sh", "-c", "sleep 15 && sudo shutdown -h now"])
        return 0 if status == "COMPLETED" else 1


def parse_args(argv: list[str] | None = None) -> CampaignConfig:
    ap = argparse.ArgumentParser()
    ap.add_argument("--region", default="ap-south-1")
    ap.add_argument("--stack-name", default="argus-go-tenancy")
    ap.add_argument("--ctrl-stack-name", default="argus-go-tenancy-ctrl")
    ap.add_argument("--ctrl-bucket", default="")
    ap.add_argument("--vpc-id", default=os.environ.get("ARGUS_AWS_VPC_ID", ""))
    ap.add_argument("--subnet-id", default=os.environ.get("ARGUS_AWS_SUBNET_ID", ""))
    ap.add_argument("--db-volume-gib", type=int, default=60)
    ap.add_argument("--loadgen-volume-gib", type=int, default=40)
    ap.add_argument("--suites", default="A,B,C,D,E")
    ap.add_argument("--telemetry-interval-min", type=int, default=30)
    ap.add_argument("--max-campaign-hours", type=float, default=25.0)
    ap.add_argument("--no-self-teardown", action="store_true")
    ap.add_argument("--keep-on-hard-fail", action="store_true")
    ap.add_argument("--resume", action="store_true")
    ap.add_argument("--ctrl-private-ip", default="")
    ns = ap.parse_args(argv)
    suites = tuple(s.strip().upper() for s in ns.suites.split(",") if s.strip())
    return CampaignConfig(
        region=ns.region,
        stack_name=ns.stack_name,
        ctrl_stack_name=ns.ctrl_stack_name,
        ctrl_bucket=ns.ctrl_bucket,
        vpc_id=ns.vpc_id,
        subnet_id=ns.subnet_id,
        db_volume_gib=ns.db_volume_gib,
        loadgen_volume_gib=ns.loadgen_volume_gib,
        suites=suites,
        telemetry_interval_min=ns.telemetry_interval_min,
        max_campaign_hours=ns.max_campaign_hours,
        self_teardown=not ns.no_self_teardown,
        keep_on_hard_fail=ns.keep_on_hard_fail,
        resume=ns.resume,
        ctrl_private_ip=ns.ctrl_private_ip,
    )


if __name__ == "__main__":
    sys.exit(RemoteCampaignRunner(parse_args()).run())
