import asyncio
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "sdk/python")]

from runtime_orchestrator import APIError


def ramp(*args):
    result = subprocess.run(
        [sys.executable, ROOT / "campaign/ramp.py", *args], capture_output=True, text=True, timeout=10
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_input_uses_the_smoke_runner_and_ramp_limits():
    runner = "runtime.local/runner@sha256:" + "a" * 64
    with tempfile.TemporaryDirectory() as temp:
        refs, out = Path(temp) / "image-refs.txt", Path(temp) / "input.json"
        refs.write_text("runtime.local/control@sha256:" + "b" * 64 + "\n" + runner + "\n")
        ramp("input", "--refs", refs, "--out", out)
        doc = json.loads(out.read_text())

    assert doc["organizations"] == 8
    assert doc["gateways"] == doc["egress"] == doc["hosts"] == []
    assert doc["quota"] == {
        "pods": "450", "requests.cpu": "23", "limits.cpu": "23",
        "requests.memory": "29Gi", "limits.memory": "29Gi",
    }
    assert doc["physical"] == {
        "GlobalActive": 450, "PoolActive": 450, "TenantActive": 450, "RunActive": 450,
        "GlobalPending": 900, "PoolPending": 900, "TenantPending": 900, "RunPending": 900,
    }
    pool, speed = doc["pools"]
    assert speed["pool_id"] == "k4-speed" and speed["cpu_millis"] == 1000
    argv = pool.pop("argv")
    assert pool == {
        "pool_id": "k3-ramp", "image": runner, "cpu_millis": 50, "memory_bytes": 67108864,
        "progress_version": 1, "provisioning_seconds": 60, "deadline_seconds": 15,
    }
    assert argv[:2] == ["/bin/sh", "-c"] and len(argv) == 3
    stdin = '{"State": {"initial": true}, "Event": {"kind": "start"}}'
    actual = subprocess.run(argv, input=stdin, text=True, capture_output=True, check=True, timeout=5)
    smoke = subprocess.run(
        [sys.executable, ROOT / "deploy/smoke_program.py"], input=stdin, text=True,
        capture_output=True, check=True, timeout=5,
    )
    assert json.loads(actual.stdout) == json.loads(smoke.stdout)


def pod_event(name, phase, kind="MODIFIED", *, reason=None, runner=None):
    status = {"phase": phase}
    if reason:
        status["conditions"] = [{"type": "PodScheduled", "status": "False", "reason": reason}]
    if runner:
        status["containerStatuses"] = [{"name": "runner", "state": {runner: {}}}]
    return {"type": kind, "object": {"metadata": {"name": name}, "status": status}}


def test_step_rows_match_interleaved_pods_and_stop_pending_at_phase_change():
    from campaign.ramp_load import observe_pod, step_row

    first = "rt-" + "a" * 48
    second = "rt-" + "b" * 48
    pods = {}
    for event, at in [
        (pod_event(second, "Pending", "ADDED", reason="Unschedulable"), 1050),
        (pod_event(first, "Pending", "ADDED"), 1100),
        (pod_event(first, "Running", runner="running"), 2100),
        (pod_event(second, "Pending", reason="SchedulerError"), 3200),
        (pod_event(second, "Failed"), 61500),
        (pod_event(first, "Running", "DELETED", runner="terminated"), 61600),
        (pod_event(second, "Failed", "DELETED"), 62000),
    ]:
        observe_pod(pods, event, at)
    good = step_row(
        {"run": "first", "accepted": 1000, "done": 3100, "retries_429": 2},
        "a" * 64, pods, 63000,
    )
    assert good == {
        "run": "first", "pod": first, "ok": True, "total": 2.1, "retries_429": 2,
        "accepted": 1000, "added": 1100, "running": 2100, "done": 3100, "deleted": 61600,
        "pending_since": 1100, "pending_max": 1.0, "pending_reason": None,
    }
    failed = step_row(
        {"run": "second", "accepted": 1030, "done": None, "retries_429": 0, "error": "blocked"},
        "b" * 64, pods, 63000,
    )
    assert failed["pod"] == second and failed["pending_max"] == 60.45
    assert failed["pending_since"] == 1050 and failed["pending_reason"] == "SchedulerError"
    assert failed["ok"] is False and failed["total"] is None
    assert failed["running"] is None and failed["deleted"] == 62000


def test_pending_deletion_and_missing_pod_use_the_observed_evidence():
    from campaign.ramp_load import observe_pod, step_row

    name = "rt-" + "c" * 48
    step = {"run": "pending", "accepted": 50, "done": None, "retries_429": 0}
    pods = {}
    observe_pod(pods, pod_event(name, "Pending", "ADDED"), 100)
    assert step_row(step, "c" * 64, pods, 2500)["pending_max"] == 2.4
    observe_pod(pods, pod_event(name, "Pending", "DELETED"), 2300)
    assert step_row(step, "c" * 64, pods, 2500)["pending_max"] == 2.2
    missing = step_row(step, None, pods, 2500)
    assert missing["pending_max"] == 0 and missing["pod"] is None and missing["added"] is None


def test_report_marks_a_missing_pod_witness_inconclusive():
    from campaign.ramp_load import step_row

    step = step_row({"run": "seen-result", "accepted": 1, "done": 21, "retries_429": 0}, "c" * 64, {}, 50)
    assert step["ok"] is True and step["watch_error"]
    with tempfile.TemporaryDirectory() as temp:
        directory = Path(temp)
        level = {"level": 50, "zero_pods_s": 0, "steps": [step]}
        (directory / "level-50.json").write_text(json.dumps(level))
        stdout = ramp("report", directory)
        report = json.loads((directory / "ramp.json").read_text())
    assert report["verdict"] == "inconclusive" and report["incomplete_observations"] == [50]
    assert len(stdout.splitlines()) == 1 and "inconclusive" in stdout


def test_level_does_not_replace_an_existing_result():
    from campaign.ramp_load import run_level

    with tempfile.TemporaryDirectory() as temp:
        directory = Path(temp)
        previous = directory / "level-50.json"
        previous.write_text('{"level": 50}')
        with patch.dict("os.environ", {"PLANE_API": "http://localhost"}), patch(
            "campaign.ramp_load.prepare_runs", side_effect=AssertionError("must refuse before preparation")
        ):
            try:
                run_level(50, "repeat", directory, "k3-ramp")
            except FileExistsError:
                pass
            else:
                assert False, "an existing level file must be preserved"
        assert previous.read_text() == '{"level": 50}'


def test_start_retries_gate_rejection_with_the_same_event():
    from campaign.ramp_load import start_step

    sent = []

    def submit(run, agent, event):
        sent.append((run, agent, event.copy()))
        if len(sent) == 1:
            raise APIError(429, "http_error")

    with patch("campaign.ramp_load.time.sleep"):
        row = start_step(submit, "retry-run", 1)
    assert row["retries_429"] == 1 and row["accepted"] is not None
    assert sent == [("retry-run", "a", {
        "version": 1, "event_id": "start-a", "expected_revision": 1, "kind": "start", "data": {},
    })] * 2

    def exhausted(*args):
        raise APIError(429, "exhausted")

    row = start_step(exhausted, "full-run", 1)
    assert row["accepted"] is None and row["done"] is None and row["retries_429"] == 0
    assert "exhausted" in row["error"]


def test_polling_records_gate_rejections_and_stops_at_terminal_states():
    from campaign.ramp_load import run_steps

    class Plane:
        def __init__(self):
            self.polls = {}

        def submit_event(self, run, agent, event):
            self.polls[run] = 0

        def agent(self, run, agent):
            self.polls[run] += 1
            if run == "ready":
                if self.polls[run] == 1:
                    raise APIError(429, "http_error")
                return {"cursor": 1, "state": {"smoke": "ok"}, "status": "idle"}
            if run == "blocked":
                return {"cursor": 0, "state": {}, "status": "blocked"}
            return {"cursor": 0, "state": {}, "status": "running"}

    plane = Plane()
    with patch("campaign.ramp_load.RESULT_SECONDS", 1.5):
        ready, blocked, timed_out = asyncio.run(
            run_steps([(plane, run, 1) for run in ("ready", "blocked", "timeout")])
        )

    assert plane.polls == {"ready": 2, "blocked": 1, "timeout": 1}
    assert ready["done"] >= ready["accepted"] and ready["retries_429"] == 1
    assert blocked["done"] is None and blocked["error"] == "blocked"
    assert timed_out["done"] is None and timed_out["error"] == "result timeout"


def test_report_orders_levels_numerically_and_writes_the_limit():
    with tempfile.TemporaryDirectory() as temp:
        directory = Path(temp)
        for number, total in [(100, 7), (50, 2)]:
            level = {
                "level": number, "zero_pods_s": 0,
                "steps": [{"ok": True, "total": total, "pending_max": 0}] * number,
            }
            (directory / f"level-{number}.json").write_text(json.dumps(level))
        stdout = ramp("report", directory)
        report = json.loads((directory / "ramp.json").read_text())
    assert len(stdout.splitlines()) == 1 and "100" in stdout
    assert report["limit"] == 100
    assert [row["level"] for row in report["levels"]] == [50, 100]


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(unittest.FunctionTestCase(test)
                              for name, test in globals().items() if name.startswith("test_"))


if __name__ == "__main__":
    unittest.main()
