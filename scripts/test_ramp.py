import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from campaign.ramp import limit


def level(number, *, total=2, failed=0, pending=0, zero_pods_s=0):
    steps = [{"ok": True, "total": total, "pending_max": pending} for _ in range(number - failed)]
    steps.extend({"ok": False, "total": None, "pending_max": pending} for _ in range(failed))
    return {"level": number, "steps": steps, "zero_pods_s": zero_pods_s}


def test_first_slow_level_sets_the_limit():
    result = limit([level(50), level(100, total=6), level(200, total=7), level(400)])
    assert result["limit"] == 200
    assert "p95" in result["reason"]
    assert [row["level"] for row in result["levels"]] == [50, 100, 200, 400]


def test_failures_above_one_percent_set_the_limit():
    result = limit([level(50), level(100, failed=1), level(200, failed=3)])
    assert result["limit"] == 200
    assert "failed" in result["reason"]
    assert result["levels"][-1]["failed"] == 3
    assert result["levels"][-1]["fail_pct"] == 1.5


def test_long_pending_pod_sets_the_limit():
    result = limit([level(50), level(100, pending=60), level(200, pending=61)])
    assert result["limit"] == 200
    assert "pending" in result["reason"]
    assert result["levels"][-1]["pending_max"] == 61


def test_ties_follow_rule_order_and_earlier_levels_win():
    baseline = level(50)
    result = limit([baseline, level(100, total=7, failed=2, pending=61)])
    assert "p95" in result["reason"]
    result = limit([baseline, level(100, failed=2, pending=61), level(200, total=7)])
    assert result["limit"] == 100
    assert "failed" in result["reason"]


def test_nearest_rank_uses_successful_totals():
    baseline = level(50, failed=1)
    for step, seconds in zip(baseline["steps"][:-1], range(1, 50), strict=True):
        step["total"] = seconds
    result = limit([baseline])
    assert result["levels"][0] == {
        "level": 50, "n": 50, "failed": 1, "fail_pct": 2.0,
        "median": 25, "p95": 47, "pending_max": 0, "zero_pods_s": 0,
    }
    row = limit([level(50, failed=50)])["levels"][0]
    assert row["p95"] is None and row["median"] is None


def test_late_or_missing_cleanup_does_not_set_the_limit():
    result = limit([level(50), level(100, zero_pods_s=None),
                    level(200, zero_pods_s=121), level(400, zero_pods_s=120)])
    assert result["limit"] is None
    assert result["reason"] == "limit not reached at 400"
    assert [row.get("cleanup_late", False) for row in result["levels"]] == [False, True, True, False]


def test_level_fifty_must_be_first():
    for levels in ([], [level(100), level(50)]):
        try:
            limit(levels)
        except ValueError:
            continue
        assert False, "a ramp must start at level 50"


def test_plane_input_has_a_ramp_pool_and_a_speed_pool():
    # Intent: one plane measures the ramp (50m pods) and the time of one step with 1 CPU.
    from campaign.ramp import plane_input, POOLS
    ref = "runtime.local/runner@sha256:" + "0" * 64
    pools = {p["pool_id"]: p for p in plane_input(ref)["pools"]}
    assert set(pools) == set(POOLS) == {"k3-ramp", "k4-speed"}
    assert pools["k3-ramp"]["cpu_millis"] == 50 and pools["k4-speed"]["cpu_millis"] == 1000
    assert pools["k3-ramp"]["argv"] == pools["k4-speed"]["argv"]



def test_speed_pool_runs_one_step_at_a_time():
    # Intent: a k4-speed pod uses 1 CPU, and the quota of the plane is 23 CPU. Only level 1 measures the kernel.
    import subprocess, sys
    root = Path(__file__).resolve().parents[1]
    run = subprocess.run([sys.executable, root / "campaign/ramp.py", "level", "2", "--pool", "k4-speed", "--label", "x", "--out", "/nonexistent"],
                         capture_output=True, text=True, timeout=10)
    assert run.returncode != 0 and "k4-speed" in run.stderr


def load_tests(loader, tests, pattern):
    return unittest.TestSuite(unittest.FunctionTestCase(test)
                              for name, test in globals().items() if name.startswith("test_"))


if __name__ == "__main__":
    unittest.main()

