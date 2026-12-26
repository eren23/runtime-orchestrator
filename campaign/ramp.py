"""Measure the ramp and identify the first level to hit a limit."""

import argparse
import json
import re
from pathlib import Path
from statistics import median

POOL_ID = "k3-ramp"
POOLS = {POOL_ID: 50, "k4-speed": 1000}   # pool and CPU of its pod in millis. k4-speed times one step.
SMOKE = 'cat >/dev/null && printf "%s\\n" \'{"Output":{"State":null,"Actions":[]},"State":"eyJzbW9rZSI6Im9rIn0=","Messages":[]}\''


def limit(levels):
    if not levels or levels[0]["level"] != 50:
        raise ValueError("the first ramp level must be 50")

    rows = []
    first_limit = None
    reason = None
    baseline = None
    for result in levels:
        level = result["level"]
        steps = result["steps"]
        n = len(steps)
        totals = sorted(step["total"] for step in steps if step["ok"])
        failed = n - len(totals)
        rank = (95 * len(totals) + 99) // 100
        p95 = totals[rank - 1] if totals else None
        pending_max = max((step["pending_max"] for step in steps), default=0)
        zero_pods_s = result["zero_pods_s"]
        row = {
            "level": level,
            "n": n,
            "failed": failed,
            "fail_pct": 100 * failed / n if n else 0,
            "median": median(totals) if totals else None,
            "p95": p95,
            "pending_max": pending_max,
            "zero_pods_s": zero_pods_s,
        }
        if zero_pods_s is None or zero_pods_s > 120:
            row["cleanup_late"] = True
        if not rows:
            baseline = p95
        rows.append(row)

        if first_limit is not None:
            continue
        if baseline is not None and p95 is not None and p95 > 3 * baseline:
            reason = "p95 exceeded three times the level 50 p95"
        elif 100 * failed > n:
            reason = "more than 1% of steps failed"
        elif pending_max > 60:
            reason = "a pod stayed pending for more than 60 s"
        if reason is not None:
            first_limit = level

    return {
        "limit": first_limit,
        "reason": reason or f"limit not reached at {rows[-1]['level']}",
        "levels": rows,
    }


def plane_input(refs):
    images = [ref for ref in refs.split() if re.fullmatch(r"runtime\.local/runner@sha256:[0-9a-f]{64}", ref)]
    if len(images) != 1:
        raise ValueError("refs must contain one pinned runtime.local/runner image")
    return {
        "organizations": 8,
        "pools": [{
            "pool_id": pool, "image": images[0], "cpu_millis": cpu, "memory_bytes": 67108864,
            "progress_version": 1, "provisioning_seconds": 60, "deadline_seconds": 15,
            "argv": ["/bin/sh", "-c", SMOKE],
        } for pool, cpu in POOLS.items()],
        "gateways": [], "egress": [], "hosts": [],
        "quota": {
            "pods": "450", "requests.cpu": "23", "limits.cpu": "23",
            "requests.memory": "29Gi", "limits.memory": "29Gi",
        },
        "physical": {
            scope + kind: count
            for scope in ("Global", "Pool", "Tenant", "Run")
            for kind, count in (("Active", 450), ("Pending", 900))
        },
    }


def report(directory):
    levels = [json.loads(path.read_text()) for path in directory.glob("level-*.json")]
    levels.sort(key=lambda row: row["level"])
    result = limit(levels)
    incomplete = [
        level["level"] for level in levels
        if any(step.get("watch_error") or step.get("attempt_error") for step in level["steps"])
    ]
    if incomplete:
        result.update(verdict="inconclusive", incomplete_observations=incomplete)
    (directory / "ramp.json").write_text(json.dumps(result, indent=2) + "\n")
    if incomplete:
        print(f"ramp inconclusive. Missing pod evidence at levels {', '.join(map(str, incomplete))}.")
    elif result["limit"] is None:
        print(result["reason"])
    else:
        print(f"limit at {result['limit']}. {result['reason']}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    config = commands.add_parser("input", help="write the MISSION input for plane.sh")
    config.add_argument("--out", type=Path, required=True)
    config.add_argument("--refs", type=Path, required=True)
    load = commands.add_parser("level", help="run one level using PLANE_API and SSL_CERT_FILE")
    load.add_argument("level", type=int)
    load.add_argument("--label", required=True)
    load.add_argument("--out", type=Path, required=True)
    load.add_argument("--pool", choices=sorted(POOLS), default=POOL_ID)
    rollup = commands.add_parser("report", help="find the first limit in a directory of level files")
    rollup.add_argument("directory", type=Path)
    args = parser.parse_args()
    try:
        if args.action == "input":
            args.out.write_text(json.dumps(plane_input(args.refs.read_text()), indent=2) + "\n")
        elif args.action == "level":
            if args.level < 1 or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.label):
                parser.error("level must be positive and label must be 1–64 letters, digits, underscores or hyphens")
            if args.pool == "k4-speed" and args.level != 1:
                parser.error("the pool k4-speed runs level 1 only: its pod uses 1 CPU of a quota of 23")
            if __package__:
                from .ramp_load import run_level
            else:
                from ramp_load import run_level
            run_level(args.level, args.label, args.out, args.pool)
        else:
            report(args.directory)
    except (OSError, ValueError, RuntimeError) as error:
        parser.exit(1, f"{parser.prog}: {error}\n")


if __name__ == "__main__":
    main()
