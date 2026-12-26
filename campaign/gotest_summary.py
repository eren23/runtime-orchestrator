#!/usr/bin/env python3
"""Summary of `go test -json` output: counts for each package, each failed test, each skipped test with its reason.

Use: gotest_summary.py FILE [--json]. A skip is counted as a skip, never as a pass. A package with a build error
or a timeout shows as failed with zero tests.
"""
import json, sys


def summarize(lines):
    packages, output = {}, {}
    for line in lines:
        try:
            event = json.loads(line)
        except ValueError:
            continue  # the runner can add lines that are not events
        package = packages.setdefault(event.get("Package", "?"), {"pass": 0, "fail": 0, "skip": 0, "result": None, "failed": [], "skipped": {}})
        test, action = event.get("Test"), event.get("Action")
        if action == "output" and test:
            output.setdefault((event["Package"], test), []).append(event.get("Output", ""))
        elif test and action in ("pass", "fail", "skip") and "/" not in test:  # subtests count in their parent
            package[action] += 1
            if action == "fail":
                package["failed"].append(test)
            if action == "skip":
                reason = [o.strip() for o in output.get((event["Package"], test), []) if ".go:" in o]
                package["skipped"][test] = reason[-1][:160] if reason else ""
        elif not test and action in ("pass", "fail", "skip"):
            package["result"] = action
            package["seconds"] = event.get("Elapsed")
    return packages


def self_test():
    events = [{"Package": "p", "Test": "TestA", "Action": "pass"}, {"Package": "p", "Test": "TestA/sub", "Action": "pass"},
              {"Package": "p", "Test": "TestB", "Action": "output", "Output": "    x_test.go:9: needs root\n"},
              {"Package": "p", "Test": "TestB", "Action": "skip"}, {"Package": "p", "Test": "TestC", "Action": "fail"},
              {"Package": "p", "Action": "fail", "Elapsed": 1.5}, {"Package": "q", "Action": "fail", "Elapsed": 0}]
    got = summarize([json.dumps(e) for e in events] + ["not json"])
    assert (got["p"]["pass"], got["p"]["fail"], got["p"]["skip"], got["p"]["result"]) == (1, 1, 1, "fail")
    assert got["p"]["skipped"] == {"TestB": "x_test.go:9: needs root"} and got["p"]["failed"] == ["TestC"]
    assert got["q"]["result"] == "fail" and got["q"]["pass"] == 0
    print("gotest_summary: OK")


if __name__ == "__main__":
    if sys.argv[1:] == ["self-test"]:
        sys.exit(self_test())
    packages = summarize(open(sys.argv[1], errors="replace"))
    if "--json" in sys.argv:
        print(json.dumps(packages, indent=1, sort_keys=True))
    total = {k: sum(p[k] for p in packages.values()) for k in ("pass", "fail", "skip")}
    bad = sorted(name for name, p in packages.items() if p["result"] != "pass" and (p["result"] != "skip"))
    print(f"packages {len(packages)} (not passed: {len(bad)}), tests pass {total['pass']} fail {total['fail']} skip {total['skip']}")
    for name in bad:
        print(f"  NOT PASSED {name}: result={packages[name]['result']} failed={packages[name]['failed'][:8]}")
    for name, p in sorted(packages.items()):
        for test, reason in sorted(p["skipped"].items()):
            print(f"  SKIP {name.split('/')[-1]}.{test}: {reason}")
    sys.exit(1 if bad or total["fail"] else 0)
