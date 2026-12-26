#!/usr/bin/env python3
"""job_pods.py UP JOB TRY WAIT < the output of `kubectl get pods -l batch.kubernetes.io/job-name=JOB -o json`
Prints one JSON line for campaign/plane.sh: the count of pods of a Job and the result of its first pod.
UP is the start time of the bring-up, TRY the number of the try, WAIT the seconds of the init container (0: the Job runs as rendered).
`job_pods.py --self-test` examines the summary with no cluster.
"""
import json, sys


def summary(up, job, attempt, wait, listing):
    pods = sorted(listing.get("items", []), key=lambda p: p["metadata"]["creationTimestamp"])
    row = {"up": up, "job": job, "try": attempt, "wait_seconds": wait, "pods": len(pods), "first_pod": None}
    if pods:
        first = pods[0]
        ended = [c["state"]["terminated"] for c in first["status"].get("containerStatuses", []) if c.get("state", {}).get("terminated")]
        row["first_pod"] = {"name": first["metadata"]["name"], "phase": first["status"].get("phase"),
                            "init_containers": [c["name"] for c in first["spec"].get("initContainers", [])],
                            "exit_code": ended[0]["exitCode"] if ended else None, "reason": ended[0].get("reason") if ended else None}
    return row


def self_test():
    def pod(name, at, phase, code=None, init=()):
        status = {"phase": phase, "containerStatuses": [{"state": {"terminated": {"exitCode": code, "reason": "Error" if code else "Completed"}}}] if code is not None else []}
        return {"metadata": {"name": name, "creationTimestamp": at}, "spec": {"initContainers": [{"name": n} for n in init]}, "status": status}
    refused = summary("u", "product-migrate", 1, 0, {"items": [pod("b", "2026-11-13T10:00:09Z", "Succeeded", 0), pod("a", "2026-11-13T10:00:01Z", "Failed", 1)]})
    assert refused["pods"] == 2 and refused["first_pod"] == {"name": "a", "phase": "Failed", "init_containers": [], "exit_code": 1, "reason": "Error"}, refused
    waited = summary("u", "schema-temporal", 2, 3, {"items": [pod("c", "2026-11-13T10:00:01Z", "Succeeded", 0, init=["wait"])]})
    assert waited["first_pod"]["init_containers"] == ["wait"] and waited["first_pod"]["exit_code"] == 0 and waited["try"] == 2, waited
    pending = summary("u", "schema-temporal", 1, 0, {"items": [pod("d", "2026-11-13T10:00:01Z", "Pending")]})
    assert pending["first_pod"]["phase"] == "Pending" and pending["first_pod"]["exit_code"] is None, pending
    assert summary("u", "temporal-namespace", 1, 0, {"items": []}) == {"up": "u", "job": "temporal-namespace", "try": 1, "wait_seconds": 0, "pods": 0, "first_pod": None}
    print("job_pods.py self-test: pass")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
    elif len(sys.argv) == 5:
        print(json.dumps(summary(sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), json.load(sys.stdin))))
    else:
        sys.exit(__doc__)
