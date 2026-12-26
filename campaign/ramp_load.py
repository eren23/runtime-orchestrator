"""Run the ramp load and collect Kubernetes timing evidence on the server."""

import asyncio
import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk/python"))
from runtime_orchestrator import APIError, Client

KUBECTL = ("/usr/local/bin/k3s", "kubectl")
ORGS = tuple(f"org-{letter}" for letter in "abcdefgh")
AGENT = "a"
RESULT_SECONDS = 120


def now_ms():
    return time.time_ns() // 1_000_000


def gate_rejected(error):
    # The SDK exposes the overload response as http_error. An exhausted budget
    # has the same status but cannot be retried by waiting for the API gate.
    return error.status == 429 and error.code != "exhausted"


def call(operation, *args, row=None):
    deadline = time.monotonic() + 60
    while True:
        try:
            return operation(*args)
        except APIError as error:
            if not gate_rejected(error):
                raise
            if row is not None:
                row["retries_429"] += 1
            if time.monotonic() + 0.2 >= deadline:
                raise
            time.sleep(0.2)


def prepare_runs(number, label, pool_id):
    api = os.environ["PLANE_API"]
    clients = []
    for org in ORGS:
        token = subprocess.check_output(
            ["bash", ROOT / "campaign/plane.sh", "token", org], text=True, timeout=15
        ).strip()
        clients.append(Client(api, token=token, timeout=10))

    prefix = f"k3-{label}-{uuid4().hex[:12]}"
    runs = []
    for index in range(number):
        client = clients[index % len(clients)]
        run = f"{prefix}-{index:03d}"
        revision = call(client.create, run, {"tokens": 0, "micros": 1000})["revision"]
        pools = call(client.execution_pools, run)["pools"]
        pool = next((p for p in pools if p["pool_id"] == pool_id), None)
        if pool is None:
            raise RuntimeError(f"{run} has no {pool_id} pool. Check the plane input.")
        program = {key: pool[key] for key in ("pool_id", "pool_revision", "profile_revision", "image")}
        call(client.register_agent, run, {
            "version": 1, "progress_version": pool["progress_version"], "operation_id": "register-a",
            "idempotency_key": "register-a", "expected_revision": revision, "agent_id": AGENT,
            "program": {"version": "oci-step/v1", "oci": program}, "initial_state": {},
        })
        runs.append((client, run, revision))
    return runs


def start_step(submit, run, revision):
    # submitted: the first try. The gap to accepted is the wait at the command gate of the API.
    row = {"run": run, "submitted": now_ms(), "accepted": None, "done": None, "last_miss": None, "retries_429": 0}
    try:
        call(submit, run, AGENT, {
            "version": 1, "event_id": "start-a", "expected_revision": revision, "kind": "start", "data": {},
        }, row=row)
    except APIError as error:
        row["error"] = str(error)
    else:
        row["accepted"] = now_ms()
    return row


async def poll_step(loop, readers, client, row, offset):
    deadline = loop.time() + RESULT_SECONDS
    next_poll = loop.time() + offset
    while next_poll < deadline:
        await asyncio.sleep(max(0, next_poll - loop.time()))
        remaining = deadline - loop.time()
        if remaining <= 0:
            break
        try:
            agent = await asyncio.wait_for(
                loop.run_in_executor(readers, client.agent, row["run"], AGENT), remaining
            )
        except TimeoutError:
            break
        except APIError as error:
            if gate_rejected(error):
                row["retries_429"] += 1
            else:
                row["error"] = str(error)
                return
        else:
            if agent["cursor"] >= 1 and agent.get("state") == {"smoke": "ok"}:
                row["done"] = now_ms()
                return
            if agent["status"] == "blocked":
                row["error"] = "blocked"
                return
            # The result came after this stamp. done - last_miss bounds the error of the client poll.
            row["last_miss"] = now_ms()
        next_poll += 1
        while next_poll < loop.time():
            next_poll += 1
    await asyncio.sleep(max(0, deadline - loop.time()))
    row["error"] = "result timeout"


async def run_steps(runs):
    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=32) as starters, ThreadPoolExecutor(max_workers=8) as readers:
        async def step(index, client, run, revision):
            row = await loop.run_in_executor(starters, start_step, client.submit_event, run, revision)
            if row["accepted"] is not None:
                await poll_step(loop, readers, client, row, index / len(runs))
            return row

        return await asyncio.gather(*(step(index, *run) for index, run in enumerate(runs)))


def observe_pod(pods, event, stamp):
    kind, pod = event["type"], event["object"]
    if kind == "ERROR":
        raise RuntimeError(f"pod watch failed: {pod.get('reason', 'unknown')}")
    if kind not in ("ADDED", "MODIFIED", "DELETED"):
        return
    name = pod["metadata"]["name"]
    status = pod.get("status", {})
    record = pods.setdefault(name, {"pending_max": 0})
    if kind == "ADDED":
        record.setdefault("added", stamp)
    pending = status.get("phase") == "Pending"
    if pending:
        record.setdefault("pending_since", stamp)
        record.setdefault("pending_start", stamp)
        for condition in status.get("conditions", []):
            if condition["type"] == "PodScheduled" and condition["status"] == "False" and condition.get("reason"):
                record["pending_reason"] = condition["reason"]
    if not pending or kind == "DELETED":
        start = record.pop("pending_start", None)
        if start is not None:
            record["pending_max"] = max(record["pending_max"], stamp - start)
    for container in status.get("containerStatuses", []):
        state = container.get("state", {})
        if container["name"] == "runner" and ("running" in state or "terminated" in state):
            record.setdefault("running", stamp)
    if kind == "DELETED":
        record.setdefault("deleted", stamp)


def watch_pods(process, pods, stopped):
    # The raw Kubernetes watch streams one JSON event per line.
    for line in process.stdout:
        observe_pod(pods, json.loads(line), now_ms())
    if not stopped.is_set():
        raise RuntimeError("pod watch ended before the level finished")


def step_row(step, attempt_id, pods, observed_at):
    # The Kubernetes adapter names both the Sandbox and its Pod from the runtime attempt ID.
    name = "rt-" + attempt_id[:48] if attempt_id else None
    pod = pods.get(name, {})
    pending_ms = pod.get("pending_max", 0)
    if "pending_start" in pod:
        pending_ms = max(pending_ms, observed_at - pod["pending_start"])
    accepted, done = step["accepted"], step["done"]
    ok = accepted is not None and done is not None
    row = {
        **step, "ok": ok, "total": (done - accepted) / 1000 if ok else None,
        "pod": name if pod else None, "added": pod.get("added"),
        "running": pod.get("running"), "deleted": pod.get("deleted"),
        "pending_since": pod.get("pending_since"), "pending_reason": pod.get("pending_reason"),
        "pending_max": pending_ms / 1000,
    }
    if (pod or ok) and row["added"] is None:
        row["watch_error"] = "pod creation was not observed"
    elif ok and row["running"] is None:
        row["watch_error"] = "runner start was not observed"
    return row


def collect_top(path, number, label, stopped):
    def top(*args):
        try:
            output = subprocess.run(
                [*KUBECTL, "top", *args], capture_output=True, text=True, timeout=4
            )
            return {"stdout": output.stdout, "stderr": output.stderr, "returncode": output.returncode}
        except subprocess.TimeoutExpired:
            return {"error": "timeout"}

    with path.open("a") as output, ThreadPoolExecutor(max_workers=2) as samples:
        while not stopped.is_set():
            started = time.monotonic()
            row = {"level": number, "label": label, "at": now_ms()}
            pods = samples.submit(top, "pods", "-n", "runtime")
            nodes = samples.submit(top, "nodes")
            row.update(pods=pods.result(), nodes=nodes.result())
            output.write(json.dumps(row) + "\n")
            output.flush()
            stopped.wait(max(0, 5 - (time.monotonic() - started)))


def wait_for_zero_pods():
    started = time.monotonic()
    deadline = started + 180
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            result = subprocess.run(
                [*KUBECTL, "get", "pods", "-n", "workloads", "-o", "name"],
                capture_output=True, text=True, timeout=min(5, remaining),
            )
            elapsed = time.monotonic() - started
            if result.returncode == 0 and not result.stdout.strip() and elapsed <= 180:
                return round(elapsed, 3)
        except subprocess.TimeoutExpired:
            pass
        time.sleep(min(1, max(0, deadline - time.monotonic())))
    return None


def find_attempt(client, row):
    try:
        attempts = call(client.runtime_attempts, row["run"], AGENT)["attempts"]
    except APIError as error:
        row["attempt_error"] = str(error)
        return None
    if len(attempts) == 1:
        return attempts[0]["attempt_id"]
    if attempts or row["done"] is not None:
        row["attempt_error"] = f"expected one runtime attempt, found {len(attempts)}"
    return None


def run_level(number, label, directory, pool_id):
    if not os.environ.get("PLANE_API"):
        raise ValueError("export PLANE_API and SSL_CERT_FILE for the running plane")
    directory.mkdir(parents=True, exist_ok=True)
    output = directory / f"level-{number}.json"
    if output.exists():
        raise FileExistsError(f"{output} already exists. Use another output directory for a repeat.")
    runs = prepare_runs(number, label, pool_id)
    listing = subprocess.check_output(
        [*KUBECTL, "get", "pods", "-n", "workloads", "-o", "json"], text=True, timeout=10
    )
    version = json.loads(listing)["metadata"]["resourceVersion"]
    # Starting from the list version captures pod changes even if the watch connects after a start.
    url = f"/api/v1/namespaces/workloads/pods?watch=true&resourceVersion={version}"
    pods, stopped = {}, threading.Event()
    with ThreadPoolExecutor(max_workers=2) as observers, subprocess.Popen(
        [*KUBECTL, "get", "--raw", url], stdout=subprocess.PIPE, text=True
    ) as watcher:
        watch = observers.submit(watch_pods, watcher, pods, stopped)
        top = observers.submit(collect_top, directory / "top.jsonl", number, label, stopped)
        try:
            # Every run and agent is ready before any start is submitted.
            rows = asyncio.run(run_steps(runs))
            zero_pods_s = wait_for_zero_pods()
            with ThreadPoolExecutor(max_workers=8) as readers:
                attempts = list(readers.map(find_attempt, (run[0] for run in runs), rows))
        finally:
            stopped.set()
            watcher.terminate()
            try:
                watcher.wait(timeout=5)
            except subprocess.TimeoutExpired:
                watcher.kill()
        watch.result()
        top.result()

    observed_at = now_ms()
    steps = [step_row(row, attempt, pods, observed_at) for row, attempt in zip(rows, attempts, strict=True)]
    summary = {
        "level": number, "label": label, "n": len(steps), "failed": sum(not step["ok"] for step in steps),
        "retries_429": sum(step["retries_429"] for step in steps),
        "pods_seen": sum(step["pod"] is not None for step in steps), "zero_pods_s": zero_pods_s,
        "observation_errors": sum(bool(step.get("watch_error") or step.get("attempt_error")) for step in steps),
    }
    report = {"level": number, "label": label, "steps": steps, "zero_pods_s": zero_pods_s, "summary": summary}
    with output.open("x") as file:
        file.write(json.dumps(report, indent=2) + "\n")
    print(json.dumps(summary))
