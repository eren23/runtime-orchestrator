#!/usr/bin/env python3
"""Steady scripted load with a ledger of acknowledgements, and a verifier.

  workload.py run    --api URL --session S --seconds N --ledger FILE [--period 1.0] [--give-up 180]
  workload.py verify --api URL --ledger FILE --out FILE [--settle 120] [--sql PGURL | --sql-command COMMAND]
  workload.py self-test

`run` starts one run of two scripted agents in each period (the flow of examples/two_agents.py): create, register a,
register b, one event to a. Each request has a stable identity. After an unknown outcome the tool sends the same
request again, until the server acknowledges it or the time limit of the run passes. Each acknowledgement goes to the
ledger with fsync before the next request. The requests go one after the other, so an outage shows as a gap.
A repeat of a create has the same run ID and the same body. The product answers such a repeat with 201 and the stored
run. The ledger row of each create has its class. `created`: 201 with no unknown outcome before
it. `replayed`: 201 after an unknown outcome. `own_conflict`: 409 after an unknown outcome. Only this client uses the run
ID, so that 409 answers its own create, and the replay failed.

`verify` examines each run of the ledger. An acknowledged step must be there (no lost acknowledgement). A run with an
acknowledged event must complete with one decision for each agent and one delivered artifact with the payload of that
run (no duplicate effect). An `own_conflict`, or a create reply with another run ID, fails the verdict. With --sql, a second witness counts the rows of each run through a separate connection.
--sql-command is for a database that only another host reaches: the shell command gets the query on its standard input.
The API shows an event only after an agent processed it. The second witness can show that the database has an
acknowledged event that no agent processed. Such an event is in `stored_not_processed`, not in `lost_acknowledgements`.
Its run is incomplete, so the verdict stays `fail`. Without the second witness, such an event stays a lost acknowledgement.

The token comes from ORCHESTRATOR_TOKEN. Python 3.10 or newer (the SDK needs it).
"""
import argparse, json, os, subprocess, sys, time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "sdk/python"))
SCRIPTS = {
    "a": {"version": "scripted/v1", "copy_event": True, "actions": [{"kind": "message", "recipient": "b", "from_event": True}, {"kind": "finish"}]},
    "b": {"version": "scripted/v1", "copy_event": True, "actions": [{"kind": "artifact", "from_event": True, "media_type": "application/json"}, {"kind": "finish"}]},
}
STEPS = ("create", "register-a", "register-b", "event")


def retryable(status, code):
    """True when the outcome of a request is unknown or the server was not available. Pure."""
    return status == 0 or status >= 500 or status in (408, 429) or code == "outcome_unknown"


def unknown_outcome(status, code):
    """True when the server can have the effect of the request: no reply, a reply 5xx, or the code outcome_unknown. Pure."""
    return status == 0 or status >= 500 or code == "outcome_unknown"


def send(call, limit, errors, pause=0.5):
    """One request, sent again after an unknown outcome or a busy server until `limit`. Returns the ledger fields of its end.

    `unknown` is the count of tries with an unknown outcome. `errors` is the exception type of the client."""
    first, tries, unknown = time.time(), 0, 0
    while True:
        tries += 1
        try:
            receipt = call()
            return {"ack": True, "tries": tries, "unknown": unknown, "first_try": first, "receipt": receipt}
        except errors as error:
            status, code = getattr(error, "status", 0), getattr(error, "code", "")
            unknown += unknown_outcome(status, code)
            if not retryable(status, code) or time.time() > limit:
                return {"ack": False, "tries": tries, "unknown": unknown, "first_try": first,
                        "refused": not retryable(status, code), "status": status, "code": code}
            time.sleep(pause)


def create_class(row):
    """The class of the end of one create: created, replayed, own_conflict, or None for each other end. Pure."""
    if row.get("ack"):
        return "replayed" if row.get("unknown") else "created"
    return "own_conflict" if row.get("status") == 409 and row.get("unknown") else None


def creates(rows):
    """Ledger rows to (count of each class, runs with own_conflict, acknowledged creates whose reply has another run ID). Pure."""
    made = [r for r in rows if r["step"] == "create"]
    counts = {c: sum(r.get("class") == c for r in made) for c in ("created", "replayed", "own_conflict")}
    return (counts, sorted(r["run"] for r in made if r.get("class") == "own_conflict"),
            sorted(r["run"] for r in made if r.get("ack") and (r.get("receipt") or {}).get("id") != r["run"]))


def gaps(rows, limit):
    """Periods longer than `limit` seconds between two acknowledgements that follow each other. Pure."""
    times = sorted(r["t"] for r in rows if r.get("ack"))
    return [{"from": a, "to": b, "seconds": round(b - a, 2)} for a, b in zip(times, times[1:]) if b - a > limit]


def expected(rows):
    """Ledger rows to {run: {"n": payload, "acked": set of steps, "refused": step or None}}. Pure."""
    runs = {}
    for r in rows:
        run = runs.setdefault(r["run"], {"n": r["n"], "acked": set(), "refused": None})
        if r.get("ack"):
            run["acked"].add(r["step"])
        elif r.get("refused"):
            run["refused"] = r["step"]
    return runs


def stored_not_processed(absent, table):
    """The absent events that the database has: the run has a row in agent_inbox and no decision. Pure.

    `absent` has "run/step" names. `table` has the SQL rows {run: (inbox, decisions, artifacts)}."""
    rows = {x: table.get(x.rsplit("/", 1)[0]) for x in absent if x.endswith("/event")}
    return sorted(x for x, row in rows.items() if row and row[0] > 0 and row[1] == 0)


def client(api):
    from runtime_orchestrator import Client
    return Client(api, token=os.environ.get("ORCHESTRATOR_TOKEN", ""), timeout=5)


def run(args):
    from runtime_orchestrator import APIError
    c, end, n = client(args.api), time.time() + args.seconds, 0
    with open(args.ledger, "a") as ledger:
        def write(row):
            ledger.write(json.dumps(row, sort_keys=True) + "\n"); ledger.flush(); os.fsync(ledger.fileno())

        def step(name, call):   # one step of the current run: send it, write its end to the ledger, return the receipt
            row = send(call, limit, APIError)
            if name == "create":
                row["class"] = create_class(row)
            write({"t": time.time(), "run": run_id, "n": n, "step": name, **row})
            return row.get("receipt")

        while time.time() < end:
            tick, n = time.time(), n + 1
            run_id, limit = "w-%s-%05d" % (args.session, n), time.time() + args.give_up
            made = step("create", lambda: c.create(run_id, {"tokens": 0, "micros": 0}))   # each try has the same run ID and the same body
            if made:
                def register(agent):
                    return c.register_agent(run_id, {"version": 1, "operation_id": "register-" + agent, "idempotency_key": "register-" + agent,
                                                     "expected_revision": made["revision"], "agent_id": agent, "program": SCRIPTS[agent], "initial_state": {}})
                if step("register-a", lambda: register("a")) and step("register-b", lambda: register("b")):
                    step("event", lambda: c.submit_event(run_id, "a", {"version": 1, "event_id": "start-a", "expected_revision": made["revision"],
                                                                        "kind": "start", "data": {"answer": n}}))
            time.sleep(max(0.0, args.period - (time.time() - tick)))
    print(json.dumps({"session": args.session, "runs": n}))


def state_of(c, run_id, n):
    """What the API shows for one run: which steps are there, and if the flow completed correctly."""
    from runtime_orchestrator import APIError
    seen = {"present": set(), "complete": False, "wrong": []}
    try:
        c.inspect(run_id); seen["present"].add("create")
        agents = {}
        for agent in ("a", "b"):
            try:
                agents[agent] = c.agent(run_id, agent); seen["present"].add("register-" + agent)
            except APIError as error:
                if error.status != 404:
                    raise
        if len(agents) < 2:
            return seen
        if agents["a"]["cursor"] >= 1:
            seen["present"].add("event")
        counts = {agent: len(c.decisions(run_id, agent, limit=20)["decisions"]) for agent in ("a", "b")}
        published = [x for x in c.actions(run_id, "b", limit=20)["actions"] if x["kind"] == "artifact" and x["status"] == "delivered"]
        if any(v > 1 for v in counts.values()) or len(published) > 1:
            seen["wrong"].append("duplicate effect: decisions %s, artifacts %d" % (counts, len(published)))
        if published and agents["a"]["cursor"] == 1 and agents["b"]["cursor"] == 1 and counts == {"a": 1, "b": 1}:
            content = json.loads(c.artifact_bytes(run_id, published[0]["artifact"]["artifact_id"]))
            if content != {"answer": n}:
                seen["wrong"].append("artifact content %r" % (content,))
            seen["complete"] = not seen["wrong"]
            seen["present"].add("event")
    except APIError as error:
        if error.status != 404:
            seen["wrong"].append("read error %s %s" % (error.status, error.code))
    return seen


SQL = """select e.id,
 (select count(*) from agent_inbox i where i.org=e.org and i.run=e.id),
 (select count(*) from agent_decisions d where d.org=e.org and d.run=e.id),
 (select count(*) from execution_artifacts x where x.org=e.org and x.run=e.id)
 from experiments e where e.id like '%s' order by 1"""


def verify(args):
    rows = [json.loads(line) for line in Path(args.ledger).read_text().splitlines() if line.strip()]
    runs, c, deadline = expected(rows), client(args.api), time.time() + args.settle
    states = {}
    while True:
        for run_id, want in runs.items():
            if run_id not in states or ("event" in want["acked"] and not states[run_id]["complete"] and not states[run_id]["wrong"]):
                states[run_id] = state_of(c, run_id, want["n"])
        waiting = [r for r, want in runs.items() if "event" in want["acked"] and not states[r]["complete"] and not states[r]["wrong"]]
        if not waiting or time.time() > deadline:
            break
        time.sleep(2)
    lost = sorted("%s/%s" % (r, s) for r, want in runs.items() for s in want["acked"] - states[r]["present"])
    wrong = {r: s["wrong"] for r, s in states.items() if s["wrong"]}
    classes, own, other = creates(rows)
    result = {"ledger": args.ledger, "runs": len(runs), "acknowledged_steps": sum(len(w["acked"]) for w in runs.values()),
              "acknowledged_events": sum("event" in w["acked"] for w in runs.values()),
              "complete": sum(s["complete"] for s in states.values()), "incomplete_after_settle": sorted(waiting),
              "lost_acknowledgements": lost, "wrong": wrong,
              "refused": sorted("%s/%s" % (r, w["refused"]) for r, w in runs.items() if w["refused"]),
              "unknown_outcomes": sorted(r for r, w in runs.items() if len(w["acked"]) < len(STEPS) and not w["refused"]),
              "retried_requests": sum(1 for r in rows if r.get("tries", 1) > 1),
              "creates": classes, "own_conflicts": own, "creates_with_another_run": other,
              "gaps_over_5s": gaps(rows, 5.0)}
    if args.sql or args.sql_command:  # second witness, a separate connection to the database
        query = SQL % (next(iter(runs)).rsplit("-", 1)[0] + "-%")
        argv = ["psql", args.sql, "-XAt", "-F", " ", "-c", query] if args.sql else ["bash", "-c", args.sql_command]
        out = subprocess.run(argv, input=None if args.sql else query, capture_output=True, text=True, timeout=60, check=True).stdout
        table = {f[0]: tuple(int(x) for x in f[1:]) for f in (line.split() for line in out.splitlines()) if f}
        result["sql_runs"] = len(table)
        result["sql_disagrees"] = sorted(r for r, want in runs.items()
                                         if ("event" in want["acked"] and table.get(r) != (2, 2, 1)) or ("create" in want["acked"] and r not in table))
        # inbox, decisions, artifacts of each such run. An inbox count over 0 shows that an unprocessed event is stored.
        result["sql_rows"] = {r: table.get(r) for r in result["sql_disagrees"]}
        # Such an event is not lost: the database has it, and no agent processed it. Its run stays incomplete.
        result["stored_not_processed"] = stored_not_processed(lost, table)
        result["lost_acknowledgements"] = lost = sorted(set(lost) - set(result["stored_not_processed"]))
    # A request with no answer at the end of its tries is an unknown outcome. It is never a pass.
    result["verdict"] = "pass" if not (lost or wrong or waiting or result["refused"] or result["unknown_outcomes"] or own or other
                                       or result.get("sql_disagrees")) else "fail"
    Path(args.out).write_text(json.dumps(result, indent=1) + "\n")
    print(json.dumps(result, indent=1))
    sys.exit(0 if result["verdict"] == "pass" else 1)


def self_test():
    assert retryable(0, "transport_error") and retryable(503, "") and retryable(200, "outcome_unknown") and not retryable(409, "conflict")
    rows = [{"t": 1.0, "run": "w-s-00001", "n": 1, "step": "create", "ack": True}, {"t": 2.0, "run": "w-s-00001", "n": 1, "step": "event", "ack": True},
            {"t": 9.5, "run": "w-s-00002", "n": 2, "step": "create", "ack": True}, {"t": 9.6, "run": "w-s-00002", "n": 2, "step": "register-a", "ack": False, "refused": True}]
    assert gaps(rows, 5.0) == [{"from": 2.0, "to": 9.5, "seconds": 7.5}]
    got = expected(rows)
    assert got["w-s-00001"]["acked"] == {"create", "event"} and got["w-s-00002"]["refused"] == "register-a"
    # SQL rows (inbox, decisions, artifacts): only the event of run 1 is stored and has no decision.
    table = {"w-s-00001": (1, 0, 0), "w-s-00002": (1, 0, 0), "w-s-00003": (0, 0, 0), "w-s-00005": (2, 1, 0)}
    absent = ["w-s-00001/event", "w-s-00002/register-a", "w-s-00003/event", "w-s-00004/event", "w-s-00005/event"]
    assert stored_not_processed(absent, table) == ["w-s-00001/event"]

    # The classes of a create, with a fake client. Each fake call gives its replies in order: an error or a receipt.
    class Fake(Exception):
        def __init__(self, status, code):
            self.status, self.code = status, code

    def fake(*replies):
        left = list(replies)

        def call():
            reply = left.pop(0)
            if isinstance(reply, Exception):
                raise reply
            return reply
        return call
    lost, soon = Fake(0, "outcome_unknown"), time.time() + 60
    receipt = lambda n: {"id": "w-s-%05d" % n, "revision": 1}
    ends = {"created": send(fake(receipt(7)), soon, Fake, 0),
            "replayed": send(fake(lost, Fake(503, "outcome_unknown"), receipt(8)), soon, Fake, 0),
            "own_conflict": send(fake(lost, Fake(409, "conflict")), soon, Fake, 0),
            "other_conflict": send(fake(Fake(409, "conflict")), soon, Fake, 0),         # no try before it: not a create of this client
            "busy": send(fake(Fake(429, "rate_limited"), receipt(11)), soon, Fake, 0),  # 429 is a definite refusal, so the 201 is the first create
            "late": send(fake(lost), time.time() - 1, Fake, 0),                         # no answer at the time limit
            "stray": send(fake(lost, receipt(99)), soon, Fake, 0)}                      # a reply with the run of another create
    assert {k: create_class(v) for k, v in ends.items()} == {"created": "created", "replayed": "replayed", "own_conflict": "own_conflict",
                                                             "other_conflict": None, "busy": "created", "late": None, "stray": "replayed"}, ends
    assert (ends["replayed"]["tries"], ends["replayed"]["unknown"], ends["replayed"]["receipt"]) == (3, 2, receipt(8))
    assert ends["own_conflict"]["refused"] and ends["own_conflict"]["status"] == 409 and not ends["late"]["refused"] and not ends["late"]["ack"]
    made = [{"run": "w-s-%05d" % n, "step": "create", "class": create_class(ends[k]), **ends[k]}
            for n, k in ((7, "created"), (8, "replayed"), (9, "own_conflict"), (10, "other_conflict"), (11, "busy"), (12, "late"), (13, "stray"))]
    assert creates(made) == ({"created": 2, "replayed": 2, "own_conflict": 1}, ["w-s-00009"], ["w-s-00013"]), creates(made)
    print("workload: OK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("run")
    p.add_argument("--api", required=True); p.add_argument("--session", required=True); p.add_argument("--seconds", type=int, required=True)
    p.add_argument("--ledger", required=True); p.add_argument("--period", type=float, default=1.0); p.add_argument("--give-up", type=int, default=180)
    p.set_defaults(fn=run)
    p = sub.add_parser("verify")
    p.add_argument("--api", required=True); p.add_argument("--ledger", required=True); p.add_argument("--out", required=True)
    p.add_argument("--settle", type=int, default=120); p.add_argument("--sql"); p.add_argument("--sql-command")
    p.set_defaults(fn=verify)
    sub.add_parser("self-test").set_defaults(fn=lambda a: self_test())
    args = parser.parse_args()
    args.fn(args)
