# Public development execution and reference experiment intents

Install the dependency-free SDK with `python3 -m pip install --no-build-isolation ./sdk/python` (a virtual environment is recommended), or use `PYTHONPATH=sdk/python` directly. The package has no required third-party runtime or build dependency.

With a migrated PostgreSQL API and Temporal worker running, set `ORCHESTRATOR_TOKEN` in the environment and run:

```sh
PYTHONPATH=sdk/python python3 examples/two_agents.py --api http://127.0.0.1:8080 --run unique-demo-id
```

This performs real HTTP creation/registration/event admission. The server executes A's declared message to B; B publishes an artifact. The example reads both decisions and checks the message, artifact bytes and SHA256 via HTTP. The trusted `scripted/v1` development driver has no shell, model or arbitrary code operation and provides no runtime isolation qualification. The returned program digest is authoritative; clients do not duplicate Go canonical serialization. A timeout leaves the stated run/event IDs for reconciliation; the example never invents a replacement identity or fabricates results.

Run `python3 -m unittest discover -s examples -p 'test_*.py' -v` for the input example tests.

`input_run.py` is a public API SDK/CLI example for a newly authored synthetic
input. It requires an already approved step/v2 pool whose immutable image runs
`oci/input_step.py` with the SDK installed; it does not build or provision one.
With that pool and the existing API/worker configured:

```sh
PYTHONPATH=sdk/python python3 examples/input_run.py --api http://127.0.0.1:8080 --run unique-input-run --pool approved-v2-pool --budget-micros 1000
```

The operator bearer comes only from `ORCHESTRATOR_TOKEN`. The CLI uploads six
synthetic numbers, polls verified publication, registers/grants the agent,
restricts messaging to self, starts it and checks the resulting summary. The
program publishes a checkpoint, waits for genuine publication provenance,
selects that ref in its next manifest, self-wakes, reads the reconstructed file
and then finishes. It never computes a server action/program ID. A timeout or
uncertain mutation leaves stable run/operation IDs for inspection; it does not
create a replacement run. Test doubles establish application/client behavior,
not runtime isolation or HA qualification. See [step/v2](../docs/step-v2.md).
