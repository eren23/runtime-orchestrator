# Runtime Orchestrator

**Stage: pre-alpha.** Start with the [pre-alpha system map](docs/pre-alpha-map.md) for the current components, execution flow, source navigation and qualification gaps.

The [documentation site](https://eren23.github.io/runtime-orchestrator/) has a short introduction and the list of [what works today](https://eren23.github.io/runtime-orchestrator/status.html).

A small self-hostable control plane for durable agent experiments across execution pools. Go implements the control plane and connectors, Temporal advances workflows, and PostgreSQL owns accepted intent, policy and liability. Python provides the user surface.

The local development implementation includes durable scripted execution, live policy, recorded runtime/gateway attempts, immutable artifacts in PostgreSQL and bounded retention. **It is not production- or capacity-qualified.** See [qualification status](docs/qualification.md) for executed evidence and outstanding work. The [design](docs/design.md) describes the target. It is not a feature-completeness claim.

## Start with the control path

Prerequisites: Go 1.26, a disposable PostgreSQL database and a reachable Temporal server. Local verification used PostgreSQL 18 and Temporal Server 1.32.0 through CLI 1.9.1. Production deployment needs separate security, HA and recovery qualification.

On one machine, Docker and the [Temporal CLI](https://docs.temporal.io/cli) can give you both services. Run Temporal in its own shell. It keeps its data in memory.

```sh
docker run -d --name orchestrator-postgres -e POSTGRES_PASSWORD=local -p 127.0.0.1:5432:5432 postgres:18
temporal server start-dev --ip 127.0.0.1 --port 7233
```

Build the program and make the database schema. For a database on another host, use `sslmode=verify-full` in the URL.

```sh
make build
export ORCHESTRATOR_DATABASE_URL='postgres://postgres:local@127.0.0.1:5432/postgres?sslmode=disable'
bin/orchestrator migrate
```

The API and the worker do not start without a recovery activation file. For a new, empty database, write the file with access for the owner only and install it one time. [Recovery control](docs/recovery-control.md) describes the file.

```sh
mkdir -p .work
(umask 077 && printf '%s\n' '{"activation":{"deployment":"local-dev","epoch":1,"namespace":"","evidence":[]},"expected_epoch":1,"mode":"new","actor":"local-operator","reason":"loopback development"}' > .work/recovery.dev.json)
bin/orchestrator recovery-install --recovery-config .work/recovery.dev.json
```

For loopback development only, generate a token in your shell and start the API:

```sh
export ORCHESTRATOR_DEV_ORGANIZATION='local-study'
export ORCHESTRATOR_DEV_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
bin/orchestrator serve --development-auth --recovery-config .work/recovery.dev.json --control-max-replicas 0 --execution-max-replicas 0 --maintenance-max-replicas 0 --combined-max-replicas 2
```

In another shell with the database configuration, start the combined development worker. Set the address to your actual Temporal service:

```sh
bin/orchestrator worker --recovery-config .work/recovery.dev.json --temporal-address 127.0.0.1:7233 --cell-id local
```

Use the same token as `ORCHESTRATOR_TOKEN` in a client shell. Keep it out of URLs, logs and committed files.

```sh
export ORCHESTRATOR_TOKEN="$ORCHESTRATOR_DEV_TOKEN"
bin/orchestrator create --id demo --budget-tokens 1000 --budget-micros 100000
bin/orchestrator command --id demo --operation-id update-1 --idempotency-key request-1 --revision 1 --kind update --payload '{"schema_version":1,"type":"policy.patch","pause_new_admission":true}'
bin/orchestrator get --id demo --operation-id update-1
bin/orchestrator events --id demo --limit 20
```

A command receipt distinguishes acceptance from processing. The `update` above pauses fresh admission through a typed policy change committed with its receipt; it does not execute code. Cancellation commits an effect fence immediately, while physical termination requires independent provider evidence. Read [the API contract](docs/protocol.md) before building clients.

Run the small two-agent example against that API with Python 3.10 or newer:

```sh
PYTHONPATH=sdk/python python3 examples/two_agents.py --api http://127.0.0.1:8080 --run two-agents-demo
```

Agent A sends an event to B; B publishes an artifact. The client checks both decisions and verifies the artifact hash. This is a real durable scripted flow, with no model or sandbox execution. Use a fresh run ID for a new experiment; after a lost response, inspect the existing run before retrying the entire setup.

The execution worker uses bounded polling for sandbox readiness and progress. It still accepts the old settings ORCHESTRATOR_READY_NOTIFY and ORCHESTRATOR_REPLY_MERGE. They no longer change polling. The renderer accepts the old ready_notify flag and omits the watch permission.

The `worker` command combines workflow and activity work for local development. Deployment separates `workflow-worker` (Temporal only), `control-worker` (short ledger activities and delivery), `execution-worker` (provider dispatch and decide activities on the execution queue), and `maintenance-worker` (bounded reconciliation). Their SQL and replica budgets must agree. See [control capacity](docs/control-capacity.md). The API uses a catalog-only runtime configuration without execution secrets. Non-loopback API serving requires OIDC and native TLS through `--tls-cert` and `--tls-key`. Development authentication remains loopback-only.

The [deployment inputs](deploy/approval-inputs.json) contain explicit operator inputs and disabled candidate admission. They are preparation, not a ready-to-apply deployment or authorization to spend. Actual image digests, credentials and host checks must be resolved before a cloud run.

The server's immutable logical-agent admission ceiling defaults to 1,000; each experiment defaults to 32. A fresh database can be configured up to 10,000 with `--max-logical-agents`, consistently on the API and execution worker. This admits experiment specifications; it does not preallocate agents or establish active execution capacity. Changing an existing database's bound configuration requires an operator migration.

## Verify

```sh
make test
make race
make vet
make python-test
make helper-test
make console-test
```

On a fresh Ubuntu 24.04 host, `campaign/linux_suite.sh` runs the base suite.

The Python tests and two Go tests load the SDK, which needs Python 3.10 or newer. They start the interpreter that `PYTHON` names. The default is `python3`. Where `python3` is older, give the name: `make PYTHON=python3.12 test python-test`. A direct `go test` reads `PYTHON` from the environment.

Integration tests require explicit disposable service configuration. Without it, service tests skip and establish no persistence or recovery evidence:

```sh
export ORCHESTRATOR_TEST_POSTGRES_URL='postgres://USER:PASSWORD@127.0.0.1:PORT/DATABASE?sslmode=disable'
export ORCHESTRATOR_TEST_TEMPORAL_ADDRESS='127.0.0.1:PORT'
make integration
```

`make integration` and `make postgres-test` set `ORCHESTRATOR_TEST_STRICT=1`. With that value, a calibration test fails when the database URL is absent. Without that value, the test skips.

The commit-wait tests need a second PostgreSQL that has a synchronous standby name and no standby. Set `ORCHESTRATOR_TEST_SYNC_POSTGRES_URL` to select it, together with `ORCHESTRATOR_TEST_POSTGRES_URL`. Without one of the two variables those tests skip. The function `services` in `campaign/linux_suite.sh` shows how to start such a server.

Tests use bounded concurrency and repo-local caches. They create isolated schemas and unique workflow identities. No Docker build, cloud run, private-source upload or upstream test suite is part of these commands.

The [development evidence profile](scripts/benchmark/profiles/development.json) is an explicit template. Supply a unique run ID and exact source revision before you use `scripts/evidence/run.py` with an existing API. It records measured request timings, ownership and cleanup independently. It cannot qualify sandbox capacity. The [offline campaign preflight](scripts/benchmark/preflight.py) can prepare a local source archive and list unresolved deployment inputs:

```sh
python3 scripts/benchmark/preflight.py --config scripts/benchmark/profiles/do-smoke-plan.json --output .work/smoke-review --archive
```

Use a fresh output directory. The plan emits no commands until you resolve its required inputs. The helper never provisions, builds, uploads or applies a deployment.

## Understand and change it

- [Architecture and ownership](docs/architecture.md): which system owns each fact.
- [Agent activation](docs/agent-activation.md): durable wakeup, decisions and the idle race.
- [Scenario catalog](docs/scenarios.md), [adversarial test matrix](docs/test-matrix.md) and [evidence format](docs/evidence-format.md): intent, fault, witness, invariant, cleanup and verdict.
- [Operating boundaries](docs/operations.md) and [runtime profiles](docs/runtime-profiles.md): incident handling, recovery limits and production gates.

Keep uncommitted code local. New execution/recovery capabilities must fail closed until implemented and qualified; a mock or unsupported environment cannot produce a passing runtime verdict.

## License

Apache License 2.0 (`LICENSE`).
