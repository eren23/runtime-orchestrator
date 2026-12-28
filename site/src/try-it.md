# Try it

This starts everything on your own machine and sends one message between two agents. It uses no AI model and costs nothing.

You need Go 1.26, Python 3.10 or newer, Docker, and the [Temporal CLI](https://docs.temporal.io/cli). You also need three terminal windows.
If your `python3` is older, use the full name in the commands, for example `python3.12`.

## Window 1: the services

```sh
docker run -d --name orchestrator-postgres -e POSTGRES_PASSWORD=local -p 127.0.0.1:5432:5432 postgres:18
temporal server start-dev --ip 127.0.0.1 --port 7233
```

PostgreSQL is the memory. Temporal wakes the work up at the right time.

## Window 2: the API

```sh
git clone https://github.com/eren23/runtime-orchestrator.git
cd runtime-orchestrator
make build
export ORCHESTRATOR_DATABASE_URL='postgres://postgres:local@127.0.0.1:5432/postgres?sslmode=disable'
bin/orchestrator migrate
```

Tell the empty database that this is a new installation. You do this one time:

```sh
mkdir -p .work
(umask 077 && printf '%s\n' '{"activation":{"deployment":"local-dev","epoch":1,"namespace":"","evidence":[]},"expected_epoch":1,"mode":"new","actor":"local-operator","reason":"loopback development"}' > .work/recovery.dev.json)
bin/orchestrator recovery-install --recovery-config .work/recovery.dev.json
```

Make a password for the API and start it:

```sh
export ORCHESTRATOR_DEV_ORGANIZATION='local-study'
export ORCHESTRATOR_DEV_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
echo "$ORCHESTRATOR_DEV_TOKEN"
bin/orchestrator serve --development-auth --recovery-config .work/recovery.dev.json --control-max-replicas 0 --execution-max-replicas 0 --maintenance-max-replicas 0 --combined-max-replicas 2 &
bin/orchestrator worker --recovery-config .work/recovery.dev.json --temporal-address 127.0.0.1:7233 --cell-id local
```

The API takes requests. The worker does the work.

## Window 3: two agents

Use the password that window 2 printed:

```sh
cd runtime-orchestrator
export ORCHESTRATOR_TOKEN='...'
PYTHONPATH=sdk/python python3 examples/two_agents.py --api http://127.0.0.1:8080 --run my-first-run
```

After about a second you see the result. The last lines have `"artifact_verified": true`. The [example](example.md) explains it.

## Clean up

Press Ctrl-C in windows 1 and 2, and close window 2. Then remove the database:

```sh
docker rm -f orchestrator-postgres
```
