#!/bin/bash
# linux_suite.sh PHASE [PHASE...]
# The suites of this repository on a fresh Ubuntu 24.04 amd64 host. Run it as root from the root of a clone.
# Phases: setup services gvisor go python console quickstart quickstart-fixed extra ci drill-local. Each step writes $OUT/NAME.log and $OUT/NAME.rc ("exit seconds").
# A step that fails does not stop the phases after it. The exit code is 1 when a step failed.
set -u
OUT=${OUT:-/root/results}; mkdir -p "$OUT"
ROOT=$(pwd)
GO_VERSION=1.26.1;     GO_SHA256=031f088e5d955bab8657ede27ad4e3bc5b7c1ba281f05f245bcc304f327c987a
TEMPORAL_VERSION=1.9.1; TEMPORAL_SHA256=09a0326a51db84d02735e53542b9ebd8c4758daf47482a9ab0abce15844e60d5
export PATH=/usr/local/go/bin:$PATH DEBIAN_FRONTEND=noninteractive
export GOMAXPROCS=2 GOTOOLCHAIN=local GOFLAGS=-mod=readonly GOCACHE=$ROOT/.work/go-cache GOMODCACHE=$ROOT/.work/go-mod
PGURL='postgres://postgres:campaign-local-only@127.0.0.1:55432/runtime_test?sslmode=disable'
export ORCHESTRATOR_TEST_SYNC_POSTGRES_URL=${PGURL/55432/55433}   # rto-pg-sync of the phase services. Each phase gets it. Its tests skip in a `go test` step that has no PGURL.
TEMPORAL=127.0.0.1:7233
FAILED=0

step() {  # step NAME BOUND COMMAND...: one bounded command
  local n=$1 b=$2 t0 rc; shift 2
  t0=$(date +%s); echo "== $n start $(date -u +%FT%TZ)"
  timeout --kill-after=30 "$b" "$@" >"$OUT/$n.log" 2>&1; rc=$?
  echo "$rc $(( $(date +%s) - t0 ))" >"$OUT/$n.rc"; echo "   $n rc=$rc seconds=$(( $(date +%s) - t0 ))"
  [ $rc = 0 ] || FAILED=1
}

setup() {
  # A host that has Docker keeps it: the package docker.io conflicts with the containerd.io of a GitHub runner.
  step apt 1800 bash -c 'apt-get update -q && apt-get install -y -q build-essential git curl jq zstd $(command -v docker > /dev/null || echo docker.io) nodejs npm python3 postgresql-client'
  step go-install 900 bash -c "curl -fsSL -o /tmp/go.tgz https://go.dev/dl/go$GO_VERSION.linux-amd64.tar.gz && echo '$GO_SHA256  /tmp/go.tgz' | sha256sum -c - && rm -rf /usr/local/go && tar -C /usr/local -xzf /tmp/go.tgz"
  step temporal-install 900 bash -c "curl -fsSL -o /tmp/temporal.tgz https://github.com/temporalio/cli/releases/download/v$TEMPORAL_VERSION/temporal_cli_${TEMPORAL_VERSION}_linux_amd64.tar.gz && echo '$TEMPORAL_SHA256  /tmp/temporal.tgz' | sha256sum -c - && tar -C /usr/local/bin -xzf /tmp/temporal.tgz temporal"
  step versions 60 bash -c 'go version; temporal --version; python3 --version; node --version; docker --version; uname -srm; nproc; free -m | sed -n 2p; lscpu | grep -E "Model name|Hypervisor"'
  step go-mod-download 1800 go mod download   # go.sum verifies each module
  # The phase gvisor needs this runtime. Docker restarts here, before the phase services starts a container.
  step gvisor-install 900 env SRC="$ROOT" bash -euc '. "$SRC/campaign/k3s-common.sh"
    COMMON=$SRC/deploy/pins.json; BIN=/usr/local/bin; ACQ=$(mktemp -d); STATE=$ACQ
    fetch "$(pin "$COMMON" gvisor url)" "$ACQ/gvisor.tar.zstd"
    printf "{\"gvisor\": \"%s\"}" "$ACQ/gvisor.tar.zstd" > "$ACQ/file-map.json"
    install_gvisor; rm -r "$ACQ"
    $BIN/runsc install -- --platform="$(pin "$COMMON" gvisor platform)"   # it keeps the other keys of daemon.json
    systemctl restart docker'
}

services() {  # Postgres by the pinned digest and a Temporal development server, both on loopback
  local image; image=$(python3 -c "import json;print(json.load(open('deploy/pins.json'))['services']['postgres'])")
  docker rm -f rto-pg >/dev/null 2>&1
  step pg-start 600 docker run -d --name rto-pg -e POSTGRES_PASSWORD=campaign-local-only -e POSTGRES_DB=runtime_test -p 127.0.0.1:55432:5432 "$image"
  step pg-ready 120 bash -c 'until docker exec rto-pg psql -U postgres -d runtime_test -Atc "select version()" 2>/dev/null; do sleep 1; done'   # the first start of the image stops the server one time
  # A second Postgres for the commit-wait tests. A commit with synchronous_commit=on waits there for a standby that does not exist.
  # The standby name comes after the first start, so the init phase of the image does not wait. The role default is `local`,
  # so each other session does not wait. The readiness check uses TCP: the server of the init phase has no TCP listener.
  docker rm -f rto-pg-sync >/dev/null 2>&1
  step pg-sync-start 600 docker run -d --name rto-pg-sync -e POSTGRES_PASSWORD=campaign-local-only -e POSTGRES_DB=runtime_test -p 127.0.0.1:55433:5432 "$image"
  step pg-sync-ready 120 bash -c 'until docker exec rto-pg-sync psql -h 127.0.0.1 -U postgres -d runtime_test -Atc "select version()" 2>/dev/null; do sleep 1; done
    docker exec rto-pg-sync psql -h 127.0.0.1 -U postgres -d runtime_test -v ON_ERROR_STOP=1 -At -c "ALTER ROLE postgres SET synchronous_commit=local" -c "ALTER SYSTEM SET synchronous_standby_names=absent" -c "SELECT pg_reload_conf()"'
  pkill -f 'temporal server start-dev' 2>/dev/null
  nohup temporal server start-dev --headless --ip 127.0.0.1 --port 7233 --namespace default >"$OUT/temporal-dev.log" 2>&1 &
  step temporal-ready 120 bash -c "until temporal operator cluster health --address $TEMPORAL 2>/dev/null | grep -q SERVING; do sleep 1; done; temporal operator cluster system --address $TEMPORAL"
}

gvisor() {  # the workspace reset and the end of leftover processes on the pinned gVisor, with the limits of a v2 pod (spec.go)
  # The memory volume of a pod is a tmpfs of the host, and gVisor binds it. The last check uses the tmpfs inside gVisor.
  step gvisor-runner 600 env IMAGE="$(python3 -c "import json;print(json.load(open('deploy/pins.json'))['services']['postgres'])")" \
    VERSION="$(python3 -c "import json;print(json.load(open('deploy/pins.json'))['gvisor']['version'])")" bash -euo pipefail -c '
    out=$(runsc --version); echo "$out"; grep -qF "$VERSION" <<< "$out"
    dir=$(mktemp -d); trap "umount $dir/work 2> /dev/null || true; rm -r $dir" EXIT; mkdir "$dir/work"; chmod 755 "$dir"
    CGO_ENABLED=0 go test -c -o "$dir/rp.test" ./internal/runnerprocess; chmod 755 "$dir/rp.test"
    run() { docker run --rm --runtime=runsc --network=none --read-only --cap-drop=ALL --cap-add=SETUID --cap-add=SETGID --cap-add=KILL --cap-add=CHOWN \
      --security-opt=no-new-privileges --memory=512m --tmpfs=/tmp:rw,exec,size=64m,mode=1777 -v "$dir/rp.test:/rp.test:ro" "$@"; }
    out=$(run --entrypoint /bin/cat "$IMAGE" /proc/version); echo "$out"; grep -q "^Linux version [0-9.]*-gvisor " <<< "$out"   # not the host kernel
    bad=0
    check() {  # check NAME MOUNT: one test in its own container. A skip is not a pass.
      echo "== $1 $2"
      run "$2" --entrypoint /rp.test "$IMAGE" -test.v -test.timeout=60s -test.run "^$1\$" 2>&1 | tee "$dir/log" || true
      grep "^--- PASS: $1 " "$dir/log" > /dev/null || { echo "no pass: $1 $2"; bad=1; }
    }
    # TestWorkspaceRejectsSymlinkRoot is not here. This gVisor follows a last link with O_DIRECTORY|O_NOFOLLOW (fixed upstream in f667de8e32).
    # The runner opens /work that way, and names that it saw as directories while no program can replace them. Add the test when the pin moves.
    for name in TestV2LauncherEndToEnd TestWorkspaceFreshProtectedInputs TestInputModesAreIndependentOfOperatorUmask TestEndLeftoversEndsEachProcessAsPIDOne; do
      mount -t tmpfs -o size=16m,mode=0755 tmpfs "$dir/work"
      check $name "--volume=$dir/work:/work"
      umount "$dir/work"
    done
    check TestV2LauncherEndToEnd --tmpfs=/work:rw,size=16m,mode=0755
    exit $bad'
}

go_phase() {
  step go-vet 1800 make vet
  step go-build 1800 make build runner-build
  step go-test-plain 3600 go test -p 2 -timeout 180s -count=1 -json ./...   # `make test`: no service
  ORCHESTRATOR_TEST_STRICT=1 ORCHESTRATOR_TEST_POSTGRES_URL=$PGURL ORCHESTRATOR_TEST_TEMPORAL_ADDRESS=$TEMPORAL \
    step go-integration 7200 go test -p 2 -race -timeout 1800s -count=1 -json ./...   # `make integration`, as root
}

python_phase() {
  step py-sdk 900 env PYTHONPATH="$ROOT/sdk/python" python3 -m unittest discover -s sdk/python/tests -v
  step py-examples 900 python3 -m unittest discover -s examples -p 'test_*.py' -v
  step py-evidence 900 python3 -m unittest scripts/evidence/test_evidence.py scripts/benchmark/test_preflight.py -v
  step py-tools 300 python3 -B -m unittest discover -s tools -p 'test_*.py' -v   # the size gate (tools/gate.py) and its test
  step gate 300 python3 -B tools/gate.py
  local f
  for f in $(cd scripts && ls test_*.py); do
    step "py-scripts-${f%.py}" 1800 python3 -m unittest discover -s scripts -p "$f" -v   # the form of `make helper-test`
  done
}

console() { step console 1800 bash -c 'cd console && npm ci && npm test && npm run typecheck'; }

quickstart() { quickstart_run qs quickstart; }                    # the README section, as written
quickstart_fixed() { quickstart_run qsf quickstart_fixed recovery; }  # with the recovery steps that the code needs

start_api() { nohup bin/orchestrator serve --development-auth "${FLAG[@]}" --control-max-replicas 0 --execution-max-replicas 0 --maintenance-max-replicas 0 --combined-max-replicas 2 >>"$OUT/$P-serve.log" 2>&1 & }
start_worker() { nohup bin/orchestrator worker "${FLAG[@]}" --temporal-address $TEMPORAL --cell-id local >>"$OUT/$P-worker.log" 2>&1 & }

stack_up() {  # PREFIX DATABASE [recovery]: a new database, then the API and the worker as host processes on loopback
  P=$1; FLAG=()
  [ -x bin/orchestrator ] || step go-build 1800 make build runner-build
  export ORCHESTRATOR_DATABASE_URL=${PGURL/runtime_test/$2}
  docker exec rto-pg psql -U postgres -Atc "drop database if exists $2" -c "create database $2" >/dev/null 2>&1
  export ORCHESTRATOR_DEV_ORGANIZATION=local-study ORCHESTRATOR_DEV_TOKEN; ORCHESTRATOR_DEV_TOKEN=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
  export ORCHESTRATOR_TOKEN=$ORCHESTRATOR_DEV_TOKEN
  step $P-migrate 300 bin/orchestrator migrate
  if [ "${3:-}" = recovery ]; then
    mkdir -p .work   # the three commands of the README, with its relative path
    (umask 077 && printf '%s\n' '{"activation":{"deployment":"local-dev","epoch":1,"namespace":"","evidence":[]},"expected_epoch":1,"mode":"new","actor":"local-operator","reason":"loopback development"}' > .work/recovery.dev.json)
    step $P-recovery-install 60 bin/orchestrator recovery-install --recovery-config .work/recovery.dev.json
    step $P-recovery-state 60 docker exec rto-pg psql -U postgres -d "$2" -XAtc 'SELECT epoch,deployment,admission_namespace,held,generation FROM recovery_authority'
    FLAG=(--recovery-config .work/recovery.dev.json)
  fi
  : >"$OUT/$P-serve.log"; : >"$OUT/$P-worker.log"; start_api; start_worker; sleep 5
}

stack_down() {
  pkill -f 'bin/orchestrator (serve|worker)'; sleep 1
  pgrep -fa 'bin/orchestrator' >"$OUT/$P-leftover.log"; [ -s "$OUT/$P-leftover.log" ] && FAILED=1
}

quickstart_run() {  # PREFIX DATABASE [recovery]: "Start with the control path", against the services of this script
  stack_up "$@"
  step $P-create 60 bin/orchestrator create --id demo --budget-tokens 1000 --budget-micros 100000
  step $P-command 60 bin/orchestrator command --id demo --operation-id update-1 --idempotency-key request-1 --revision 1 --kind update --payload '{"schema_version":1,"type":"policy.patch","pause_new_admission":true}'
  step $P-get 60 bin/orchestrator get --id demo --operation-id update-1
  step $P-events 60 bin/orchestrator events --id demo --limit 20
  step $P-two-agents 300 env PYTHONPATH=sdk/python python3 examples/two_agents.py --api http://127.0.0.1:8080 --run two-agents-demo
  stack_down
}

drill_local() {  # process kills under a steady load on one host: the API, the worker, the two together, then Postgres
  local at session; session=d$(date +%H%M%S)
  stack_up dl drill_local recovery
  rm -f "$OUT/dl-ledger.jsonl"; : >"$OUT/dl-faults.log"
  fault() { echo "$(date +%s.%N) $(date -u +%T) $*" >>"$OUT/dl-faults.log"; }
  python3 campaign/workload.py run --api http://127.0.0.1:8080 --session "$session" --seconds 130 --ledger "$OUT/dl-ledger.jsonl" >"$OUT/dl-load.log" 2>&1 &
  at=$!
  sleep 15; fault kill-9 api;      pkill -9 -f 'bin/orchestrator serve';  sleep 5; start_api;    fault start api
  sleep 20; fault kill-9 worker;   pkill -9 -f 'bin/orchestrator worker'; sleep 5; start_worker; fault start worker
  sleep 20; fault kill-9 api+worker; pkill -9 -f 'bin/orchestrator (serve|worker)'; sleep 5; start_api; start_worker; fault start api+worker
  sleep 20; fault kill postgres;   docker kill -s KILL rto-pg >/dev/null; sleep 5; docker start rto-pg >/dev/null; fault start postgres
  wait $at
  step dl-verify 600 python3 campaign/workload.py verify --api http://127.0.0.1:8080 --ledger "$OUT/dl-ledger.jsonl" --out "$OUT/dl-verify.json" --settle 180 --sql "$ORCHESTRATOR_DATABASE_URL"
  stack_down
}

extra() {  # one rerun for each result of the first Linux run that needs a second measurement
  local node; node=$(sed -n 's/^FROM \(docker.io\/library\/node@sha256:[0-9a-f]*\) AS console$/\1/p' deploy/source.Dockerfile)
  # internal/postgres needs more than the first limit of 180 s under -race on this host class. This is its real time.
  ORCHESTRATOR_TEST_POSTGRES_URL=$PGURL ORCHESTRATOR_TEST_TEMPORAL_ADDRESS=$TEMPORAL \
    step pg-race-long 7200 go test -p 2 -race -timeout 3600s -count=1 -json ./internal/postgres
  ORCHESTRATOR_TEST_POSTGRES_URL=$PGURL ORCHESTRATOR_TEST_TEMPORAL_ADDRESS=$TEMPORAL \
    step pg-plain-long 3600 go test -p 2 -timeout 3600s -count=1 -json ./internal/postgres
  # The root permission test starts its own binary as UID 65532. That user cannot read the build folder of `go test`.
  step rp-root 900 bash -c 'rm -rf /opt/rp && mkdir -p /opt/rp && go test -c -race -o /opt/rp/runnerprocess.test ./internal/runnerprocess && chmod 755 /opt/rp /opt/rp/runnerprocess.test && cd internal/runnerprocess && /opt/rp/runnerprocess.test -test.v -test.count=1 -test.run "^TestWorkspace"'
  # The console suite on the Node image that the build pins (the Node 18 of Ubuntu 24.04 has no global crypto).
  step console-pinned-node 1800 docker run --rm -v "$ROOT/console:/src:ro" "$node" sh -c 'node --version && cp -r /src /tmp/console && cd /tmp/console && rm -rf node_modules dist && npm ci && npm test && npm run typecheck'
}

ci() {  # the steps that can pass on a fresh host; the workflow .github/workflows/ci.yml runs this phase
  step go-vet 1800 make vet
  step go-build 1800 make build runner-build
  # internal/postgres needs a longer timeout under -race on this host.
  ORCHESTRATOR_TEST_STRICT=1 ORCHESTRATOR_TEST_POSTGRES_URL=$PGURL ORCHESTRATOR_TEST_TEMPORAL_ADDRESS=$TEMPORAL \
    step go-integration-ci 7200 go test -p 2 -race -timeout 1800s -count=1 -json ./...
  step go-integration-ci-summary 60 python3 campaign/gotest_summary.py "$OUT/go-integration-ci.log"
  gvisor
  python_phase
  step console-pinned-node 1800 docker run --rm -v "$ROOT/console:/src:ro" "$(sed -n 's/^FROM \(docker.io\/library\/node@sha256:[0-9a-f]*\) AS console$/\1/p' deploy/source.Dockerfile)" sh -c 'node --version && cp -r /src /tmp/console && cd /tmp/console && rm -rf node_modules dist && npm ci && npm test && npm run typecheck'
  quickstart_fixed
}

for phase in "$@"; do
  case $phase in
    setup) setup;; services) services;; gvisor) gvisor;; go) go_phase;; python) python_phase;; console) console;; quickstart) quickstart;; quickstart-fixed) quickstart_fixed;; extra) extra;; ci) ci;; drill-local) drill_local;;
    *) echo "unknown phase $phase"; exit 2;;
  esac
done
exit $FAILED
