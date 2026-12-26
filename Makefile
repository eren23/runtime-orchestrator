SHELL := /bin/sh
PYTHON ?= python3
# The Go tests that load the SDK start the interpreter that PYTHON names.
export PYTHON
GO_ENV := env GOMAXPROCS=2 GOTOOLCHAIN=local GOCACHE="$(CURDIR)/.work/go-cache" GOMODCACHE="$(CURDIR)/.work/go-mod"
GO := $(GO_ENV) go

.PHONY: test race vet build runner-build integration postgres-test python-test helper-test gate console-build console-test
test:
	$(GO) test -mod=readonly -p 2 -timeout 180s ./...

race:
	$(GO) test -mod=readonly -p 2 -race -timeout 1800s ./...

vet:
	$(GO) vet -mod=readonly -p 2 ./...

build:
	$(GO) build -mod=readonly -p 2 -o bin/orchestrator ./cmd/orchestrator

runner-build:
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -mod=readonly -p 2 -o bin/runner-linux-amd64 ./cmd/runner

integration:
	@test -n "$$ORCHESTRATOR_TEST_POSTGRES_URL" || { echo 'Set a disposable PostgreSQL test URL.' >&2; exit 2; }
	@test -n "$$ORCHESTRATOR_TEST_TEMPORAL_ADDRESS" || { echo 'Set a disposable Temporal test address.' >&2; exit 2; }
	ORCHESTRATOR_TEST_STRICT=1 $(GO) test -mod=readonly -p 2 -race -timeout 1800s ./... -count=1

postgres-test:
	@test -n "$$ORCHESTRATOR_TEST_POSTGRES_URL" || { echo 'Set ORCHESTRATOR_TEST_POSTGRES_URL to a disposable test database.' >&2; exit 2; }
	ORCHESTRATOR_TEST_STRICT=1 $(GO) test -mod=readonly -p 2 -race -timeout 1800s ./internal/postgres

python-test:
	PYTHONPATH="$(CURDIR)/sdk/python" $(PYTHON) -m unittest discover -s sdk/python/tests -v
	$(PYTHON) -m unittest discover -s examples -p 'test_*.py' -v

helper-test:
	$(PYTHON) -m unittest discover -s scripts -p 'test_*.py' -v
	$(PYTHON) -m unittest scripts/evidence/test_evidence.py scripts/benchmark/test_preflight.py -v
	$(GO_ENV) $(PYTHON) -B -m unittest discover -s tools -p 'test_*.py' -v  # go run meter.go

gate:
	$(GO_ENV) $(PYTHON) -B tools/gate.py

console-build:
	cd console && npm run build

console-test:
	cd console && npm test && npm run typecheck
