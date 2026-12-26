# Development contract

Read docs/design.md before changing behavior.
Keep uncommitted code local. Never provision cloud resources, publish, or upload private source without the separately required authorization.
Use scenario-first tests: intent, preconditions, fault/action, independent witness, invariant, deadline, cleanup, verdict. Missing evidence is not success.
No claim of production readiness or measured capacity without the corresponding real evidence. Memory test doubles do not establish persistence or isolation.
Keep the core small. Logical agents are not OS processes. Never add a global population supervisor, unbounded history, or a heartbeat per dormant identity.
Use stable domain operation IDs across retries and workflow rollover. Unknown external outcomes retain ownership and financial liability. An operator settlement of an unknown outcome records the full reservation of the operation, never zero. Cancellation acceptance is not termination evidence.
Tenant and run authorization apply to every read, write, event stream, artifact and runtime route. Untrusted programs never receive control-plane credentials.
Local verification must be bounded: no Docker image builds, cloud runs, or upstream repository suites. Use GOMAXPROCS=2 and go test -p 2. Dependencies and build artifacts belong in ignored .work/ when a writable cache is needed.
