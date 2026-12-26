# Operating boundaries

The current delivery is a development implementation. See qualification.md for what has actually been exercised. The following are required production gates, not claims that they have already passed.

## Separate roles

- API accepts durable commands and serves bounded inspection. It must retain capacity during execution overload.
- Workflow workers advance durable state through Temporal and need Temporal access only. Agent programs do not run inside them.
- Control workers reserve short ledger activity capacity and bounded delivery. Maintenance workers use an independent SQL lane and independent per-lane deadlines. See [control-capacity.md](control-capacity.md) for exact queue, replica and connection contracts.
- Execution connectors reconcile provider identities and capabilities. Logical identity count is separate from active sandboxes.
- Gateways authorize external effects against current policy and reservation state. Revoking a model instruction is not an authorization mechanism.

Use separate database users/databases for product state, Temporal persistence and visibility. Production secrets come from the deployment's secret system. Never pass database, provider-admin or Temporal credentials into an untrusted execution.

## Database connections

- Each product pool gives a connection attempt 5 s. A `connect_timeout` in the database URL replaces this value.
- The DNS lookup of an attempt has the same bound, and it comes before the connect time.
- A stalled attempt keeps its pool slot for that time, so a larger value delays readiness after a failover.
- At start, each role tries a refused first connection again every 200 ms until `--timeout` ends. A wrong port thus fails after `--timeout`.
- TCP keepalive starts after 5 s of silence and sends 3 probes at intervals of 5 s.
- On Linux, each connection also has a `TCP_USER_TIMEOUT` of 20 s. The kernel thus closes a connection to a dead host after about 20 s.

A commit, and each write outside a transaction, continues after its caller cancels. A client disconnect, an activity timeout and `--timeout` do not end such a write. The product thus never cancels the wait of a commit for a synchronous standby. While no standby answers, the write holds its pool slot, and setup and `migrate` also wait past `--timeout`. Other callers wait for a slot and leave when their own time ends.

The product sends no cancel request to PostgreSQL. A caller that leaves and a connection that breaks thus do not end the wait of a commit. The cost is that the server gets no cancel for a statement that its caller left. Such a statement keeps its backend and its pool slot until the server ends it. A wait for a lock ends at `lock_timeout`. In each other case the pool frees the slot after 15 s at most.

A product process with a commit in that wait does not end at SIGTERM or at Ctrl-C. It ends when the commit ends, or at SIGKILL. A PostgreSQL process can stop while its kernel still answers. Each commit and each write outside a transaction then waits without a bound. Keepalive and `TCP_USER_TIMEOUT` do not end such a connection. The pool slot is free again when the server closes the connection or the product process starts again.

Each product session has a server-side `lock_timeout` of 10 s. A `lock_timeout` in the database URL replaces this value. A write that waits longer for a row lock fails with `lock_not_available`, and the API answers 503 `unavailable`. Do not set `statement_timeout` for the product. It ends the wait of a commit for a standby, as a cancel request does. A connection pooler between the product and PostgreSQL must accept the startup parameter `lock_timeout`.

The `lock_timeout` also bounds the advisory lock and the table locks of `migrate`. A `migrate` that waits more than 10 s for a lock exits with `migration failed`, also when `--timeout` is larger.

### The session of a lost client

The PostgreSQL server must end the session of a client that the network lost. Until then that session keeps its transaction and its locks. The server of the smoke services thus starts with four options:

- `tcp_keepalives_idle=10`, `tcp_keepalives_interval=5` and `tcp_keepalives_count=3`. They end the session of a lost client that got each byte of the server.
- `tcp_user_timeout=20000`. It ends the session of a lost client that did not acknowledge a reply. Linux sends no keepalive probe in that state. With no such option it repeats the reply for about 15 minutes.

In a probe with these options, the session of a lost client ended 21 s to 27 s after the loss. With the keepalive options alone, a session with a reply that has no acknowledgement kept its lock for the 90 s of the probe.
A read of the keepalive values through the Unix socket of the server gives 0. Read them through a TCP connection.

These options have limits:

- They act while a session waits for its client. A session that executes a statement, or that waits for a lock, ends when it next uses the connection.
- A client that still answers on TCP but does no work keeps its session. PostgreSQL has `idle_in_transaction_session_timeout` for that case. The smoke services do not set it, and it has no measurement here.
- The wait of a commit for a standby does not end when the connection ends. That is the rule of the paragraphs above.
- A client that does not read a large result for 20 s loses its connection.

Only the smoke services set these options. Set the same four options on each other PostgreSQL server. Without them a lost client can keep its locks for about 15 minutes. The options have no measurement on an HA plane.

## Before production

1. Qualify the exact runtime/image/architecture/isolation profile with authorized and denied positive controls. Test network policy and gateway bypass attempts.
2. Run node-loss and worker-restart scenarios against the intended replicated storage and Temporal topology. Record acknowledged operations before failure and compare after recovery.
3. Restore an actual backup into an isolated environment, including keys, immutable artifacts, retired-run authority and tenant identity accounting. Keep execution held until old resources, effects and ownership generations are reconciled. Missing retirement authority must not permit an old run ID to become new work.
4. Test an upgrade with representative retained histories and the intended worker versioning strategy. A fresh empty cluster is insufficient evidence of upgrade safety.
5. Measure overload, noisy tenants, control latency, activation rate and drain with real workloads. Set admission ceilings below measured limits.
6. Verify independent cleanup and cost inventory. Timeouts and failed probes must not be treated as termination.

The proposed regional objective is <=5 minutes of control-state loss and <=1 hour to restore control/inspection for a measured dataset. These are unqualified targets. They do not promise that every experiment is safe to resume within an hour.

## Schema migration

`orchestrator migrate` runs the full schema in one transaction. The `--timeout` flag bounds it: 10 seconds by default, 30 seconds at most.

The migration creates the index `agent_activations_blocked_retry` when it is absent. The build is not `CONCURRENTLY`. It takes a SHARE lock on `agent_activations`, so writes to that table wait until the migration commits. The build reads the full table.

On a large table the build can exceed the time bound. The migration then fails and rolls back, and the database keeps its old schema.

## Incident handling

First preserve authority and uncertain liabilities. Fence new effects; retain unknown reservations; identify affected operation IDs, provider UIDs, cells and routing generations. Expose stale/unavailable observations honestly. Do not start replacements merely because a heartbeat is missing.

Reconcile provider resources using immutable identity and authoritative observation. Record any operation whose outcome cannot be determined. Restore inspection before dispatch when necessary. Release liability only on a definitive settlement consistent with the provider contract.

The local delivery has no general operator settlement or repair API for indefinitely held reservations, including provably undispatched ones. Finite reconciliation retries stop automatic attempts; they do not release exposure or reclaim capacity. Holds can remain indefinite until a supported reconciliation path supplies definitive evidence. Manual database edits and a new paid attempt are not a supported recovery procedure.

## Debug one experiment

Start with its organization, run and operation IDs. Check the command receipt, current policy revision and the relevant agent's observed revision before looking at infrastructure. This distinguishes a lost response from an unaccepted command and a new policy from an agent that has not observed it.

| Symptom | First inspection | Required distinction |
|---|---|---|
| Command timed out | Existing operation receipt | Unknown reply versus rejected command |
| Agent is not progressing | Agent status, inbox/decision position and current policy | Dormant, paused, blocked or uncertain execution |
| Artifact is unavailable | Action disposition and exact-version read error | Pending publication or invalid retained content |
| Cancel returned successfully | Fence receipt, then execution/cleanup observations | Permission revoked versus physical termination |
| Capacity remains reserved | Original attempt/effect/publication identity and reconciliation state | Unknown outcome versus completed cleanup and settlement |

Follow one stable identity through these records. Creating a fresh operation or run to bypass uncertainty changes the work and can duplicate its effects. Preserve the original evidence before any manual repair, and use only the exact owned resource identities during cleanup.

CLI worker roles expose Temporal warnings and errors as fixed, bounded classifications such as `poll_failure`, `workflow_failure` and `sdk_diagnostic`. Debug/info remain quiet. SDK message text and arbitrary key/value fields are never forwarded because they may contain payloads or credentials. Unexpected events remain visible by severity, while detailed diagnosis requires the existing scoped service/attempt observations.

## Scaling

Dormant agents must not require a pod, process, task queue or heartbeat each. Workflow ownership cells and execution pools are different partitions. An experiment may use several pools without moving workflow ownership. Changing a cell configuration must not silently transfer ownership; handoff requires an explicit fencing protocol.

Use established infrastructure autoscalers after qualifying their signal, floor/ceiling, drain and scale-to-zero behavior. Warm execution capacity may reach zero while the control plane remains available. A database row-count test does not qualify activation at 1m logical participants.

The current server logical-agent ceiling defaults to 1,000 and can be set to at most 10,000 with `--max-logical-agents`. The first configured value binds the product database; API and execution workers must agree. Existing per-experiment creation ceilings remain immutable and the default experiment maximum remains 32. This configuration is admission policy, not measured capacity. Do not change the persisted bound by bypassing startup checks; an intentional migration needs its own validation.

## Local verification resources

Use disposable service instances, isolated database schemas, unique workflow IDs and loopback bindings. Record exact owned identities before cleanup. Never remove unrelated local containers, reset a shared database or run broad Docker prune commands as part of a test. No image builds or upstream test suites are required by this repository's bounded local checks.
