# Reserved control capacity and scheduling v1

These are local mechanisms and tested invariants, not measured capacity, latency,
host-loss recovery, or a qualified HA topology. The reference renderer still
starts one replica per role. HA/bootstrap qualification remains separate work.

## Roles, queues and actual SQL pools

Queue names keep the hashed cell prefix. Commands and activations use
`<prefix>-control-v1` for workflows and short ledger activities. Provider and
gateway activities use `<prefix>-execution-v1`. No worker polls the old mixed
queue `<prefix>`.

| Process role | Remote activity registrations | SQL cap per replica | Maximum replicas |
|---|---|---:|---:|
| `serve` | none; separate command and inspection handlers/pools | 2 + 2 | 2 |
| `workflow-worker` | none; the workflows on the control queue | 0 | 2 |
| `control-worker` | control queue: `Advance`, `ExecutionNext`, `ExecutionBlock` | 2 | 2 |
| `execution-worker` | execution queue: scheduled dispatch/decide | 4 | 2 |
| `maintenance-worker` | no activity polling; existing bounded maintenance loops | 1 | 2 |

The working product total is `2*(2+2+2+4+1)=22`, within the declared 24 connection
budget. Migration uses a one-connection admin pool. Temporal persistence (default
16), visibility (4), and administration (2) are separately declared allocations;
they never borrow the product allowance. These allocations are configuration
checks, not evidence of server throughput or database-user connection enforcement.

Every runtime SQL role binds the same `capacity_configuration` record. Startup
rejects conflicting declared maxima, including competing combined/split topology
claims. `--*-max-replicas` and `--*-db-budget` flags are consumed by the runtime and
emitted by the renderer. Maximum replicas include rolling overlap; rendered
Deployments use `maxSurge: 0`. Additional legacy-only replicas cost four SQL
connections each; a combined `worker` costs seven (control2 + execution4 +
maintenance1). The combined development defaults set those three split-role
maxima to zero and combined maximum to two. Use that same declaration on its API.
Changing a bound topology needs an explicit operator migration; silently editing
its configuration is not a supported rollout mechanism.

Each execution process has one SDK fixed supplier for its execution queue. Idle
poll reservations and eager activities use the same permits. Control workers have
an independent supplier of two. CPU and memory requests stay reserved
independently for each deployment role. In the real local saturation test with 16
slots and a gate of 16, provider calls fill all 16 permits.

## Admission and fair delivery

API admission runs after authentication and before any transaction-capable Store
call. A replica permits eight inspections and four commands; each organization
permits two inspections and one command. Excess returns exactly HTTP429,
`admission_overloaded`, and `Retry-After: 1`. A request never waits for an API
allowance. Accepted responses still require durable DB acceptance. Unavailable or
ambiguous mutation responses are reconciled using the original operation and
idempotency identity; there is no in-memory acceptance fallback.

The existing command and activation loops drain at most 32 claim attempts with
at most eight simultaneous starts. Every claim retains its own lease, start
reconciliation, acknowledgment and deadline. Eligible tenant selection seeks
past the last tenant and wraps, using indexed bounded queries. Empty/partial
drains back off 250ms. Nothing creates a process, broker, timer daemon or heartbeat
per dormant identity.

Retention, artifact publication, runtime cleanup, model accounting and activation
reconciliation have independent loops and three-second call contexts. A blocked
lane cannot consume another lane's deadline. Runtime cleanup also filters the
persisted owning cell and routing generation. The maintenance role shares its
single counted SQL pool across those bounded lanes.

## Immutable queue provenance and successful capacity waits

Activation intents contain `SchedulingVersion: 1`, sealed and stored before
delivery. Domain activation/decision/action IDs do not change. Outbox commands
record scheduling version 1 in `command_scheduling` when PostgreSQL accepts them.
Delivery, `AgentActivationScheduled` and `CommandWorkflow` refuse an intent
without version 1. Start and lost-start Describe reconciliation require the exact
control queue, workflow type and original memo.

A process-wide nonblocking gate limits execution/gateway work to four activities
per organization, including already-active retained workflows. Denial performs
only a bounded read of existing run/step/operation authority and returns promptly;
it never waits for a tenant permit inside an execution slot. One denial takes some
seconds: it ends a gateway call that is at its deadline. New scheduled
activities return a successful busy envelope. A step at its deadline gives an error in
its place, so the tries of the activity wait for a place. The workflow waits on a durable
one-second timer, bounded by the original persisted run/step grant and any
accepted useful phase deadline. There is no hidden five-minute scheduling cap.

The independent scheduling checkpoint retains its first wait origin and deadline
through Continue-as-New. Scheduling waits do not increment unknown observations,
spend provider attempts, create a new paid identity, reset phase deadlines, or
relax existing progress phase-transition checks. Histories remain bounded by 128
observations or 16 decisions per run.

A scheduling wait represents one uninterrupted capacity-denial episode. A valid
admitted provider observation (including Unknown) ends that episode without
resetting provider uncertainty or phase clocks. A later denial starts a new
wait bounded by the then-current accepted grant. Consecutive Busy observations
and Continue-as-New preserve the original episode origin and deadline.
