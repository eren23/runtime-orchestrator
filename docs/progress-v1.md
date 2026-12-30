# Durable operation progress contract v1

An OCI program runs only on progress version 1. A scripted program can use
version 0 or version 1. The plane starts with a fresh database, so no retained
activations or histories of older versions exist.

## Selecting the contract

New agent registrations can set `progress_version: 1`. Absence or zero selects the
legacy terminal contract. The accepted registration bytes are immutable. A second
registration for the same agent cannot change this choice, even with a different
operation/idempotency key.

When creating an activation, PostgreSQL reads the version from the immutable
registration and includes it in the sealed activation intent. The domain workflow,
decision, action and attempt IDs retain their existing derivation. The activation
seal binds the progress version. Delivery and reconciliation verify both the
recorded intent/memo and the matching workflow type. Delivery starts
`AgentActivationScheduled` with the activation and a nil `ProgressCheckpoint`
argument. Delivery refuses an intent without `SchedulingVersion: 1`. The
workflow keeps the accepted progress version and phase contract.
[control-capacity.md](control-capacity.md) describes the local scheduling waits.

No schema column is added to manifest-covered rows. Existing JSON fields, default
encodings and stored byte supplements remain unchanged. Newly added fields on
legacy envelopes use omission for their zero value.

## Activities and workflow continuation

`execution.ProgressStore` supplies `DispatchActionProgress` and
`RemoteStepProgress`. The activities `ExecutionDispatchScheduled` and
`ExecutionDecideScheduled` return a `ScheduledResult` that contains a
`runtimewire.Progress`. Its version is 1 and its
state is `waiting_capacity`, `provisioning`, `running`, `completed`, `failed`, or
`unknown`. Pending states are successful activity observations. They do not
consume activity retries or become `ErrExhausted`.

The workflow sleeps with durable intervals of 1, 2, 4 and then 5 seconds, clipped
to the original phase deadline. In the execution phase, when the interval does not
fit before the deadline, the workflow waits half of the remaining time while 200 ms
or more remain. Errors still use the bounded activity error retry
policy. Eight unknown observations block progression while preserving ownership
and liability. A model gateway reports no unknown observation before the deadline,
so this limit applies to steps and to the other gateways. Cancellation uses the
existing disconnected block activity.

A workflow run performs at most 128 progress observations or 16 decisions before
Continue-as-New. The versioned checkpoint carries dispatch/decide stage, exact
pending `StepInput` byte supplements, capped backoff position, unknown count,
phase, deadline and admitted-start witness. Continuation does not call
`ExecutionBlock`, create a new intent, reread a different input, or reset an
operation. The continuation argument is separate from the immutable activation.

Same-phase deadlines and start witnesses cannot change. The one exception is the next
gateway call of a decision. Each gateway observation names its call in `Operation`, and
only an observation with a new name can have a different deadline. A delayed observation can
advance provisioning to execution only with a persisted child start before the
original provisioning deadline and a bounded child deadline. The continuation
validates its version, stage, activation identity, byte supplements and counters.

## OCI profile and runner

Each immutable pool profile must set `progress_version: 1`,
`provisioning_seconds` in 1..60 and `deadline_seconds` in 1..15.
`deadline_seconds` bounds the child execution phase. The orchestrator refuses
a pool with no progress version at startup, because the OCI steps of progress
version 0 are removed.

Admission persists the provisioning deadline and latest total useful deadline in
the placement, capped by the existing immutable configured step/run grant. The
normal default/reference grant is 600 seconds; an explicitly configured different
duration remains authoritative. Execute ownership CAS persists the actual child
start and deadline on the original object before any Execute request. Retries and
worker replacements reuse those bytes.

The quoted maximum exposure must cover provisioning, child execution, and cleanup
observations. `Pool.ExposureSeconds()` includes startup + child + the existing
30-second cleanup allowance (105 seconds for the 60/15 profile). The provider pod
lifetime uses this allowance. The existing maximum reservation remains held until
termination/accounting evidence, including after useful work expires; this is not
a guarantee that provider cleanup or final billing ends within that allowance.

Runner requests carry `ProgressVersion: 1` on the existing signed operation
endpoints. Execute persists its admission and returns `running` promptly. Only
the current server's live child for the exact admitted request can report running.
Accepted state opened by another server is unknown and cannot authorize another
launch. Boot ID, incarnation, physical UID, logical UID, digest and deadline remain
bound. Cancellation does not claim termination; output arriving after cancellation
is not published. Zero-version runner requests retain terminal transport behavior.

Provider Create/Execute ownership stays once-only. Staged readiness can return a
bound pending Sandbox/Pod before IP/container readiness; known UID, generation and
container identities cannot be replaced. A ready v1 object requires BootID and
execution identity. The next observation reconciles the original provider object
and calls GetResult after Execute ownership has been taken.

## Gateway transport

Protected runtime configuration includes `Gateways[].ProgressVersion: 1`, for both
catalog-only and execution roles. The immutable gateway catalog persists this
version. A registration and target must agree on their contract. Existing target
IDs cannot silently change configuration; use a new immutable identity/revision.

`GatewayProgressTransport` adds `InvokeProgress` and `LookupProgress`.
`GatewayHTTP` uses `/v2/Invoke` and `/v2/Lookup`; the legacy `/Invoke` and `/Lookup`
remain terminal-only. The progress request carries the exact original key, digest,
proposal, version and persisted deadline. The response is a `GatewayProgress`
envelope containing `Progress` and `Result`. Every observation binds the key,
digest and original deadline. Completed responses additionally validate exact
response bytes, digest and usage.
Gateway observations use the canonical phase `gateway`, including locally
synthesized unknown outcomes after transport errors. An omitted phase in an early
v1 response or dispatch checkpoint means that same phase; it does not change the
original deadline or unknown budget. OCI phases and execution-start witnesses are
invalid gateway responses. The compatibility rule applies only to dispatch
progress, leaving OCI phase-transition checks intact.

Transport calls have a five-second ceiling and also respect an earlier original
operation deadline. Only the original reservation/dispatch CAS selects Invoke;
later observations select Lookup. A missing response, unknown observation, timeout
or worker replacement never authorizes another Invoke. Cancellation fences late
result delivery while retaining accounting. No provider SDK, arbitrary input
materialization or credential exposure is added.

The deadline has a different effect for the two types of gateway:

- **Model gateway.** Its transport has an accounting lookup. The recipient gets one
  event for each call, also for a call with no reply at its deadline
  ([model-v1.md](model-v1.md#the-event-of-a-call)).
- **Other gateways.** A result after the deadline is not delivered. If a worker stops
  during a call and the lookup does not find the result, the agent becomes blocked.

A worker with no free place also ends a call at its deadline, because the end needs only
the database. The next call of the decision waits for a place.

## Evidence scope

Tests use real local PostgreSQL and Temporal plus bounded HTTP/provider/runner
fixtures. They exercise six-second startup, six-second child work and six-second
gateway completion, worker replacement, retained-history replay, exact bytes,
reservations, pending identities, deadlines and cancellation. The 128-observation
continuation uses the SDK virtual-time environment and decodes actual continuation
payloads; a ten-minute real-time continuation soak was intentionally not run.
These results do not qualify a real OCI image, Kubernetes cluster, isolation
profile, cloud provider, model service or production capacity.
