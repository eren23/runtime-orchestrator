# Control and agent API

The API is versioned under `/v1`. Every request except health checks requires an authenticated principal. Organization and role come from the server's credential directory; a caller cannot select an organization using headers or JSON. IDs are bounded to 128 bytes. List/event pages are bounded to 100 items. Inline command payloads are bounded to 64 KiB and whole requests to 128 KiB.

## Requests

| Method and path | Input | Result |
|---|---|---|
| POST `/v1/experiments` | `{ "id": "demo", "budget": { "tokens": 1000, "micros": 100000 } }` | 201 experiment. An identical repeat returns the stored experiment with 201. |
| GET `/v1/experiments?limit=20&cursor=...` | Opaque cursor from previous response | `{ "experiments": [...], "next_cursor": "..." }` |
| GET `/v1/experiments/demo` | — | Experiment |
| POST `/v1/experiments/demo/commands` | Command below | 202 receipt |
| GET `/v1/experiments/demo/operations/op-1` | — | Current receipt |
| GET `/v1/experiments/demo/events?limit=20&cursor=...` | Opaque cursor | `{ "events": [...], "next_cursor": "..." }` |
| GET `/healthz` | — | Process liveness |
| GET `/readyz` | — | Database readiness. The check has a bound of 2 s. |

```json
{
  "operation_id": "op-1",
  "idempotency_key": "request-1",
  "kind": "update",
  "expected_revision": 1,
  "payload": {"schema_version": 1, "type": "policy.patch", "pause_new_admission": true}
}
```

Kinds are `update`, `cancel`, `revoke` and `close_for_retention`. The store refuses `pin_evidence` as invalid. A reader can inspect. An operator can update and cancel. An administrator can also create, revoke and close a run for retention. New `update` commands require a strict typed policy patch. Empty/opaque dictionaries and unsupported configuration are rejected. Policy takes authority in the acceptance transaction; control-workflow completion does not prove every agent or runtime observed it.

An experiment exposes `id`, `revision`, `fenced`, `limit`, `reserved`, and `used`. Each budget contains integer `tokens` and monetary `micros`; zero means a zero cap. A receipt exposes `operation_id`, `revision`, `state` (`accepted`, `applied`, `completed`) and `policy_effect` (`policy/v1`, `fence`, historical `legacy/no-policy-effect`, or the retention dispositions below). Events expose essential metadata, not raw command content.

## Retry and cancellation

Choose the operation ID and idempotency key before sending. On timeout, query that operation or retry the exact same command. Reusing either identity with changed input is a conflict. A duplicate submission returns its original acceptance receipt; use the operation lookup for current progress. Do not generate a new identity automatically after an uncertain response.

For a create, the experiment ID is the idempotency identity. An identical create returns the stored experiment in its current state. Two administrators of one organization that send the same create get the same experiment.

A create with the same ID and a changed budget or changed limits is a conflict. A create with a calibration unit has no replay, and a run after its retention close has none. A run with another cell route or an older recovery scope has none. Each of these repeats is a conflict. An organization at its identity ceiling gets 429 `exhausted` for these repeats, and not the conflict.

`accepted` means the receipt, authority revision and progression intent committed atomically. Ordinary control commands use the delivery outbox; retention commands use bounded local maintenance. A cancel/revoke fence commits at acceptance and prevents new effect admission/dispatch. An already dispatched external call can finish. Control-command processing does not prove physical termination or execution-pool policy application. Those need separately qualified observations.

Unknown effect outcomes keep their entire reservation until definitive reconciliation. A network timeout is neither failure settlement nor evidence that a resource stopped billing. Mutation HTTP 5xx responses, including 502/503/504, also leave acceptance unknown: the transaction or an intermediary may have lost the committed reply. Reconcile the original identity or explicitly replay its identical bytes. Definitive pre-admission 4xx responses remain rejections; GET 5xx is a read/service failure.

A mutating request with no reply has an unknown outcome. The server does not cancel a commit when the client goes away, so the write can become durable later. While commits wait for a synchronous standby, a retry can get 429 `admission_overloaded` or 503. Send the same request again after such an answer.

## Errors and credentials

```json
{"error":{"code":"conflict","message":"conflict"}}
```

Codes and HTTP status: `invalid` 400, `unauthenticated` 401, `denied` 403, `not_found` 404, `conflict` and `content_unavailable` 409, `content_expired` 410, `exhausted` 429, `unavailable` 503. Error text is deliberately generic; clients should branch on the code.

Development bearer credentials are explicit opt-in and scoped server-side. OIDC binds one HTTPS issuer and dedicated API audience to a server-managed subject-to-organization/role map. The current verifier accepts signed OIDC ID tokens for that audience; it is not a general opaque OAuth access-token verifier. Token-provided organization and role claims do not confer authority. Production authentication deployment, key rotation and revocation remain qualification work.

Never put bearer credentials in URLs, diagnostic logs or persistent browser storage. Use TLS for any non-local transport. Cursor scoping prevents accidental cross-run pagination; cursors are not credentials.

## Typed live policy

Read current authoritative policy through `GET /v1/experiments/{id}/policy`. A patch uses `schema_version:1`, `type:"policy.patch"` and at least one supported dimension: `pause_new_admission`, a nonempty partial `limits` object, or one existing same-run `agent` policy. Use the current expected revision and a fresh operation identity for a new change; exact retries retain their original acceptance.

```json
{"schema_version":1,"type":"policy.patch","agent":{"id":"a","role":"observer","recipients":[],"disabled":false}}
```

Behavioral role `worker` permits message/artifact/finish; `observer` permits artifact/finish. An empty recipient list denies outgoing messages. The creation default is all same-run recipients; a patch supplies an explicit bounded replacement list. The list can name an agent that the run does not have yet. A message to an agent that the run does not have fails with `recipient_missing`. Behavioral roles do not change human Reader/Operator/Admin membership.

Pause denies fresh registrations, external events, retries and allocation/effect reservation admission. Already admitted bounded steps retain their grant, and allowed recorded results may finish. A step in a sandbox is admitted when the service reserves its cost. It then goes on to its decision, and its time limit does not stop during the pause. A step for a sandbox that has no reservation waits for the resume. The result of a gateway call that started before the pause goes to its recipient. A gateway call that did not start waits for the resume. Internally generated input can remain durable and held; resume makes indexed wakeups eligible without scanning dormant agents. A delayed old close cannot clear a resumed generation. Cancel/revoke remains irreversible.

A pause is not an emergency stop. After a pause, a sandbox can run until the provisioning time and the step time of its pool are over, and the messages, the artifacts and the finish of its step still go out. To stop the running steps, cancel the run.

Live limits remain inside the immutable creation ceiling. Lowering cumulative limits does not reset use or erase reservations: remaining allowance clamps at zero. Previously admitted grants keep their byte/fanout/deadline bounds; new work uses current limits. Monetary-cap editing, program replacement and cell ownership migration are unsupported.

A step keeps the policy revision of its input. The service compares that revision with the run revision at three points:
before each sandbox effect, before the decision record and before a model operation.
When the two differ, the service reads the commands after the input revision, at most 32 of them.
The step keeps its authority only when each of these commands is a policy patch.
Each patch must be for another agent, for the run limits, or for a pause or a resume.

Each of these cases makes the step stale:

- a patch for the agent of the step
- a cancel, a revoke or a retention command
- a revision with no command
- more than 32 commands

The service refuses the decision of a stale step with `policy changed`, and it denies a stale model operation.
Each effect also reads the current policy of its agent. A disabled agent or a removed route thus stops at its next effect.

The duration limit `duration_seconds` is a budget of clock time from the create request of the run. The time of an outage of the database or of Temporal counts in it. The service gives no time credit. An agent in a blocked state at the end of the limit stays blocked. The retry operation refuses that agent.

An agent reports current `policy_revision` separately from `observed_policy_revision`. The latter advances only at a real execution/dispatch boundary; an untouched dormant agent remains unobserved. A logical `held` status does not describe physical CPU activity or termination. Non-pause blocked states other than `progression_failed` require the explicit retry operation after their cause is resolved. Cancelling or revoking a paused run lets its existing pending/held activation drain through the fence to a terminal disposition without evaluating another step or releasing unknown liability. An unfenced pause still requires explicit resume.

A block with the reason `progression_failed` gets a bounded automatic retry from the maintenance loop. The loop sends the retry operation with the identity `auto-retry-<generation>`, 0 to about 35 seconds after the block. Each maintenance process handles one block in 2 seconds, so many blocks take longer. An agent gets one automatic retry for each such block, and at most three for the life of its run. The retry operation keeps each of its refusals. It refuses an OCI agent when an attempt for the current step exists, because a retry can then run the same step two times. An OCI agent that is blocked between two steps, for example during a model call, gets the retry.

A refusal ends the automatic path for that block. A recovery hold, a fence and an ended duration limit each give a refusal. A conflict does not end it. When the revision of the run changes between the read of the loop and its retry, the loop reads again after 30 seconds. A pause also does not end it. The automatic retry then waits for the resume. The explicit retry operation stays available.

A client retry cannot use an operation ID or an idempotency key that starts with `auto-retry-`. The API refuses it with status 400.


## Public agent execution

`scripted/v1` is a trusted bounded development driver. It can copy an event into state and propose messages, immutable artifacts or finish. It has no shell, model or arbitrary-code execution. Registering an agent leaves it dormant; a separately accepted event activates it.

All paths below start with `/v1/experiments/{run}` and require the authenticated run scope:

| Method and suffix | Purpose |
|---|---|
| POST `/agents` | Register a versioned program and initial state with operation ID, idempotency key and expected revision |
| GET `/agents?limit=20&cursor=...` | Bounded metadata catalog; next cursor is the last agent ID |
| GET `/agents/{agent}` | Current logical status, state, policy and observed revision |
| POST `/agents/{agent}/events` | Accept one versioned event with stable event ID and expected revision |
| POST `/agents/{agent}/retry` | Explicit or bounded automatic recovery of a proven blocked activation with expected generation; cannot undo cancellation or finish |
| GET `/agents/{agent}/decisions` | Bounded decision metadata page |
| GET `/agents/{agent}/decisions/{decision}` | Explicit snake_case input/output projection |
| GET `/agents/{agent}/actions` | Bounded action metadata page |
| GET `/agents/{agent}/actions/{action}` | Recorded proposal and delivery disposition |
| GET `/agents/{agent}/runtime-attempts` | Bounded runtime attempts, exposure and cleanup observations; use returned cursor |
| GET `/agents/{agent}/runtime-attempts/{decision}` | One runtime attempt by decision identity |
| GET `/agents/{agent}/gateway-attempts` | Bounded recorded gateway attempts; use returned cursor |
| GET `/agents/{agent}/gateway-attempts/{action}` | One gateway attempt by action identity |
| GET `/artifacts/{artifact}` | Scoped base64 bytes, SHA-256, size and metadata |
| GET `/execution-limits` | Current limits, creation ceiling and derived aggregate bounds |
| GET `/execution-pools` | Configured pool capabilities and admission disposition |

A registration supplies `version:1`, `operation_id`, `idempotency_key`, `expected_revision`, `agent_id`, `program` and `initial_state`. The server computes `program_digest`; retain the returned value instead of reproducing another language's JSON serializer. Event input supplies `version:1`, `event_id`, `expected_revision`, `kind` and `data`. Exact accepted event value bytes matter for retry identity. Preserve the original request when replaying an uncertain submission.

Registration/event receipts use explicit namespaces and reconcile by replaying the same POST. The control `/operations/{id}` route does not serve those receipts. Decision/action IDs come from the service, remain stable across retries, and are scoped to the authenticated run and agent. List results omit full programs, saved state and raw content.

Public detail responses use snake_case; internal journal and workflow encodings are independent. A decision contains `decision_id`, `cursor`, `input` and `output`; output contains saved `state` and proposed `actions`. An action detail contains `sequence`, `action_id`, `decision_id`, `status`, `reason` and `proposal`. Nested artifact metadata contains `artifact_id`, `sha256` and `size`. Displayed JSON preserves semantic values, not original whitespace; artifact content is explicitly byte encoded and independently hashable.

Artifacts are bounded JSON responses with base64 `content`, not executable same-origin documents. Verify length and SHA-256 before using the bytes. The server stores those immutable bytes in PostgreSQL. An older version had an S3 artifact store, which is removed.

Startup refuses a database that the removed store bound. The read path refuses an old artifact of that store with a content-unavailable error. Decision and action details hide the content of an artifact that the store did not publish. A missing or corrupt artifact returns an error, never a replacement upload or fabricated empty content.

## Runtime and gateway boundary

`oci-step/v1` selects an operator-configured execution pool, profile and immutable program image. Placement must match the declared capability; clients cannot submit an arbitrary runtime URL or pod specification. The service records one attempt before allocation and its retained result before committing a decision. Agent retry cannot authorize another OCI execution when an attempt for the current step exists.

A pool with `"start": "pool"` and `"pool_size"` (1 to 8) keeps that number of idle pods ready (table `pool_pods`). An idle pod has a pool binding: no organization, run or agent, and a random pod ID as its attempt and input digest. Its key is HMAC(master key, pod ID). The admission of an attempt claims one ready pod in its transaction: the claim deletes the row, and the placement of the attempt gets the field `Pod`. The runner operation `Bind` then gives the step binding and the input digest to the idle runner one time; another binding gets 409. An idle runner refuses Execute. Each pod serves one step and is then deleted, as a fresh pod. An idle pod that is not claimed in 120 s, or not ready in the provision time of its pool, is deleted. Three pods in a row that do not get ready pause the refill of the pool for 5 min (table `pool_refill`, with the reason). With no `start`, or `"start": "fresh"`, nothing changes. The rows of a removed pool are cleaned up with a configured provider whose configuration digest is the stored provider binding. Thus, before a change of the Kubernetes configuration (argv, runtime class, pod policy, namespace), first replace the pools that use `"start": "pool"` with new pool IDs under the old configuration, and let the lane remove the old rows. A row with no matching provider keeps its slot and gets the reason `denied`. The cleanup of an attempt also needs its pool ID in the configuration, and with no such ID the attempt keeps its slot and its reservation. Thus keep an old pool ID configured until each of its attempts has its cleanup confirmed, also when a change from `"start": "pool"` to `"start": "warm"` gives the pool a new ID.

A pool with `"start": "warm"` and `"pool_size"` (1 to 8) also keeps idle pods ready, with the same rows and limits. It needs `"step_version": 2`. The kernel refuses another version, because only the runner of version 2 has the capability `CHOWN`, which it needs to empty `/dev/shm`. An older kernel accepted a warm pool with version 0. Before the upgrade, replace that pool with a new pool ID, and wait until each of its attempts has its cleanup confirmed. The program image contains the runner, so a warm pool also needs an image with the runner of this release. The kernel cannot detect an older runner. Its pod lives for 600 s (`WarmSeconds`), and its runner can bind again. The first step of an agent claims a ready pod. Then the step stores its result. If the kernel accepts the result and the run is not fenced or paused, the pod stays with the agent. Two cases leave an idle pod that no step can claim while the run stays paused or the agent stays blocked. One is a pause of the run after the kernel writes the token. The other is a block of the agent before the kernel writes it. The pod ends with its token, at most 120 s later. The token row in `warm_pods` (org, run, agent) lets the next step of that agent take the pod for 120 s. The claim deletes the token in the admission transaction. It moves the slot from the step before to the new attempt. Then `Bind` gives the new step binding to the runner. The runner accepts it only for the same organization, run and agent. It also needs the final record of the step before and no program that runs. It refuses a step that had the binding before. Before each new binding, it ends each process that the step before left and empties `/dev/shm`.

Each step keeps its own attempt, reservation and step key. No pod moves to another agent or another run. These events end the pod with the cleanup of a fresh pod: a result that the kernel does not accept, a fence, a block of the agent, the idle limit, or less pod life than one step. A step that gave its pod to a later step waits for the end of the pod. Then it copies the confirmed termination of the pod with its own binding. It checks this receipt as its exact termination and settles its maximum. The launcher clears `/work` before each step, so no file of a program stays.

Gateway actions reference configured targets and explicit use grants. Reservation and dispatch recheck current authority; an uncertain response retains liability and uses the same effect identity for supported reconciliation. A completed logical action, collected program result or accepted cancellation is not evidence that the provider stopped running or billing.

Runtime/gateway attempt projections expose scoped identities, disposition, result presence/digest, held and settled exposure, cleanup and retry exhaustion. They omit transport credentials, private endpoints and raw program inputs/results. Action detail also reports artifact publication state and held/staged occupancy. Use the API or SDK to follow a stable decision/action identity through uncertainty; these records are not independent physical-provider observations.

The optional `reserved_maximum_estimate` mode consumes the full reserved allowance only after recorded termination and required cleanup. It reports its settlement kind/source and keeps `billing_final=false`; this is not a final cloud invoice or invoice ceiling. Without an explicitly supported settlement mode, unknown exposure remains held. A model operation with no provider ID ends only through the operator command `model_settle_maximum`. Its gateway attempt then reports the settlement kind `model_reserved_maximum` and keeps `billing_final=false`. This kind is not `reserved_maximum_estimate`: it has no recorded termination, and its settled usage is the model reservation of the operation, not the held exposure of the action. A sent tool call of progress version 1 with no result after its deadline ends only through the operator command `gateway_settle_maximum`. Its attempt then reports the settlement kind `gateway_reserved_maximum`, with the full reservation of the action as the cost.

## Retention and replay availability

An administrator submits `close_for_retention` through the existing commands route. The command has the usual stable identities, the expected revision and exactly `{"version":1}` as payload. Inspect progress through the operation receipt and `GET /v1/experiments/{run}/retention`.

Closure requires a fenced, quiescent experiment with no unresolved effects, execution cleanup or artifact publication. Acceptance freezes fresh work and starts bounded evidence preparation. It does not prove physical termination. The close releases the reservation of a gateway call that a crash left before its request, because a cancelled run cannot send it any more. A call that can have been sent keeps its reservation, and the close is refused. A call from before a recovery hold also keeps it, because the database can have lost the record of the request. The receipt reports `retention/closing` until the preparation completes. Then the store records `closed_at`, writes an expiry time 30 days later and reports `retention/closed`. A closed run cannot reopen.

There are no evidence pins and no expiry worker. The store and the Python SDK refuse `pin_evidence` as invalid. No code acts on the expiry time, so a closed run stays in the phase `closed`.

Status reports `phase`, `closed_at`, `replay_available`, its reason and `cleanup_pending`. `replay_available` is true only for a closed run. `expires_at` and `checked_at` stay null, and `pin_state` is always `none`. New private decision journals use a bounded versioned byte encoding for state, event and message values (including embedded program values); exact internal replay rejects whitespace-only changes under an existing decision identity. The unchanged SQL input/output caps and admitted output allowance apply to the encoded record. Public HTTP JSON remains a semantic display projection. Availability is verified as of that observation; it is not continuous monitoring. Missing or corrupt evidence never causes fresh execution to reconstruct it. Unknown storage occupancy stays charged.

Legacy journals retain only their recorded normalized JSON. Their original bytes cannot be reconstructed: integrity-checked inspection remains available, but exact execution replay fails closed and status reports `legacy_bytes_unavailable`. Migration versions mutable verification progress as well as its result: it invalidates every older cursor once, fences old claims, and uses the existing bounded verifier from the beginning. Repeated migration preserves current-version progress and exhausted retries; it does not rewrite historical decision rows or retention manifests. Missing exact evidence never authorizes another runtime/gateway invocation.

The retention status names its scope `application_sql_s3`. There is no S3 artifact store, so this scope covers only application SQL rows. Temporal histories, runner-owned files, backups and external logs have separate owners and retention policies. Closure does not erase those copies.

## Clients and console

`GET /v1/me` returns server-derived `organization_id`, `subject` and `role`. Browser clients must not infer authority from decoded token claims. The Python SDK preserves large integers; the console preserves unsafe integer values as strings for display and refuses unsafe numeric mutation inputs.

The server exposes the API without console assets. The console source remains for the build and the Linux test suite (`campaign/linux_suite.sh`). Bearer credentials remain in memory; logout clears private state. Exact replay preserves the original command identity after an uncertain response. A page reload loses that in-memory command, so retain its operation ID externally when a longer investigation is required.
