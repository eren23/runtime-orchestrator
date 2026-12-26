# Adversarial test matrix

Scenario specification, first drafted 2026-10-25. These schedules prescribe evidence; their presence does not mean every variant has been executed. See [qualification status](qualification.md) for the executed evidence. Basis: `docs/design.md`, `docs/scenarios.md`, `docs/evidence-format.md`, and the generation-based activation contract in `docs/agent-activation.md`. Table names below describe conceptual records. This is a bounded falsification plan for the public execution bridge, not a capacity campaign.

## Implemented evidence and its limits

| Scenarios | Executed witnesses | Scope limit |
|---|---|---|
| M01–M02 | Real public two-agent flow, lost accepted replies, transaction rollback and concurrent duplicate identities | No external model or sandbox required |
| M03–M04 | Both idle/append lock orders, old-generation replay, lost start reply and stale lease acknowledgment | Simulated missing history is not actual Temporal retention expiry |
| M05–M06 | Owned worker subprocess SIGKILL, replacement recovery and two real Continue-as-New transitions | No server/node crash or crash at every possible micro-boundary |
| M07–M10 | Cancellation before dispatch, reciprocal-message locking, finite loops/limits and scoped API denial controls | No throughput, physical isolation or provider termination claim |
| M11–M12 | Artifact integrity/rollback, versioned storage fault fixtures, terminal and uncertain activation recovery | Named object-store and runtime providers remain unqualified |
| First cloud campaign, 2026-11-12 and 2026-11-13 | A program under gVisor through the product path on K3s, denial for a second organization, cancel before dispatch, a worker loss with a held outcome, cleanup with a provider inventory, and seven fault drills on three control hosts | Harness profile with `authenticity: unverified`. No gateway, no model call, no capacity. Two drills fail, and one drill fails on the primary host ([Fault drills](qualification.md#fault-drills)) |
| Fix work and second cloud campaign, 2026-11-13 | The Go suites on Linux as root, two builds of each image, the plane of one K3s node as rendered, the sandbox scenarios of three fixes, and five outage drills under load against one Postgres server | Harness profile with `authenticity: unverified`. No HA plane, no failover, no partition between hosts, no host loss. The fixes of the first campaign have no HA proof |

Later increments add live-policy, runtime, storage and retention witnesses. This table summarizes executed subsets; the detailed schedules below remain the reference for future coverage and qualification.

## Priority and execution discipline

All M scenarios below are merge gates for the contract of the scripted execution bridge. Run M01–M06 first because they target acknowledged-work loss and duplicate progression. The remaining gates qualify authority, boundedness and public isolation. Parameterized subcases should reuse small fixtures: two tenants, two cells, two or three agents, 1–8 ordinary inputs, small artifacts and a deliberately low rollover threshold. The loop case needs at most 12 committed decisions. No randomized sleeps, large local populations or unrestricted stress runs.

Use explicit injected transport/activity barriers at a named commit boundary. Record that the barrier was reached, the database transaction committed, and the intended reply/process failure occurred. Release barriers with cancellation-aware channels and bounded deadlines. Do not infer a crash from a new client connection. For real worker restart evidence, witness worker process identity before/after and loss of the old process; recreating an in-memory worker object qualifies only that narrower fault. Set finite activity retry/timeouts and DB lock/statement deadlines. Suggested scenario wall deadline: 60 seconds; restart/rollover: 120 seconds. Deadline expiry is a liveness failure only if prerequisites, fault and runnable recovery path were witnessed; otherwise inconclusive with reason.

Independent witnesses:

- A separate PostgreSQL connection reads committed receipts, inbox sequences, activation identities/tombstones, state/cursor, decisions/actions, delivery records, counters and scoped artifact metadata. An assertion against the writer's return value is insufficient.
- Temporal history/Describe through a separate client confirms exact workflow/run chain, accepted starts, activity retries and rollover. A mock SDK call count does not establish durable acceptance.
- Public authenticated HTTP observes receipt reconciliation, bounded projections and retrieved artifact bytes; a test-computed SHA-256 and length are compared with committed metadata. Public acceptance alone does not establish execution.
- Test fault-controller timestamps and barrier observations establish ordering. A history event, SQL snapshot or provider observation supports only its own fact; none substitutes for the others.

Before creating any resource, register unconditional cleanup. Keep exact schema/database namespace, tenant/run/agent IDs, workflow IDs/run chains, task queues and child process identities in a fixture ledger. On every exit, including the first assertion failure: release barriers; cancel test clients/dispatchers; stop owned workers; stop exact owned workflow chains and confirm terminal state; only then remove exact owned DB fixtures and verify absence. Use a fresh cleanup context with its own deadline, not the failed test context. Do not delete shared services, namespaces or unrelated workflows. Capture bounded failure evidence before deletion. If ownership cannot be verified, leave the resource pending and report it. Functional verdict and cleanup verdict are independent. One deliberate assertion-failure harness test must demonstrate that this finalizer actually runs, rather than relying on a cleanup function's existence.

## Minimal merge-blocking scenarios

### M01 — Public two-agent path and atomic acceptance

**Intent/preconditions:** authenticated operator creates A (message to B) and B (artifact then finish), with real HTTP, PostgreSQL and Temporal. Both are dormant after registration unless the registration contract explicitly includes an initial event.

**Action/fault:** baseline activation; then isolated variants drop the registration/event HTTP response only after durable acceptance, and abort the acceptance transaction before commit. Retry with identical operation, event ID and payload. Register response-loss proxy controls before issuing the request.

**Witness/invariant:** independent SQL links receipt → inbox → activation/wakeup → A decision/action → one B inbox → B decision/artifact. HTTP returns the same logical receipt on retry. Observe exact artifact bytes/digest, explicit finish status, and no workflow for merely dormant registration. A precommit abort leaves neither accepted receipt nor partial registration/inbox/wakeup. A committed lost reply leaves the complete atomic bundle and eventual progress. Do not insist a coalesced inbox entry has its own wakeup; it may belong to the existing activation.

**Positive control/deadline/cleanup:** clean baseline must execute; 60 seconds; fixture finalizer. Distinguish SDK-only invocation from the required public HTTP path.

### M02 — Duplicate identities with changed contents

**Action/fault:** two concurrent identical event submissions, followed by reuse of that event ID with changed input; separately reuse registration operation with changed program/version/initial state and event operation with a changed target/input. Exercise the documented operation namespace against an existing control receipt. Repeat a delivered action identity with changed recipient/content through the internal dispatch test seam.

**Witness/invariant:** same identity/same contents yields one durable logical input/decision/action charge; changed accepted contents produce conflict and leave original immutable content, destination, receipt and counters unchanged. Distinct valid identities progress normally. Scope collisions in another tenant/run cannot resolve to the original receipt. Preserve the originally accepted request for comparison; do not accidentally compare only the normalized executable subset and ignore changed fields.

**Controls/deadline/cleanup:** a new valid ID and authorized same-scope receipt read succeed; 60 seconds; fixture finalizer. JSON whitespace/key-order equivalence is governed by the documented digest contract; do not invent a byte-equivalence requirement if canonicalization is explicit.

### M03 — Idle close serialization, ABA and late delivery

**Action/fault:** deterministically arrange both row-lock orders: (a) append commits before FinishIfIdle's final locked check; (b) FinishIfIdle closes before append acquires that lock. Then lose N's successful close reply, append to create N+1, retry N's close while N+1 is held active. Finally deliver a late N start/progression request with its original identity, once with retained Temporal history and once using a seam that makes service history unavailable to the start reconciler.

**Witness/invariant:** (a) N continues; (b) append creates one durable N+1; each accepted input progresses exactly once. Retried close returns N's stored terminal result, never clears N+1 or advances its cursor. Late N cannot write new decisions/state or dispatch fresh work. A later fresh input still activates normally. Tombstone remains authoritative even when Temporal cannot supply retained history. Two temporarily overlapping workflow executions are permitted; two generations progressing the agent are not.

**Controls/deadline/cleanup:** barrier proves which transaction held/acquired the lock; N+1 is released and completes; 120 seconds; fixture finalizer. Simulated missing history proves the DB guard under that condition, not actual Temporal retention expiry.

### M04 — Start reply loss and stale lease acknowledgement

**Action/fault:** Temporal durably accepts the exact activation; lose Start reply and stop dispatcher before acknowledgement. Expire/replace its claim, let replacement reconcile, then deliver old lease's late acknowledgement. Also attempt a mismatched tenant/agent/generation/intent reconciliation and a permanently invalid dispatcher configuration.

**Witness/invariant:** SQL retains recoverable intent until matching service acceptance; history shows the intended identity, with no second logical activation. Replacement claim survives stale ack; mismatched acceptance never clears intent. Already-started handling verifies identity, not just a returned handle. Invalid configuration surfaces terminal bounded sanitized diagnostics instead of endless retry; transient unknown outcomes remain pending/inspectable.

**Controls/deadline/cleanup:** a current valid claim can acknowledge; valid configuration starts a second fixture; 120 seconds; fixture finalizer. Timing must be controlled through lease clock/barriers, not guessed sleeps.

### M05 — Decision commit, delivery commit and lost return values

**Action/fault:** separate variants stop/recreate the real worker after decision/state/cursor/action commit but before action dispatch; lose the successful decision activity return; lose message delivery return after recipient inbox/dedup/wakeup commit; lose artifact publication return after metadata/content commit. Retry with original identities. Include precommit rollback control.

**Witness/invariant:** next state and cursor are never visible without the decision and action intents. Retry yields the recorded decision/result rather than evaluating into a different proposal. Each stable action has one recipient input or immutable artifact; restart drains pending work. No accepted recipient input is orphaned without either current activation ownership or a fresh wakeup. Logical counters do not double-charge. Failed precommit transaction leaves no partial state. A changed replay proposal is rejected or resolves to the original recorded result, never overwrites it.

**Controls/deadline/cleanup:** no-fault equivalent yields matching logical outputs; 120 seconds; fixture finalizer. These local idempotent actions do not qualify reconciliation of non-idempotent external providers or final billing.

### M06 — Continue-as-New carries actual execution identity

**Action/fault:** lower rollover threshold to force at least two real run transitions within one activation. Hold sufficient input pending so idle close cannot end the chain first. Crash/restart around the rollover boundary; retry a pre-rollover event and action after rollover. Separately unit-decode the actual emitted Continue-as-New error/command arguments with the configured converter and invoke the next workflow using those decoded values.

**Witness/invariant:** real history links predecessor/new run IDs and decodes continuation input: same full scope, activation generation, route and intent, bounded payload. SQL cursor and stable decision/action IDs progress without loss or duplication; no new activation generation is allocated solely for rollover. History size is bounded under the configured threshold, allowing documented fixed overhead. SQL, not accumulated in-memory event lists, retains durable dedup state.

**Controls/deadline/cleanup:** identical short flow without rollover gives equivalent outputs; 120 seconds; cleanup follows every owned run in the chain. Unit decoding alone is not real rollover qualification; manually rebuilding expected arguments proves neither.

### M07 — Cancellation and route fencing at both boundaries

**Action/fault:** pause after proposal evaluation before decision commit, then commit cancel/revoke or a test-only route-generation change; separately pause after a decision is recorded before message/artifact dispatch, commit the fence, then release. Repeat with dispatch admitted before cancellation to witness the other legal transaction order. Two cells use distinct queues; try a valid scoped activation on the wrong/stale cell.

**Witness/invariant:** stale uncommitted proposal cannot advance state/cursor. Recorded decision/intents survive cancellation with inspectable blocked/held disposition; no newly admitted message/artifact effect after the authoritative fence. Already admitted effects may finish and must have an observable pre-fence admission order. Stale cell/generation cannot commit progression or actions; current cell progresses a separate valid fixture. Accepted control receipt is not evidence of applied live arbitrary configuration or physical termination.

**Controls/deadline/cleanup:** equivalent unfenced programs publish/deliver successfully; valid route works; 60 seconds; fixture finalizer. Route mutation is a test fixture, not a supported public ownership-handoff claim. If route changes cannot be represented safely, explicitly report that unsupported subcase rather than silently skip it.

### M08 — Simultaneous cross-messages and bounded lock recovery

**Action/fault:** A and B each have one committed outbound action to the other. Start both dispatch transactions behind a common barrier; where available pause after their first scoped lock to force opposite acquisition pressure. Include concurrent duplicate delivery of one action. Run two deterministic release orders, not a probabilistic stress loop.

**Witness/invariant:** both logical deliveries eventually commit once and recipient inputs progress; no cyclic stall or forever-held intent. A PostgreSQL deadlock victim is permissible only with bounded retry, preserved intent and eventual completion. Independent SQL samples record involved locks/transaction outcome and delivered inbox IDs; finite statement timeout bounds failure. No silent dropped action or double charge. Concurrent unrelated recipients should not require exclusive mutation of one run-wide message counter; one short lock-isolation probe can establish absence of that bottleneck at this boundary, not throughput.

**Controls/deadline/cleanup:** serial delivery succeeds; 60 seconds; release all barriers before stopping processes, fixture finalizer.

### M09 — Durable limits, time expiry and finite loops

**Action/fault:** parameterize small at-limit/over-limit cases for agents, steps, pending inputs, fanout, event/state/action/program/artifact bytes and duration. Use concurrent submissions to contest the final available slot. A↔B loop has a cap of at most 12 decisions; retry one accepted input/delivery. Restart worker near exhaustion. Advance the injected authoritative admission clock past deadline while a recorded action waits; supplement with one short real-time expiry case. Test numeric maxima/overflow with configuration values, not huge allocations.

**Witness/invariant:** held plus consumed capacity never exceeds each documented bound; generated messages are charged, duplicates are not charged as new logical work. Boundary rejection is atomic and inspectable, loop terminates or blocks with an explicit exhaustion reason, no endless retries. Time expiry is checked again before admitting new work; previously admitted work follows documented semantics. Unsupported/zero/negative/excessive limits and opaque update attempts cannot loosen server maxima. Capture counters and outstanding intents before/after restart.

**Controls/deadline/cleanup:** valid just-below/exact-limit payload succeeds where boundary is inclusive; short flow before expiry completes; 120 seconds total per case group; fixture finalizer. Injected clock qualifies admission logic; it does not prove scheduler precision or physical termination on deadline.

### M10 — Tenant, role, cursor and DTO leakage

**Action/fault:** tenant B guesses A's run/agent/operation/decision/artifact IDs across every execution route, including reads, mutation targets and paginated/cursor variants. Reader attempts operator mutations. Submit body tenant spoofing, unknown fields, duplicate/trailing JSON, oversized bounded input, unsafe IDs and unsupported action/program kinds. Probe malformed versus valid foreign IDs without expecting secret existence disclosure.

**Witness/invariant:** consistent documented denial/absence, no foreign bytes/metadata/receipt leakage and no unauthorized committed rows, counters or wakeups. Cursors cannot change tenant/run scope or escape page bounds. Public projections expose safe declared fields, not credentials/private unrelated inputs. Add one private marker in an authorized fixture, trigger one denied read and one validation failure, then inspect bounded captured error/event/diagnostic output for marker leakage; an allowed metadata field must remain visible as a positive control. Unsupported shell/import/URL effects fail before execution; no permissive fallback.

**Controls/deadline/cleanup:** authorized owner calls the same routes with the same IDs and retrieves known marker bytes; reader successfully inspects allowed objects and operator successfully mutates own fixture; 60 seconds; fixture finalizer. An empty fixture or universally broken endpoint cannot pass a denial test. This tests API isolation, not sandbox or network egress isolation.

### M11 — Artifact integrity, immutability and publication scope

**Action/fault:** retrieve known binary bytes including zero/non-UTF8 values if supported by the declared encoding; repeat publication identity; try same identity with changed bytes/media metadata. In isolated fixtures corrupt stored content and separately digest/length metadata via test-only DB access, then retrieve through HTTP. Crash/rollback around content+metadata commit. Probe foreign-tenant retrieval as in M10. Add one bounded malicious HTML/SVG artifact with an inert test execution marker and adversarial media type/filename (if filename is supported); inspect HTTP response headers and the actual console rendering path when that client exists.

**Witness/invariant:** successful retrieval's independently computed digest/length equals committed metadata, which binds tenant/run/agent/action. Changed publication cannot overwrite original. Corruption produces an integrity failure and does not expose corrupted content as a successful artifact. Incomplete publication cannot appear ready. Exact bytes remain retrievable after worker/API recreation. A caller cannot select filesystem paths or remote fetch sources. Untrusted artifact bytes/metadata cannot execute with the application's origin or inject response headers: require safe attachment/nosniff handling and escaped text rendering, isolated origin, or equivalent demonstrated protection. A browser execution-marker check supplies the actual UI witness; headers alone qualify only the HTTP contract. Mark the console subcase unsupported until its client exists and require it at client delivery, rather than inventing a console requirement here.

**Controls/deadline/cleanup:** untampered artifact read works through the same endpoint; 60 seconds; fixture finalizer. Deliberate test DB corruption is not a supported runtime write. DB-local durability is the scope; S3 immutability, object recovery and cross-region retention remain unsupported here.

### M12 — Terminal lifecycle and uncertain recovery

**Action/fault:** idle-close then send a valid new input; separately finish explicitly then attempt input. Dispatch an action to a missing recipient/invalid action target. Fail or terminate an active real workflow with pending input and inspect bounded recovery; make Describe unavailable to the reconciler. If explicit retry exists, restore Describe and retry the blocked activation.

**Witness/invariant:** idle agents reactivate; finished agents reject unsupported reactivation without a fresh lifecycle. Invalid permanent actions have terminal inspectable failure, not perpetual retry. Failed active workflow is surfaced as blocked or safely superseded under the documented contract, never silently stuck. Ambiguous Describe does not justify supersession or clearing ownership. Retry preserves accepted input and recorded identities; old generation remains fenced. No claim of termination from timeout alone.

**Controls/deadline/cleanup:** normal workflow and existing recipient succeed; 120 seconds; fixture finalizer. If explicit retry is not implemented, report that limitation and require at least the promised blocked disposition; do not claim automatic recovery.

## Follow-on gates: four bounded policy checks

These checks gate the typed live policy. Reuse the same two-agent fixtures, deterministic barriers, independent SQL/HTTP/history witnesses and unconditional cleanup; 60 seconds each, 120 for worker/activation recovery. No full cross-product of policies and fault schedules is necessary.

1. **Pause/resume preserves held work and generation ownership.** Pause after one input/step is admitted; let its bounded recorded result produce a held recipient input. Fresh external admission denies; the held input remains durable and cannot take a fresh step while paused. Resume wakes exactly that original event with stable identity and no duplicate charge. Lose/retry pre-pause finalization after a resumed newer activation exists; the old retry cannot clear its pointer. SQL establishes held/eligible disposition and history confirms eventual resumed execution. An unpaused baseline succeeds. Cancel followed by resume must remain fenced; no policy revision can undo cancellation.
2. **Stale policy at decision and action boundaries.** Hold evaluation under revision R, revoke a recipient/role or disable the agent at R+1, then allow commit; stale proposal rejects/re-evaluates safely. Separately record an intent under R, revoke before dispatch, then release; original journal remains immutable and dispatch is blocked. Reverse the transaction order once to prove already admitted behavior is permitted according to contract. Current allowed recipient succeeds as a positive control. API distinguishes authoritative revision from agent-observed revision; no dormant fanout is needed to manufacture observation.
3. **Lowered caps preserve cumulative usage and admitted grants.** Spend a small known number of steps, lower cap below used, and observe zero remaining/no new loop steps while exact usage remains unchanged. Restore within creation ceiling and confirm only remaining lawful work progresses; attempt above ceiling and nonpositive caps and verify rejection without mutation. Newly lowered payload/duration constraints apply to fresh grants, not retroactive alteration of admitted grants. Restart once to demonstrate usage persistence. Do not mutate monetary liabilities through this surface.
4. **Strict atomic update and retry compatibility.** Concurrent expected-revision updates yield one accepted revision; lose the successful reply and retry exact identity to recover that receipt. A new opaque `{}`/unknown-field/unsupported dimension update leaves no receipt, revision change or outbox. A deliberately seeded historical accepted opaque request still resolves its exact retry before new schema/current-revision validation; its old pending delivery never becomes newly interpreted policy. Changed-content reuse conflicts. Valid typed update is the positive control; authoritative policy, receipt and intent appear atomically through independent SQL and authenticated reads.

## Three high-value model/metamorphic checks

1. **Retry-placement invariance.** Compare a no-fault scripted trace with the same logical requests plus duplicate submissions and response loss at M01/M04/M05 boundaries. Independent oracle is a tiny pure state transition model and logical projection (input identities/order, final state, decisions, action identities, recipient inputs, artifact hashes, logical charges). Ignore HTTP timing, activity-attempt counts and workflow run IDs. They may change; logical outcome must not. This adds value beyond individual duplicate assertions by detecting cross-layer drift. Use a handful of fixed schedules, not unbounded random testing.
2. **Activation serialization model.** Enumerate short legal traces of append, close commit, close reply loss, new append, stale retry/start and route fence. Model only nullable active generation, monotone counter, cursor and immutable tombstones. Compare observed committed SQL transitions to a legal serial order respecting witnessed transaction/barrier order. This catches ABA and orphan-input states without reproducing workflow implementation. A trace observer must allow permitted overlap of old returning workflows.
3. **Scope-renaming equivariance with denial.** Execute the same tiny program after consistently renaming tenant/run/agent IDs and cell assignment. Normalize IDs; logical outputs and charges should match. A deliberately inconsistent rename (foreign recipient/artifact/cursor) must deny with no foreign mutation, while owner controls succeed. This independently tests accidental unscoped keys and route identity coupling. It does not prove secrecy against side channels.

## Next qualification, separate from merge gates

| Campaign | Required independent evidence | What local tests cannot establish |
|---|---|---|
| Real provider runner/gateway and effects | Provider execution UID, exact dispatch receipt, current-authority checks, lost-response reconciliation, held liability and eventual measured settlement | Local message/artifact idempotency does not prove safe retry of non-idempotent external calls |
| Sandbox tenancy and egress | Authorized request succeeds; denied syscall/network/gateway path observed from actual isolated workload; separate tenant can't access resources | API 403/404 is not runtime isolation |
| Disconnect, fencing, replacement and cleanup | Partition old running resource; gateway denies new effects; UID-bound deletion and provider inventory confirms absence; uncertain compute liability retained | Failed heartbeat/delete acceptance is not termination or cleanup |
| HA and regional recovery | Actual process/node/region fault appropriate to claim; acknowledged control ledger survives or measured loss stays within declared objective; resumption held pending reconciliation | Reopening a SQL connection or restarting a worker is not node/region qualification |
| S3 artifacts and checkpoint recovery | Immutable object versions/digests, crash during stage/publish/metadata, independent restored-content checks and quarantine policy | PostgreSQL blob tests do not qualify object storage or RAM restore |
| Capacity and fairness | Separately authorized bounded remote ladder to 10k logical/1k active/1k recipient messages per second for 30 minutes, offered/accepted/rejected counts, latency distributions, resource/cost inventory and cleanup | Small lock probes and row insertion counts do not qualify capacity, million-agent activation or noisy-neighbor fairness |
| Real history-retention expiry | Expire retained history under declared service configuration, inject stale activation start, independently observe tombstone fencing and subsequent valid activation | A missing-history seam proves only conditional behavior, not server retention operation |

The first cloud campaign ran a pass with a test harness over three rows of this table: sandbox tenancy and egress, disconnect and cleanup, and HA recovery. That pass qualifies no row. The second cloud campaign added outage drills on one node, and it qualifies no row. The results and limits are in [Fault drills](qualification.md#fault-drills).

This plan authorizes no provisioning or publication. Cloud qualifications need their own cost/resource scope. Missing remote services are `unsupported`, never waived as passed. They do not block the honest local scripted bridge, but they block corresponding deployment claims.

## Evidence record and decision rules

For each subcase retain scenario/version, exact source revision **and dirty working-tree patch digest when applicable**, dependency/image versions, profile, limits, fixture IDs, exact requests or redacted digests, barrier order, observed fault, independent witness excerpts, invariant, deadline, duration, verdict/reason and separate cleanup status/resources. Do not label an uncommitted tree solely with its base commit. Record real skipped/unsupported subcases individually rather than hiding them under a green aggregate suite.

`pass`: required fault and witnesses establish the invariant within the declared profile. `fail`: witnessed forbidden transition, leaked data, incorrect effect, or established liveness violation. `inconclusive`: absent ordering/fault witness or ambiguous result. `unsupported`: required service/capability absent. Cleanup remains `confirmed`, `pending` or `failed` regardless of functional result. This document itself is proposed test design, not pass evidence.
