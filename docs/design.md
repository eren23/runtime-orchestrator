# Portable agent runtime orchestrator: design

This document gives the target from October 2026. It is not a list of finished features. [Qualification status](qualification.md) gives the current state.

This repository does not have these parts of the target:

- S3-compatible artifact storage. PostgreSQL keeps the artifact bytes.
- A console on the server. The source of a small console is in `console/`.
- Evidence pins and the expiry of retained evidence.
- Pools other than Kubernetes with Agent Sandbox and gVisor.
- Session programs.
- An HA deployment, a backup and a restore ([ha-recovery.md](ha-recovery.md)).

## Purpose

This is a general self-hostable platform for configurable agent populations across research, coding, RAG/education and numerical work. No single application, fixed topology, or positive cooperation result defines platform success.

All domains remain equally first-class. The first useful alpha accepts bounded public/synthetic user inputs as well as three balanced reference families. Positive cooperative gains have a separate research gate; operational alpha still requires useful applications and honest controlled comparisons.

Alpha requires recovery from any one control-host loss within 120 seconds with no lost acknowledged commands or duplicate external operations. Single-node operation remains pre-alpha.

All three control targets apply at p95 at declared load: reads <=300ms, durable acceptance <=500ms, connected-pool admission/config revision application <=2s. Report p99, errors, overload and freshness alongside them. Regional restore remains a separate measured <=5min loss / <=1h control-inspection recovery target.

## Decisions

- Go API/control, workflow workers, pool connectors and CLI; Python authoring SDK; small TypeScript console. Agents can use any language.
- Temporal for durable progression/timers/logical retries. PostgreSQL for tenant identity, policy versions, accepted receipts, budget/effect reservations, catalog and read projections. Separate product/Temporal persistence/visibility database roles. Immutable S3-compatible artifacts. No second workflow engine or extra broker by default.
- Six public concepts: Organization, Experiment, Agent, Operation, ExecutionPool, Artifact. Behavioral teams are not security identities.
- Main CPU workhorse: Kubernetes/Agent Sandbox/gVisor. Substrate is a second pool adapter for requested checkpoint capabilities. Qualify trusted-container, Kata microVM and exclusive GPU profiles separately.
- One experiment may span multiple infrastructure pools.
- Initial substantial proof: 10,000 logical agents, 1,000 actual active sandboxes, 1,000 recipient messages/sec for 30 minutes. Explicit path to 1m+ logical participants; active capacity, activity, traffic and storage reported separately.
- Org/run boundaries must support mutually untrusted tenants and code. CPU, GPU, hosted/self-hosted inference are first-class capabilities; multi-node distributed training is outside first delivery.
- API, CLI and small console; versioned live changes to roles, routes, authority and limits. Desired/applied/observed state and freshness remain distinct.
- Response targets at declared load: bounded reads p95 <=300ms; durable command acceptance <=500ms; connected pool config/admission revision application <=2s. Network, model time, physical termination and next agent behavior boundary reported separately.
- Model budgets are explicit for each experiment.

## Protocol and authority

Commands have stable tenant/run/agent/operation IDs, idempotency key, payload digest, and expected revision where relevant. Acceptance means durable receipt plus delivery intent, not application/completion. Same identity with different contents is a conflict. Transactional outbox is delivery plumbing, not a second scheduler. Stable IDs and dedup receipts survive Temporal retries and Continue-as-New.

Default program mode: event + saved state -> next state + proposed actions. Kernel records stable decision/action identities before effects. Session mode supports existing long-running programs through a versioned runner/gateway contract; only declared app/file/RAM recovery is promised. Policy programs are untrusted; execute outside workflow workers and propose actions within authorized observations and capabilities.

Gateway authority is enforced outside models. Tenant administrators establish maxima, experiment authors operate inside them, children may receive narrower authority. Exact approvals bind operation, arguments, target, authority version and use limits. No cloud/admin/Temporal credentials in agents. Default untrusted egress goes through authorized gateways.

Cancel/revoke/pause-new-admission changes authoritative permissions/generation in the acceptance transaction. New effects recheck current authority; queued work revalidates before dispatch. A pause stops new admissions only: a step with a reservation goes on to its decision. Previously dispatched external calls may complete. Expose cancel requested, effects fenced, termination confirmed separately. Workflows own progression; database owns permissions and liabilities; providers report physical execution; object store holds published artifacts. Do not introduce two authorities for one fact.

Budgets distinguish tokens, resource/time quotas, reserved monetary exposure, measured use and settlement. Reserve before dispatch, including descendants and retries. Unknown outcomes retain liability. Strict profiles require defensible maximum exposure; estimated-cost profiles explicit. Provider failures may prolong billing; never claim an absolute final-invoice ceiling that cannot be enforced.

Default disconnection policy permits bounded private computation within existing reservations, with outputs quarantined until reconciliation; stricter shutdown is selectable. Failed probes/timeouts are not termination. Replacements require authoritative termination or effects fencing as declared. Ordinary node loss must preserve acknowledged control commands. Proposed regional target: <=5min control-state loss and <=1h restore of control/inspection for measured dataset. Hold affected work until surviving gateways/resources/effects are reconciled; restoration is not automatic safe experiment resumption.

## Partitioning and execution

No process, pod, queue or heartbeat per dormant logical agent. Independently progressing workflows; bounded histories; payload references rather than token streams in history. Catalog/ownership partitioned independently of team topology/cloud. Internal cell_id and routing generation from outset. Execution placement does not relocate workflow ownership. Test two orchestration cells early; later expansion and ownership handoff explicit and fenced. Pin history-shard configuration with a measured expansion/migration path.

Adapters advertise capabilities and implement create/inspect/execute/cancel/collect/delete; checkpoint/restore optional. Validate image digest, runtime/CPU architecture, resource limits, isolation, data location and recovery before placement. Reject unsupported combinations; no downgrade. No cross-runtime RAM migration promise. GPU isolation/driver/device ownership separately qualified; no inherited CPU isolation or GPU RAM recovery guarantee.

Use established Kubernetes/KEDA/provider scaling, with admission demand, bounded quotas and drain obligations from the platform. Fixed pools report capacity limits. Warm minimum can be zero; control availability remains separate. Cleanup is confirmed by provider identity, never by deletion request acceptance.

## Evidence and usability

Trace stable operation IDs through inputs/decisions/messages/tool attempts/reservations/artifacts/interventions. Console uses bounded projections and graph neighborhoods, not fleet-wide workflow scans. Reserved control capacity, explicit overload/backpressure. Recorded replay consumes retained responses without new external calls; stochastic reruns are new experiments. No hidden-cognition claim.

Retention defaults: optional encrypted debug content 7 days after closure, essential metadata 30 days, explicitly pinned evidence 90 days under quotas. Authority/effect/budget evidence unsampled; diagnostics/token content optional. Retention expiry updates replay availability.

Scenario structure: intent -> preconditions -> action/fault -> independent witness -> invariant -> deadline -> cleanup -> verdict. Verdict pass/fail/inconclusive/unsupported, cleanup independent. Positive controls required for denial claims. Cross-domain evaluators and matched-budget single/independent/cooperative experiments; include coordination/retry costs, repeats and uncertainty; neutral/negative gains valid.
