# Runtime Orchestrator: pre-alpha map

This map describes the implementation in this repository. **Pre-alpha** means a working local foundation with explicit operational qualification still ahead. The API's `/v1` namespace is a protocol version, not a production-readiness claim.

The purpose is to run controllable, inspectable agent experiments through one control plane, while keeping execution backends replaceable. Programs propose work; the platform records it, checks authority and budgets, and preserves uncertain outcomes for reconciliation. Whether cooperation creates extra value is an experiment to measure.

## System map

```mermaid
flowchart TB
    User["CLI / Python SDK"]

    subgraph Core["Connected software path — exercised with local services"]
        API["Authenticated Go API"] --> DB[("PostgreSQL: intent, policy, journals, reservations")]
        Exec["Execution worker: activities and reconciliation"] -->|"claim durable delivery intent"| DB
        Exec -->|"start stable workflow identity"| Temporal["Temporal service"]
        Temporal --> Workflow["Workflow worker: durable progression"]
        Workflow -->|"schedule activities"| Temporal
        Temporal -->|"activity tasks"| Exec
        Exec --> Script["Bounded scripted program"]
        Script -->|"state and proposed actions"| Exec
        Exec -->|"commit decisions, messages and artifact references"| DB
    end

    User --> API

    subgraph Adapters["Optional paths — local transport and failure tests"]
        Exec --> OCI["Recorded OCI attempts / Kubernetes connector"]
        Exec --> Gateway["Recorded gateway actions"]
    end

    OCI -.-> Sandbox["Agent Sandbox / gVisor / runner: physical qualification pending"]
    Gateway -.-> Tools["Configured external tools or models: qualification pending"]
```

Solid arrows show connected software responsibilities. Dashed arrows lead to external environments whose real isolation, durability or accounting has not been qualified. No deployment is implied by a box. Artifact bytes are stored in PostgreSQL. There is no object-store connector.

## Six concepts

| Concept | Meaning |
|---|---|
| Organization | Authenticated tenant boundary; the server determines membership and human role. |
| Experiment | One run with its own policy, budgets, agents and retained evidence. |
| Agent | Durable identity, program, state and inbox. A dormant agent needs no resident process, pod or heartbeat. |
| Operation | Stable identity for accepted work and reconciliation; retries retain the original identity. |
| ExecutionPool | Operator-configured backend and capability contract for placement. |
| Artifact | Scoped immutable bytes and their digest, stored in PostgreSQL. |

Behavioral teams and agent roles do not create new security identities. Orchestration cells partition workflow ownership; execution pools partition where work runs. They are separate dimensions.

## Follow one experiment

1. **Accept:** a client supplies stable identities. The authenticated API atomically records accepted intent and any policy change in PostgreSQL; receipt namespaces differ for control commands and agent operations.
2. **Activate:** the execution worker claims intent and starts the same scoped Temporal workflow identity, including after a lost reply.
3. **Advance:** workflow workers schedule bounded activities. Execution workers read the next input and either evaluate the trusted scripted driver or use a configured OCI attempt.
4. **Record:** the service persists the decision, exact state/input bytes and proposed actions. An OCI result is retained before publishing its decision.
5. **Deliver:** recorded messages are deduplicated into recipient inboxes. External actions reserve exposure and recheck current authority. Published artifacts have digest-checked references.
6. **Observe and recover:** clients inspect bounded projections, receipts and attempts. New policy is authoritative immediately; observed application and physical termination remain separate facts.

The recorded public-SDK development demo delivered one message between two logical agents and verified a 13-byte artifact. It launched no runtime sandbox. The record of that run is not in this repository, and the demo is not capacity evidence. The [README](../README.md) has the commands of the same example.

## What exists at pre-alpha

| Area | Current implementation and evidence | Remaining boundary |
|---|---|---|
| Control and scripted execution | Connected HTTP → PostgreSQL → Temporal → decisions/messages/artifacts; real-service recovery, subprocess-loss and rollover tests. | Production service/node failure and deployment qualification. |
| Live control and clients | Typed policy, pause/resume, cancellation fences; CLI and Python SDK inspection and control. The server has no console. Mutating 5xx replies retain uncertainty and the same operation identity. | Physical policy propagation, broad browser compatibility and declared-load latency. |
| Replay and retention | Versioned exact journals. A closed run keeps its essential application evidence. There are no evidence pins and no expiry. | Legacy normalized journals are inspectable but cannot authorize exact replay. The scope is application SQL. It excludes Temporal history, runner files, backups and external logs. |
| Runtime and gateway coordination | Durable attempts, signed runner protocol, results before decisions, current-policy checks and uncertainty holds; transport fixtures and injected launchers. | Actual untrusted execution, egress/secret isolation, termination and provider billing qualification. |
| CPU workhorse candidate | Kubernetes / Agent Sandbox connector with guarded identities and cleanup; intended gVisor profile. | Pinned real deployment and independent physical enforcement/cleanup evidence. Candidate production admission remains disabled. |
| Other profiles | None in this repository. The lab repository [emergence](https://github.com/eren23/emergence) has the other platforms and isolation levels. | Sessions, GPU and microVM profiles are unsupported here. |
| Object storage | Artifact bytes stay in PostgreSQL. The S3 integration is removed. | PostgreSQL capacity and restore for artifact bytes. |
| Scale and cooperation | Bounded queries/workers, two local orchestration cells, explicit admission limits, reference intents and matched-resource evaluator. | Sustained active capacity, autoscaling/drain, real cross-domain workloads and measured cooperation gains. |

The conservative defaults are **32 agents per experiment** and a **1,000-agent server ceiling**. An operator can bind a fresh database to a ceiling up to 10,000. The boundary test admits an empty experiment specification without allocating a population; this is configuration evidence, not a 10,000-agent benchmark.

The capacity target remains **10,000 logical agents, 1,000 actual active sandboxes and 1,000 recipient messages/second for 30 minutes**. It is unmeasured. The 100k/1m ladder, HA/DR, GPU and second-provider qualification are separate pending work.

## Find the code

| Question | Start here |
|---|---|
| How do I run the API, workers and CLI? | [cmd/orchestrator](../cmd/orchestrator/) and the [README](../README.md). |
| Where are authentication and public projections? | [internal/httpapi](../internal/httpapi/) and the [API contract](protocol.md). |
| Who owns policy, receipts, budgets and lifecycle state? | [internal/core](../internal/core/) contracts and [internal/postgres](../internal/postgres/) persistence. The memory reference is for tests, not a server fallback. |
| How do workflows, wakeups and decisions progress? | [internal/coordination](../internal/coordination/), [internal/execution](../internal/execution/) and [agent activation](agent-activation.md). |
| What may a program consume and propose? | [internal/program](../internal/program/). |
| Where is the separate runner boundary? | [cmd/runner](../cmd/runner/), [internal/runner](../internal/runner/), [runnerprocess](../internal/runnerprocess/) and [runtimewire](../internal/runtimewire/). |
| Where are provider and storage transports? | [Kubernetes](../internal/runtime/kubernetes/). Artifact bytes are in [PostgreSQL](../internal/postgres/). |
| How do I author or inspect experiments? | [Python SDK](../sdk/python/) and [examples/evaluator](../examples/README.md). Coding/research/numerical manifests are intents, not executed studies. |
| Where are deployment and evidence inputs? | [deploy](../deploy/), [scripts](../scripts/), [campaign](../campaign/) and [evidence format](evidence-format.md). |

Deployment separates `serve`, `workflow-worker` and `execution-worker`. The workflow-only role needs Temporal access; execution workers own scoped database/provider configuration. `worker` combines those worker roles for local development. Untrusted programs must never receive control-plane credentials.

## Debugging rules that matter

- **Accepted is not completed.** Read the receipt and observed revision before assuming processing or physical execution.
- **Unknown is not rejected.** A timeout or mutation 5xx may follow a successful commit. Reconcile or retry the exact original identity and bytes.
- **Cancelled is not terminated.** The fence prevents new authorized effects; actual provider termination needs independent evidence.
- **Missing bytes do not authorize reruns.** Legacy, corrupt or expired replay evidence fails closed. Never repeat paid work to fill a journal gap.
- **Exhausted retries do not settle liability.** Unknown holds may remain indefinite; there is no general supported operator settlement/repair API.

Trace organization → experiment → operation/agent → activation → decision/action → runtime/object identity. The [operations guide](operations.md) explains the corresponding inspection paths.

## Evidence and the next gates

An earlier snapshot of this code passed a full Go race run with real services, `go vet`, and the native and static runner builds. It also passed 9 SDK tests, 13 console tests and the offline helper and evaluator checks. A later race run covered retention and migration: old verification cursors, stale generations and the preservation of current progress. The records of these runs are not in this repository, and they do not cover real infrastructure. For your own evidence, use the commands of the [README](../README.md) or the [CI workflow](../.github/workflows/ci.yml).

The next gates are a bounded, separately authorized real CPU-runtime campaign; a small balanced reference suite across coding, research/RAG and numerical science; further application reuse and separately proven infrastructure/runtime portability; then the applicable responsive-scale and production qualification. All domains use the same first-class platform contracts; the three reference families do not establish every intended ML, finance or education application. The first runtime or workload is one proof, not the full scope. The [qualification table](qualification.md) is the detailed status record.

Matched trials need the same task instances and full coordination/retry/aggregation cost, with comparable intervention opportunities and independently checked outcomes. The supplied evaluator summarizes observations; it does not establish their provenance, task pairing, complete costs or causal cooperation value. Neutral or negative results remain valid evidence.

Responsive control also needs load evidence across shared worker/database resources; separate process roles alone do not prove isolation from execution pressure. These are pending proof obligations, not new passing claims for this snapshot.
