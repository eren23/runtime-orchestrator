# Architecture and ownership

The control plane keeps accepted intent durable while execution capacity grows and shrinks independently. The design uses existing systems for workflow durability, storage and infrastructure scheduling.

```mermaid
flowchart LR
    User[CLI / Python SDK] --> API[Authenticated control API]
    API --> PG[(PostgreSQL policy, receipts, liability)]
    PG --> Outbox[Bounded outbox dispatcher]
    Outbox --> Temporal[Temporal cells]
    Temporal --> Worker[Workflow / activity workers]
    Worker --> Connector[Execution pool connectors]
    Connector --> K8s[Kubernetes / Agent Sandbox / gVisor]
    K8s --> Gateway[Authorized effect gateway]
    Gateway --> PG
    Gateway --> Tools[Models / tools / data services]
    Worker --> Artifacts[(Immutable artifacts in PostgreSQL)]
```

This diagram describes the target architecture. Check qualification.md for implemented and qualified portions; a box is not evidence that the integration is complete.

## One owner for each fact

| Fact | Authority | What it does not prove |
|---|---|---|
| Accepted command, permission revision, reserved liability | Product PostgreSQL transaction | Runtime applied it or stopped |
| Durable progression, timers and logical retries | Temporal history | External effect executed exactly once |
| Physical execution identity and lifecycle | Provider observation bound to UID/generation | Current authorization to make an effect |
| Published immutable bytes | Artifact store and committed reference | Uncommitted checkpoint is restorable |
| Rendered state | Bounded API projection with freshness | A stale observation is current reality |

A transactional outbox bridges durable command acceptance and Temporal delivery. It is not another workflow engine. A dispatcher can crash after starting a workflow and before acknowledging its outbox item. It must reconcile the same stable operation identity after restart.

## Logical agents and active capacity

An agent is a durable identity plus program/state and scoped authority. It need not occupy a process while dormant. Activation places work into a qualified execution pool. Behavioral teams and communication topology can change independently of tenant security and workflow ownership.

Cells partition orchestration ownership; pools partition execution placement. Two pools in one cell do not demonstrate cell isolation or ownership handoff. One experiment can place work into multiple pools while its workflow ownership remains stable.

## Program boundary

A step program consumes an event and saved state, then proposes next state and actions. The platform records stable decision/action identities before effects. Program code executes outside deterministic workflow functions and must not acquire control-plane credentials. A session program explicitly declares its lifecycle and application/file/RAM recovery contract. A backend cannot silently substitute a weaker isolation or recovery level.

The bounded scripted driver exercises the protocol without executing arbitrary code. A separate OCI step path records runtime intent before allocation, records a returned result before committing a decision, and uses a runner outside the control process. Recorded gateway actions reserve exposure and recheck current authority before dispatch. These paths have local contract tests; actual untrusted execution and gateway deployment still require qualified providers and enforcement. Session mode remains unsupported in this increment.

## Small, inspectable failure model

A request can be accepted even if its reply is lost. A workflow can start even if its caller sees a timeout. An external tool can act even if its response never arrives. Each boundary therefore retains stable identity and distinguishes uncertainty from failure. Retry a known idempotent operation; reconcile an unknown external outcome; keep its liability reserved.

Cancellation changes authority immediately at acceptance. Observing termination remains a separate obligation. This makes command processing useful and responsive without hiding the slower work below it.

| Boundary | Durable record before the call | Recovery after a lost reply |
|---|---|---|
| Start workflow | Scoped activation and outbox identity | Reconcile that activation; do not invent another generation |
| Allocate runtime | Immutable placement and reserved exposure | Inspect the original intent and provider identity |
| Execute program | Runner admission bound to the attempt and store incarnation | Read its retained result; missing evidence remains unknown |
| Invoke gateway | Recorded action and reserved exposure | Look up the same effect identity if the provider supports it |
| Publish artifact | Scoped key, content digest and storage hold | Resolve the exact version; no second upload after ambiguous dispatch |

An uncertain outcome costs availability: a reservation may remain held even when the original request never reached its destination. That is preferable to treating a timeout as permission to repeat an external effect. This behavior is visible in retained state and must be included when sizing quotas.
