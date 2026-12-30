# Agent activation protocol

This is the implementation contract for the execution bridge. Consult qualification.md for its current verification status.

A dormant agent has durable program/state records and no active workflow heartbeat. A new input event either joins an active activation or creates a durable wakeup. One agent progresses its own state sequentially; different agents can progress independently.

```mermaid
sequenceDiagram
    participant C as Caller / message action
    participant D as PostgreSQL
    participant O as Wakeup dispatcher
    participant T as Temporal workflow
    C->>D: Append event (stable event ID)
    Note over D: Lock agent; dedup input; if idle create activation + outbox
    D-->>C: Accepted receipt
    O->>D: Claim ready activation
    O->>T: Start exact scoped activation identity
    T-->>O: Confirmed matching acceptance
    O->>D: Acknowledge current lease
    T->>D: Read bounded inbox
    Note over T,D: Activity evaluates declared program; atomically commits decision, state, cursor and action intents
    T->>D: FinishIfIdle under agent lock
    alt More work exists
        D-->>T: Continue draining
    else Drained
        Note over D: Close this generation; clear active pointer
        D-->>T: Stored terminal result
        T-->>T: Return without more work
    end
```

If input commits before the final idle check, the workflow sees it. If the idle check closes first, the next append creates a new activation. A lost finalization reply returns the stored terminal result when retried, without clearing a newer generation.

Decision IDs and action IDs derive from domain input identity, not Temporal run IDs. Continue-as-New retains activation generation and a durable cursor; it does not allocate new logical work. Inbox input, decisions and proposed actions are persisted independently of transient activity replies.

A decision commits its next state, consumed cursor and action intents atomically. Message delivery commits its deduplication witness, recipient input and recipient wakeup atomically. These transactions prevent worker loss between those operations from losing an accepted message or an intended action.

Every progression mutation checks cell/routing ownership and activation generation. Cancellation rejects new admissions/dispatch; accepted-but-blocked work remains inspectable. An unexpected failed Temporal execution leaves a visible blocked activation; uncertain service observation cannot authorize replacement.

Each step of a workflow retries for five minutes. A shorter outage of the database or of the workers thus does not block an agent between two steps. For a step in a sandbox, the start limit and the time limit of its pool stay ([progress-v1.md](progress-v1.md#oci-profile-and-runner)). A refusal of the service is final and has no retry. A call to a tool of progress version 0 with an unknown result also holds its agent for the five minutes. The service looks for the result in that time if the tool has a lookup. The block step retries for 15 minutes at most. The workflow can thus record the block after a longer outage. The maintenance loop sends a bounded automatic retry for a block with the reason `progression_failed`. That retry observes no service. It acts on the committed blocked row, which is the same proof as for the explicit retry. The generation fence in PostgreSQL makes the new activation safe, not a Temporal status.

Temporal workflow-ID uniqueness is bounded by retained execution history, so PostgreSQL activation identity and terminal tombstones remain the deduplication authority. A stale start must observe a closed generation and do nothing. [Temporal workflow identity documentation](https://github.com/temporalio/documentation/blob/main/docs/encyclopedia/workflow/workflow-execution/workflowid-runid.mdx).

The scripted development path supports bounded declarative state changes, same-run messages, immutable artifacts and explicit finish. It does not execute arbitrary shell commands or network calls. The separate OCI step path invokes a configured runner, and recorded gateway actions use configured targets. Both require explicit capabilities and current authority; their local wire tests do not qualify physical isolation or an external provider.

## Development resource bounds

The initial scripted profile partitions finite quotas by agent. An experiment admits at most its configured agent count; each agent has enforced step, pending-input and artifact-byte caps, plus an execution deadline. The maximum aggregate work is the overflow-checked product of agent count and per-agent caps. Unused quota is not silently lent to another agent. This avoids writing a shared run-wide work counter on every message while keeping a concrete hard bound. Registration can serialize its short admission transaction.

This profile is not a dynamically pooled resource budget or runtime compute-billing guarantee. Token/monetary reservations remain in the existing liability ledger, and runtime CPU/GPU capacity needs its own qualified admission and cleanup enforcement.
