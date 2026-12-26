# Intent and evidence catalog

Every evidence record identifies scenario version, source revision, dependency/image digests, inputs, observed fault, independent witness, result, duration, and cleanup. Use pass/fail/inconclusive/unsupported; cleanup has a separate status. Unit/reference results are not runtime, durable-service, or capacity qualification.

| ID | Intent and fault | Required witness |
|---|---|---|
| identity-01 | Retry accepted command after reply is lost | Same scoped operation and receipt, no second outbox intent |
| identity-02 | Reuse key with different payload | Conflict, original intent unchanged |
| isolation-01 | Another organization reads/writes guessed run IDs | Denial/absence; authorized positive control succeeds |
| authority-01 | Cancellation races with effect admission | Transaction order visible; no newly authorized effect after fence |
| lease-01 | Old dispatcher acknowledges after lease replacement | Replacement claim survives; stale ack rejected |
| lease-02 | Acknowledge before acquisition or at/after expiry | Rejected; current valid claim can still acknowledge |
| budget-01 | Concurrent children and retries reserve same cap | Sum held plus used never exceeds cap; stable duplicate reserves once |
| effect-01 | Tool commits but response is lost | Liability stays held; no blind retry of non-idempotent effects |
| persistence-01 | Reopen store after accepted command | Receipt, fence, outbox and budget remain consistent |
| workflow-01 | Delivery succeeds then dispatcher crashes before ack | Stable workflow identity reconciles, no duplicate logical action |
| workflow-02 | Activity result reply lost or history rolls over | Stable operation identity, retained intentions and dedup state |
| stream-01 | Paginate events across organization/run boundaries | Cursor cannot expose other scope; bounded pages and safe payloads |
| runtime-01 | Requested capability unavailable | Placement refuses; no weaker isolation/recovery fallback |
| runtime-02 | Lost create reply, UID replacement, late stop result | Same execution reconciled; stale resource identity never deleted |
| checkpoint-01 | Crash between stage, publish and tracker commit | Last committed generation retained; incomplete state not restored |
| partition-01 | Old pool runs while control link is lost | New mediated effects denied; uncertain execution and liability retained |
| cleanup-01 | Delete request succeeds but resources remain | Cleanup remains pending; retries bind exact owned identity |
| scaling-01 | Burst/slow consumers/noisy tenant | Bounded queues and explicit rejected work; control remains responsive |
| recovery-01 | Control node fails with acknowledged commands | No acknowledged control loss in qualified HA profile |
| recovery-02 | Region restored from backup | Inspection returns; affected dispatch remains held pending fencing/reconciliation |

## Capacity gates

First substantial gate: 10,000 logical agents, 1,000 actual active sandboxes and 1,000 routed recipient messages/second for 30 minutes. Record resource reservations, actual utilization, payload sizes, startup/activation rates, offered/accepted/rejected traffic, latency distributions, failures and cleanup. Measure a separate overload burst. Status reads p95 <=300ms, durable acceptance <=500ms, connected pool policy application <=2s at declared load. Network/model/startup/termination latencies are separate.

The 100k/1m logical ladder must exercise durable state and activation, not just insert rows. Report real sandbox and model capacity separately. Cooperative-value evaluations compare single, independent and communicating populations under matched resource envelopes; count retries and coordination, retain neutral/negative outcomes.
