# Qualification status

This file describes evidence, not ambition. The design is in [design.md](design.md).

| Layer | Status | What remains |
|---|---|---|
| Core control/liability contracts | Implemented; memory-reference race tests pass | Production persistence/effect enforcement is separate |
| PostgreSQL persistence | Implemented; real local PostgreSQL 18 tests pass | Server crash, failover, backup/restore, encryption and retention qualification. In harness drills a failover lost one acknowledged write of the test probe, and that problem is open. The fixes of the other problems have no HA proof. See [Fault drills](#fault-drills) |
| HTTP API/auth | Implemented; scoped boundary tests and local TLS OIDC fixture pass | Real identity-provider deployment, key rotation and revocation qualification |
| Temporal control-command coordination | Implemented; real service restart/replay/two-cell checks pass | Production service/node-loss recovery qualification. Harness drills of a host loss found two problems. Their fixes have no HA proof. The PostgreSQL options for a lost client have no HA proof ([operations.md](operations.md)) |
| Scripted agent execution | Public HTTP/PG/Temporal bridge implemented; real subprocess crash, rollover, two-cell and artifact checks pass | Runtime-backed execution |
| Typed live policy | Implemented; real evaluation/dispatch barriers, lower/restore usage and legacy migration regressions pass | Provider-side enforcement and connected-pool propagation latency |
| SDK and console | SDK implemented, and its client tests pass. The server serves no console. The console source stays for the build and the Linux test suite | Production compatibility qualification of the SDK |
| Cooperation measurement | Reference scenarios and matched-resource evaluator implemented and locally tested | Repeated controlled studies with real workloads; no measured productivity or cooperation gain claimed |
| Artifacts | Artifact bytes stay in PostgreSQL. There is no S3 path | PostgreSQL capacity and restore qualification for artifact bytes |
| Retention | Application SQL run close implemented. There are no evidence pins, no expiry and no S3 part | Long-duration storage and restore qualification. Temporal, runner and backup retention stay separate |
| Runtime and gateway coordination | Durable attempts, separate runner protocol, recorded gateways and Kubernetes transport implemented; local fault tests pass | Real deployment/termination/accounting qualification; estimates remain distinct from invoices |
| Runtime providers | Kubernetes wire path tested, not physically qualified. There is no other provider | Real gVisor lifecycle/isolation tests beyond the harness scenarios of 2026-11-12 and 2026-11-13. In these, a program under gVisor on K3s passes after one fix, and the sandbox scenarios of two more fixes pass on one node |
| Multi-pool and multi-cell | Two local orchestration cells tested; multiple runtime pools remain pending | Actual provider routing, pool failures and production cell ownership qualification |
| GPU/microVM | Not qualified | Actual device/runtime capability and isolation tests |
| Production HA/DR | Not qualified. This repository has no HA deployment, and no script makes or restores a backup. Seven harness drills ran on three control hosts. Four passed, two failed, and one failed on the primary host | Failover, backup, restore, key/epoch reconciliation. The fixes of 2026-11-13 have no HA proof: no HA plane ran after them. [ha-recovery.md](ha-recovery.md) lists what an HA claim needs |
| 10k/1k capacity; 1m logical path | Not measured | Defined real capacity campaigns |
| Evidence and campaign helpers | Bounded public-SDK development driver, exact-commit source export and offline preflight implemented | Authenticated external observations and resolved/authorized infrastructure; supplied witness files prove consistency only |

Development/reference services are not production deployments. A mock or unsupported environment cannot produce a passing runtime verdict. A result stays attached to the version and the environment that gave it.

Cloud campaigns require a concrete packet, quote, resource bounds, independent cleanup and separate authorization.

## Fault drills

Two campaigns ran on cloud hosts in November 2026. A test harness replaced the protected operator procedures, so each record has `authenticity: unverified`. The records are not in this repository. The campaigns change no status in the table above to qualified.

The first campaign ran on 2026-11-12 and 2026-11-13. It made ten hosts and one snapshot, and it deleted each of them. Its drills on three control hosts found these problems:

- **A failover lost one acknowledged write.** A drill froze the primary database for 45 s. The test probe sent a write at the start of the freeze. The old primary answered it after the freeze, about 3 s after another server became the primary. The new primary does not have that write. The probable cause is in the failover of the database operator (CloudNativePG 1.30.1), and no setting is known that prevents it. **This problem is open.** The load of the product lost no acknowledged run in the drills.
- **The API could show state that a failover then removed.** A client that left ended the wait of a commit for a synchronous standby. Four runs that readers could see were not in the database after the failover. No create of these runs had an acknowledgement.
- **An outage of the database or of Temporal left agents blocked**, and the product did not continue them. The fix is a longer time for the tries of each workflow step, and a bounded automatic retry. The retry does not cover an OCI agent with an attempt for its current step, or an agent whose duration limit ended ([protocol](protocol.md)).
- **Work stopped for about 16 minutes** after a sudden loss of the host of the primary database, probably because Temporal kept its dead connections. A second cause can give a stall of the same length: PostgreSQL kept the sessions of lost clients. Only a new HA drill can show which cause it was.
- **The API gave no acknowledgement for 144 s** after the host of the primary went away for good. The target is 120 s.
- One standby did not replicate for 23 minutes. In that time the status of the database cluster was healthy.
- An identical repeat of a create got a conflict, and not the stored run.

Each problem without the word "open" has a fix or a documented check from 2026-11-13. The fixes have no HA proof, because no HA plane ran after them.

The second campaign ran on 2026-11-13. It made one host. The cloud API then refused the token of the campaign. The campaign thus made no HA plane, and its tool could not delete that host. The host needed a manual delete. On that host the campaign ran the Go suites, two builds of each image, one K3s node, the sandbox scenarios and five outage drills against one PostgreSQL server. The first run of one drill failed: each of its load sessions had 375 of 400 runs incomplete, after a stall of about 16 minutes. A later run with the database options of [operations.md](operations.md#database-connections) passed, on that one host only.
