# Runtime profiles and recovery limits

Capabilities are explicit contracts, not an ordering from universally worse to better. Placement must match isolation, architecture, image digest, resources, data location and recovery. An unsupported combination is rejected. This file records candidate profiles and researched dependencies; it does not qualify them.

| Profile | Intended use | Recovery boundary | Current qualification |
|---|---|---|---|
| Scripted development driver | Bounded protocol and cooperation experiments | Saved state and durable decisions | Local service evidence only |
| Agent Sandbox + gVisor | Default CPU untrusted workload candidate | Application/file state; pod suspension does not promise RAM continuity | Requires actual runner/isolation/egress/termination campaign |
| Substrate + gVisor | Checkpoint lifecycle investigations | Runtime/version/CPU/storage constrained; conditional-operation gap below | Not in this repository |
| Trusted containers | Explicitly trusted code | Declared application/file recovery | Separate qualification required |
| Kata/microVM | Stronger hardware-backed boundary when available | Backend-specific | Unsupported until qualified |
| Exclusive GPU | Device-backed inference/compute | Device/driver ownership and recovery separately tested | Unsupported until qualified |

## Pool resource values

A pool gives `cpu_millis` from 1 to 4000.
Kubernetes reserves this CPU for each pod.
A pool can also give `cpu_limit_millis`, from the value of `cpu_millis` to 4000.
A pod can then use idle CPU of its node, up to this limit.
Without the field, the limit is `cpu_millis`.
A pool gives `memory_bytes` from 16 MiB (16777216) to 8 GiB (8589934592).
The memory value must be a multiple of 1 MiB (1048576).
The service refuses each other value at start with the message `runtime configuration rejected`.
The Kubernetes provider refuses a placement with such a value before it sends a request.

The reason is the comparison of a pod with its template.
An API server can return a plain byte count in a different form, for example `100M` for `100000000`.
The provider compares the bytes of the two values and reads a different form as a conflict.
A multiple of 1 MiB has one form (`Mi` or `Gi`), and the two values are equal.

A stored pool is immutable.
A pool that has a refused memory value needs a new pool ID with a valid value.

## CPU above the reserved value

A CPU limit above `cpu_millis` changes three things. Check them before you set `cpu_limit_millis`.

- **Priority.** On a full node, Kubernetes shares the CPU between pods in the ratio of their requests. A database or a kernel role with a small request can become slow. The renderers in `scripts` give each of these pods a request of 100 or 200 millis, and no setting changes it. Their own limit is 2 CPU for `execution`, the database and Temporal, and 0.5 CPU for the other roles. Keep the limit of the pool small.
- **Memory.** The pod has the quality class `Burstable` and not `Guaranteed`. When the node has no more memory, Linux stops the processes of such a pod earlier.
- **Quota.** The namespace quota `limits.cpu` counts the limit and not the request. Kubernetes refuses a pod above the quota.

## Verified deployment references

Agent Sandbox [v1.0.8](https://github.com/kubernetes-sigs/agent-sandbox/releases/tag/v1.0.8) resolves to commit `a502928b6eff4a17013d24e9c5481d79e99bcdd5`. Its API is `agents.x-k8s.io/v1beta1`, kind `Sandbox`. The controller multiarchitecture image index is:

```text
registry.k8s.io/agent-sandbox/agent-sandbox-controller@sha256:e1d96312487eba7d8f001e848a9d4e644b7deea8c2a4564ccc318abb729be731
```

The [core release manifest](https://github.com/kubernetes-sigs/agent-sandbox/releases/download/v1.0.8/sandbox.yaml) has SHA256 `d70d4037f6576f961061faf0586ec446a294d65276821eec6861112c7416cbbc`. Public metadata/manifest bytes were checked on 2026-10-25; image layers were not downloaded or executed. These pins do not supply a runner image or prove node gVisor configuration.

This repository has only the Kubernetes runtime client.

## Identity and checkpoint caveats

A create timeout can mean the resource exists. Reconcile a deterministic name against the exact stored intent and immutable provider identity before adoption. A read followed by an unconditional name-based mutation does not protect against deletion and recreation between those calls.

Checkpoint bytes also require compatible runtime/CPU and storage semantics. No profile promises cross-runtime RAM migration. See [gVisor checkpoint requirements](https://gvisor.dev/docs/user_guide/checkpoint_restore/). Default gVisor [systrap](https://gvisor.dev/docs/user_guide/platforms/) permits a candidate VM campaign without assuming nested KVM; actual environment qualification is still required.

A provider object disappearing is not always evidence that a partitioned process stopped. Kubernetes [force deletion](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#pod-termination) can leave work executing. Keep effects fenced and uncertain liability visible until authoritative termination or the declared fencing contract is established.
