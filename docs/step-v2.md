# Credentialless step/v2

`oci-step/v2` is an explicit program version. A matching immutable pool catalog
entry has `step_version:2`; durable `progress_version` remains independent. V1
programs, pools, omitted fields, IDs, journal decoding and historical bytes keep
their original contract. Changing a pool's version requires a new immutable
catalog configuration/revision. No migration rewrites old decisions.

The program's `input_manifest` is base64 of the exact UTF-8 manifest bytes. The
first decision uses it. Each v2 output may provide `next_input_manifest` as exact
bytes: it completely replaces the next selection; omission carries the prior
selection forward. One indexed read of the last committed decision reads its
replacement or its selected input manifest. State and event data are opaque and
never interpreted as manifests. Program identity binds the initial manifest.

The trusted input has `Version:2`, `InputManifest`, and optional
`PublicationReceipt` and `MessageSender`. These contain refs/metadata, not hydrated file bytes.
Worker-side authorization precedes hydration. The exact ordered path/full-ref/
content bundle is stored with the runtime attempt and its digest before any
provider call. Retries reuse it; grant/revision/activation/deadline/ref authority
is checked under the same transaction immediately before first Execute, in both
runtime paths. A previously dispatched result may still reconcile for accounting.
No hydrated content enters Temporal history, and explicit retries cannot create
a new OCI attempt identity.

The signed runner envelope has `StepVersion:2`, `Input` (exact byte-envelope
bytes) and `Bundle` (exact bundle bytes). The runner validates binding, every
path/ref/content hash and size, ordered manifest equality and encoded bounds.
Only a derived child input is sent to stdin: selected refs/paths, state, event,
trusted publication metadata and the message sender. Control/provider credentials and hydrated bundle
bytes are not child stdin or environment. Paths are `/work/inputs/<manifest path>`.

## Files and recovery

The v2 Kubernetes template requests a Memory emptyDir with a 16 MiB size limit;
its tmpfs pages count toward the configured pool memory cap. `/work` and all
input ancestors belong to root and cannot be renamed or written by the child.
Files are0444; input directories are root-owned without group/other write.
`/work/output` belongs to root/group65532 with0770 permissions and is the child's
working directory, HOME and TMPDIR. The runner has CHOWN in addition to its
existing SETUID/SETGID/KILL; it has no DAC_OVERRIDE. V1 templates are unchanged.

Descriptor-relative no-follow writes and cleanup reconstruct a fresh workspace.
Symlinks are never followed. Only explicitly selected immutable files appear;
no file or RAM continuity is promised. A checkpoint is an ordinary artifact.
Wait for its genuine receipt, emit a replacement manifest containing its full
ref, then continue through another event. The example demonstrates this sequence.

## Bounds and policy units

V2 decoded bounds are state32KiB, event/message8KiB, manifest plus files64KiB,
artifact64KiB, and aggregate action bodies64KiB. Aggregate bodies count actual
artifact content, message bytes and gateway argument bytes across at most32
actions. Each file reference counts again for each materialized path. There are
at most16 files. Metadata strings and paths have their own bounds.

V2 `max_action_bytes` charges decoded action bodies. V1 retains its encoded
journal charge. V2 `max_program_bytes` charges immutable OCI configuration,
excluding the separately bounded initial manifest; its identity still includes
that manifest. State, fanout, time, retention and storage quotas still apply.

Encoded ceilings are conservative sums of simultaneous legal fields, using
`B(n)=4*ceil(n/3)` and worst-case6-byte JSON string escaping:

| Layer | Bound in bytes | Derivation |
|---|---:|---|
| Child output |353628|B(32768)+2*B(65536)+32*(4*128*6+1024)+4096|
| Child input |262152|2*B(65536)+B(32768)+B(8192)+32768 metadata|
| Bundle |121992|B(65536)+16*(3+240+128*6+64+128*6+256)+1024|
| Signed step payload |512320|B(child input)+B(bundle)+128|
| Outer HTTP/runner envelope |1187368|B(step)+B(child output)+32768|
| Input/output journals |263176 /354652|child input/output+1024 wrapper|
| Registration HTTP |131928|B(65536)+32768+6*(6*128+512)+4096|

A pool may declare a smaller output cap. Version-specific checks preserve v1's
128KiB output/journal and128KiB registration limits. V2 output byte supplements
must be complete; malformed, extra, or inconsistent transport fields reject.
The server assigns both action.ID and nested artifact.ID before v2 validation
and journaling. Authors supply content hashes/sizes, never Go canonical IDs.

Gateway results retain their complete verified response, digest and reported usage
in the existing operation ledger. Results up to8KiB arrive unchanged. If the
recipient is v2 and a terminal response exceeds8KiB (the gateway accepts up
to16KiB), its `gateway_result` event contains
`{"version":2,"status":"observation_too_large","response_digest":"…","response_bytes":16384}`.
A recipient of any version gets this event when the response is larger than the
event limit of its run (`max_event_bytes`).
This is an ordinary bounded disposition, not a model answer or a refund. The
paid operation remains succeeded, with its original usage; delivery cannot
cause recreation. V1 recipients retain their complete existing response up to the event limit of the run.

## Publication provenance and delivery

Verified catalog visibility atomically creates an immutable v2 receipt binding
producer agent, decision, action index/action ID, server event ID and complete
ArtifactRef. A separate bounded schedule delivers it to the producer. The event
origin is joined server-side into `PublicationReceipt`; event kind/data alone
never grant trust. External v2 events cannot use the `publication-` namespace.
Read authorization remains separate: genuine producer self-read is allowed
unless explicitly revoked; peers require exact grants. Self messages require an
allowed self route and do not imply permission to message peers.

Publication survives a full inbox or a finished recipient. Delivery retries at
most16 times within60 seconds, then records `undeliverable` with a reason. It
never invents a delivered receipt. Terminal delivery disposition is immutable;
only due time/attempt counters live in the schedule. Pending delivery blocks
closure until it settles. Evidence tables append at23(receipts),24(origins),
25(delivery dispositions); indices0..22 and their row shapes are unchanged.

The existing authenticated action detail projection optionally includes this
v2 receipt and delivery state. Pending metadata includes attempts/max16 and a
deadline; terminal metadata includes a reason. `delivered` means durable inbox
acceptance, not program consumption. Legacy actions omit these fields. Retained
integrity, tenant/run scope and expiry checks still apply; no content or private
object/provider coordinates are included.

## Sender of a message

The event of a peer message has only the body that the sender wrote. A step cannot trust a name in that body.
A program can ask for the sender: set `"message_sender": true` in the `program` of the registration.
The input of each step then has `MessageSender` if an agent sent the message event of the step. The value is the agent ID.

The dispatch of the message stores the sender in the row of the event, in the same transaction.
Event data, state and the API cannot set it. These events have no `MessageSender`:

- an event that the API sent, also with the kind `message`
- an event of another kind
- a message from before the upgrade
- a message whose event the API sent before the dispatch, with the same ID and the same data

A step must not trust the sender if the field is absent. A message with the status `delivered` can have no sender, so do not drop it without a different check.
The event ID is the action ID of the message. The API gives the full action at the agent that sent it. The kernel derives the sender again before it admits the step.

Obey this order when you start to use the option:

1. Upgrade each kernel role. An older API refuses the registration.
2. Use a program image with the runner of this release or a later one. An older runner refuses each step of such a program.
3. Register the agents with the option. Without the option, the input of each step has the same bytes as before.

Do not go back to an older kernel while a run has agents with the option. The older kernel blocks each of them at its next step.

## Evidence scope

Go tests use actual PostgreSQL and HTTP runners with explicit process/provider
doubles. A separate bounded Linux fixture tests actual root/nonroot file
permissions and launcher behavior. Python example tests use injected byte reads
and control-client doubles. These are distinct witnesses; none establishes
actual gVisor/OCI deployment, external object-service durability, HA or capacity.
