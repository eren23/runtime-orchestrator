# Immutable experiment inputs

Authenticated operators can `POST /v1/experiments/{run}/artifacts` with:

```json
{
  "version": 1,
  "operation_id": "upload-1",
  "idempotency_key": "upload-1",
  "expected_revision": 1,
  "media_type": "text/plain",
  "size": 5,
  "sha256": "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
  "content": "aGVsbG8="
}
```

Organization and uploader come from the authenticated principal. The request has
no producer agent, external URL, object key, storage version, or credential field.
Readers cannot ingest or change grants. The encoded HTTP body is at most 128 KiB;
decoded content is independently limited to 64 KiB. Size and SHA256 must match.
Media types are lowercase MIME types without parameters.

The 202 response contains an immutable `receipt` with `state: "accepted"` and
`publication: "pending"`, the complete immutable `ref`, and a separate current
`publication` value. The server writes the bytes in the same transaction as the
receipt. Thus a new input shows `ready` at once. An old input of the removed S3
store can still show `pending` or `quarantined`. Acceptance never turns
into a different receipt. Retry the same operation/idempotency identities and
request after an uncertain reply. A different request or authenticated uploader
under either identity conflicts, including after the run revision advances.
Poll `GET /v1/experiments/{run}/input-ingests/{operation}` for current publication.
`GET /v1/experiments/{run}/artifacts/{artifact_id}` returns the bytes after it
checks their size and SHA-256. This is an operator read, not an agent
authorization API.

An ArtifactRef has exactly `version:1`, `artifact_id`, `sha256`, `size`, and
`media_type`. The server derives each input ID: the prefix `input-` and a digest
of the organization, run and operation identity.

## Storage and quotas

Input bytes stay in PostgreSQL. There is no S3 artifact store. One transaction reserves the quota, writes
the ingest row with the state `ready`, and writes the bytes. No publication pass
runs for inputs.

The default limits are 1,000,000 objects and 1 TiB per deployment,
10,000 objects and 1 GiB per tenant, 1,000 objects and 64 MiB per run,
and 64 pending owners across the deployment. These are development limits.
They do not measure throughput or available disk space.

To change the limits on a disposable plane, set `ArtifactLimits` in the
runtime file for each role that loads it.
The mission field `artifact_limits` supplies the same values to each role
in `campaign/plane.sh`. A run request cannot change them.

```json
{
  "ArtifactLimits": {
    "RunObjects": 5000, "TenantObjects": 10000, "Objects": 1000000,
    "RunBytes": 67108864, "TenantBytes": 1073741824, "Bytes": 1099511627776,
    "Pending": 64
  }
}
```

Set all seven fields to positive integers. For objects and bytes, keep
the run limit at or below the tenant limit. Keep the tenant limit at or
below the deployment limit.

The deployment limits cannot exceed 1,000,000
objects and 1 TiB. The maximum for `Pending` is 64.

Run the schema migration before startup. The first runtime binds the limits
to the database. An omitted block binds the defaults. The database keeps the
limits across migrations and restarts.

A different configuration stops startup.
Use a fresh disposable database for a different policy. The legacy
`--artifact-config` option remains unavailable.

One durable quota lock serializes each reservation. The count includes input
ingests, local output owners, outputs without an owner row, pending artifact
proposals and the publication rows of the removed store. The count does not add
a catalog row and its owner row two times. The existing per-agent output
allowance and the 13-byte logical quota contract stay unchanged. The decision
transaction reserves each new local output owner, also for a pending proposal.

The removed store wrote one row in `artifact_storage_config`. A database with
that row has artifact bytes outside PostgreSQL. Startup, local dispatch and each
quota reservation refuse such a database. The read path also refuses an old
artifact of that store with a content-unavailable error.

`Bytes` is the logical retained content of an owner that has the `staged` or
`held` flag. It is not PostgreSQL disk allocation. An input keeps one canonical
request with base64 content (at most 128 KiB, enforced in SQL), one receipt (at
most 2 KiB) and one copy of the bytes (at most 64 KiB). WAL, index and JSON row
overhead is separate. A grant request is at most 4 KiB and an exact ref at most
1 KiB. A run has at most 4,096 immutable grant operations. The retention
manifest includes the input rows.

## Grants and manifest resolution

`POST /v1/experiments/{run}/artifact-read-grants` accepts `version:1`,
`operation_id`, `idempotency_key`, `expected_revision`, `agent_id`, `ref`, and
`allow`. It requires an existing agent and exact published scoped ref. Accepted
allow/revoke operations are immutable, have authenticated actor provenance, and
return a stable receipt. The greatest persisted sequence for the artifact/agent
controls access. A revoke overrides a prior allow. Inputs can be shared with
multiple explicit agents. An output's genuine producer may read its own artifact
or checkpoint; any explicit latest revoke overrides that self-read rule. Peers
need an exact explicit grant. No child enumeration or control-token route exists.

The manifest schema is:

```json
{
  "version": 1,
  "application": "example",
  "application_version": "1",
  "instructions": "Read the supplied raw file.",
  "files": [{"path": "data/source.txt", "ref": {"version": 1, "artifact_id": "input-...", "sha256": "...", "size": 5, "media_type": "text/plain"}}]
}
```

At most 16 files and 16 KiB instructions are accepted. The exact UTF-8 manifest bytes
plus the decoded file sizes **per path** must total at most 64 KiB. Duplicate JSON
keys, unknown fields, absolute/parent/backslash/drive/percent/control paths,
non-ASCII names, Windows device names, trailing dots/spaces, duplicate/casefold
and ancestor collisions are rejected. Paths are at most 240 ASCII characters,
with components at most 64 characters from letters, digits, underscore, hyphen,
and interior dots. Only raw files are resolved; archive media/signatures and
symlink descriptors are rejected. No extraction or URL fetching occurs.

Worker interfaces:

* `ResolveArtifactForInput(ctx, trusted program.Input, ArtifactRef)` checks the
  exact persisted activation, current decision/cursor/state/policy and step-grant
  deadline, full ref, scope, grant, and verified bytes. It rechecks after I/O.
  Missing/foreign/ungranted refs return the same denial.
* `ResolveInputManifest(ctx, trusted program.Input, rawManifest)` returns
  `inputbundle.InputBundle{Manifest, Files}` preserving the exact raw manifest and
  ordered `{Path, Ref, Content}`. It rechecks all grants after resolving the bundle.
* `RecheckInputManifest` checks current authority and refs. The PostgreSQL helper
  `inputManifestAuthority(ctx, tx, experiment, trustedInput, decodedManifest)`
  is the check of the initial Execute transaction under its existing lock.

The admission of a step/v2 program stores the exact manifest and bundle bytes.
Retries use the same bytes, and the authority check runs immediately before the
first Execute. A child gets no API token. See [step/v2](step-v2.md) for the files
of a step and the publication receipts.

## Retention and verification scope

The retained evidence list keeps the input tables at these indices: 19
`artifact_read_grants`, 20 `input_artifacts`, 21 `input_ingests` and 22
`local_artifact_owners`. Run closure refuses a run that has an input in a state
other than `ready` or `cleaned`. The old scheduling columns of `input_ingests`
stay unchanged, so existing row hashes stay valid.

Local tests use actual PostgreSQL and HTTP. They show the tested persistence,
authorization and recovery behavior. They do not show production capacity or HA
qualification.
