# Python SDK 0.1.0

Python >=3.10. No required third-party runtime/build dependencies. Install with:

```sh
python3 -m venv .venv
.venv/bin/python -m pip install --no-index --no-build-isolation --no-deps ./sdk/python
```

The versioned package includes a small PEP 517 wheel backend to avoid requiring setuptools or downloading build dependencies. The environment must already provide pip. `PYTHONPATH=sdk/python` also works without installation.

```python
from runtime_orchestrator import Client, Command, PolicyPatch, OutcomeUnknown
client = Client('http://127.0.0.1:8080', token=token_from_environment, timeout=5)
policy = client.policy('demo')
command = Command('pause-1', 'pause-1', policy['revision'], 'update',
                  PolicyPatch(pause_new_admission=True))
try:
    receipt = client.command('demo', command)
except OutcomeUnknown:
    # Query first; a not_found receipt can still race an in-flight acceptance.
    # Explicitly replay `command` with the same bytes; never create a new ID.
    receipt = client.receipt('demo', command.operation_id)
```

`Command` freezes complete bytes, operation identity and revision. It does not hash the program or retry automatically. API errors expose sanitized `status`/`code`; response bodies and credentials are never echoed. Timeout/transport failure during a mutation means `OutcomeUnknown`. Keep credentials in memory and call `logout()` when done. Use HTTPS except explicit loopback HTTP. Redirects are refused.

Methods: `create`, `list`, `inspect`, `command`, `receipt`, `events`, `policy`, `execution_limits`, `me`; `agents`, `register_agent`, `agent`, `submit_event`, `retry_agent`, `decisions`, `decision`, `actions`, `action`, `artifact`, `artifact_bytes`. Registration/event/retry bodies use the server's exact snake_case API; choose stable IDs before submitting and explicitly replay the same input after ambiguous outcomes. Registration defaults omit `program_digest`; retain the server-returned digest. `artifact_bytes` independently validates base64, length and SHA256.

CLI example: `ORCHESTRATOR_TOKEN=... runtime-orchestrator --api http://127.0.0.1:8080 list`. See `examples/two_agents.py` for actual public development execution and its honest runtime limitations. All pages accept `limit=1..100`, `cursor` from the previous response. Responses are bounded to 1 MiB by default (constructor permits 256 bytes..4 MiB).

Mutation HTTP 5xx responses raise `OutcomeUnknown` (with the HTTP status), including a committed mutation whose reply was replaced by 502/503/504. Retain the same `Command`; use receipt reconciliation or identical replay. GET 5xx and definitive 4xx responses remain `APIError`.

For operator uploads, `InputUpload(operation_id, idempotency_key, revision,
content_bytes, media_type)` freezes an exact request. Use `Client.upload_input`,
`input_status` and `grant_input`; an accepted upload is not necessarily ready.
Keep the same request after `OutcomeUnknown`. No uploader identity comes from
these request bodies.

Credentialless programs import `runtime_orchestrator.authoring`. `StepInput.decode`
keeps authoritative `state_bytes` and `event_bytes`; parsed views preserve Python
large integers. `encode_output`, `message`, `artifact`/`checkpoint`, `gateway`,
`finish` and `input_manifest` enforce v2 bounds. `publication_receipt` uses only
the server-joined field, never the event kind. Builders leave canonical IDs to
the server. Input paths live below `/work/inputs`, writable scratch below
`/work/output`; reconstruct checkpoints explicitly. See [step/v2](../../docs/step-v2.md)
and [the upload-run CLI](../../examples/input_run.py). The program never needs a
Client instance, API bearer, provider credential or network lookup.

The parsed `StepInput.manifest` view treats omitted or null `instructions` as
`""`, and omitted or null `files` as `[]`, matching the server's manifest decoder.
These defaults do not change the original `InputManifest` byte supplement or
explicit `next_input_manifest` bytes. Unknown fields and invalid types/refs still reject.
