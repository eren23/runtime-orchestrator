# Scenario evidence

An evidence record answers whether an intent held under a specific fault. The required fields are deliberately independent of any test framework:

```json
{
  "scenario": "workflow-01",
  "scenario_version": 1,
  "source_revision": "exact commit",
  "profile": "local-real-services",
  "dependencies": {"postgres": "exact version", "temporal": "exact version"},
  "preconditions": ["isolated schema created", "service health witnessed"],
  "action": "successful workflow start followed by lost dispatcher reply",
  "witnesses": [{"kind": "database", "observation": "same operation advances once"}],
  "invariant": "one logical command despite repeated delivery",
  "deadline_seconds": 60,
  "duration_seconds": 0,
  "verdict": "inconclusive",
  "reason": "placeholder; this example is not executed evidence",
  "cleanup": {"status": "pending", "resources": []}
}
```

Use `pass`, `fail`, `inconclusive`, or `unsupported`. Lack of a required service is `unsupported`; lack of a conclusive observation is `inconclusive`. Neither is a pass. Cleanup status is `confirmed`, `pending`, or `failed` independently of the functional verdict. Do not make a failed scenario disappear because its cleanup succeeded.

Record the actual fault and a witness outside the component claiming success. For an authorization denial, include an authorized positive control using the same route. For resource deletion, observe the provider object identified by UID/generation; an accepted delete request is insufficient. For process failure, distinguish a fresh connection from a killed process, a killed process from node loss, and node loss from regional failure.

Use exact resource identities and bounded log excerpts. Never include credentials, raw private prompts or full environment dumps. Essential operation/authority/liability evidence remains available even when diagnostic content tracing is disabled.

Capacity evidence additionally includes offered, accepted and rejected load; payload size; active and logical populations separately; measured latency distributions; cost/reservations; actual resource inventory; and a final cleanup witness. A row-count benchmark is not a million-agent activation benchmark.

The local public-SDK runner in `scripts/evidence/run.py` implements the bounded development subset. Its offered requests reconcile into accepted, rejected, errors and unknown outcomes; malformed successful mutation replies and mutation 5xx responses remain unknown. Only definitive 4xx responses count as rejected; GET 5xx counts as an error. Percentiles use nearest rank `ceil(p*n)` over the reported client dispatch-to-response/error samples. Status and validated acceptance distributions are separate. Accepted here describes a validated HTTP/API observation, not physical execution or provider settlement.

The runner reports ever-observed logical activation separately from actual runtime sandboxes, which remain unknown without an independent provider observation. Functional progression may pass while cleanup remains pending. A current Temporal `NotFound` observation does not rule out an earlier in-flight Start completing later. Application SQL/S3, runner files, Temporal history and backups retain separate cleanup scopes.

The function `validate_witness` in `scripts/evidence/run.py` bounds and checks a supplied witness file's shape, freshness, identities and consistency. It does not authenticate its provenance or turn it into a passing capacity/isolation result. This repository has no profile for 10k, 100k or 1m agents, and no such load ran.

Exact witness consistency requires nonempty, bounded scope, UID, generation, owner and state. Object-version and backup observations additionally require a version and lowercase 64-digit SHA-256 content digest; supplied digests for other kinds use the same form. Provider generation/version identities remain opaque. These checks do not authenticate witnesses: `authenticity=unverified` and `qualification=inconclusive` remain explicit.

Resolved workload preflight packets write `runtime-plan.json` beside `plan.json`. Review commands are relative to the packet's recorded `command_working_directory`. Offline packet creation never runs kubectl or applies a manifest.
