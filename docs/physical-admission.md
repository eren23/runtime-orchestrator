# Plane pod limit

The plane has one pod limit, `P`. It is `GlobalActive` in the protected startup
configuration `PhysicalLimits`. The default is four. The other seven fields
have no effect. Replicas must declare identical configuration bytes. A mismatch
returns `ErrConflict`. A replica using defaults keeps any existing configuration.

Each runtime attempt owns one slot while `released` is false. Ownership starts
before the provider Create call. It includes attempts with an unknown outcome
or no returned provider identity. The slot count spans all tenants, runs and
pools in the plane.

Admission holds the run lock, then the plane advisory lock `727184903`.
It counts unreleased attempts in a separate statement after taking the lock.
It inserts the attempt in the same transaction only when the count is below
`P`. At the limit it returns `ErrBusy`. The existing scheduling wait handles
that result. Admission requires read committed isolation. Other isolation
levels return `ErrDenied`.

A retry of the original decision reuses its stored attempt. It takes no new
slot or financial reservation. Ownership is checked before Create, Progress
and Execute. A released attempt cannot dispatch again.

A slot is released only after the existing exact termination and identity
checks pass. Release is idempotent. A timeout, a missing object, an accepted
cancel or a stored result alone does not release it. Unknown outcomes stay
held. Secret and Service residue can remain after a slot is released.
Unresolved cleanup still blocks run closure. Financial reservations and
settlement follow their existing rules independently of slot release.

The old pending heads, physical counters, allocation tables, pool controls and
connector acknowledgements are removed. The pool admission endpoint is removed.
Platform authority still grants no tenant role. Tenant roles and request
headers cannot grant platform authority.

This schema is for fresh planes. Migration refuses an existing plane without
the `slim_schema` table before running DDL. It creates the marker row only for
a fresh schema. Each serving or worker role also requires that row at startup.
An existing table with no marker row cannot be used to attest an old plane.

Local tests do not qualify provider isolation, HA, throughput or production
capacity. PostgreSQL scenarios skip explicitly when no test database is set.
