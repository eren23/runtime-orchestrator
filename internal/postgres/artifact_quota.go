package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
)

// ArtifactStorageLimits bound the retained artifact owners and their bytes.
type ArtifactStorageLimits struct{ Objects, Bytes, TenantObjects, TenantBytes, RunObjects, RunBytes, Pending int64 }

func defaultArtifactLimits() ArtifactStorageLimits {
	return ArtifactStorageLimits{Objects: 1000000, Bytes: 1 << 40, TenantObjects: 10000, TenantBytes: 1 << 30, RunObjects: 1000, RunBytes: 1 << 26, Pending: 64}
}

func (l ArtifactStorageLimits) Valid() bool {
	max := defaultArtifactLimits()
	return orderedArtifactLimits(l.RunObjects, l.TenantObjects, l.Objects, max.Objects) &&
		orderedArtifactLimits(l.RunBytes, l.TenantBytes, l.Bytes, max.Bytes) &&
		l.Pending > 0 && l.Pending <= max.Pending
}

func orderedArtifactLimits(run, tenant, total, ceiling int64) bool {
	return run > 0 && run <= tenant && tenant <= total && total <= ceiling
}

// Bind the same limits on each replica before it accepts work.
func (s *Store) ConfigureArtifactLimits(ctx context.Context, limits *ArtifactStorageLimits) error {
	l := defaultArtifactLimits()
	if limits != nil {
		l = *limits
	}
	if !l.Valid() {
		return core.ErrInvalid
	}
	raw, _ := json.Marshal(l)
	tag, err := s.pool.Exec(ctx, `UPDATE artifact_quota_lock SET limits=$1 WHERE singleton AND (limits IS NULL OR limits=$1)`, raw)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return core.ErrConflict
	}
	return nil
}

// Bytes is retained logical content per owner, not PostgreSQL physical allocation.
// A catalog row and its publication are one owner. Staging OR held keeps its full
// charge. Local outputs have no publication row and therefore count separately.
func (s *Store) reserveStorage(ctx context.Context, tx pgx.Tx, k core.Scope, size int64, pending bool) error {
	l, err := lockArtifactStorage(ctx, tx)
	if err != nil {
		return err
	}
	var total, tb, tenant, tenantb, run, runb, pend int64
	e := tx.QueryRow(ctx, `WITH owners AS (
 SELECT org,run,size,state NOT IN ('published','cleaned') AS pending FROM artifact_publications WHERE staged OR held
 UNION ALL SELECT org,run,size,state NOT IN ('ready','cleaned') FROM input_ingests WHERE staged OR held
 UNION ALL SELECT o.org,o.run,o.size,EXISTS(SELECT 1 FROM proposed_actions p WHERE p.org=o.org AND p.run=o.run AND p.agent=o.agent AND p.action=o.action AND p.state='pending') FROM local_artifact_owners o
 UNION ALL SELECT a.org,a.run,a.size,false FROM execution_artifacts a WHERE NOT EXISTS(SELECT 1 FROM artifact_publications p WHERE p.org=a.org AND p.run=a.run AND p.action=a.action AND p.agent=a.agent) AND NOT EXISTS(SELECT 1 FROM local_artifact_owners o WHERE o.org=a.org AND o.run=a.run AND o.agent=a.agent AND o.action=a.action)
 UNION ALL SELECT a.org,a.run,octet_length(decode(convert_from(a.payload,'UTF8')::jsonb->>'Content','base64')),a.state='pending' FROM proposed_actions a WHERE convert_from(a.payload,'UTF8')::jsonb->>'Kind'='artifact' AND NOT EXISTS(SELECT 1 FROM artifact_publications p WHERE p.org=a.org AND p.run=a.run AND p.agent=a.agent AND p.action=a.action) AND NOT EXISTS(SELECT 1 FROM local_artifact_owners o WHERE o.org=a.org AND o.run=a.run AND o.agent=a.agent AND o.action=a.action) AND NOT EXISTS(SELECT 1 FROM execution_artifacts c WHERE c.org=a.org AND c.run=a.run AND c.agent=a.agent AND c.action=a.action)
 ) SELECT count(*),COALESCE(sum(size),0),count(*) FILTER(WHERE org=$1),COALESCE(sum(size) FILTER(WHERE org=$1),0),count(*) FILTER(WHERE org=$1 AND run=$2),COALESCE(sum(size) FILTER(WHERE org=$1 AND run=$2),0),count(*) FILTER(WHERE pending) FROM owners`, k.OrganizationID, k.ExperimentID).Scan(&total, &tb, &tenant, &tenantb, &run, &runb, &pend)
	if e != nil {
		return e
	}
	if total >= l.Objects || tb > l.Bytes-size || tenant >= l.TenantObjects || tenantb > l.TenantBytes-size || run >= l.RunObjects || runb > l.RunBytes-size || (pending && pend >= l.Pending) {
		return core.ErrExhausted
	}
	return nil
}

// Admission already owns its experiment/agent locks. This global lock is taken
// after them and never acquires run authority in the opposite order.
func lockArtifactStorage(ctx context.Context, tx pgx.Tx) (ArtifactStorageLimits, error) {
	var raw []byte
	var l ArtifactStorageLimits
	if err := tx.QueryRow(ctx, `SELECT limits FROM artifact_quota_lock WHERE singleton FOR UPDATE`).Scan(&raw); err != nil {
		return l, err
	}
	// Read the binding after the lock wait. A previous owner can commit it during the wait.
	if err := requireDevelopmentArtifacts(ctx, tx); err != nil {
		return l, err
	}
	if raw == nil {
		return defaultArtifactLimits(), nil
	}
	if json.Unmarshal(raw, &l) != nil || !l.Valid() {
		return l, core.ErrInvalid
	}
	return l, nil
}

// RequireDevelopmentArtifacts refuses a database that the removed S3 artifact
// store bound: its artifact bytes are not in PostgreSQL. That store wrote the
// one artifact_storage_config row. Startup and local dispatch call this check.
func (s *Store) RequireDevelopmentArtifacts(ctx context.Context) error {
	return requireDevelopmentArtifacts(ctx, s.pool)
}

func requireDevelopmentArtifacts(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) error {
	var configured bool
	if e := q.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM artifact_storage_config)`).Scan(&configured); e != nil {
		return e
	}
	if configured {
		return core.ErrDenied
	}
	return nil
}
