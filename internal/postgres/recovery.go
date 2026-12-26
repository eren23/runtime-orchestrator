package postgres

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/jackc/pgx/v5"
	"strings"
)

func validActivation(a recovery.Activation) bool {
	if !program.SafeID(a.Deployment) || a.Epoch == 0 || !revision(a.Epoch) || len(a.Namespace) > 48 || strings.Contains(a.Namespace, "~") || a.Namespace != "" && !program.SafeID(a.Namespace) || len(a.Evidence) > 128 {
		return false
	}
	refs := map[string]bool{}
	for _, v := range a.Evidence {
		_, err := hex.DecodeString(v.Digest)
		if !program.SafeID(v.Reference) || refs[v.Reference] || v.Deployment != a.Deployment || v.Epoch != a.Epoch || v.Generation == 0 || !revision(v.Generation) || !validID(v.Issuer) || v.Source == "" || len(v.Source) > 2048 || len(v.Digest) != 64 || err != nil || v.ExpiresAt.IsZero() || len(v.AuthorityIDs) == 0 || len(v.AuthorityIDs) > 32 || len(v.Coverage) > 32 {
			return false
		}
		for _, id := range v.AuthorityIDs {
			if !validID(id) {
				return false
			}
		}
		refs[v.Reference] = true
	}
	return true
}

// InstallRecovery is called only by the protected deployment command before
// traffic/dispatch credentials. Restoring a cleared byte-identical database
// without issuing this outside-DB activation is outside the trust contract.
func (s *Store) InstallRecovery(ctx context.Context, v recovery.Install) error {
	a := v.Activation
	if !validActivation(a) || !validID(v.Actor) || v.Reason == "" || len(v.Reason) > 2048 {
		return core.ErrInvalid
	}
	tx, e := s.pool.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	var old recovery.State
	var virgin bool
	if e = tx.QueryRow(ctx, `SELECT epoch,deployment,admission_namespace,held,reason,virgin FROM recovery_authority WHERE singleton FOR UPDATE`).Scan(&old.Epoch, &old.Deployment, &old.Namespace, &old.Held, &old.Reason, &virgin); e != nil {
		return e
	}
	if old.Epoch == a.Epoch && old.Deployment == a.Deployment && old.Namespace == a.Namespace {
		return nil
	}
	held := true
	switch v.Mode {
	case "new":
		if !virgin || old.Deployment != "" || a.Epoch != old.Epoch || a.Namespace != "" || v.ExpectedEpoch != old.Epoch {
			return core.ErrDenied
		}
		held = false
	case "restore":
		if a.Namespace == "" || a.Namespace == old.Namespace || a.Deployment == old.Deployment || old.Epoch != v.ExpectedEpoch || a.Epoch != old.Epoch+1 {
			return core.ErrConflict
		}
	default:
		return core.ErrInvalid
	}
	_, e = tx.Exec(ctx, `UPDATE recovery_authority SET epoch=$1,deployment=$2,admission_namespace=$3,held=$4,reason=$5,virgin=false,generation=CASE WHEN $4 THEN generation+1 ELSE generation END WHERE singleton`, a.Epoch, a.Deployment, a.Namespace, held, v.Reason)
	if e != nil {
		return e
	}
	return tx.Commit(ctx)
}

// ConfigureRecovery binds a process to immutable protected startup material.
// It never obtains activation identity from the product database.
func (s *Store) ConfigureRecovery(ctx context.Context, a recovery.Activation) error {
	if !validActivation(a) {
		return core.ErrInvalid
	}
	state, e := s.RecoveryState(ctx)
	if e != nil {
		return e
	}
	if state.Epoch != a.Epoch || state.Deployment != a.Deployment || state.Namespace != a.Namespace {
		return core.ErrDenied
	}
	raw, _ := json.Marshal(a)
	var copy recovery.Activation
	_ = json.Unmarshal(raw, &copy)
	s.recoveryMu.Lock()
	defer s.recoveryMu.Unlock()
	s.recovery = &copy
	return nil
}
func (s *Store) activation() *recovery.Activation {
	s.recoveryMu.RLock()
	defer s.recoveryMu.RUnlock()
	return s.recovery
}
func (s *Store) RecoveryState(ctx context.Context) (v recovery.State, e error) {
	e = s.pool.QueryRow(ctx, `SELECT epoch,deployment,admission_namespace,held,reason,generation FROM recovery_authority WHERE singleton`).Scan(&v.Epoch, &v.Deployment, &v.Namespace, &v.Held, &v.Reason, &v.Generation)
	return
}

// planeAuthority requires the current recovery authority of this process, not held. The pool lane uses it with no run.
func (s *Store) planeAuthority(ctx context.Context, tx pgx.Tx) (recovery.State, error) {
	var v recovery.State
	a := s.activation()
	if a == nil {
		return v, core.ErrDenied
	}
	if e := tx.QueryRow(ctx, `SELECT epoch,deployment,admission_namespace,held FROM recovery_authority WHERE singleton FOR SHARE`).Scan(&v.Epoch, &v.Deployment, &v.Namespace, &v.Held); e != nil {
		return v, e
	}
	if v.Held || v.Epoch != a.Epoch || v.Deployment != a.Deployment || v.Namespace != a.Namespace {
		return v, core.ErrDenied
	}
	return v, nil
}

// Caller already holds run/agent locks, when present. Recovery's singleton
// shared lock precedes allocator locks; hold/clear never acquires run locks.
func (s *Store) freshAuthority(ctx context.Context, tx pgx.Tx, k core.Scope, create bool) error {
	v, e := s.planeAuthority(ctx, tx)
	if e != nil {
		return e
	}
	if v.Namespace == "" {
		return nil
	}
	if create {
		if !strings.HasPrefix(k.ExperimentID, v.Namespace+"-") || len(k.ExperimentID) <= len(v.Namespace)+1 {
			return core.ErrDenied
		}
		return nil
	}
	var ns string
	var epoch uint64
	if e := tx.QueryRow(ctx, `SELECT namespace,epoch FROM recovery_scopes WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&ns, &epoch); e != nil {
		// Only a run with no scope row has no authority. Another error is not a refusal.
		if errors.Is(e, pgx.ErrNoRows) {
			return core.ErrDenied
		}
		return e
	}
	if ns != v.Namespace || epoch != v.Epoch {
		return core.ErrDenied
	}
	return nil
}
