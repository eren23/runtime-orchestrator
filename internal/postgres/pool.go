package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"log/slog"
	"time"
)

// poolFailures pods in a row that do not get ready pause the refill of their pool for poolPause.
// ponytail: a fixed pause. Make it grow if a broken pool still costs too many pod starts.
const (
	poolFailures = 3
	poolPause    = 5 * time.Minute
)

// RetirePool marks each idle pod for cleanup. The maintenance role calls it at its start, for the pods that a crash
// left, and at its stop. It needs the plane authority (no hold, the current epoch).
func (s *Store) RetirePool(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, e := s.planeAuthority(ctx, tx); e != nil {
			return e
		}
		_, e := tx.Exec(ctx, `UPDATE pool_pods SET state='retiring' WHERE state<>'retiring'`)
		return e
	})
}

// PoolActive is true when a pool has start "pool" or "warm", or a pool row stays. Otherwise the maintenance role runs no pool lane.
func (s *Store) PoolActive(ctx context.Context) (bool, error) {
	if len(s.poolIDs()) > 0 {
		return true, nil
	}
	var rows bool
	e := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pool_pods)`).Scan(&rows)
	return rows, e
}

func (s *Store) poolIDs() []string {
	ids := []string{}
	for id, c := range s.runtimePools {
		if c.Pool.Start == "pool" || c.Pool.Start == "warm" {
			ids = append(ids, id)
		}
	}
	return ids
}

// DrainPool runs one pass over the idle pods and gives the number of rows that stay. It retires the rows that no step
// may claim, adds pods if refill is set, moves each new pod forward and cleans up each retiring pod. Each request to
// the cluster follows a saved object, as for an attempt. The error of one row goes to its reason column and does not
// stop the pass. The pass gives only its own errors, for example a missing plane authority.
func (s *Store) DrainPool(ctx context.Context, refill bool) (int, error) {
	pools := s.poolIDs()
	first := s.retirePoolRows(ctx, pools)
	if first == nil && refill {
		for _, id := range pools {
			for {
				added, e := s.addPoolPod(ctx, s.runtimePools[id].Pool)
				if e != nil && first == nil {
					first = e
				}
				if !added {
					break
				}
			}
		}
	}
	type row struct {
		id, state, namespace string
		placement, object    []byte
	}
	var rows []row
	q, e := s.pool.Query(ctx, `SELECT id,state,namespace,placement,object FROM pool_pods WHERE state<>'ready' ORDER BY created_at`)
	if e != nil {
		return 0, e
	}
	for q.Next() {
		var r row
		if e = q.Scan(&r.id, &r.state, &r.namespace, &r.placement, &r.object); e != nil {
			q.Close()
			return 0, e
		}
		rows = append(rows, r)
	}
	q.Close()
	for _, r := range rows {
		if e := s.drainPoolPod(ctx, r.id, r.state, r.namespace, r.placement, r.object); e != nil {
			reason := e.Error()
			if len(reason) > 256 {
				reason = reason[:256]
			}
			if _, e = s.pool.Exec(ctx, `UPDATE pool_pods SET reason=$2 WHERE id=$1 AND reason<>$2`, r.id, reason); e != nil {
				return 0, e
			}
		}
	}
	var left int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM pool_pods`).Scan(&left); e != nil {
		return 0, e
	}
	return left, first
}

// retirePoolRows retires each row that no step may claim. A creating row past the ready deadline of its pool
// (ProvisionSeconds) is a failed pod. poolFailures failed pods in a row pause the refill of the pool.
func (s *Store) retirePoolRows(ctx context.Context, pools []string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		v, e := s.planeAuthority(ctx, tx)
		if e != nil {
			return e
		}
		for _, id := range pools {
			p := s.runtimePools[id].Pool
			var failed int
			var reason string
			if e := tx.QueryRow(ctx, `WITH r AS (UPDATE pool_pods SET state='retiring' WHERE pool=$1 AND state='creating' AND created_at<=clock_timestamp()-$2*interval '1 second' RETURNING reason) SELECT count(*),COALESCE(max(reason),'') FROM r`, id, p.ProvisionSeconds).Scan(&failed, &reason); e != nil || failed == 0 {
				if e != nil {
					return e
				}
				continue
			}
			if reason == "" {
				reason = fmt.Sprintf("not ready in %d s", p.ProvisionSeconds)
			}
			var failures int
			var paused bool
			if e := tx.QueryRow(ctx, `INSERT INTO pool_refill(pool,failures,reason,after) VALUES($1,$2::int,$3,CASE WHEN $2::int>=$4::int THEN clock_timestamp()+$5*interval '1 second' END)
ON CONFLICT(pool) DO UPDATE SET failures=pool_refill.failures+EXCLUDED.failures,reason=EXCLUDED.reason,after=CASE WHEN pool_refill.failures+EXCLUDED.failures>=$4::int THEN clock_timestamp()+$5*interval '1 second' END
RETURNING failures,after IS NOT NULL`, id, failed, reason, poolFailures, poolPause.Seconds()).Scan(&failures, &paused); e != nil {
				return e
			}
			if paused {
				slog.Warn("pool refill paused", "pool", id, "failures", failures, "reason", reason)
			}
		}
		// Rows older than IdleSeconds, rows of a pool with no start "pool" or "warm" now (a new pool ID replaced it), and rows of
		// another admission namespace (a restore). The cleanup of the last kind needs a protected proof (poolTransport).
		if _, e = tx.Exec(ctx, `UPDATE pool_pods SET state='retiring' WHERE state<>'retiring' AND (created_at<=clock_timestamp()-$1*interval '1 second' OR NOT pool=ANY($2) OR namespace<>$3)`, runtimewire.IdleSeconds, pools, v.Namespace); e != nil {
			return e
		}
		// No claim takes a warm token past its idle limit, so the delete only removes tokens that no pass deleted.
		_, e = tx.Exec(ctx, `DELETE FROM warm_pods WHERE until<=clock_timestamp()`)
		return e
	})
}

// addPoolPod adds one pool pod row if the pool has fewer than PoolSize pods that are not retiring and its refill is not
// paused. The row takes a slot of the plane pod limit. The refill never takes the last free slot, so a step of another
// pool can always get one.
func (s *Store) addPoolPod(ctx context.Context, pool runtimewire.Pool) (bool, error) {
	var b [32]byte
	if _, e := rand.Read(b[:]); e != nil {
		return false, e
	}
	id := hex.EncodeToString(b[:])
	// The pod ID is the attempt and the input digest of the pool placement. The organization, run and agent stay empty.
	p := runtimewire.Placement{Binding: runtimewire.Binding{Attempt: id}, Pool: pool, InputDigest: id, Deadline: time.Now().UTC().Add(time.Duration(pool.IdleLife()) * time.Second)}
	pb, _ := json.Marshal(p)
	added := false
	e := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		v, e := s.planeAuthority(ctx, tx)
		if e != nil {
			return e
		}
		if e := admitSlots(ctx, tx, 2); e != nil {
			return e
		}
		var mine int
		var paused bool
		if e := tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM pool_pods WHERE pool=$1 AND state<>'retiring'),COALESCE((SELECT after>clock_timestamp() FROM pool_refill WHERE pool=$1),false)`, pool.ID).Scan(&mine, &paused); e != nil || mine >= pool.PoolSize || paused {
			return e
		}
		_, e = tx.Exec(ctx, `INSERT INTO pool_pods(id,pool,placement,namespace) VALUES($1,$2,$3,$4)`, id, pool.ID, pb, v.Namespace)
		added = e == nil
		return e
	})
	if errors.Is(e, capacity.ErrBusy) {
		return false, nil
	}
	return added, e
}

// poolProvider gives the configuration with the staged provider of a stored pool placement. A pool that left the
// configuration uses a configured provider of the same cluster: its configuration digest is the provider binding.
func (s *Store) poolProvider(p runtimewire.Placement) (runtimewire.PoolConfig, runtimewire.StagedProvider, bool) {
	c, ok := s.runtimePools[p.Pool.ID]
	if !ok && p.Pool.ProviderBinding != "" {
		for _, other := range s.runtimePools {
			if d, is := other.Provider.(interface{ ConfigurationDigest() string }); is && d.ConfigurationDigest() == p.Pool.ProviderBinding {
				c, ok = other, true
				break
			}
		}
	}
	staged, isStaged := c.Provider.(runtimewire.StagedProvider)
	return c, staged, ok && isStaged
}

// drainPoolPod moves one creating pod forward or cleans up one retiring pod. Each of them first needs the gate of the
// cleanup of an attempt: no hold and the namespace of the row, or a protected proof that names the pod.
func (s *Store) drainPoolPod(ctx context.Context, id, state, namespace string, placement, object []byte) error {
	if e := s.poolTransport(ctx, id, namespace); e != nil {
		return e
	}
	if state == "retiring" && object == nil {
		// A row with no object never sent a request to the cluster.
		_, e := s.pool.Exec(ctx, `DELETE FROM pool_pods WHERE id=$1 AND state='retiring' AND object IS NULL`, id)
		return e
	}
	var p runtimewire.Placement
	var o runtimewire.Object
	if json.Unmarshal(placement, &p) != nil || (object != nil && json.Unmarshal(object, &o) != nil) {
		return core.ErrInvalid
	}
	c, staged, ok := s.poolProvider(p)
	if !ok {
		return core.ErrDenied
	}
	p.Credential = s.attemptKey(id)
	save := s.poolSaver(ctx, id, p.Pool.ID, state, object)
	if state == "creating" {
		_, e := staged.Progress(ctx, p, o, save)
		return e
	}
	observed, e := staged.Cleanup(ctx, p, o, save)
	if e != nil {
		return e
	}
	exact := false
	if v, ok := c.Provider.(interface {
		ExactTermination(runtimewire.Placement, runtimewire.Object) bool
	}); ok {
		exact = v.ExactTermination(p, observed)
	}
	if !observed.CleanupComplete || !observed.Terminated || !exact {
		return runtimewire.ErrUnknown
	}
	_, e = s.pool.Exec(ctx, `DELETE FROM pool_pods WHERE id=$1 AND state='retiring'`, id)
	return e
}

// poolSaver is the compare-and-set of the object of one pool pod row. A creating pod needs the plane authority for each
// save. A saved object that is not pending makes the row ready and ends the failure count of its pool.
func (s *Store) poolSaver(ctx context.Context, id, pool, state string, prior []byte) func(runtimewire.Object) error {
	return func(o runtimewire.Object) error {
		raw, e := json.Marshal(o)
		if e != nil || len(raw) > 65536 {
			return core.ErrInvalid
		}
		next := state
		if state == "creating" && !o.Pending {
			next = "ready"
		}
		e = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			if state == "creating" {
				if _, e := s.planeAuthority(ctx, tx); e != nil {
					return e
				}
			}
			tag, e := tx.Exec(ctx, `UPDATE pool_pods SET object=$2,state=$3 WHERE id=$1 AND state=$4 AND object IS NOT DISTINCT FROM $5::bytea`, id, raw, next, state, prior)
			if e == nil && tag.RowsAffected() != 1 {
				e = core.ErrConflict
			}
			if e == nil && next != state {
				_, e = tx.Exec(ctx, `UPDATE pool_refill SET failures=0,reason='',after=NULL WHERE pool=$1`, pool)
			}
			return e
		})
		if e != nil {
			return e
		}
		prior, state = raw, next
		return nil
	}
}
