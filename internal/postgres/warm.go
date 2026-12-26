package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"time"
)

// The warm lane: a pool with start "warm". The first step of an agent claims a pool pod. A completed step keeps the pod
// for the next step of the same agent of the same run (keepWarm). The next step takes it (claimWarm). The step that
// gave its pod to a later step ("handed") is confirmed with the termination of the pod at its end (warmGate).

// handedWait is the time after the pod deadline when a handed step looks for the end of its pod with no trigger.
const handedWait = 300 * time.Second

// claimWarm takes the warm pod of the agent of in if its token is valid. In the admission transaction it deletes the
// token, releases the holder (its slot moves to the new attempt) and moves the next cleanup pass of the holder to the
// pod end. It gives the holder object with no execution deadline. The new attempt rebinds the pod from that object.
func claimWarm(ctx context.Context, tx pgx.Tx, in program.Input, p *runtimewire.Placement) ([]byte, error) {
	k := in.Scope
	var holder, pod string
	var raw, placement []byte
	e := tx.QueryRow(ctx, `WITH t AS (DELETE FROM warm_pods WHERE org=$1 AND run=$2 AND agent=$3 AND pool=$4 AND until>clock_timestamp() RETURNING decision,pod)
UPDATE runtime_attempts r SET released=true FROM t WHERE r.org=$1 AND r.run=$2 AND r.agent=$3 AND r.decision=t.decision AND r.state='result' AND NOT r.released AND r.cleanup<>'confirmed' RETURNING r.decision,t.pod,r.object,r.placement`, k.OrganizationID, k.ExperimentID, in.AgentID, p.Pool.ID).Scan(&holder, &pod, &raw, &placement)
	if errors.Is(e, pgx.ErrNoRows) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	var hp runtimewire.Placement
	var o runtimewire.Object
	if json.Unmarshal(placement, &hp) != nil || json.Unmarshal(raw, &o) != nil || hp.Pod != pod || hp.PodDeadline == nil {
		return nil, core.ErrConflict
	}
	if _, e = tx.Exec(ctx, `UPDATE runtime_cleanup_schedule SET next_at=$5 WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, k.OrganizationID, k.ExperimentID, in.AgentID, holder, hp.PodDeadline.Add(handedWait)); e != nil {
		return nil, e
	}
	o.ExecutionDeadline, o.ExecutionStartedAt = nil, nil
	p.Pod, p.PodDeadline = pod, hp.PodDeadline
	b, _ := json.Marshal(o)
	return b, nil
}

// keepWarm sets the cleanup time of a warm attempt after its result. A completed step of a run that is not fenced or
// paused keeps its pod: the token lets the next step of the agent take it until the idle limit, and the first cleanup
// pass is due at that limit. Each other result ends the pod now. A late writer of the result changes nothing for an
// attempt that gave its pod away or that a cleanup pass touched. It gives false for each other attempt.
func keepWarm(ctx context.Context, tx pgx.Tx, x core.Experiment, in program.Input, p runtimewire.Placement, state string) (bool, error) {
	if p.Pool.Start != "warm" || p.Pod == "" || p.PodDeadline == nil {
		return false, nil
	}
	k := in.Scope
	if state == "completed" && !x.Fenced && !x.Paused {
		// A claimed step gets at least the exposure of the pool before the pod deadline.
		until := time.Now().UTC().Add(runtimewire.IdleSeconds * time.Second)
		if end := p.PodDeadline.Add(-time.Duration(p.Pool.ExposureSeconds()) * time.Second); end.Before(until) {
			until = end
		}
		tag, e := tx.Exec(ctx, `WITH t AS (INSERT INTO warm_pods(org,run,agent,pool,pod,decision,until) SELECT $1::text,$2::text,$3::text,$5::text,$6::text,$4::text,$7::timestamptz FROM runtime_attempts r JOIN runtime_cleanup_schedule q USING(org,run,agent,decision) WHERE r.org=$1 AND r.run=$2 AND r.agent=$3 AND r.decision=$4 AND r.state='result' AND NOT r.released AND r.cleanup='pending' AND q.attempts=0 AND $7::timestamptz>clock_timestamp()
ON CONFLICT(org,run,agent) DO UPDATE SET pool=EXCLUDED.pool,pod=EXCLUDED.pod,decision=EXCLUDED.decision,until=EXCLUDED.until WHERE warm_pods.until<=clock_timestamp() OR warm_pods.decision=EXCLUDED.decision RETURNING until)
UPDATE runtime_cleanup_schedule q SET next_at=t.until FROM t WHERE q.org=$1 AND q.run=$2 AND q.agent=$3 AND q.decision=$4`, k.OrganizationID, k.ExperimentID, in.AgentID, in.DecisionID, p.Pool.ID, p.Pod, until)
		if e != nil || tag.RowsAffected() == 1 {
			return true, e
		}
	}
	_, e := tx.Exec(ctx, `UPDATE runtime_cleanup_schedule q SET next_at=LEAST(q.next_at,clock_timestamp()) FROM runtime_attempts r WHERE q.org=$1 AND q.run=$2 AND q.agent=$3 AND q.decision=$4 AND r.org=q.org AND r.run=q.run AND r.agent=q.agent AND r.decision=q.decision AND NOT r.released`, k.OrganizationID, k.ExperimentID, in.AgentID, in.DecisionID)
	return true, e
}

// warmGate runs before the first request of a cleanup pass of a warm attempt. It deletes the token of the attempt, so
// no later step can take the pod after this point. An attempt that gave its pod to a later step of its agent waits for
// the end of the pod: the gate gives the confirmed receipt of the last attempt of the pod, or ErrUnknown before that.
// For each other attempt the gate gives nil, and the attempt ends its pod with the cleanup of main.
func (s *Store) warmGate(ctx context.Context, k core.Scope, agent, decision string, r runtimeAttempt) (*runtimewire.Object, error) {
	var p runtimewire.Placement
	if json.Unmarshal(r.Placement, &p) != nil || p.Pool.Start != "warm" || p.Pod == "" {
		return nil, nil
	}
	var cleanup string
	var receipt []byte
	e := s.mutate(ctx, k, func(tx pgx.Tx, _ core.Experiment) error {
		if _, e := tx.Exec(ctx, `DELETE FROM warm_pods WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, k.OrganizationID, k.ExperimentID, agent, decision); e != nil {
			return e
		}
		e := tx.QueryRow(ctx, `SELECT cleanup,cleanup_receipt FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND cursor>(SELECT cursor FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4) AND convert_from(placement,'UTF8')::jsonb->>'Pod'=$5 ORDER BY cursor DESC LIMIT 1`, k.OrganizationID, k.ExperimentID, agent, decision, p.Pod).Scan(&cleanup, &receipt)
		if errors.Is(e, pgx.ErrNoRows) {
			return nil
		}
		return e
	})
	if e != nil || cleanup == "" {
		return nil, e
	}
	var o runtimewire.Object
	if cleanup != "confirmed" || json.Unmarshal(receipt, &o) != nil {
		return nil, runtimewire.ErrUnknown
	}
	return &o, nil
}

// handedReceipt gives a handed step the termination of its pod: the receipt of the last attempt of the pod, with the
// binding and the input digest of the step. The object of the step must name the same Sandbox, pod, incarnation, runner
// boot and container, and the provider must accept the receipt as the exact termination of the step.
func handedReceipt(c runtimewire.PoolConfig, p runtimewire.Placement, o, ender runtimewire.Object) (runtimewire.Object, error) {
	b, last := o.Binding, ender.Binding
	if b.UID != last.UID || b.PhysicalUID != last.PhysicalUID || b.Incarnation != last.Incarnation || b.BootID != last.BootID || o.ExecutionIdentity != ender.ExecutionIdentity {
		return ender, core.ErrConflict
	}
	ender.Binding, ender.InputDigest = o.Binding, p.InputDigest
	v, ok := c.Provider.(interface {
		ExactTermination(runtimewire.Placement, runtimewire.Object) bool
	})
	if !ok || !v.ExactTermination(p, ender) {
		return ender, core.ErrConflict
	}
	return ender, nil
}

// endWarm makes the cleanup pass of each handed step of the pod due, in the transaction that confirms the last attempt.
func endWarm(ctx context.Context, tx pgx.Tx, k core.Scope, agent string, p runtimewire.Placement) error {
	if p.Pool.Start != "warm" || p.Pod == "" {
		return nil
	}
	_, e := tx.Exec(ctx, `UPDATE runtime_cleanup_schedule q SET next_at=LEAST(q.next_at,clock_timestamp()) FROM runtime_attempts r WHERE q.org=$1 AND q.run=$2 AND q.agent=$3 AND r.org=q.org AND r.run=q.run AND r.agent=q.agent AND r.decision=q.decision AND r.cleanup<>'confirmed' AND convert_from(r.placement,'UTF8')::jsonb->>'Pod'=$4`, k.OrganizationID, k.ExperimentID, agent, p.Pod)
	return e
}
