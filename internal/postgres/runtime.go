package postgres

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"time"
)

// ErrProgressZeroPool refuses a runtime pool without progress version 1, because the OCI steps of progress version 0 are removed.
var ErrProgressZeroPool = fmt.Errorf("set progress_version 1, OCI steps on progress version 0 are removed: %w", core.ErrInvalid)

// ConfigureRuntime is startup-only; immutable catalog bytes are checked across API/worker restarts.
// Production callers must pass allowFixtures=false. No default pool exists.
func (s *Store) ConfigureRuntime(ctx context.Context, configs []runtimewire.PoolConfig, key []byte, allowFixtures bool) error {
	if len(configs) > 32 || len(key) < 32 {
		return core.ErrInvalid
	}
	// Check each pool before the first write, so an invalid pool leaves no row of an earlier one.
	// A pool that differs from its stored row is found only in the write loop, after the rows before it.
	seen := map[string]bool{}
	for _, c := range configs {
		p := c.Pool
		if p.ProgressVersion != 1 {
			return fmt.Errorf("runtime pool %q: %w", p.ID, ErrProgressZeroPool)
		}
		selection := program.OCI{PoolID: p.ID, PoolRevision: p.Revision, ProfileRevision: p.ProfileRevision, Image: p.Image}
		if selection.Validate() != nil || c.Provider == nil || !p.ResourcesValid() || !p.ProfileValid() || p.OutputLimit <= 0 || p.OutputLimit > runtimewire.OutputLimit(p.StepVersion) || (p.StepVersion != 2 && (p.StepVersion != 0 || p.Start == "warm")) || p.Maximum.Micros <= 0 || !validBudget(p.Maximum) || len(c.Organizations) == 0 || len(c.Organizations) > 1000 || p.FinancialMode != "estimated" || p.Qualification == "" || (p.SettlementMode != "" && p.SettlementMode != "reserved_maximum_estimate") || c.TestOnly && !allowFixtures || (!c.TestOnly && p.Qualification == "fixture") {
			return core.ErrInvalid
		}
		// start "pool" and "warm" need a pool size of 1 to 8 and a staged provider. Each other start has no pool size.
		// start "warm" also needs step version 2 (above): only that runner has CHOWN, which EndLeftovers needs.
		_, staged := c.Provider.(runtimewire.StagedProvider)
		pooled := p.Start == "pool" || p.Start == "warm"
		if (p.Start != "" && p.Start != "fresh" && !pooled) || pooled != (p.PoolSize > 0) || p.PoolSize < 0 || p.PoolSize > 8 || (pooled && !staged) {
			return core.ErrInvalid
		}
		if seen[p.ID] {
			return core.ErrConflict
		}
		seen[p.ID] = true
		for _, org := range c.Organizations {
			if !program.SafeID(org) {
				return core.ErrInvalid
			}
		}
	}
	pools := map[string]runtimewire.PoolConfig{}
	for _, c := range configs {
		p := c.Pool
		c.Organizations = append([]string(nil), c.Organizations...)
		b, _ := json.Marshal(struct {
			Pool          runtimewire.Pool
			Organizations []string
			TestOnly      bool
		}{p, c.Organizations, c.TestOnly})
		if _, e := s.pool.Exec(ctx, `INSERT INTO execution_pools(pool,configuration) VALUES($1,$2) ON CONFLICT DO NOTHING`, p.ID, b); e != nil {
			return e
		}
		var old []byte
		if e := s.pool.QueryRow(ctx, `SELECT configuration FROM execution_pools WHERE pool=$1`, p.ID).Scan(&old); e != nil {
			return e
		}
		if !bytes.Equal(old, b) {
			return core.ErrConflict
		}
		if e := s.configurePhysicalPool(ctx); e != nil {
			return e
		}
		pools[p.ID] = c
	}
	s.runtimePools = pools
	s.runtimeKey = bytes.Clone(key)
	return nil
}
func (s *Store) runtimePool(k core.Scope, o *program.OCI) (runtimewire.PoolConfig, error) {
	if o == nil {
		return runtimewire.PoolConfig{}, core.ErrInvalid
	}
	c, ok := s.runtimePools[o.PoolID]
	if !ok {
		return c, core.ErrDenied
	}
	p := c.Pool
	if !c.TestOnly && p.Admission != "disposable-smoke" {
		return c, core.ErrDenied
	}
	if o.PoolRevision != p.Revision || o.ProfileRevision != p.ProfileRevision || o.Image != p.Image {
		return c, core.ErrDenied
	}
	for _, org := range c.Organizations {
		if org == k.OrganizationID {
			return c, nil
		}
	}
	return c, core.ErrDenied
}
func (s *Store) ExecutionPools(ctx context.Context, k core.Scope) ([]runtimewire.Pool, error) {
	if _, e := s.Get(ctx, k); e != nil {
		return nil, e
	}
	out := []runtimewire.Pool{}
	for _, c := range s.runtimePools {
		for _, org := range c.Organizations {
			if org == k.OrganizationID {
				out = append(out, c.Pool)
				break
			}
		}
	}
	return out, nil
}

// placementKey is the key of the pod of p. A claimed pool pod keeps the key of its pod ID.
func (s *Store) placementKey(p runtimewire.Placement) []byte {
	if p.Pod != "" {
		return s.attemptKey(p.Pod)
	}
	return s.attemptKey(p.Binding.Attempt)
}
func (s *Store) attemptKey(attempt string) []byte {
	h := hmac.New(sha256.New, s.runtimeKey)
	h.Write([]byte(attempt))
	return h.Sum(nil)
}

type attemptState string
type resultState string

const (
	attemptIntent    attemptState = "intent"
	attemptCreating  attemptState = "creating"
	attemptReady     attemptState = "ready"
	attemptExecuting attemptState = "executing"
	attemptResult    attemptState = "result"
	resultUnknown    resultState  = "unknown"
	resultRunning    resultState  = "running"
	resultCompleted  resultState  = "completed"
	resultInvalid    resultState  = "invalid"
)

type runtimeAttempt struct {
	Input, Placement, Object, Result []byte
	State, Cleanup, Attempt          string
}

func (s *Store) readAttempt(ctx context.Context, k core.Scope, agent, decision string) (runtimeAttempt, error) {
	var r runtimeAttempt
	e := s.pool.QueryRow(ctx, `SELECT input,placement,object,result,state,cleanup,attempt FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, k.OrganizationID, k.ExperimentID, agent, decision).Scan(&r.Input, &r.Placement, &r.Object, &r.Result, &r.State, &r.Cleanup, &r.Attempt)
	return r, dbError(e)
}

// runtimeAuthority is the authority of a step at each of its effects. A pause does not change it: an admitted step goes
// on to its decision, and admitRuntime admits no step in a pause.
func runtimeAuthority(ctx context.Context, tx pgx.Tx, x core.Experiment, in program.Input) error {
	if x.Fenced {
		return core.ErrDenied
	}
	if same, e := policyUnchangedFor(ctx, tx, x, in.AgentID, in.PolicyRevision); e != nil {
		return e
	} else if !same {
		return core.ErrPolicyChanged
	}
	var active, route, cursor, stateVersion uint64
	var cell, status string
	var pb, state []byte
	e := tx.QueryRow(ctx, `SELECT COALESCE(active_generation,0),routing_generation,consumed_cursor,state_version,cell_id,status,program,state FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3 FOR UPDATE`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID).Scan(&active, &route, &cursor, &stateVersion, &cell, &status, &pb, &state)
	if e != nil {
		return dbError(e)
	}
	expected, _ := json.Marshal(in.Program)
	if active != in.ActivationGeneration || route != in.RoutingGeneration || cell != in.CellID || agentState(status) != agentActive || cursor != in.Cursor || stateVersion != in.StateVersion || !bytes.Equal(state, in.State) || !bytes.Equal(pb, expected) {
		return core.ErrConflict
	}
	var runCell string
	var runRoute uint64
	if e = tx.QueryRow(ctx, `SELECT cell_id,routing_generation FROM experiments WHERE org=$1 AND id=$2`, in.Scope.OrganizationID, in.Scope.ExperimentID).Scan(&runCell, &runRoute); e != nil {
		return e
	}
	if runCell != cell || runRoute != route {
		return core.ErrConflict
	}
	p, e := agentPolicy(ctx, tx, in.Scope, in.AgentID)
	if e != nil {
		return e
	}
	if p.Disabled {
		return core.ErrDenied
	}
	_, deadline, ok, e := stepGrant(ctx, tx, in.Scope, in.AgentID, in.DecisionID)
	if e != nil {
		return e
	}
	if !ok || !time.Now().Before(deadline) {
		return core.ErrDenied
	}
	var raw []byte
	if e = tx.QueryRow(ctx, `SELECT request FROM agent_inbox WHERE org=$1 AND run=$2 AND agent=$3 AND sequence=$4`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.Cursor).Scan(&raw); e != nil {
		return e
	}
	sub, e := decodeSubmission(raw)
	if e != nil {
		return e
	}
	if sub.EventID != in.Event.ID || sub.Kind != in.Event.Kind || !bytes.Equal(sub.Data, in.Event.Data) {
		return core.ErrConflict
	}
	return nil
}
func (s *Store) admitRuntime(ctx context.Context, in program.Input, c runtimewire.PoolConfig) (runtimeAttempt, error) {
	r, e := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
	if e == nil {
		return r, nil
	}
	if !errors.Is(e, core.ErrNotFound) {
		return r, e
	}
	input, e := s.runtimeInputBytes(ctx, in)
	if e != nil {
		return r, e
	}
	id := program.Digest([]byte(in.Scope.OrganizationID + "\x00" + in.Scope.ExperimentID + "\x00" + in.AgentID + "\x00" + in.DecisionID))
	p := runtimewire.Placement{Binding: runtimewire.Binding{Organization: in.Scope.OrganizationID, Run: in.Scope.ExperimentID, Agent: in.AgentID, Attempt: id}, Pool: c.Pool, InputDigest: program.Digest(input)}
	var pb []byte
	held := false
	e = s.mutate(ctx, in.Scope, func(tx pgx.Tx, x core.Experiment) error {
		// All concurrent admissions serialize at this authority row.
		var exists bool
		if e := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4)`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID).Scan(&exists); e != nil {
			return e
		}
		if exists {
			return nil
		}
		if e := s.runtimeInputAuthority(ctx, tx, x, in); e != nil {
			return e
		}
		a, e := storedInputActivation(ctx, tx, in)
		if e != nil {
			return e
		}
		if a.ProgressVersion != 1 {
			return core.ErrDenied
		}
		if held = x.Paused; held {
			return holdActivation(ctx, tx, a)
		}
		trial, e := progressTrialDeadline(ctx, tx, in.Scope, in.AgentID, in.DecisionID)
		if e != nil {
			return e
		}
		p = progressPlacement(p, time.Now().UTC(), trial)
		pb, _ = json.Marshal(p)
		m := c.Pool.Maximum
		if m.Tokens > x.Limit.Tokens-x.Used.Tokens-x.Reserved.Tokens || m.Micros > x.Limit.Micros-x.Used.Micros-x.Reserved.Micros {
			return core.ErrExhausted
		}
		// A pool with start "pool" first claims a ready pod. The claim deletes the pod row in this transaction, so
		// exactly one attempt gets the pod, and the slot of the row moves to the attempt. With no ready pod, the step
		// takes the fresh path.
		// A pod of another admission namespace (a restore) is never claimed.
		// A pool with start "warm" first claims the warm pod of the agent (claimWarm), then a ready pod.
		var object []byte
		if a := s.activation(); (c.Pool.Start == "pool" || c.Pool.Start == "warm") && a != nil {
			var e error
			if c.Pool.Start == "warm" {
				object, e = claimWarm(ctx, tx, in, &p)
			}
			if e == nil && p.Pod == "" {
				var pool []byte
				e = tx.QueryRow(ctx, `DELETE FROM pool_pods WHERE id=(SELECT id FROM pool_pods WHERE pool=$1 AND state='ready' AND created_at>clock_timestamp()-$2*interval '1 second' AND namespace=$3 ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING id,object,placement`, c.Pool.ID, runtimewire.IdleSeconds, a.Namespace).Scan(&p.Pod, &object, &pool)
				var pp runtimewire.Placement
				if e == nil && c.Pool.Start == "warm" && json.Unmarshal(pool, &pp) == nil {
					p.PodDeadline = &pp.Deadline
				}
			}
			if e != nil && !errors.Is(e, pgx.ErrNoRows) {
				return e
			}
			pb, _ = json.Marshal(p)
		}
		if p.Pod == "" {
			if e := admitSlot(ctx, tx); e != nil {
				return e
			}
		}
		if _, e := tx.Exec(ctx, `INSERT INTO runtime_attempts(org,run,agent,decision,cursor,attempt,input,placement,object) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID, in.Cursor, id, input, pb, object); e != nil {
			return dbError(e)
		}
		if _, e := tx.Exec(ctx, `INSERT INTO runtime_cleanup_schedule(org,run,agent,decision,next_at) VALUES($1,$2,$3,$4,$5)`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID, p.Deadline.Add(30*time.Second)); e != nil {
			return e
		}
		if _, e := tx.Exec(ctx, `INSERT INTO effects(org,run,operation,expected,maximum_tokens,maximum_micros,payload,state) VALUES($1,$2,$3,$4,$5,$6,$7,'reserved')`, in.Scope.OrganizationID, in.Scope.ExperimentID, id, in.PolicyRevision, m.Tokens, m.Micros, pb); e != nil {
			return e
		}
		_, e = tx.Exec(ctx, `UPDATE experiments SET reserved_tokens=reserved_tokens+$3,reserved_micros=reserved_micros+$4 WHERE org=$1 AND id=$2`, in.Scope.OrganizationID, in.Scope.ExperimentID, m.Tokens, m.Micros)
		return e
	})
	if e != nil {
		return r, e
	}
	if held {
		return r, execution.ErrHeld
	}
	return s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
}
func (s *Store) runtimeTransition(ctx context.Context, in program.Input, from, to attemptState) (bool, error) {
	won := false
	e := s.mutate(ctx, in.Scope, func(tx pgx.Tx, x core.Experiment) error {
		if e := s.runtimeInputAuthority(ctx, tx, x, in); e != nil {
			return e
		}
		if e := physicalOwned(ctx, tx, in); e != nil {
			return e
		}
		tag, e := tx.Exec(ctx, `UPDATE runtime_attempts SET state=$6 WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND state=$5`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID, string(from), string(to))
		if e != nil {
			return e
		}
		won = tag.RowsAffected() == 1
		if won && from == "intent" {
			_, e = tx.Exec(ctx, `UPDATE effects SET state='dispatched' WHERE org=$1 AND run=$2 AND operation=(SELECT attempt FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4) AND state='reserved'`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID)
		}
		return e
	})
	return won, e
}
func objectMatches(p runtimewire.Placement, o runtimewire.Object) bool {
	b := o.Binding
	b.UID = ""
	b.PhysicalUID = ""
	b.BootID = ""
	b.Incarnation = ""
	return b == p.Binding && o.Binding.UID != "" && o.Binding.PhysicalUID != "" && o.Binding.Incarnation != "" && o.InputDigest == p.InputDigest && o.RunnerURL != "" && !o.Pending
}
func (s *Store) ReconcileRuntimeCleanup(ctx context.Context, k core.Scope, agent, decision string) (err error) {
	r, e := s.readAttempt(ctx, k, agent, decision)
	if e != nil {
		return e
	}
	if r.Cleanup == "confirmed" {
		return nil
	}
	e = refuseLegacyCalibration(ctx, s.pool, k)
	if e != nil {
		return e
	}
	var end time.Time
	current, e := s.originalTransportUntil(ctx, k, agent, r.Attempt, r.State, program.Digest(r.Input), "runtime_cleanup")
	if e != nil {
		return e
	}
	if !current.IsZero() && (end.IsZero() || current.Before(end)) {
		end = current
	}
	if !end.IsZero() {
		ctx = runtimewire.WithCleanupDeadline(ctx, end)
	}
	// Legacy sealed ownership is inspection-only until explicit recovery. Do not
	// invoke providers or enable deferred evidence writes on a non-open run.
	if e = s.mutate(ctx, k, func(pgx.Tx, core.Experiment) error { return nil }); e != nil {
		return e
	}
	// A step that gave its warm pod to a later step waits for the end of the pod. It is not unknown.
	ender, e := s.warmGate(ctx, k, agent, decision, r)
	if e != nil {
		return e
	}
	defer func() {
		if err != nil {
			recordCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer cancel()
			_ = s.mutate(recordCtx, k, func(tx pgx.Tx, _ core.Experiment) error {
				_, e := tx.Exec(recordCtx, `UPDATE runtime_attempts SET cleanup='unknown' WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND cleanup!='confirmed'`, k.OrganizationID, k.ExperimentID, agent, decision)
				return e
			})
		}
	}()
	if r.Object == nil {
		return s.cleanupWithoutObject(ctx, k, agent, decision, r)
	}
	var p runtimewire.Placement
	var o runtimewire.Object
	if json.Unmarshal(r.Placement, &p) != nil || json.Unmarshal(r.Object, &o) != nil {
		return core.ErrInvalid
	}
	c, ok := s.runtimePools[p.Pool.ID]
	if !ok {
		return core.ErrDenied
	}
	p.Credential = s.placementKey(p)
	var observed runtimewire.Object
	if ender != nil {
		if observed, e = handedReceipt(c, p, o, *ender); e != nil {
			return e
		}
	} else if staged, ok := c.Provider.(runtimewire.StagedProvider); ok {
		observed, e = staged.Cleanup(ctx, p, o, s.providerSaver(ctx, k, agent, decision, r.Object, nil))
	} else {
		observed, e = c.Provider.Inspect(ctx, p)
		if e == nil && (observed.Binding != o.Binding || observed.InputDigest != p.InputDigest) {
			return core.ErrConflict
		}
		if e == nil {
			observed, e = c.Provider.Delete(ctx, p, o)
		}
	}
	if e != nil {
		return runtimewire.ErrUnknown
	}
	estimated := p.Pool.SettlementMode == "reserved_maximum_estimate" && observed.Terminated && observed.CleanupComplete && !observed.BillingFinal
	if estimated {
		observed.Usage = p.Pool.Maximum
		observed.SettlementKind = "reserved_maximum_estimate"
		observed.SettlementSource = "configured_pool_reserved_maximum:" + p.Pool.ProfileRevision
	}
	receipt, _ := json.Marshal(observed)
	final := observed.Binding == o.Binding && observed.InputDigest == p.InputDigest && observed.Terminated && (observed.BillingFinal || estimated)
	if e = s.mutate(ctx, k, func(tx pgx.Tx, _ core.Experiment) error {
		if e := releasePhysical(ctx, tx, k, agent, decision, p, o, observed, c); e != nil {
			return e
		}
		if _, e := tx.Exec(ctx, `UPDATE runtime_attempts SET cleanup_receipt=$5 WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND cleanup!='confirmed'`, k.OrganizationID, k.ExperimentID, agent, decision, receipt); e != nil || !final {
			return e
		}
		// A claimed pool pod is the object of the attempt from its admission. When the step ends before its first
		// transition, its effect is still reserved. The termination receipt of the pod is the evidence of the
		// dispatch and of its end, so the effect settles as a dispatched effect, as in cleanupWithoutObject.
		// The receipt and this change are in one transaction, so the operator runtime_settle can also use the receipt.
		_, e := tx.Exec(ctx, `UPDATE effects SET state='dispatched' WHERE org=$1 AND run=$2 AND operation=$3 AND state='reserved'`, k.OrganizationID, k.ExperimentID, r.Attempt)
		return e
	}); e != nil {
		return e
	}
	if !final {
		return runtimewire.ErrUnknown
	}
	if e = s.Settle(ctx, k, r.Attempt, core.Succeeded, observed.Usage); e != nil {
		return e
	}
	return s.mutate(ctx, k, func(tx pgx.Tx, _ core.Experiment) error {
		_, e := tx.Exec(ctx, `UPDATE runtime_attempts SET cleanup='confirmed' WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND cleanup!='confirmed'`, k.OrganizationID, k.ExperimentID, agent, decision)
		if e == nil && ender == nil {
			e = endWarm(ctx, tx, k, agent, p)
		}
		return e
	})
}

// cleanupWithoutObject confirms the cleanup of an attempt that has no saved object
// (M-23, no-object half). A staged provider saves its object before its first
// request to the cluster (kubernetes.Client.Progress), so a NULL object proves
// that no request was sent. After a fence of the run or the deadline of the step,
// the fence moves the attempt to 'result' with released=true. physicalOwned then
// refuses each later transition and each save of providerSaver, so no create can
// follow. The receipt is written with the fence, and a pass after a failed
// settlement continues from it. The settlement is the existing estimate of the pool.
func (s *Store) cleanupWithoutObject(ctx context.Context, k core.Scope, agent, decision string, r runtimeAttempt) error {
	var p runtimewire.Placement
	if json.Unmarshal(r.Placement, &p) != nil {
		return core.ErrInvalid
	}
	c, ok := s.runtimePools[p.Pool.ID]
	if !ok {
		return core.ErrDenied
	}
	if _, staged := c.Provider.(runtimewire.StagedProvider); !staged || p.Pool.SettlementMode != "reserved_maximum_estimate" {
		return runtimewire.ErrUnknown
	}
	observed := runtimewire.Object{
		ProviderState:    json.RawMessage(`{"reason":"no_provider_object_created"}`),
		CleanupComplete:  true,
		SettlementKind:   "reserved_maximum_estimate",
		SettlementSource: "configured_pool_reserved_maximum:" + p.Pool.ProfileRevision,
		Binding:          p.Binding,
		InputDigest:      p.InputDigest,
		Terminated:       true,
		Usage:            p.Pool.Maximum,
	}
	receipt, e := json.Marshal(observed)
	if e != nil {
		return e
	}
	var stored []byte
	if e = s.mutate(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		// A live attempt can still start before its deadline. Its cleanup stays unknown.
		if !x.Fenced && time.Now().Before(p.Deadline) {
			return runtimewire.ErrUnknown
		}
		e := tx.QueryRow(ctx, `UPDATE runtime_attempts SET state='result',released=true,cleanup_receipt=$5 WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND object IS NULL AND result IS NULL AND cleanup!='confirmed' AND state IN ('intent','creating') RETURNING cleanup_receipt`, k.OrganizationID, k.ExperimentID, agent, decision, receipt).Scan(&stored)
		if e == nil {
			_, e = tx.Exec(ctx, `UPDATE effects SET state='dispatched' WHERE org=$1 AND run=$2 AND operation=$3 AND state='reserved'`, k.OrganizationID, k.ExperimentID, r.Attempt)
			return e
		}
		if !errors.Is(e, pgx.ErrNoRows) {
			return e
		}
		// A pass after a failed settlement continues from the receipt of the fence.
		e = tx.QueryRow(ctx, `SELECT cleanup_receipt FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND object IS NULL AND result IS NULL AND cleanup!='confirmed' AND state='result' AND released AND cleanup_receipt IS NOT NULL`, k.OrganizationID, k.ExperimentID, agent, decision).Scan(&stored)
		if errors.Is(e, pgx.ErrNoRows) {
			return core.ErrConflict
		}
		return e
	}); e != nil {
		return e
	}
	if json.Unmarshal(stored, &observed) != nil {
		return core.ErrInvalid
	}
	if e = s.Settle(ctx, k, r.Attempt, core.Succeeded, observed.Usage); e != nil {
		return e
	}
	return s.mutate(ctx, k, func(tx pgx.Tx, _ core.Experiment) error {
		_, e := tx.Exec(ctx, `UPDATE runtime_attempts SET cleanup='confirmed' WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND cleanup!='confirmed'`, k.OrganizationID, k.ExperimentID, agent, decision)
		return e
	})
}

func (s *Store) QuarantineRuntime(ctx context.Context, in program.Input, reason string) error {
	if reason != "runtime_authority_denied" {
		return core.ErrInvalid
	}
	return s.shared(ctx, in.Scope, func(tx pgx.Tx, _ core.Experiment) error {
		a, e := storedInputActivation(ctx, tx, in)
		if e != nil {
			return e
		}
		_, state, e := activationRow(ctx, tx, a)
		if e != nil {
			return e
		}
		if state.terminal() {
			return nil
		}
		if _, e = tx.Exec(ctx, `UPDATE runtime_attempts SET reason=$5 WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID, reason); e != nil {
			return e
		}
		return closeActivation(ctx, tx, a, "blocked", reason)
	})
}

func validateRuntimeResult(in program.Input, pool runtimewire.Pool, result runtimewire.Result) (program.Output, error) {
	if (in.Version == 2) != (pool.StepVersion == 2) || result.StepVersion != pool.StepVersion || (in.Version == 2 && (len(result.Output) > pool.OutputLimit || len(result.Output) > program.MaxOutputV2)) {
		return program.Output{}, core.ErrInvalid
	}
	if resultState(result.State) != resultCompleted || program.Digest(result.Output) != result.OutputDigest {
		return program.Output{}, core.ErrInvalid
	}
	out, e := runtimewire.DecodeOutput(result.Output)
	if e != nil {
		return out, core.ErrInvalid
	}
	out = program.AssignIdentities(in.DecisionID, out)
	if (in.Version == 2) != (out.Version == 2) {
		return out, core.ErrInvalid
	}
	if e = out.Validate(); e != nil {
		return out, e
	}
	if !validBudget(result.Usage) || result.Usage.Tokens > pool.Maximum.Tokens || result.Usage.Micros > pool.Maximum.Micros {
		return out, core.ErrExhausted
	}
	return out, nil
}

// providerSaver persists private versioned progress before each external mutation.
// CAS losers never dispatch; there is no SQL lock across provider calls.
func (s *Store) providerSaver(ctx context.Context, k core.Scope, agent, decision string, prior []byte, admission *program.Input) func(runtimewire.Object) error {
	return func(o runtimewire.Object) error {
		raw, e := json.Marshal(o)
		if e != nil || len(raw) > 65536 {
			return core.ErrInvalid
		}
		state := "creating"
		if !o.Pending {
			state = "ready"
		}
		// The same durable cleanup CAS closes later calibrated useful admissions.
		// An already committed dispatch intent may send once; it is never replayed.
		query := `UPDATE runtime_attempts SET object=$5,cleanup=CASE WHEN EXISTS(SELECT 1 FROM experiments e WHERE e.org=$1 AND e.id=$2 AND e.calibration_unit IS NOT NULL) THEN 'unknown' ELSE cleanup END WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND object IS NOT DISTINCT FROM $6::bytea`
		args := []any{k.OrganizationID, k.ExperimentID, agent, decision, raw, prior}
		if admission != nil {
			query = `UPDATE runtime_attempts SET object=$5,state=$7 WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND object IS NOT DISTINCT FROM $6::bytea AND state IN ('intent','creating','ready')`
			args = append(args, state)
		}
		write := func(tx pgx.Tx) error {
			tag, e := tx.Exec(ctx, query, args...)
			if e != nil {
				return e
			}
			if tag.RowsAffected() != 1 {
				return core.ErrConflict
			}
			return nil
		}
		if admission != nil {
			e = s.mutate(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
				if e := s.runtimeInputAuthority(ctx, tx, x, *admission); e != nil {
					return e
				}
				if e := physicalOwned(ctx, tx, *admission); e != nil {
					return e
				}
				return write(tx)
			})
		} else {
			e = s.mutate(ctx, k, func(tx pgx.Tx, _ core.Experiment) error {
				var placement []byte
				if e := tx.QueryRow(ctx, `SELECT placement FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, k.OrganizationID, k.ExperimentID, agent, decision).Scan(&placement); e != nil {
					return e
				}
				var p runtimewire.Placement
				var before runtimewire.Object
				if json.Unmarshal(placement, &p) != nil || json.Unmarshal(prior, &before) != nil {
					return core.ErrConflict
				}
				c, ok := s.runtimePools[p.Pool.ID]
				if !ok {
					return core.ErrDenied
				}
				if e := releasePhysical(ctx, tx, k, agent, decision, p, before, o, c); e != nil {
					return e
				}
				return write(tx)
			})
		}
		if e != nil {
			return e
		}
		prior = raw
		return nil
	}
}
