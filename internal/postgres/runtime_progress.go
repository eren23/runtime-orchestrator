package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"time"
)

func progressPlacement(p runtimewire.Placement, now, trial time.Time) runtimewire.Placement {
	startup := now.Add(time.Duration(p.Pool.ProvisionSeconds) * time.Second)
	p.Deadline = startup.Add(time.Duration(p.Pool.Seconds) * time.Second)
	if startup.After(trial) {
		startup = trial
	}
	if p.Deadline.After(trial) {
		p.Deadline = trial
	}
	p.ProvisionDeadline = &startup
	return p
}
func pendingObjectMatches(p runtimewire.Placement, prior, next runtimewire.Object) bool {
	b := next.Binding
	b.UID = ""
	b.PhysicalUID = ""
	b.Incarnation = ""
	b.BootID = ""
	if b != p.Binding || next.InputDigest != p.InputDigest || next.Terminated {
		return false
	}
	known := []string{prior.Binding.UID, prior.Binding.PhysicalUID, prior.Binding.Incarnation, prior.Binding.BootID, prior.ExecutionIdentity, prior.RunnerURL}
	got := []string{next.Binding.UID, next.Binding.PhysicalUID, next.Binding.Incarnation, next.Binding.BootID, next.ExecutionIdentity, next.RunnerURL}
	for i, v := range known {
		if v != "" && v != got[i] {
			return false
		}
	}
	return true
}
func runtimeProgress(p runtimewire.Placement, o runtimewire.Object, state runtimewire.ProgressState) runtimewire.Progress {
	deadline := p.Deadline
	phase := "provisioning"
	var started time.Time
	if o.ExecutionDeadline != nil {
		deadline = *o.ExecutionDeadline
		phase = "execution"
		if o.ExecutionStartedAt != nil {
			started = *o.ExecutionStartedAt
		}
	} else if p.ProvisionDeadline != nil {
		deadline = *p.ProvisionDeadline
	}
	return runtimewire.Progress{Version: 1, State: state, Deadline: deadline, Phase: phase, StartedAt: started}
}

// RemoteStepProgress observes one original attempt. Dispatch ownership remains
// in the original Create and Execute CAS; no polling outcome resets either CAS.
func (s *Store) RemoteStepProgress(ctx context.Context, a execution.Activation, in program.Input) (program.Output, runtimewire.Progress, error) {
	out, progress, err := s.remoteStepProgress(ctx, a, in)
	// A look at the deadline can be the last look of a workflow, because its clock differs from the clock of this worker.
	// An open step thus gets its late read in the same look.
	if left := time.Until(progress.Deadline); err == nil && progress.Phase == "execution" && progress.State != runtimewire.Completed && progress.State != runtimewire.Failed && left < execution.DeadlineMargin {
		time.Sleep(left)
		out, progress, err = s.remoteStepProgress(ctx, a, in)
	}
	if progress.State == runtimewire.Completed {
		return out, progress, err
	}
	// Another worker can store the result after this call read the attempt. The cleanup of that result is due
	// at once, so the pod can be absent when this call inspects it. The stored result is then the outcome.
	// The second pass returns it from the database, with no request to the provider or the runner.
	var stored bool
	if e := s.pool.QueryRow(ctx, `SELECT result IS NOT NULL FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID).Scan(&stored); e == nil && stored {
		return s.remoteStepProgress(ctx, a, in)
	}
	return out, progress, err
}
func (s *Store) remoteStepProgress(ctx context.Context, a execution.Activation, in program.Input) (program.Output, runtimewire.Progress, error) {
	var out program.Output
	var progress runtimewire.Progress
	if a.ProgressVersion != 1 || a.Validate() != nil || in.Validate() != nil || in.Program == nil || !program.IsOCI(in.Program.Version) || in.Program.Digest() != in.ProgramDigest || in.ActivationID != a.ID() {
		return out, progress, core.ErrInvalid
	}
	err := s.shared(ctx, a.Scope, func(tx pgx.Tx, _ core.Experiment) error { _, _, e := activationRow(ctx, tx, a); return e })
	if err != nil {
		return out, progress, err
	}
	err = refuseLegacyCalibration(ctx, s.pool, in.Scope)
	if err != nil {
		return out, progress, err
	}
	cfg, err := s.runtimePool(in.Scope, in.Program.OCI)
	if err != nil {
		return out, progress, err
	}
	r, err := s.admitRuntime(ctx, in, cfg)
	if err != nil {
		return out, progress, err
	}
	if !runtimeInputMatches(in, r.Input) {
		return out, progress, core.ErrConflict
	}
	var p runtimewire.Placement
	var o runtimewire.Object
	if json.Unmarshal(r.Placement, &p) != nil || p.Pool.ProgressVersion != 1 || p.ProvisionDeadline == nil {
		return out, progress, core.ErrConflict
	}
	if r.Object != nil && json.Unmarshal(r.Object, &o) != nil {
		return out, progress, core.ErrInvalid
	}
	progress = runtimeProgress(p, o, runtimewire.Unknown)
	if r.Result != nil {
		var result runtimewire.Result
		if json.Unmarshal(r.Result, &result) != nil {
			return out, progress, core.ErrInvalid
		}
		out, err = validateRuntimeResult(in, p.Pool, result)
		progress.State = runtimewire.Completed
		return out, progress, err
	}
	// The state result with no result is the cleanup fence of an attempt that never had a provider object
	// (cleanupWithoutObject). The step ends here, before a request to the provider.
	if attemptState(r.State) == attemptResult {
		return out, progress, core.ErrConflict
	}
	// The code can end in time when no worker is there to read its result. The sandbox keeps the result until its cleanup.
	// A step in execution thus gets a read after its deadline. This read starts nothing, and with no result the step failed.
	late := !time.Now().Before(progress.Deadline)
	var noAnswer error
	if late {
		progress.State = runtimewire.Failed
		if attemptState(r.State) != attemptExecuting {
			return out, progress, nil
		}
		// While the sandbox is there, a late read with no answer is an error, so the activity tries again.
		if time.Now().Before(p.Deadline.Add(30 * time.Second)) {
			noAnswer = runtimewire.ErrUnknown
		}
	}
	p.Credential = s.placementKey(p)
	deadline := time.Now().Add(5 * time.Second)
	if !late && progress.Deadline.Before(deadline) {
		deadline = progress.Deadline
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if attemptState(r.State) == attemptIntent || attemptState(r.State) == attemptCreating {
		prior := o
		won, e := s.runtimeTransition(ctx, in, attemptIntent, attemptCreating)
		if e != nil {
			return out, progress, e
		}
		save := s.providerSaver(ctx, in.Scope, in.AgentID, in.DecisionID, r.Object, &in)
		if staged, ok := cfg.Provider.(runtimewire.StagedProvider); ok {
			if err = s.checkGrantFresh(ctx, in.Scope, in.AgentID, in.DecisionID); err != nil {
				return out, progress, err
			}
			o, err = staged.Progress(ctx, p, o, save)
		} else {
			if won {
				if err = s.checkGrantFresh(ctx, in.Scope, in.AgentID, in.DecisionID); err != nil {
					return out, progress, err
				}
				o, err = cfg.Provider.Create(ctx, p)
			} else {
				if err = s.originalTransport(ctx, in.Scope, in.AgentID, r.Attempt, r.State, program.Digest(r.Input), "runner_lookup_only"); err != nil {
					return out, progress, err
				}
				o, err = cfg.Provider.Inspect(ctx, p)
			}
			if err == nil {
				if !pendingObjectMatches(p, prior, o) || (!o.Pending && !progressObjectReady(p, o)) {
					return out, progress, core.ErrConflict
				}
				err = save(o)
				// Two reads can recover the same lost Create at the same time. The read that saves second finds
				// the same object in the row. That is not a conflict, and its step goes on.
				if errors.Is(err, core.ErrConflict) {
					raw, _ := json.Marshal(o)
					if latest, e := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID); e == nil && bytes.Equal(latest.Object, raw) {
						err = nil
					}
				}
			}
		}
		if err != nil {
			if errors.Is(err, core.ErrConflict) || errors.Is(err, core.ErrDenied) || errors.Is(err, core.ErrInvalid) {
				return out, progress, err
			}
			return out, progress, nil
		}
		if !pendingObjectMatches(p, prior, o) {
			return out, progress, core.ErrConflict
		}
		if o.Pending {
			progress.State = runtimewire.Provisioning
			return out, progress, nil
		}
		if !progressObjectReady(p, o) {
			return out, progress, core.ErrConflict
		}
		r, err = s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
		if err != nil {
			return out, progress, err
		}
		if json.Unmarshal(r.Object, &o) != nil {
			return out, progress, core.ErrInvalid
		}
	}
	if err = s.originalTransport(ctx, in.Scope, in.AgentID, r.Attempt, r.State, program.Digest(r.Input), "runner_lookup_only"); err != nil {
		return out, progress, err
	}
	observed, err := runtimewire.InspectOriginal(ctx, cfg.Provider, p, o)
	if err != nil {
		return out, progress, noAnswer
	}
	if !pendingObjectMatches(p, o, observed) || observed.Binding != o.Binding || observed.ExecutionIdentity != o.ExecutionIdentity {
		return out, progress, core.ErrConflict
	}
	if observed.Pending {
		return out, progress, noAnswer
	}
	won := false
	if attemptState(r.State) == attemptReady {
		o, won, err = s.claimProgressExecution(ctx, in, p, r, o)
		if err != nil {
			return out, progress, err
		}
	}
	if o.ExecutionDeadline == nil {
		return out, progress, core.ErrConflict
	}
	if !late {
		progress = runtimeProgress(p, o, runtimewire.Unknown)
		if !time.Now().Before(progress.Deadline) {
			return out, progress, nil // The next look is the late read.
		}
	}
	op := "GetResult"
	if won {
		if err = s.checkGrantFresh(ctx, in.Scope, in.AgentID, in.DecisionID); err != nil {
			return out, progress, err
		}
		op = "Execute"
	}
	req := runtimewire.ExecuteRequest{StepVersion: cfg.Pool.StepVersion, ProgressVersion: 1, Binding: o.Binding, Digest: p.InputDigest, Input: r.Input, Deadline: *o.ExecutionDeadline, OutputLimit: p.Pool.OutputLimit}
	client := runtimewire.Client{URL: o.RunnerURL, HTTP: cfg.HTTP, Key: p.Credential}
	result, err := client.Call(ctx, op, req)
	// The read that won the claim can end before its Execute reaches the runner. The runner then has no record,
	// and GetResult says unknown. A later read sends the same request again if the claim is still valid. The runner keeps the
	// first admitted request on disk and never starts the program two times. A read that lost the claim just now does not
	// send it, because the Execute of the winner can still be on its way.
	if err == nil && !late && attemptState(r.State) == attemptExecuting && resultState(result.State) == resultUnknown && s.resendAuthority(ctx, in, r.Object) == nil {
		result, err = client.Call(ctx, "Execute", req)
	}
	if err != nil {
		if errors.Is(err, core.ErrConflict) || errors.Is(err, core.ErrInvalid) || errors.Is(err, core.ErrDenied) {
			return out, progress, err
		}
		return out, progress, noAnswer
	}
	switch resultState(result.State) {
	case resultRunning:
		progress.State = runtimewire.Running
		return out, progress, noAnswer
	case resultCompleted, resultInvalid:
	default:
		return out, progress, nil
	}
	raw, _ := json.Marshal(result)
	changed := false
	err = s.shared(ctx, in.Scope, func(tx pgx.Tx, _ core.Experiment) error {
		tag, e := tx.Exec(ctx, `UPDATE runtime_attempts SET result=$5,state='result' WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND result IS NULL`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID, raw)
		changed = tag.RowsAffected() != 0
		return e
	})
	if err != nil {
		return out, progress, err
	}
	if !changed {
		latest, e := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
		if e != nil {
			return out, progress, e
		}
		if !bytes.Equal(latest.Result, raw) {
			return out, progress, core.ErrConflict
		}
	}
	// The result bytes are in the database. No reader needs the pod or the runner after this point.
	// Make the first cleanup pass due now. The pass has its own authority. The allocation and the hold
	// stay until the pass observes the termination. A failed update keeps the original cleanup time.
	// A step of a pool with start "warm" keeps its pod for the next step of its agent only with a result that the
	// kernel accepts (keepWarm).
	out, err = validateRuntimeResult(in, p.Pool, result)
	state := result.State
	if err != nil {
		state = "invalid"
	}
	_ = s.shared(ctx, in.Scope, func(tx pgx.Tx, x core.Experiment) error {
		if warm, e := keepWarm(ctx, tx, x, in, p, state); warm || e != nil {
			return e
		}
		_, e := tx.Exec(ctx, `UPDATE runtime_cleanup_schedule SET next_at=LEAST(next_at,clock_timestamp()) WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID)
		return e
	})
	progress.State = runtimewire.Completed
	// Physical cleanup remains independently scheduled; reservation is held until
	// termination and accounting observations, including after deadline/cancel.
	return out, progress, err
}
func (s *Store) claimProgressExecution(ctx context.Context, in program.Input, p runtimewire.Placement, r runtimeAttempt, o runtimewire.Object) (runtimewire.Object, bool, error) {
	won := false
	started := time.Now().UTC()
	deadline := started.Add(time.Duration(p.Pool.Seconds) * time.Second)
	if deadline.After(p.Deadline) {
		deadline = p.Deadline
	}
	o.ExecutionDeadline = &deadline
	o.ExecutionStartedAt = &started
	raw, _ := json.Marshal(o)
	err := s.mutate(ctx, in.Scope, func(tx pgx.Tx, x core.Experiment) error {
		if e := s.runtimeInputAuthority(ctx, tx, x, in); e != nil {
			return e
		}
		if e := physicalOwned(ctx, tx, in); e != nil {
			return e
		}
		if !time.Now().Before(*p.ProvisionDeadline) {
			return core.ErrDenied
		}
		tag, e := tx.Exec(ctx, `UPDATE runtime_attempts SET state='executing',object=$5 WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND state='ready' AND object=$6`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID, raw, r.Object)
		if e != nil {
			return e
		}
		won = tag.RowsAffected() == 1
		return nil
	})
	if err == nil && !won {
		latest, e := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
		if e != nil {
			return o, false, e
		}
		if json.Unmarshal(latest.Object, &o) != nil {
			return o, false, core.ErrInvalid
		}
	}
	return o, won, err
}

// resendAuthority is the authority of a claim (fence, policy, agent state and grant), and the claim itself: the
// attempt is still executing with the same object and is not released. A call checks it before it sends the Execute of
// an earlier claim again, so a cancel or a cleanup between the two stops the step.
func (s *Store) resendAuthority(ctx context.Context, in program.Input, object []byte) error {
	return s.shared(ctx, in.Scope, func(tx pgx.Tx, x core.Experiment) error {
		if e := s.runtimeInputAuthority(ctx, tx, x, in); e != nil {
			return e
		}
		var claimed bool
		if e := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND state='executing' AND object=$5 AND NOT released)`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID, object).Scan(&claimed); e != nil {
			return dbError(e)
		}
		if !claimed {
			return core.ErrConflict
		}
		return nil
	})
}

func progressObjectReady(p runtimewire.Placement, o runtimewire.Object) bool {
	return objectMatches(p, o) && o.Binding.BootID != "" && o.ExecutionIdentity != ""
}
