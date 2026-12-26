package postgres

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"time"
)

// Gateway transports receive at most five seconds per observation, including
// custom operator transports. Only the original dispatch CAS can select Invoke.
func gatewayProgressCall(ctx context.Context, cfg runtimewire.GatewayConfig, q runtimewire.GatewayRequest, invoke bool) (runtimewire.GatewayResult, error) {
	var result runtimewire.GatewayResult
	transport, ok := cfg.Transport.(runtimewire.GatewayProgressTransport)
	if !ok || cfg.ProgressVersion != 1 || q.ProgressVersion != 1 || q.Deadline == nil {
		return result, core.ErrDenied
	}
	progress := runtimewire.Progress{Version: 1, State: runtimewire.Unknown, Phase: "gateway", Deadline: *q.Deadline}
	if !time.Now().Before(*q.Deadline) {
		progress.State = runtimewire.Failed
		return result, &runtimewire.ProgressError{Progress: progress}
	}
	deadline := time.Now().Add(5 * time.Second)
	if q.Deadline.Before(deadline) {
		deadline = *q.Deadline
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	var observed runtimewire.GatewayProgress
	var err error
	if invoke {
		observed, err = transport.InvokeProgress(ctx, q)
	} else if cfg.Reconcile {
		observed, err = transport.LookupProgress(ctx, q)
	} else {
		err = runtimewire.ErrUnknown
	}
	if err != nil {
		// A malformed bound response is a conflict, not transport uncertainty.
		if errors.Is(err, core.ErrConflict) || errors.Is(err, core.ErrInvalid) {
			return result, err
		}
		return result, &runtimewire.ProgressError{Progress: progress}
	}
	if err = observed.Validate(q); err != nil {
		return result, err
	}
	// Omitted phases from early v1 gateways mean the same gateway phase.
	observed.Progress.Phase = "gateway"
	if observed.Progress.State != runtimewire.Completed {
		return result, &runtimewire.ProgressError{Progress: observed.Progress}
	}
	return observed.Result, nil
}
func (s *Store) DispatchActionProgress(ctx context.Context, a execution.Activation) (runtimewire.Progress, error) {
	done := runtimewire.Progress{Version: 1, State: runtimewire.Completed}
	if a.ProgressVersion != 1 || a.Validate() != nil {
		return done, core.ErrInvalid
	}
	// Validate even when no action exists: an unsealed or obsolete activation may
	// not drive a new protocol by supplying an otherwise identical domain ID.
	err := s.shared(ctx, a.Scope, func(tx pgx.Tx, _ core.Experiment) error { _, _, e := activationRow(ctx, tx, a); return e })
	if err != nil {
		return done, err
	}
	for i := 0; i < 33; i++ {
		empty, err := s.DispatchAction(ctx, a)
		var pending *runtimewire.ProgressError
		if errors.As(err, &pending) {
			return pending.Progress, nil
		}
		if err != nil || empty {
			if i > 0 {
				s.deliverOwnPublications(ctx, a)
			}
			return done, err
		}
	}
	// The public action bound is 32; finite local work ends before the next poll.
	// No pending external operation is turned into ErrExhausted.
	return done, nil
}
