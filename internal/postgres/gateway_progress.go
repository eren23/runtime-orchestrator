package postgres

import (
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

// gatewayProgressCall makes one observation of a call before its deadline.
func gatewayProgressCall(ctx context.Context, cfg runtimewire.GatewayConfig, q runtimewire.GatewayRequest, invoke bool) (runtimewire.GatewayResult, error) {
	if q.Deadline == nil {
		return runtimewire.GatewayResult{}, core.ErrDenied
	}
	if !time.Now().Before(*q.Deadline) {
		return runtimewire.GatewayResult{}, &runtimewire.ProgressError{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Failed, Phase: "gateway", Deadline: *q.Deadline}}
	}
	ctx, cancel := context.WithDeadline(ctx, *q.Deadline)
	defer cancel()
	return observeGateway(ctx, cfg, q, invoke)
}

// Gateway transports receive at most five seconds per observation, including
// custom operator transports. Only the original dispatch CAS can select Invoke.
func observeGateway(ctx context.Context, cfg runtimewire.GatewayConfig, q runtimewire.GatewayRequest, invoke bool) (runtimewire.GatewayResult, error) {
	var result runtimewire.GatewayResult
	transport, ok := cfg.Transport.(runtimewire.GatewayProgressTransport)
	if !ok || cfg.ProgressVersion != 1 || q.ProgressVersion != 1 {
		return result, core.ErrDenied
	}
	progress := runtimewire.Progress{Version: 1, State: runtimewire.Unknown, Phase: "gateway", Deadline: *q.Deadline}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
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
	return observed.Result, validResult(q, observed.Result)
}

// validResult says that the result belongs to the request and stays in its limits.
func validResult(q runtimewire.GatewayRequest, r runtimewire.GatewayResult) error {
	if r.Key != q.Key || r.Digest != q.Digest || len(r.Response) > 16384 || !json.Valid(r.Response) || program.Digest(r.Response) != r.ResponseDigest || !validBudget(r.Usage) || r.Usage.Tokens > q.Proposal.Maximum.Tokens || r.Usage.Micros > q.Proposal.Maximum.Micros {
		return core.ErrInvalid
	}
	return nil
}
func (s *Store) DispatchActionProgress(ctx context.Context, a execution.Activation) (runtimewire.Progress, error) {
	start := time.Now()
	done := runtimewire.Progress{Version: 1, State: runtimewire.Completed}
	if a.ProgressVersion != 1 || a.Validate() != nil {
		return done, core.ErrInvalid
	}
	// Validate even when no action exists: an unsealed or obsolete activation may
	// not drive a new protocol by supplying an otherwise identical domain ID.
	var g execution.Agent
	err := s.shared(ctx, a.Scope, func(tx pgx.Tx, _ core.Experiment) (e error) { g, _, e = activationRow(ctx, tx, a); return e })
	// An open action belongs to the active generation. An older activation must not take its reply.
	if err != nil || g.ActiveGeneration != a.Generation {
		return done, err
	}
	for i := 0; i < 33; i++ {
		if time.Since(start) > 4*time.Second {
			// The activity has 10 s, and the next observation can need 5 s. After the time of the step, no request can
			// leave, so the loop goes on and ends the actions.
			if p, err := s.nextAction(ctx, a); err != nil || time.Now().Before(p.Deadline) {
				return p, err
			}
		}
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
