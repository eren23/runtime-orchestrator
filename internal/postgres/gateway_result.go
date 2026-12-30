package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"time"
)

// replyLost is the event of a call that has no reply at its deadline. Only a call with a time limit of its own gets it:
// each model call, and a call to a tool with DeadlineSeconds. The code of the agent decides if it asks again. A new
// question is a new decision with its own operation and its own reservation.
var replyLost = []byte(`{"disposition":"reply_lost"}`)

// neverSent is the event of a call whose time was over before its request. The ledger of a model has the same word.
var neverSent = []byte(`{"disposition":"preflight_abandoned"}`)

// deadlineWait keeps an observation that is close to the deadline in the worker until the deadline is over. The
// workflow blocks an agent when its own clock is past the deadline of a running call.
// ponytail: a fixed 2 s. A larger clock difference blocks the agent, and the automatic retry then delivers the event.
const deadlineWait = 2 * time.Second

var errReplyLost = errors.New("the call has no reply at its deadline")

// callOutcome gives the end of a call that the last observation e left open. The call runs until its deadline, also when
// nothing is known about it. Then the ledger of a model decides. A tool has no ledger, so it gets one more lookup. No
// branch sends a request.
func (s *Store) callOutcome(ctx context.Context, cfg runtimewire.GatewayConfig, q runtimewire.GatewayRequest, e error) (runtimewire.GatewayResult, error) {
	var none runtimewire.GatewayResult
	var open *runtimewire.ProgressError
	transport, model := cfg.Transport.(integration.AccountingTransport)
	if !errors.As(e, &open) {
		if model || !errors.Is(e, core.ErrInvalid) && !errors.Is(e, core.ErrConflict) {
			return none, e
		}
		// A reply of a tool that breaks the contract is no reply. A later one can be correct.
		open = &runtimewire.ProgressError{Progress: runtimewire.Progress{Version: 1, Phase: "gateway", Deadline: *q.Deadline}}
	}
	left := time.Until(*q.Deadline)
	if open.Progress.State == runtimewire.Failed && !model && left > 0 {
		return none, errReplyLost // The tool says that no result comes.
	}
	if left > deadlineWait {
		open.Progress.State = runtimewire.Running
		return none, open
	}
	select {
	case <-ctx.Done():
		return none, ctx.Err()
	case <-time.After(left):
	}
	if !model {
		// The workflow can have waited through the last seconds of the call, so nobody saw a result from that time.
		look, stop := context.WithTimeout(ctx, deadlineWait)
		defer stop()
		result, e := observeGateway(look, cfg, q, false)
		if e != nil {
			e = errReplyLost
		}
		return result, e
	}
	op, e := readModel(ctx, s.pool, q, cfg.ConfigurationDigest)
	if e == nil && op.State == "terminal" {
		return op.Result, nil
	}
	if errors.Is(e, core.ErrNotFound) {
		// The ledger has no record of the call, so nothing was sent. The transport ends the operation at no cost.
		// A restored database can have lost the record. The call then has no authority, and its reservation stays held.
		if e = s.checkActionFresh(ctx, q.Scope, q.Agent, q.Action); e != nil {
			return none, e
		}
		result, e := transport.ReconcileAccounting(ctx, q, false)
		if e == nil {
			return result, nil
		}
		if !errors.Is(e, core.ErrNotFound) && !errors.Is(e, core.ErrConflict) && !errors.Is(e, runtimewire.ErrUnknown) {
			return none, e
		}
	} else if e != nil {
		return none, e
	}
	return none, errReplyLost
}

// EndOverdueCall ends the first pending action of the agent if it is a gateway call at its deadline. It waits for the
// deadline of a call with a time limit for deadlineWait at most. No call sends a request after its deadline.
func (s *Store) EndOverdueCall(ctx context.Context, a execution.Activation) (p runtimewire.Progress, ended bool, e error) {
	var payload, raw []byte
	var q runtimewire.GatewayRequest
	e = s.pool.QueryRow(ctx, `SELECT p.payload,COALESCE(g.request,'{}') FROM proposed_actions p LEFT JOIN gateway_attempts g USING(org,run,agent,action) WHERE org=$1 AND run=$2 AND agent=$3 AND p.state='pending' ORDER BY p.decision,p.action_index LIMIT 1`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID).Scan(&payload, &raw)
	if errors.Is(e, pgx.ErrNoRows) {
		return runtimewire.Progress{Version: 1, State: runtimewire.Completed}, true, nil
	}
	if e != nil {
		return p, false, e
	}
	if json.Unmarshal(raw, &q) != nil {
		return p, false, core.ErrInvalid
	}
	if !s.overdue(q) {
		return p, false, nil
	}
	select {
	case <-ctx.Done():
		return p, false, ctx.Err()
	case <-time.After(time.Until(*q.Deadline)):
	}
	e = s.endCall(ctx, a, payload)
	var open *runtimewire.ProgressError
	if errors.As(e, &open) {
		return open.Progress, true, nil
	}
	if e != nil {
		return p, false, e
	}
	if p, e = s.nextAction(ctx, a); e == nil && !time.Now().Before(p.Deadline) {
		p, e = s.DispatchActionProgress(ctx, a) // No action is left, or the time of the step is over. No request can leave.
	}
	return p, true, e
}

// nextAction lets a new activity start the next pending action in the time of its step. With no pending action, the progress
// has no time.
func (s *Store) nextAction(ctx context.Context, a execution.Activation) (runtimewire.Progress, error) {
	p := runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "gateway"}
	e := s.pool.QueryRow(ctx, `SELECT 'next-'||p.action,s.deadline FROM proposed_actions p JOIN agent_step_grants s USING(org,run,agent,decision) WHERE org=$1 AND run=$2 AND agent=$3 AND p.state='pending' ORDER BY decision,p.action_index LIMIT 1`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID).Scan(&p.Operation, &p.Deadline)
	if errors.Is(e, pgx.ErrNoRows) {
		e = nil
	}
	return p, e
}

// overdue says that the next step of a call is its end.
func (s *Store) overdue(q runtimewire.GatewayRequest) bool {
	wait := time.Duration(0)
	if s.gateways[q.Proposal.Target].DeadlineSeconds > 0 {
		wait = deadlineWait
	}
	return q.Deadline != nil && time.Until(*q.Deadline) <= wait
}

// endCall dispatches this one action. The maintenance pass can have ended it by now, and the next action needs a place.
func (s *Store) endCall(ctx context.Context, a execution.Activation, payload []byte) error {
	p, e := decodeAction(payload)
	if e != nil {
		return e
	}
	if _, e = s.dispatchGateway(ctx, a, p); errors.Is(e, core.ErrDenied) {
		_, e = s.DispatchAction(ctx, a) // It finds why: the run is cancelled or paused.
	}
	return e
}

// deliverLostReply ends the action of a call that callOutcome found without a reply. The money stays held. For a model,
// DrainModelAccounting settles the operation. It needs the ledger row for that, so a call with no row gets no event.
// For a tool, digest is empty and an operator settles the operation.
func (s *Store) deliverLostReply(ctx context.Context, q runtimewire.GatewayRequest, digest string) error {
	return s.shared(ctx, q.Scope, func(tx pgx.Tx, x core.Experiment) error {
		// No result and no ledger write can come between this read and the commit: they need the run row for themselves.
		if digest == "" {
			var saved bool // Another worker can have saved the result. The next try of the activity delivers it.
			if e := tx.QueryRow(ctx, `SELECT result IS NOT NULL FROM gateway_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Agent, q.Action).Scan(&saved); e != nil {
				return e
			} else if saved {
				return errReplyLost
			}
			return s.deliverOutcome(ctx, tx, x, q, replyLost)
		}
		if op, e := readModel(ctx, tx, q, digest); errors.Is(e, core.ErrNotFound) || e == nil && op.State == "terminal" {
			return errReplyLost // The ledger changed or it has no row yet. The next try of the activity reads it again.
		} else if e != nil {
			return e
		}
		return s.deliverOutcome(ctx, tx, x, q, replyLost)
	})
}

// deliverOutcome gives the end of a call with its own time limit to its recipient. The call is over and it can be paid, so
// a pause, the deadline of the call and the state of the activation do not stop the event. A cancel and a revoked route do.
func (s *Store) deliverOutcome(ctx context.Context, tx pgx.Tx, x core.Experiment, q runtimewire.GatewayRequest, response []byte) error {
	return s.deliverGateway(ctx, tx, x, q, response, func(p program.Action) error {
		if x.Fenced {
			return core.ErrDenied
		}
		return s.gatewayRoute(ctx, tx, q.Scope, q.Agent, p)
	})
}

// deliverGateway ends a pending gateway action in the transaction of the caller. The recipient gets one gateway_result
// event, or the action records why it gets none. An action that is not pending has its end already.
func (s *Store) deliverGateway(ctx context.Context, tx pgx.Tx, x core.Experiment, q runtimewire.GatewayRequest, response []byte, authority func(program.Action) error) error {
	k := q.Scope
	var raw []byte
	if e := tx.QueryRow(ctx, `SELECT payload FROM proposed_actions WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, k.OrganizationID, k.ExperimentID, q.Agent, q.Action).Scan(&raw); e != nil {
		return dbError(e)
	}
	p, e := decodeAction(raw)
	if e != nil {
		return e
	}
	// Recipient locking follows local message dispatch's sorted lock order.
	rows, e := tx.Query(ctx, `SELECT agent FROM agent_states WHERE org=$1 AND run=$2 AND (agent=$3 OR agent=$4) ORDER BY agent COLLATE "C" FOR UPDATE`, k.OrganizationID, k.ExperimentID, q.Agent, p.Recipient)
	if e != nil {
		return e
	}
	rows.Close()
	if e = rows.Err(); e != nil {
		return e
	}
	var state string
	if e = tx.QueryRow(ctx, `SELECT state FROM proposed_actions WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, k.OrganizationID, k.ExperimentID, q.Agent, q.Action).Scan(&state); e != nil || state != "pending" {
		return e
	}
	reason := ""
	switch e = authority(p); {
	case errors.Is(e, core.ErrDenied) || errors.Is(e, core.ErrConflict):
		state, reason = "fenced", "gateway_result_quarantined"
	case e != nil:
		return e
	default:
		if state, reason, e = s.appendResult(ctx, tx, x, q, p.Recipient, response); e != nil {
			return e
		}
	}
	_, e = tx.Exec(ctx, `UPDATE proposed_actions SET state=$5,reason=$6 WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, k.OrganizationID, k.ExperimentID, q.Agent, q.Action, state, reason)
	return e
}

// appendResult writes the event and gives the end of the action. The complete response and the paid usage stay in
// gateway_attempts, so an event that is too large never makes known work unknown.
func (s *Store) appendResult(ctx context.Context, tx pgx.Tx, x core.Experiment, q runtimewire.GatewayRequest, recipient string, response []byte) (state, reason string, e error) {
	l, _, _, e := limits(ctx, tx, q.Scope)
	if e != nil {
		return "", "", e
	}
	var version string
	if e = tx.QueryRow(ctx, `SELECT program_version FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3`, q.Scope.OrganizationID, q.Scope.ExperimentID, recipient).Scan(&version); e != nil && !errors.Is(e, pgx.ErrNoRows) {
		return "", "", e
	}
	bound := l.EventBytes
	if version == "oci-step/v2" {
		bound = min(bound, program.MaxEventV2)
	}
	if bytes.Equal(response, replyLost) {
		reason = "reply_lost"
	} else if int64(len(response)) > bound {
		reason = "observation_too_large"
		response, _ = json.Marshal(struct {
			Version        int    `json:"version"`
			Status         string `json:"status"`
			ResponseDigest string `json:"response_digest"`
			ResponseBytes  int    `json:"response_bytes"`
		}{2, reason, program.Digest(response), len(response)})
	}
	_, e = s.appendInput(ctx, tx, q.Scope, recipient, execution.Submission{Version: 1, EventID: q.Action, ExpectedRevision: x.Revision, Kind: "gateway_result", Data: response}, x, true, "")
	if failure := recipientFailure(e); failure != "" {
		return "failed", failure, nil
	}
	return "delivered", reason, e
}

// recipientFailure names a refusal of appendInput that ends the action of the sender. The sender goes on.
func recipientFailure(e error) string {
	switch {
	case errors.Is(e, core.ErrNotFound):
		return "recipient_missing"
	case errors.Is(e, core.ErrDenied):
		return "recipient_terminal"
	case errors.Is(e, core.ErrExhausted):
		return "recipient_capacity_exhausted"
	}
	return ""
}
