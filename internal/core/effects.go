package core

import (
	"bytes"
	"context"
)

func (s *Memory) Reserve(ctx context.Context, k Scope, q EffectRequest) (Effect, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, e := s.lookup(ctx, k)
	if e != nil {
		return Effect{}, e
	}
	if !validID(q.OperationID) || !validBudget(q.Maximum) || len(q.Payload) > 65536 {
		return Effect{}, ErrInvalid
	}
	if v, ok := r.effects[q.OperationID]; ok {
		old := v.Request
		if old.ExpectedRevision != q.ExpectedRevision || old.Maximum != q.Maximum || !bytes.Equal(old.Payload, q.Payload) {
			return Effect{}, ErrConflict
		}
		return cloneEffect(v), nil
	}
	if r.experiment.Fenced || r.experiment.Paused {
		return Effect{}, ErrDenied
	}
	if r.experiment.Revision != q.ExpectedRevision {
		return Effect{}, ErrConflict
	}
	x := r.experiment
	if q.Maximum.Tokens > x.Limit.Tokens-x.Used.Tokens-x.Reserved.Tokens || q.Maximum.Micros > x.Limit.Micros-x.Used.Micros-x.Reserved.Micros {
		return Effect{}, ErrExhausted
	}
	q.Payload = clone(q.Payload)
	v := Effect{Request: q, State: Reserved}
	r.effects[q.OperationID] = v
	r.experiment.Reserved.Tokens += q.Maximum.Tokens
	r.experiment.Reserved.Micros += q.Maximum.Micros
	r.event("reserved", q.OperationID, q.Payload)
	return cloneEffect(v), nil
}
func (s *Memory) GetEffect(ctx context.Context, k Scope, op string) (Effect, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, e := s.lookup(ctx, k)
	if e != nil {
		return Effect{}, e
	}
	if !validID(op) {
		return Effect{}, ErrInvalid
	}
	v, ok := r.effects[op]
	if !ok {
		return Effect{}, ErrNotFound
	}
	return cloneEffect(v), nil
}

// Dispatch is an authority-checked transition recorded before a gateway call.
// Repeated calls after this transition are conflicts: reconcile instead of
// redispatching an ambiguous external call. A concrete gateway needs fencing.
func (s *Memory) Dispatch(ctx context.Context, k Scope, op string, revision uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, e := s.lookup(ctx, k)
	if e != nil {
		return e
	}
	if !validID(op) {
		return ErrInvalid
	}
	if r.experiment.Fenced || r.experiment.Paused {
		return ErrDenied
	}
	if revision != r.experiment.Revision {
		return ErrConflict
	}
	v, ok := r.effects[op]
	if !ok {
		return ErrNotFound
	}
	if v.State != Reserved {
		return ErrConflict
	}
	v.State = Dispatched
	r.effects[op] = v
	r.event("dispatched", op, nil)
	return nil
}
func (s *Memory) MarkUnknown(ctx context.Context, k Scope, op string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, e := s.lookup(ctx, k)
	if e != nil {
		return e
	}
	if !validID(op) {
		return ErrInvalid
	}
	v, ok := r.effects[op]
	if !ok {
		return ErrNotFound
	}
	if v.State == Unknown {
		return nil
	}
	if v.State != Dispatched {
		return ErrConflict
	}
	v.State = Unknown
	r.effects[op] = v
	r.event("unknown", op, nil)
	return nil
}
func (s *Memory) Settle(ctx context.Context, k Scope, op string, state EffectState, actual Budget) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, e := s.lookup(ctx, k)
	if e != nil {
		return e
	}
	if !validID(op) || !validBudget(actual) || (state != Succeeded && state != Failed) {
		return ErrInvalid
	}
	v, ok := r.effects[op]
	if !ok {
		return ErrNotFound
	}
	if v.State == Succeeded || v.State == Failed {
		if v.State == state && v.Actual == actual {
			return nil
		}
		return ErrConflict
	}
	if v.State != Dispatched && v.State != Unknown {
		return ErrConflict
	}
	maximum := v.Request.Maximum
	if actual.Tokens > maximum.Tokens || actual.Micros > maximum.Micros {
		return ErrExhausted
	}
	r.experiment.Reserved.Tokens -= maximum.Tokens
	r.experiment.Reserved.Micros -= maximum.Micros
	r.experiment.Used.Tokens += actual.Tokens
	r.experiment.Used.Micros += actual.Micros
	v.State = state
	v.Actual = actual
	r.effects[op] = v
	r.event(string(state), op, nil)
	return nil
}
