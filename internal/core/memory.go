package core

import (
	"bytes"
	"context"
	"sort"
	"strings"
	"sync"
	"time"
)

// Memory is a non-durable reference implementation for tests. Never use it
// as a production persistence fallback. The mutex models transaction isolation.
type Memory struct {
	mu   sync.Mutex
	runs map[Scope]*run
}
type run struct {
	experiment Experiment
	policy     Policy
	commands   map[string]Command
	receipts   map[string]Receipt
	keys       map[string]string
	outbox     map[string]Claim
	effects    map[string]Effect
	events     []Event
}

var _ Store = (*Memory)(nil)

func NewMemory() *Memory { return &Memory{runs: make(map[Scope]*run)} }
func validID(s string) bool {
	return len(s) > 0 && len(s) <= 128 && strings.TrimSpace(s) == s && strings.IndexFunc(s, func(r rune) bool { return r < 32 || r == 127 }) < 0
}
func validScope(k Scope) bool        { return validID(k.OrganizationID) && validID(k.ExperimentID) }
func validBudget(b Budget) bool      { return b.Tokens >= 0 && b.Micros >= 0 }
func clone(b []byte) []byte          { return bytes.Clone(b) }
func cloneCommand(c Command) Command { c.Payload = clone(c.Payload); return c }
func cloneEffect(e Effect) Effect    { e.Request.Payload = clone(e.Request.Payload); return e }
func (s *Memory) lookup(ctx context.Context, k Scope) (*run, error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	if !validScope(k) {
		return nil, ErrInvalid
	}
	r := s.runs[k]
	if r == nil {
		return nil, ErrNotFound
	}
	return r, nil
}
func (r *run) event(kind, op string, p []byte) {
	r.events = append(r.events, Event{uint64(len(r.events) + 1), kind, op, clone(p)})
}
func (s *Memory) Create(ctx context.Context, k Scope, b Budget) (Experiment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := ctx.Err(); e != nil {
		return Experiment{}, e
	}
	if !validScope(k) || !validBudget(b) {
		return Experiment{}, ErrInvalid
	}
	// An identical repeat of a create is a replay: it returns the stored run.
	if r := s.runs[k]; r != nil {
		if r.experiment.Limit != b {
			return Experiment{}, ErrConflict
		}
		return r.experiment, nil
	}
	r := &run{experiment: Experiment{Scope: k, Revision: 1, Limit: b}, commands: map[string]Command{}, receipts: map[string]Receipt{}, keys: map[string]string{}, outbox: map[string]Claim{}, effects: map[string]Effect{}}
	r.policy = Policy{SchemaVersion: 1, Revision: 1, Limits: DefaultLimits(), Ceiling: DefaultLimits()}
	r.event("created", "", nil)
	s.runs[k] = r
	return r.experiment, nil
}
func (s *Memory) Get(ctx context.Context, k Scope) (Experiment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, e := s.lookup(ctx, k)
	if e != nil {
		return Experiment{}, e
	}
	return r.experiment, nil
}
func same(a, b Command) bool {
	return a.OperationID == b.OperationID && a.IdempotencyKey == b.IdempotencyKey && a.Kind == b.Kind && a.ExpectedRevision == b.ExpectedRevision && bytes.Equal(a.Payload, b.Payload)
}
func (s *Memory) Accept(ctx context.Context, k Scope, c Command) (Receipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, e := s.lookup(ctx, k)
	if e != nil {
		return Receipt{}, e
	}
	change := c.Change()
	if change == nil {
		return Receipt{}, ErrInvalid
	}
	if op, ok := r.keys[c.IdempotencyKey]; ok {
		if !same(r.commands[op], c) {
			return Receipt{}, ErrConflict
		}
		v := r.receipts[op]
		v.State = Accepted
		return v, nil
	}
	if _, ok := r.commands[c.OperationID]; ok {
		return Receipt{}, ErrConflict
	}
	if c.ExpectedRevision != r.experiment.Revision {
		return Receipt{}, ErrConflict
	}
	if r.experiment.Fenced {
		return Receipt{}, ErrDenied
	}
	if r.experiment.Revision == ^uint64(0) {
		return Receipt{}, ErrExhausted
	}
	if update, ok := change.(PolicyUpdate); ok {
		p, e := DecodePolicyPatch(update)
		if e != nil {
			return Receipt{}, e
		}
		if p.Agent != nil {
			return Receipt{}, ErrNotFound
		}
		l, e := p.ApplyLimits(r.policy.Limits, r.policy.Ceiling)
		if e != nil {
			return Receipt{}, e
		}
		r.policy.Limits = l
		if p.Paused != nil {
			r.experiment.Paused = *p.Paused
		}
	} else {
		r.experiment.Fenced = true
	}
	r.experiment.Revision++
	receipt := c.AcceptedReceipt(r.experiment.Revision, change)
	r.commands[c.OperationID] = cloneCommand(c)
	r.keys[c.IdempotencyKey] = c.OperationID
	r.receipts[c.OperationID] = receipt
	r.outbox[c.OperationID] = Claim{OperationID: c.OperationID, Command: cloneCommand(c)}
	r.event("accepted", c.OperationID, c.Payload)
	return receipt, nil
}
func (s *Memory) Receipt(ctx context.Context, k Scope, op string) (Receipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, e := s.lookup(ctx, k)
	if e != nil {
		return Receipt{}, e
	}
	if !validID(op) {
		return Receipt{}, ErrInvalid
	}
	v, ok := r.receipts[op]
	if !ok {
		return Receipt{}, ErrNotFound
	}
	return v, nil
}
func (s *Memory) Advance(ctx context.Context, k Scope, op string, state CommandState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, e := s.lookup(ctx, k)
	if e != nil {
		return e
	}
	if !validID(op) {
		return ErrInvalid
	}
	v, ok := r.receipts[op]
	if !ok {
		return ErrNotFound
	}
	if state == v.State {
		return nil
	}
	if !(v.State == Accepted && state == Applied || v.State == Applied && state == Completed) {
		return ErrConflict
	}
	v.State = state
	r.receipts[op] = v
	r.event(string(state), op, nil)
	return nil
}
func (s *Memory) Claim(ctx context.Context, k Scope, owner string, now time.Time, lease time.Duration) (Claim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, e := s.lookup(ctx, k)
	if e != nil {
		return Claim{}, e
	}
	if !validID(owner) || lease <= 0 || now.IsZero() {
		return Claim{}, ErrInvalid
	}
	ids := make([]string, 0, len(r.outbox))
	for id := range r.outbox {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		v := r.outbox[id]
		if v.Owner != "" && now.Before(v.Until) {
			continue
		}
		if v.Generation == ^uint64(0) {
			return Claim{}, ErrExhausted
		}
		v.Generation++
		v.Owner = owner
		v.AcquiredAt = now
		v.Until = now.Add(lease)
		r.outbox[id] = v
		v.Command = cloneCommand(v.Command)
		return v, nil
	}
	return Claim{}, ErrNotFound
}
func (s *Memory) Ack(ctx context.Context, k Scope, c Claim, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, e := s.lookup(ctx, k)
	if e != nil {
		return e
	}
	if !validID(c.OperationID) || !validID(c.Owner) || now.IsZero() {
		return ErrInvalid
	}
	v, ok := r.outbox[c.OperationID]
	if !ok {
		return ErrNotFound
	}
	if v.Owner == "" || v.Owner != c.Owner || v.Generation != c.Generation || now.Before(v.AcquiredAt) || !now.Before(v.Until) {
		return ErrConflict
	}
	delete(r.outbox, c.OperationID)
	return nil
}

func (s *Memory) Policy(ctx context.Context, k Scope) (Policy, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, e := s.lookup(ctx, k)
	if e != nil {
		return Policy{}, e
	}
	p := r.policy
	p.Revision = r.experiment.Revision
	p.Paused = r.experiment.Paused
	p.Fenced = r.experiment.Fenced
	return p, nil
}
