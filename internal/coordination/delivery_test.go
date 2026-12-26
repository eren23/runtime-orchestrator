package coordination

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"testing"
	"time"
)

type deliveryStore struct {
	*core.Memory
	scope core.Scope
	claim core.Claim
	ack   bool
}

func (s *deliveryStore) ClaimNext(context.Context, string, time.Time, time.Duration) (core.Scope, core.Claim, error) {
	return s.scope, s.claim, nil
}
func (s *deliveryStore) ValidateRoute(context.Context, core.Scope, string, uint64) error { return nil }
func (s *deliveryStore) Ack(ctx context.Context, k core.Scope, c core.Claim, now time.Time) error {
	s.ack = true
	return s.Memory.Ack(ctx, k, c, now)
}

type transport struct {
	intents   map[string]Intent
	lost      bool
	collision bool
	calls     int
}

func (f *transport) Deliver(ctx context.Context, in Intent) error {
	f.calls++
	id := WorkflowID(in.Scope, in.Command.OperationID)
	if old, ok := f.intents[id]; ok {
		if old != in {
			return core.ErrConflict
		}
		return nil
	}
	f.intents[id] = in
	if f.lost {
		return errors.New("reply lost")
	}
	return nil
}
func TestLostReplyRetainsLeaseThenSameIdentity(t *testing.T) {
	ctx := context.Background()
	m := core.NewMemory()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	m.Create(ctx, k, core.Budget{})
	m.Accept(ctx, k, core.Command{OperationID: "op", IdempotencyKey: "key", Kind: core.CommandCancel, ExpectedRevision: 1})
	now := time.Now()
	c, _ := m.Claim(ctx, k, "owner", now, time.Minute)
	s := &deliveryStore{Memory: m, scope: k, claim: c}
	tr := &transport{intents: map[string]Intent{}, lost: true}
	d := Dispatcher{Store: s, Delivery: tr, Owner: "owner", CellID: "local", RoutingGeneration: 1, Lease: time.Minute}
	if d.Once(ctx) == nil || s.ack {
		t.Fatal("unknown delivery acknowledged")
	}
	if e := d.Once(ctx); e != nil || !s.ack || len(tr.intents) != 1 {
		t.Fatal(e, s.ack, len(tr.intents))
	}
}
func TestWorkflowIdentitySeparatesScopes(t *testing.T) {
	a := core.Scope{OrganizationID: "a/b", ExperimentID: "c"}
	b := core.Scope{OrganizationID: "a", ExperimentID: "b/c"}
	if WorkflowID(a, "x") == WorkflowID(b, "x") || WorkflowID(a, "x") == WorkflowID(a, "y") {
		t.Fatal("identity collision")
	}
}
func TestDuplicateActivityAfterCompletion(t *testing.T) {
	ctx := context.Background()
	s := core.NewMemory()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	s.Accept(ctx, k, core.Command{OperationID: "op", IdempotencyKey: "op", Kind: core.CommandCancel, ExpectedRevision: 1})
	a := Activities{Store: s}
	in := Intent{Scope: k, Command: CommandIdentity{OperationID: "op"}}
	for _, state := range []core.CommandState{core.Applied, core.Completed, core.Applied, core.Completed} {
		if e := a.Advance(ctx, Progress{Intent: in, State: state}); e != nil {
			t.Fatal(e)
		}
	}
	r, _ := s.Receipt(ctx, k, "op")
	if r.State != core.Completed {
		t.Fatal(r)
	}
}
func TestCanonicalCommandDigest(t *testing.T) {
	a := core.Command{OperationID: "op"}
	b := a
	b.Payload = []byte{}
	if identity(a) != identity(b) {
		t.Fatal("PostgreSQL payload normalization changed identity")
	}
}

func TestDispatcherInvalidConfigurationFailsPermanently(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if e := (&Dispatcher{}).Run(ctx); !errors.Is(e, core.ErrInvalid) {
		t.Fatalf("invalid dispatcher spun until shutdown: %v", e)
	}
}
