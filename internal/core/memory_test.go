package core

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var ctx = context.Background()

func setup(t *testing.T) (*Memory, Scope) {
	t.Helper()
	s := NewMemory()
	k := Scope{"org", "run"}
	_, e := s.Create(ctx, k, Budget{10, 100})
	if e != nil {
		t.Fatal(e)
	}
	return s, k
}
func command(key string, rev uint64) Command {
	return Command{OperationID: key, IdempotencyKey: key, Kind: CommandUpdate, ExpectedRevision: rev, Payload: []byte(`{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)}
}
func want(t *testing.T, e, errorKind error) {
	t.Helper()
	if !errors.Is(e, errorKind) {
		t.Fatalf("got %v want %v", e, errorKind)
	}
}
func TestAcceptanceAndIsolation(t *testing.T) {
	s, k := setup(t)
	c := command("op", 1)
	r, e := s.Accept(ctx, k, c)
	if e != nil || r.State != Accepted || r.Revision != 2 {
		t.Fatalf("%+v %v", r, e)
	}
	c.Payload[0] = 'X'
	_, e = s.Accept(ctx, k, c)
	want(t, e, ErrConflict)
	c.Payload = []byte(`{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)
	rr, e := s.Accept(ctx, k, c)
	if e != nil || rr != r {
		t.Fatal(rr, e)
	}
	_, e = s.Accept(ctx, k, command("stale", 1))
	want(t, e, ErrConflict)
	_, e = s.Get(ctx, Scope{"other", "run"})
	want(t, e, ErrNotFound)
	p, e := s.List(ctx, "other", PageRequest{Limit: 2})
	if e != nil || len(p.Items) != 0 {
		t.Fatal(p, e)
	}
	_, e = s.Events(ctx, Scope{"other", "run"}, PageRequest{Limit: 2})
	want(t, e, ErrNotFound)
	ev, e := s.Events(ctx, k, PageRequest{Limit: 1})
	if e != nil || len(ev.Items) != 1 || ev.Next == "" {
		t.Fatal(ev, e)
	}
	ev.Items[0].Payload = []byte("bad")
	all, e := s.Events(ctx, k, PageRequest{Limit: 100})
	if e != nil || len(all.Items) != 2 || string(all.Items[1].Payload) != `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}` {
		t.Fatal(all, e)
	}
	all.Items[1].Payload[0] = 'x'
	again, _ := s.Events(ctx, k, PageRequest{Limit: 100})
	if string(again.Items[1].Payload) != `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}` {
		t.Fatal("event alias")
	}
	_, e = s.Events(ctx, k, PageRequest{Limit: 0})
	want(t, e, ErrInvalid)
}
func TestClaimsAndProgress(t *testing.T) {
	s, k := setup(t)
	r, _ := s.Accept(ctx, k, command("op", 1))
	now := time.Unix(100, 0)
	a, e := s.Claim(ctx, k, "a", now, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.Claim(ctx, k, "b", now, time.Second)
	want(t, e, ErrNotFound)
	b, e := s.Claim(ctx, k, "b", now.Add(time.Second), time.Second)
	if e != nil || a.Generation == b.Generation {
		t.Fatal(b, e)
	}
	want(t, s.Ack(ctx, k, a, now.Add(time.Second)), ErrConflict)
	if e = s.Ack(ctx, k, b, now.Add(time.Second)); e != nil {
		t.Fatal(e)
	}
	_, e = s.Claim(ctx, k, "c", now.Add(3*time.Second), time.Second)
	want(t, e, ErrNotFound)
	want(t, s.Advance(ctx, k, r.OperationID, Completed), ErrConflict)
	if e = s.Advance(ctx, k, r.OperationID, Applied); e != nil {
		t.Fatal(e)
	}
	if e = s.Advance(ctx, k, r.OperationID, Completed); e != nil {
		t.Fatal(e)
	}
}
func TestEffectsLiabilityAndCancel(t *testing.T) {
	s, k := setup(t)
	e1, e := s.Reserve(ctx, k, EffectRequest{"effect", 1, Budget{8, 80}, []byte("args")})
	if e != nil || e1.State != Reserved {
		t.Fatal(e1, e)
	}
	_, e = s.Reserve(ctx, k, EffectRequest{"child", 1, Budget{3, 1}, nil})
	want(t, e, ErrExhausted)
	if e = s.Dispatch(ctx, k, "effect", 1); e != nil {
		t.Fatal(e)
	}
	if e = s.MarkUnknown(ctx, k, "effect"); e != nil {
		t.Fatal(e)
	}
	x, _ := s.Get(ctx, k)
	if x.Reserved != (Budget{8, 80}) {
		t.Fatal(x)
	}
	if e = s.Settle(ctx, k, "effect", Succeeded, Budget{5, 50}); e != nil {
		t.Fatal(e)
	}
	if e = s.Settle(ctx, k, "effect", Succeeded, Budget{5, 50}); e != nil {
		t.Fatal(e)
	}
	want(t, s.Settle(ctx, k, "effect", Failed, Budget{}), ErrConflict)
	x, _ = s.Get(ctx, k)
	if x.Used != (Budget{5, 50}) || x.Reserved != (Budget{}) {
		t.Fatal(x)
	}
	_, e = s.Accept(ctx, k, Command{"cancel", "cancel", CommandCancel, 1, nil})
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.Reserve(ctx, k, EffectRequest{"late", 2, Budget{1, 1}, nil})
	want(t, e, ErrDenied)
	want(t, s.Dispatch(ctx, k, "effect", 1), ErrDenied)
}
func TestConcurrentReservationsAndCommands(t *testing.T) {
	s, k := setup(t)
	var won atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := string(rune('A' + i))
			_, e := s.Reserve(ctx, k, EffectRequest{id, 1, Budget{1, 10}, nil})
			if e == nil {
				won.Add(1)
			} else if !errors.Is(e, ErrExhausted) {
				t.Error(e)
			}
		}(i)
	}
	wg.Wait()
	if won.Load() != 10 {
		t.Fatal(won.Load())
	}
	won.Store(0)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, e := s.Accept(ctx, k, command("same", 1))
			if e == nil {
				won.Add(1)
			} else {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	if won.Load() != 20 {
		t.Fatal(won.Load())
	}
	x, _ := s.Get(ctx, k)
	if x.Revision != 2 {
		t.Fatal(x)
	}
}
func TestValidationAndOverflow(t *testing.T) {
	s := NewMemory()
	for _, b := range []Budget{{-1, 0}, {0, -1}} {
		_, e := s.Create(ctx, Scope{"a", "b"}, b)
		want(t, e, ErrInvalid)
	}
	_, e := s.Create(ctx, Scope{"", "b"}, Budget{})
	want(t, e, ErrInvalid)
	k := Scope{"a", "b"}
	_, e = s.Create(ctx, k, Budget{math.MaxInt64, math.MaxInt64})
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.Reserve(ctx, k, EffectRequest{"x", 1, Budget{math.MaxInt64, math.MaxInt64}, nil})
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.Reserve(ctx, k, EffectRequest{"y", 1, Budget{1, 1}, nil})
	want(t, e, ErrExhausted)
	c := command("big", 1)
	c.Payload = make([]byte, 65537)
	_, e = s.Accept(ctx, k, c)
	want(t, e, ErrInvalid)
}

func TestInvalidOperationAndAcknowledgment(t *testing.T) {
	s, k := setup(t)
	want(t, s.Advance(ctx, k, "", Applied), ErrInvalid)
	_, _ = s.Accept(ctx, k, command("op", 1))
	claim, _ := s.Claim(ctx, k, "worker", time.Unix(100, 0), time.Second)
	want(t, s.Ack(ctx, k, claim, time.Time{}), ErrInvalid)
}
func TestCancellationReservationRace(t *testing.T) {
	for n := 0; n < 20; n++ {
		s, k := setup(t)
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, e := s.Accept(ctx, k, Command{"cancel", "cancel", CommandCancel, 1, nil})
			if e != nil {
				t.Error(e)
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			_, e := s.Reserve(ctx, k, EffectRequest{"effect", 1, Budget{10, 100}, nil})
			if e != nil && !errors.Is(e, ErrDenied) {
				t.Error(e)
			}
		}()
		close(start)
		wg.Wait()
		x, _ := s.Get(ctx, k)
		if !x.Fenced {
			t.Fatal(x)
		}
		want(t, s.Dispatch(ctx, k, "effect", 2), ErrDenied)
	}
}
func TestMutableInputsAndScopedCursors(t *testing.T) {
	s, k := setup(t)
	c := command("op", 1)
	_, e := s.Accept(ctx, k, c)
	if e != nil {
		t.Fatal(e)
	}
	c.Payload[0] = 'X'
	claim, _ := s.Claim(ctx, k, "worker", time.Unix(10, 0), time.Second)
	if string(claim.Command.Payload) != `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}` {
		t.Fatal("input alias")
	}
	claim.Command.Payload[0] = 'Y'
	next, _ := s.Claim(ctx, k, "worker", time.Unix(12, 0), time.Second)
	if string(next.Command.Payload) != `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}` {
		t.Fatal("claim alias")
	}
	q := EffectRequest{"effect", 2, Budget{1, 1}, []byte("args")}
	v, e := s.Reserve(ctx, k, q)
	if e != nil {
		t.Fatal(e)
	}
	q.Payload[0] = 'X'
	v.Request.Payload[0] = 'Y'
	v, _ = s.GetEffect(ctx, k, "effect")
	if string(v.Request.Payload) != "args" {
		t.Fatal("effect alias")
	}
	v.Request.Payload[0] = 'Z'
	v, _ = s.GetEffect(ctx, k, "effect")
	if string(v.Request.Payload) != "args" {
		t.Fatal("get effect alias")
	}
	other := Scope{"org", "run2"}
	_, _ = s.Create(ctx, other, Budget{})
	p, _ := s.Events(ctx, k, PageRequest{Limit: 1})
	_, e = s.Events(ctx, other, PageRequest{Cursor: p.Next, Limit: 1})
	want(t, e, ErrInvalid)
	p2, _ := s.List(ctx, "org", PageRequest{Limit: 1})
	if len(p2.Items) != 1 || p2.Next == "" {
		t.Fatal(p2)
	}
	_, e = s.List(ctx, "else", PageRequest{Cursor: p2.Next, Limit: 1})
	want(t, e, ErrInvalid)
	p3, e := s.List(ctx, "org", PageRequest{Cursor: p2.Next, Limit: 1})
	if e != nil || len(p3.Items) != 1 || p3.Items[0].Scope != other || p3.Next != "" {
		t.Fatal(p3, e)
	}
}

func TestConcurrentUniqueAcceptance(t *testing.T) {
	s, k := setup(t)
	var won atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, e := s.Accept(ctx, k, command(string(rune('a'+i)), 1))
			if e == nil {
				won.Add(1)
			} else if !errors.Is(e, ErrConflict) {
				t.Error(e)
			}
		}(i)
	}
	wg.Wait()
	if won.Load() != 1 {
		t.Fatal(won.Load())
	}
	p, _ := s.Events(ctx, k, PageRequest{Limit: 100})
	if len(p.Items) != 2 {
		t.Fatal(p)
	}
}
func TestReservationReplayAndStaleDispatch(t *testing.T) {
	s, k := setup(t)
	q := EffectRequest{"effect", 1, Budget{1, 10}, []byte("args")}
	v, e := s.Reserve(ctx, k, q)
	if e != nil {
		t.Fatal(e)
	}
	again, e := s.Reserve(ctx, k, q)
	if e != nil || again.State != v.State {
		t.Fatal(again, e)
	}
	q.Maximum.Tokens++
	_, e = s.Reserve(ctx, k, q)
	want(t, e, ErrConflict)
	_, _ = s.Accept(ctx, k, command("update", 1))
	want(t, s.Dispatch(ctx, k, "effect", 1), ErrConflict)
	if e = s.Dispatch(ctx, k, "effect", 2); e != nil {
		t.Fatal(e)
	}
	want(t, s.Dispatch(ctx, k, "effect", 2), ErrConflict)
	want(t, s.Settle(ctx, k, "effect", Succeeded, Budget{2, 10}), ErrExhausted)
	x, _ := s.Get(ctx, k)
	if x.Reserved != (Budget{1, 10}) {
		t.Fatal(x)
	}
	if e = s.Advance(ctx, k, "update", Applied); e != nil {
		t.Fatal(e)
	}
	r, e := s.Accept(ctx, k, command("update", 1))
	if e != nil || r.State != Accepted {
		t.Fatal(r, e)
	}
	r, e = s.Receipt(ctx, k, "update")
	if e != nil || r.State != Applied {
		t.Fatal(r, e)
	}
}

func TestAckRejectsBeforeLeaseAcquisition(t *testing.T) {
	s, k := setup(t)
	_, err := s.Accept(ctx, k, command("op", 1))
	if err != nil {
		t.Fatal(err)
	}
	acquired := time.Unix(100, 0)
	claim, err := s.Claim(ctx, k, "worker", acquired, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	want(t, s.Ack(ctx, k, claim, acquired.Add(-time.Nanosecond)), ErrConflict)
	if err = s.Ack(ctx, k, claim, acquired); err != nil {
		t.Fatal(err)
	}
}

func TestCancellationRacesDispatch(t *testing.T) {
	for n := 0; n < 50; n++ {
		s, k := setup(t)
		_, err := s.Reserve(ctx, k, EffectRequest{"effect", 1, Budget{1, 10}, nil})
		if err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		var dispatchErr, errorCancel error
		go func() { defer wg.Done(); <-start; dispatchErr = s.Dispatch(ctx, k, "effect", 1) }()
		go func() {
			defer wg.Done()
			<-start
			_, errorCancel = s.Accept(ctx, k, Command{"cancel", "cancel", CommandCancel, 1, nil})
		}()
		close(start)
		wg.Wait()
		if errorCancel != nil {
			t.Fatal(errorCancel)
		}
		if dispatchErr != nil && !errors.Is(dispatchErr, ErrDenied) {
			t.Fatal(dispatchErr)
		}
		effect, err := s.GetEffect(ctx, k, "effect")
		if err != nil {
			t.Fatal(err)
		}
		if dispatchErr == nil && effect.State != Dispatched {
			t.Fatal(effect)
		}
		if dispatchErr != nil && effect.State != Reserved {
			t.Fatal(effect)
		}
		experiment, err := s.Get(ctx, k)
		if err != nil || !experiment.Fenced || experiment.Reserved != (Budget{1, 10}) {
			t.Fatal(experiment, err)
		}
		want(t, s.Dispatch(ctx, k, "effect", 2), ErrDenied)
	}
}

// An identical repeat of a create is a replay. It returns the stored run.
func TestCreateReplayReturnsStoredRun(t *testing.T) {
	s, k := setup(t)
	if _, e := s.Accept(ctx, k, command("op", 1)); e != nil {
		t.Fatal(e)
	}
	x, e := s.Create(ctx, k, Budget{10, 100})
	if e != nil || x.Revision != 2 || len(s.runs[k].events) != 2 {
		t.Fatalf("identical create: got %+v %v, want the stored run at revision 2 and no new event", x, e)
	}
	_, e = s.Create(ctx, k, Budget{11, 100})
	want(t, e, ErrConflict)
}

// The stores must classify a command before they decode a new patch. Replay checks come first.
func TestCommandChange(t *testing.T) {
	c := Command{OperationID: "op", IdempotencyKey: "key", Kind: CommandUpdate, Payload: []byte("malformed")}
	if p, ok := c.Change().(PolicyUpdate); !ok || string(p) != "malformed" {
		t.Fatal("lost update bytes")
	}
	for _, kind := range []CommandKind{CommandCancel, CommandRevoke} {
		c.Kind = kind
		if _, ok := c.Change().(Fence); !ok {
			t.Fatal(kind)
		}
	}
	for _, kind := range []CommandKind{"invalid", CommandCloseRetention, CommandPinEvidence} {
		c.Kind = kind
		if c.Change() != nil {
			t.Fatal(kind)
		}
	}
}
