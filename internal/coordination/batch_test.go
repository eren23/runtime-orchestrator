package coordination

import (
	"context"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"sync"
	"testing"
	"time"
)

type batchStore struct {
	mu           sync.Mutex
	claims, acks int
}

func (s *batchStore) ClaimNext(context.Context, string, time.Time, time.Duration) (core.Scope, core.Claim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claims >= 32 {
		return core.Scope{}, core.Claim{}, core.ErrNotFound
	}
	s.claims++
	return core.Scope{OrganizationID: "tenant", ExperimentID: "run"}, core.Claim{Command: core.Command{OperationID: fmt.Sprint(s.claims)}}, nil
}
func (s *batchStore) ValidateRoute(context.Context, core.Scope, string, uint64) error { return nil }
func (s *batchStore) Ack(context.Context, core.Scope, core.Claim, time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.acks++
	return nil
}

type batchDelivery struct {
	entered chan struct{}
	release chan struct{}
}

func (d *batchDelivery) Deliver(ctx context.Context, _ Intent) error {
	d.entered <- struct{}{}
	select {
	case <-d.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func TestDispatcherDrainsConcurrentBoundedStarts(t *testing.T) {
	s := &batchStore{}
	transport := &batchDelivery{make(chan struct{}, 40), make(chan struct{})}
	d := Dispatcher{Store: s, Delivery: transport, Owner: "worker", CellID: "local", RoutingGeneration: 1, Lease: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	deadline := time.NewTimer(200 * time.Millisecond)
	defer deadline.Stop()
	for i := 0; i < 8; i++ {
		select {
		case <-transport.entered:
		case <-deadline.C:
			t.Fatal("eight starts did not progress in one drain")
		}
	}
	select {
	case <-transport.entered:
		t.Fatal("more than eight starts held concurrently")
	case <-time.After(20 * time.Millisecond):
	}
	close(transport.release)
	end := time.Now().Add(time.Second)
	for time.Now().Before(end) {
		s.mu.Lock()
		n := s.acks
		s.mu.Unlock()
		if n == 32 {
			cancel()
			<-done
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("did not acknowledge all 32 individual claims")
}
