package execution

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"
)

type poolWitness struct {
	maintenanceWitness
	mu    sync.Mutex
	calls []string
	left  int
	off   bool
}

func (s *poolWitness) PoolActive(context.Context) (bool, error) { return !s.off, nil }

func (s *poolWitness) RetirePool(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "retire")
	s.left = 2
	return nil
}
func (s *poolWitness) DrainPool(_ context.Context, refill bool) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if refill {
		s.calls = append(s.calls, "refill")
		return s.left, nil
	}
	s.calls = append(s.calls, "drain")
	if s.left > 0 {
		s.left--
	}
	return s.left, nil
}
func (s *poolWitness) seen() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.calls, " ")
}

// Intent: the maintenance role retires the idle pods at its start (pods that a crash left) and at its stop. The stop
// drains with no refill until no row stays. Witness: the order of the pool calls. Verdict: retire, refills, retire,
// drains, and no refill after the stop.
func TestMaintenancePoolLaneRetiresAtStartAndStop(t *testing.T) {
	s := &poolWitness{maintenanceWitness: maintenanceWitness{later: make(chan struct{}, 1)}}
	d := Dispatcher{Store: s, Client: &inertClient{}, CellID: "cell", Owner: "worker", RoutingGeneration: 1, Lease: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { d.RunMaintenance(ctx); close(done) }()
	for deadline := time.Now().Add(3 * time.Second); !strings.Contains(s.seen(), "refill"); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("no refill", s.seen())
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("maintenance did not stop")
	}
	calls := s.seen()
	stop := strings.LastIndex(calls, "retire")
	if !strings.HasPrefix(calls, "retire refill") || stop <= 0 || calls[stop:] != "retire drain drain" {
		t.Fatal("pool lane order", calls)
	}
}

// Intent: with the pool off (no pool with start "pool" and no pool row), the maintenance role runs no pool lane.
// Witness: the pool calls. Verdict: none, also at the stop.
func TestMaintenancePoolLaneOffWithNoPool(t *testing.T) {
	s := &poolWitness{maintenanceWitness: maintenanceWitness{later: make(chan struct{}, 1)}, off: true}
	d := Dispatcher{Store: s, Client: &inertClient{}, CellID: "cell", Owner: "worker", RoutingGeneration: 1, Lease: time.Second}
	ctx, cancel := context.WithTimeout(context.Background(), 2500*time.Millisecond)
	defer cancel()
	d.RunMaintenance(ctx)
	if calls := s.seen(); calls != "" {
		t.Fatal("pool calls with the pool off", calls)
	}
}
