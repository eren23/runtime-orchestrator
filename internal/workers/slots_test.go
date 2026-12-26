package workers

import (
	"context"
	"testing"
	"time"
)

// The execution worker builds its tuner with tuner(fixed(slots)). Idle polls, eager tasks and cancelled
// reservations use the same permits.
func TestExecutionSupplierCountsIdleEagerAndCancellationCapacity(t *testing.T) {
	slots := tuner(fixed(16)).GetActivityTaskSlotSupplier()
	// Two idle polls own real permits even though they have no activities.
	for i := 0; i < 2; i++ {
		if _, err := slots.ReserveSlot(context.Background(), nil); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 14; i++ {
		if slots.TryReserveSlot(nil) == nil {
			t.Fatalf("unexpected ceiling before 16: %d", i)
		}
	}
	if slots.TryReserveSlot(nil) != nil {
		t.Fatal("the supplier exceeded 16 permits")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := slots.ReserveSlot(ctx, nil); err == nil {
		t.Fatal("exhausted blocking reservation did not cancel")
	}
	// Unused poll/shutdown release restores exactly the same permits.
	slots.ReleaseSlot(nil)
	slots.ReleaseSlot(nil)
	for i := 0; i < 2; i++ {
		if slots.TryReserveSlot(nil) == nil {
			t.Fatal("idle release leaked capacity")
		}
	}
	if slots.TryReserveSlot(nil) != nil {
		t.Fatal("cancellation manufactured a permit")
	}
	for i := 0; i < 16; i++ {
		slots.ReleaseSlot(nil)
	}
}
