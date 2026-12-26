package workers

import "testing"

// Intent: a progress read that waits keeps one Temporal slot, so the slot count must be able to exceed the
// execution gate. Fault: a fixed count of 16 let 16 waiting reads stop each other read.
// Verdict: the execution worker has exactly the configured count.
func TestExecutionSlotsFollowTheSetting(t *testing.T) {
	slots := tuner(fixed(64)).GetActivityTaskSlotSupplier()
	for i := 0; i < 64; i++ {
		if slots.TryReserveSlot(nil) == nil {
			t.Fatalf("ceiling before 64: %d", i)
		}
	}
	if slots.TryReserveSlot(nil) != nil {
		t.Fatal("the execution worker exceeded 64 slots")
	}
}
