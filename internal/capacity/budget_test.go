package capacity

import "testing"

func TestBudgetIncludesOverlapAndDistinctDatabaseAllocations(t *testing.T) {
	b := DefaultBudget()
	if n, err := b.Validate(); err != nil || n != 22 {
		t.Fatalf("working pool budget =%d %v", n, err)
	}
	b.LegacyReplicas = 1
	if _, err := b.Validate(); err == nil {
		t.Fatal("uncounted legacy overlap admitted beyond product ceiling")
	}
	b = DefaultBudget()
	b.ExecutionReplicas = 3
	if _, err := b.Validate(); err == nil {
		t.Fatal("extra replica exceeded product pool budget")
	}
	b = DefaultBudget()
	b.TemporalConnections = 0
	if _, err := b.Validate(); err == nil {
		t.Fatal("Temporal allocation silently borrowed product budget")
	}
}
