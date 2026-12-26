package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
)

// Intent: a cleanup pass that does not end the cleanup makes the next pass due soon, so a step that ended frees
// its pod and its pod-limit slot in seconds. Fault: a fixed 10 s gap kept a pod about 12 s after its result.
// Fault 2 (on a real cluster): under an overload the Kubernetes API answered `unavailable` to each pass, and the
// 16 passes ended after about 171 s. The attempt then waited for an operator, with its reserve held.
// Budget: the first eight gaps stay short, and claim 16 comes after 480 s or more, so an overload of some minutes ends first.
// Witness: next_at of the schedule row, between the database clock before the pass and after it.
// Verdict: the gaps are 1, 2, 4 and 8 s, then 13 s four times, then 60 s, and their sum over 15 gaps is 487 s.
// After an operator rearm the gap is 13 s again, so the three passes of a pod take about 26 s, as before.
func TestCleanupPassesComeSoonWhileAPodEnds(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "cleanup"}
	if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
		t.Fatal(err)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	if _, err := s.pool.Exec(ctx, `INSERT INTO runtime_attempts(org,run,agent,decision,cursor,attempt,input,placement) VALUES('org','cleanup','a','d',0,'attempt','{}','{}')`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO runtime_cleanup_schedule(org,run,agent,decision,next_at) VALUES('org','cleanup','a','d',now())`); err != nil {
		t.Fatal(err)
	}
	s.cell = "local"
	wants := []time.Duration{1, 2, 4, 8, 13, 13, 13, 13, 60, 60, 60, 60, 60, 60, 60}
	var sum time.Duration
	for i, want := range wants {
		want *= time.Second
		sum += want
		var before, after, next time.Time
		var attempts int
		if err := s.pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&before); err != nil {
			t.Fatal(err)
		}
		_ = s.DrainRuntimeCleanup(ctx) // the placement is empty, so the pass fails after its claim
		if err := s.pool.QueryRow(ctx, `SELECT attempts,next_at,clock_timestamp() FROM runtime_cleanup_schedule`).Scan(&attempts, &next, &after); err != nil {
			t.Fatal(err)
		}
		if attempts != i+1 || next.Before(before.Add(want)) || next.After(after.Add(want)) {
			t.Fatalf("pass %d: attempts %d, next pass %v after the start of the pass, want %v", i+1, attempts, next.Sub(before), want)
		}
		if _, err := s.pool.Exec(ctx, `UPDATE runtime_cleanup_schedule SET next_at=now()`); err != nil {
			t.Fatal(err)
		}
	}
	if sum < 480*time.Second {
		t.Fatalf("claim 16 comes at %v, earlier than 480 s", sum)
	}
	// Claim 16 uses the budget. A rearm (recovery_repairs.go) then adds an allowance, and claim 17 is due at once.
	for pass, change := range []string{`UPDATE runtime_cleanup_schedule SET next_at=now()`, `UPDATE runtime_cleanup_schedule SET manual_allowance=16,next_at=now()`} {
		if _, err := s.pool.Exec(ctx, change); err != nil {
			t.Fatal(err)
		}
		var before, after, next time.Time
		var attempts int
		if err := s.pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&before); err != nil {
			t.Fatal(err)
		}
		_ = s.DrainRuntimeCleanup(ctx)
		if err := s.pool.QueryRow(ctx, `SELECT attempts,next_at,clock_timestamp() FROM runtime_cleanup_schedule`).Scan(&attempts, &next, &after); err != nil {
			t.Fatal(err)
		}
		want := []time.Duration{60 * time.Second, 13 * time.Second}[pass]
		if attempts != 16+pass || next.Before(before.Add(want)) || next.After(after.Add(want)) {
			t.Fatalf("claim %d: attempts %d, next pass %v after its start, want %v", 16+pass, attempts, next.Sub(before), want)
		}
	}
}
