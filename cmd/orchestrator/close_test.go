package main

import (
	"errors"
	"os"
	"testing"

	"github.com/eren23/runtime-orchestrator/internal/core"
)

// The real startup entry point must reject states whose maintenance is removed,
// while retaining compatibility with the asynchronous 2a-K close.
func TestStartupRefusesUnfinishedRetentionState(t *testing.T) {
	if os.Getenv("ORCHESTRATOR_TEST_POSTGRES_URL") == "" {
		t.Skip("ORCHESTRATOR_TEST_POSTGRES_URL absent: real PostgreSQL not verified")
	}
	for _, tc := range []struct {
		phase, pin string
		refuse     bool
	}{
		{"open", "none", false},
		{"closing", "none", false},
		{"closed", "none", false},
		{"expiring", "none", true},
		{"retired", "none", true},
		{"closed", "pending", true},
	} {
		t.Run(tc.phase+"_"+tc.pin, func(t *testing.T) {
			ctx, s, w, path := podDatabase(t)
			if err := configureRecovery(ctx, s, path); err != nil {
				t.Fatal("fresh startup control", err)
			}
			k := core.Scope{OrganizationID: "startup", ExperimentID: "run"}
			if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
				t.Fatal(err)
			}
			if _, err := w.Exec(ctx, `UPDATE experiments SET retention_phase=$3 WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID, tc.phase); err != nil {
				t.Fatal(err)
			}
			if _, err := w.Exec(ctx, `INSERT INTO run_retention(org,run,close_operation,pin_state) VALUES($1,$2,'fixture',$3)`, k.OrganizationID, k.ExperimentID, tc.pin); err != nil {
				t.Fatal(err)
			}
			err := configureRecovery(ctx, s, path)
			if tc.refuse {
				if !errors.Is(err, core.ErrDenied) {
					t.Errorf("unfinished %s/%s startup: want ErrDenied, got %v", tc.phase, tc.pin, err)
				}
			} else if err != nil {
				t.Errorf("supported %s startup refused: %v", tc.phase, err)
			}
			var phase, pin string
			if err := w.QueryRow(ctx, `SELECT e.retention_phase,r.pin_state FROM experiments e JOIN run_retention r ON r.org=e.org AND r.run=e.id WHERE e.org=$1 AND e.id=$2`, k.OrganizationID, k.ExperimentID).Scan(&phase, &pin); err != nil || phase != tc.phase || pin != tc.pin {
				t.Fatal("startup mutated fixture state", phase, pin, err)
			}
		})
	}
}
