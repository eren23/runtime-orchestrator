package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"testing"
)

func recordV2Artifact(t *testing.T, s *Store, in program.Input, cfg runtimewire.PoolConfig) program.Output {
	t.Helper()
	ctx := context.Background()
	attempt, err := s.admitRuntime(ctx, in, cfg)
	if err != nil {
		t.Fatal(err)
	}
	out := program.Output{Version: 2, State: []byte(`{"awaiting":"publication"}`), Actions: []program.Action{{Kind: "artifact", Content: []byte("checkpoint"), MediaType: "text/plain", Artifact: &program.Artifact{Digest: program.Digest([]byte("checkpoint")), Size: 10}}}}
	result := runtimewire.Result{StepVersion: 2, State: "completed", Output: runtimewire.OutputBytes(out)}
	result.OutputDigest = program.Digest(result.Output)
	raw, _ := json.Marshal(result)
	if _, err = s.pool.Exec(ctx, `UPDATE runtime_attempts SET result=$1,state='result' WHERE attempt=$2`, raw, attempt.Attempt); err != nil {
		t.Fatal(err)
	}
	out, err = s.RecordDecision(ctx, in, out)
	if err != nil {
		t.Fatal(err)
	}
	return out
}
func TestV2PublicationReceiptIsServerJoinedAndPreplayDenied(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	in, cfg, _, a := v2RuntimeInput(t, s)
	out := recordV2Artifact(t, s, in, cfg)
	if _, err := s.AppendEvent(ctx, in.Scope, in.AgentID, execution.Submission{Version: 1, EventID: "publication-preplay", ExpectedRevision: 1, Kind: "artifact.published", Data: []byte(`{}`)}); err == nil {
		t.Fatal("reserved receipt ID preplayed")
	}
	if _, err := s.AppendEvent(ctx, in.Scope, in.AgentID, execution.Submission{Version: 1, EventID: "fake", ExpectedRevision: 1, Kind: "artifact.published", Data: []byte(`{"ref":"spoof"}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DispatchAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	if err := s.DrainPublicationReceipts(ctx); err != nil {
		t.Fatal(err)
	}
	fake, err := s.NextInput(ctx, a)
	if err != nil || len(fake.Input.PublicationReceipt) != 0 {
		t.Fatal("caller kind promoted to provenance", err)
	}
	// Inspect the exact derived receipt event via a trusted next-input selection
	// after consuming the preceding ordinary event; no child controls provenance.
	if _, err = s.pool.Exec(ctx, `UPDATE agent_states SET consumed_cursor=consumed_cursor+1 WHERE org=$1 AND run=$2 AND agent=$3`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID); err != nil {
		t.Fatal(err)
	}
	next, err := s.NextInput(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	var receipt execution.PublicationReceipt
	if json.Unmarshal(next.Input.PublicationReceipt, &receipt) != nil || receipt.DecisionID != in.DecisionID || receipt.ActionIndex != 0 || receipt.Ref.ID != out.Actions[0].ID || !bytes.Equal(next.Input.PublicationReceipt, next.Input.Event.Data) {
		t.Fatal("unbound receipt", receipt, string(next.Input.PublicationReceipt))
	}
	if _, err = s.ResolveArtifactForInput(ctx, next.Input, receipt.Ref); err != nil {
		t.Fatal("own checkpoint denied", err)
	}
}
func TestV2PublicationSurvivesInboxBackpressureWithFiniteDisposition(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	in, cfg, _, a := v2RuntimeInput(t, s)
	out := recordV2Artifact(t, s, in, cfg)
	// Force bounded inbox saturation independently of successful object visibility.
	if _, err := s.pool.Exec(ctx, `UPDATE agent_states SET next_sequence=consumed_cursor+32 WHERE org=$1 AND run=$2 AND agent=$3`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DispatchAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Artifact(ctx, in.Scope, out.Actions[0].ID); err != nil {
		t.Fatal("publication rolled back for inbox", err)
	}
	if err := s.DrainPublicationReceipts(ctx); err != nil {
		t.Fatal(err)
	}
	var terminal int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM artifact_publication_deliveries`).Scan(&terminal); err != nil || terminal != 0 {
		t.Fatal("false delivered receipt", terminal, err)
	}
	if _, err := s.pool.Exec(ctx, `UPDATE artifact_receipt_schedule SET deadline=now()-interval '1 second',next_at=now()`); err != nil {
		t.Fatal(err)
	}
	if err := s.DrainPublicationReceipts(ctx); err != nil {
		t.Fatal(err)
	}
	var status, reason string
	if err := s.pool.QueryRow(ctx, `SELECT state,reason FROM artifact_publication_deliveries`).Scan(&status, &reason); err != nil || status != "undeliverable" || reason == "" {
		t.Fatal("missing terminal disposition", status, reason, err)
	}
	if _, err := s.Artifact(ctx, in.Scope, out.Actions[0].ID); err != nil {
		t.Fatal("receipt failure erased publication", err)
	}
}

func TestV2FinishedRecipientRecordsUndeliverableWithoutLosingArtifact(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	in, cfg, _, a := v2RuntimeInput(t, s)
	out := recordV2Artifact(t, s, in, cfg)
	if _, err := s.DispatchAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	// Recipient terminality may win the race after verified publication.
	if _, err := s.pool.Exec(ctx, `UPDATE agent_states SET status='finished',reason='explicit_finish' WHERE agent=$1`, in.AgentID); err != nil {
		t.Fatal(err)
	}
	if err := s.DrainPublicationReceipts(ctx); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := s.pool.QueryRow(ctx, `SELECT state FROM artifact_publication_deliveries`).Scan(&status); err != nil || status != "undeliverable" {
		t.Fatal(status, err)
	}
	if _, err := s.Artifact(ctx, in.Scope, out.Actions[0].ID); err != nil {
		t.Fatal("published bytes lost", err)
	}
}

// Intent: an agent that is awake gets the event of its own artifact without a maintenance pass.
// Fault: a full inbox at the first delivery. Witness: the next input, the schedule and the delivery rows.
func TestPublicationEventReachesTheAwakeAgent(t *testing.T) {
	for _, full := range []bool{false, true} {
		t.Run(map[bool]string{false: "at once", true: "after a full inbox"}[full], func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			in, cfg, _, a := progressV2RuntimeInput(t, s)
			out := recordV2Artifact(t, s, in, cfg)
			var sequence int64
			if err := s.pool.QueryRow(ctx, `SELECT next_sequence FROM agent_states WHERE agent=$1`, in.AgentID).Scan(&sequence); err != nil {
				t.Fatal(err)
			}
			if full {
				if _, err := s.pool.Exec(ctx, `UPDATE agent_states SET next_sequence=consumed_cursor+32 WHERE agent=$1`, in.AgentID); err != nil {
					t.Fatal(err)
				}
			}
			if p, err := s.DispatchActionProgress(ctx, a); err != nil || p.State != runtimewire.Completed {
				t.Fatal("the delivery changed the result of the step", p, err)
			}
			var waiting, attempts int
			if err := s.pool.QueryRow(ctx, `SELECT count(*),COALESCE(sum(attempts),0) FROM artifact_receipt_schedule`).Scan(&waiting, &attempts); err != nil {
				t.Fatal(err)
			}
			if full {
				if waiting != 1 || attempts != 1 {
					t.Fatal("the maintenance pass lost the delivery", waiting, attempts)
				}
				if _, err := s.pool.Exec(ctx, `UPDATE agent_states SET next_sequence=$1`, sequence); err != nil {
					t.Fatal(err)
				}
				if _, err := s.pool.Exec(ctx, `UPDATE artifact_receipt_schedule SET next_at=now()`); err != nil {
					t.Fatal(err)
				}
				if err := s.DrainPublicationReceipts(ctx); err != nil {
					t.Fatal(err)
				}
			} else if waiting != 0 {
				t.Fatal("the event waits for a maintenance pass")
			}
			next, err := s.NextInput(ctx, a)
			if err != nil || next.Closed {
				t.Fatal("the agent went to sleep", next.Closed, err)
			}
			var receipt execution.PublicationReceipt
			if json.Unmarshal(next.Input.PublicationReceipt, &receipt) != nil || receipt.ActionID != out.Actions[0].ID {
				t.Fatal("wrong event", next.Input.Event.Kind, receipt)
			}
			// A repeated activity and a later maintenance pass add no second event.
			if _, err = s.DispatchActionProgress(ctx, a); err != nil {
				t.Fatal(err)
			}
			if err = s.DrainPublicationReceipts(ctx); err != nil {
				t.Fatal(err)
			}
			var events, deliveries int
			if err = s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM artifact_event_origins),(SELECT count(*) FROM artifact_publication_deliveries WHERE state='delivered')`).Scan(&events, &deliveries); err != nil || events != 1 || deliveries != 1 {
				t.Fatal("the event is not exactly once", events, deliveries, err)
			}
		})
	}
}
