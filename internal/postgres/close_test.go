package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
)

func closeRequirePostgres(t *testing.T) {
	t.Helper()
	if os.Getenv("ORCHESTRATOR_TEST_POSTGRES_URL") == "" {
		t.Skip("ORCHESTRATOR_TEST_POSTGRES_URL absent: real PostgreSQL not verified")
	}
}

func closeContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func closeWitness(t *testing.T, s *Store) *pgx.Conn {
	t.Helper()
	ctx := closeContext(t)
	w, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := w.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return w
}

// Discover all run tables rather than copying the retention manifest's list.
// The experiment row is included separately because its run column is named id.
func closeDigests(t *testing.T, ctx context.Context, w *pgx.Conn, k core.Scope) map[string]string {
	t.Helper()
	rows, err := w.Query(ctx, `SELECT c.table_name FROM information_schema.columns c JOIN information_schema.tables t USING(table_catalog,table_schema,table_name) WHERE c.table_schema=current_schema() AND t.table_type='BASE TABLE' AND c.column_name IN ('org','run') GROUP BY c.table_name HAVING count(DISTINCT c.column_name)=2 ORDER BY c.table_name`)
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		tables = append(tables, name)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || len(tables) == 0 {
		t.Fatal("run-table discovery", len(tables), err)
	}
	tables = append(tables, "experiments")
	out := make(map[string]string, len(tables))
	for _, table := range tables {
		runColumn := "run"
		if table == "experiments" {
			runColumn = "id"
		}
		rows, err := w.Query(ctx, `SELECT row_to_json(t)::text FROM `+pgx.Identifier{table}.Sanitize()+` t WHERE org=$1 AND `+runColumn+`=$2 ORDER BY row_to_json(t)::text COLLATE "C"`, k.OrganizationID, k.ExperimentID)
		if err != nil {
			t.Fatal(table, err)
		}
		h := sha256.New()
		for rows.Next() {
			var raw string
			if err := rows.Scan(&raw); err != nil {
				rows.Close()
				t.Fatal(table, err)
			}
			fmt.Fprintf(h, "%d:%s", len(raw), raw)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			t.Fatal(table, err)
		}
		out[table] = fmt.Sprintf("%x", h.Sum(nil))
	}
	return out
}

func closeUnchanged(t *testing.T, before, after map[string]string) {
	t.Helper()
	if !reflect.DeepEqual(before, after) {
		for table, digest := range before {
			if after[table] != digest {
				t.Errorf("closed run changed table %s: %s -> %s", table, digest, after[table])
			}
		}
		if len(before) != len(after) {
			t.Errorf("run-table set changed: %d -> %d", len(before), len(after))
		}
	}
}

func closeExec(t *testing.T, ctx context.Context, w *pgx.Conn, k core.Scope, sql string) {
	t.Helper()
	for _, statement := range strings.Split(sql, ";") {
		if strings.TrimSpace(statement) == "" {
			continue
		}
		if _, err := w.Exec(ctx, statement, k.OrganizationID, k.ExperimentID); err != nil {
			t.Fatal(statement, err)
		}
	}
}

func closePhase(t *testing.T, ctx context.Context, w *pgx.Conn, k core.Scope, want string) {
	t.Helper()
	var phase string
	if err := w.QueryRow(ctx, `SELECT retention_phase FROM experiments WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID).Scan(&phase); err != nil || phase != want {
		t.Fatalf("phase=%q, want %q: %v", phase, want, err)
	}
}

func closeRun(t *testing.T, s *Store, k core.Scope) {
	t.Helper()
	x, err := s.Get(closeContext(t), k)
	if err != nil {
		t.Fatal(err)
	}
	// The pin-removal scenario needs legacy quota data as a precondition only.
	// Production creation no longer accounts identities or enforces this quota.
	if _, err := s.pool.Exec(closeContext(t), `INSERT INTO retention_tenants(org) VALUES($1) ON CONFLICT DO NOTHING`, k.OrganizationID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Accept(closeContext(t), k, retentionCommand("close_for_retention", x.Revision)); err != nil {
		t.Fatal("eligible close refused", err)
	}
	drainRetention(t, s, k, "closed")
}

// Removing any one quiescence predicate must expose a failing singleton case.
func TestCloseRefusedForEachOpenObligation(t *testing.T) {
	closeRequirePostgres(t)
	const runtimeRow = `INSERT INTO runtime_attempts(org,run,agent,decision,cursor,attempt,input,placement,state,cleanup,released) VALUES($1,$2,'a','runtime',1,'attempt','{}','{}','result',%s,%s)`
	const commandRow = `INSERT INTO commands(org,run,operation,idempotency,kind,expected,payload,revision,state) VALUES($1,$2,'blocker','blocker','cancel',1,'{}',2,%s)`
	const modelRow = `INSERT INTO model_operations(org,run,operation,request,config_digest,configuration,state,count_allowance) VALUES($1,$2,'model','{}','digest','{}',%s,0)`
	const actionRow = `INSERT INTO proposed_actions(org,run,agent,decision,action,action_index,payload,state) SELECT org,run,agent,decision,'action',0,'{}',%s FROM agent_decisions WHERE org=$1 AND run=$2`
	cases := []struct{ name, set, clear, predicate string }{
		{"unfenced", `UPDATE experiments SET fenced=false WHERE org=$1 AND id=$2`, `UPDATE experiments SET fenced=true WHERE org=$1 AND id=$2`, `SELECT 1 FROM experiments WHERE org=$1 AND id=$2 AND NOT fenced`},
		{"reserved_tokens", `UPDATE experiments SET reserved_tokens=1 WHERE org=$1 AND id=$2`, `UPDATE experiments SET reserved_tokens=0 WHERE org=$1 AND id=$2`, `SELECT 1 FROM experiments WHERE org=$1 AND id=$2 AND reserved_tokens!=0`},
		{"reserved_micros", `UPDATE experiments SET reserved_micros=1 WHERE org=$1 AND id=$2`, `UPDATE experiments SET reserved_micros=0 WHERE org=$1 AND id=$2`, `SELECT 1 FROM experiments WHERE org=$1 AND id=$2 AND reserved_micros!=0`},
		{"runtime_slot", fmt.Sprintf(runtimeRow, "'confirmed'", "false"), `UPDATE runtime_attempts SET released=true WHERE org=$1 AND run=$2`, `SELECT 1 FROM runtime_attempts WHERE org=$1 AND run=$2 AND NOT released`},
		{"outbox", fmt.Sprintf(commandRow, "'completed'") + `; INSERT INTO outbox(org,run,operation) VALUES($1,$2,'blocker')`, `DELETE FROM outbox WHERE org=$1 AND run=$2`, `SELECT 1 FROM outbox WHERE org=$1 AND run=$2`},
		{"command", fmt.Sprintf(commandRow, "'accepted'"), `UPDATE commands SET state='completed' WHERE org=$1 AND run=$2`, `SELECT 1 FROM commands WHERE org=$1 AND run=$2 AND state!='completed' AND kind NOT IN ('close_for_retention','pin_evidence')`},
		{"effect", `INSERT INTO effects(org,run,operation,expected,maximum_tokens,maximum_micros,payload,state) VALUES($1,$2,'effect',1,0,0,'{}','unknown')`, `UPDATE effects SET state='failed' WHERE org=$1 AND run=$2`, `SELECT 1 FROM effects WHERE org=$1 AND run=$2 AND state IN ('reserved','dispatched','unknown')`},
		{"runtime_cleanup", fmt.Sprintf(runtimeRow, "'pending'", "true"), `UPDATE runtime_attempts SET cleanup='confirmed' WHERE org=$1 AND run=$2`, `SELECT 1 FROM runtime_attempts WHERE org=$1 AND run=$2 AND cleanup!='confirmed'`},
		{"gateway", `INSERT INTO gateway_attempts(org,run,agent,action,request,result,state) VALUES($1,$2,'a','gateway','{}',NULL,'result')`, `UPDATE gateway_attempts SET result='{}' WHERE org=$1 AND run=$2`, `SELECT 1 FROM gateway_attempts WHERE org=$1 AND run=$2 AND (state!='result' OR result IS NULL)`},
		{"model", fmt.Sprintf(modelRow, "'counting'"), `UPDATE model_operations SET state='terminal' WHERE org=$1 AND run=$2`, `SELECT 1 FROM model_operations WHERE org=$1 AND run=$2 AND state!='terminal'`},
		{"model_schedule", fmt.Sprintf(modelRow, "'terminal'") + `; INSERT INTO model_reconcile_schedule(org,run,operation,next_at) VALUES($1,$2,'model',now())`, `DELETE FROM model_reconcile_schedule WHERE org=$1 AND run=$2`, `SELECT 1 FROM model_reconcile_schedule WHERE org=$1 AND run=$2`},
		{"action", fmt.Sprintf(actionRow, "'pending'"), `UPDATE proposed_actions SET state='fenced' WHERE org=$1 AND run=$2`, `SELECT 1 FROM proposed_actions WHERE org=$1 AND run=$2 AND state='pending'`},
		{"artifact_receipt", `INSERT INTO artifact_publication_receipts(org,run,agent,action,receipt) VALUES($1,$2,'a','receipt','{}'); INSERT INTO artifact_receipt_schedule(org,run,agent,action,next_at,deadline) VALUES($1,$2,'a','receipt',now(),now()+interval '1 minute')`, `DELETE FROM artifact_receipt_schedule WHERE org=$1 AND run=$2`, `SELECT 1 FROM artifact_receipt_schedule WHERE org=$1 AND run=$2`},
		{"artifact_publication", fmt.Sprintf(actionRow, "'delivered'") + `; INSERT INTO artifact_publications(org,run,agent,action,object_key,digest,size,content,activation,proposal_digest,state) VALUES($1,$2,'a','action','key','digest',0,'','{}','digest','quarantined')`, `UPDATE artifact_publications SET state='cleaned' WHERE org=$1 AND run=$2`, `SELECT 1 FROM artifact_publications WHERE org=$1 AND run=$2 AND state NOT IN ('published','cleaned')`},
		{"input", `INSERT INTO input_ingests(org,run,operation,idempotency,artifact,uploader,request,receipt,digest,size,media_type,state) VALUES($1,$2,'input','input','input-fixture','operator','{}','{}','digest',0,'text/plain','quarantined')`, `UPDATE input_ingests SET state='cleaned' WHERE org=$1 AND run=$2`, `SELECT 1 FROM input_ingests WHERE org=$1 AND run=$2 AND state NOT IN ('ready','cleaned')`},
		{"activation", `UPDATE agent_activations SET state='active' WHERE org=$1 AND run=$2`, `UPDATE agent_activations SET state='closed' WHERE org=$1 AND run=$2`, `SELECT 1 FROM agent_activations WHERE org=$1 AND run=$2 AND state IN ('pending','active')`},
		{"wakeup", `INSERT INTO agent_wakeups(org,run,agent,activation,cell_id,routing_generation) VALUES($1,$2,'a',1,'local',1)`, `DELETE FROM agent_wakeups WHERE org=$1 AND run=$2`, `SELECT 1 FROM agent_wakeups WHERE org=$1 AND run=$2`},
		{"active_agent", `UPDATE agent_states SET active_generation=1,status='active' WHERE org=$1 AND run=$2`, `UPDATE agent_states SET active_generation=NULL,status='idle' WHERE org=$1 AND run=$2`, `SELECT 1 FROM agent_states WHERE org=$1 AND run=$2 AND active_generation IS NOT NULL AND status NOT IN ('blocked','finished')`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := database(t)
			ctx := closeContext(t)
			w := closeWitness(t, s)
			k := core.Scope{OrganizationID: "close", ExperimentID: "obligation"}
			if _, err := s.Create(ctx, k, core.Budget{Tokens: 10, Micros: 100}); err != nil {
				t.Fatal(err)
			}
			in := activeInput(t, s, k, "a")
			if _, err := s.RecordDecision(ctx, in, program.Output{State: []byte(`{}`)}); err != nil {
				t.Fatal(err)
			}
			finishRetentionAgent(t, s, activationFor(k, "a", 1))
			fenceRetention(t, s, k)
			closeExec(t, ctx, w, k, tc.set)
			// Each fixture has exactly one blocker, independently read over SQL.
			for _, candidate := range cases {
				var blocked bool
				if err := w.QueryRow(ctx, "SELECT EXISTS("+candidate.predicate+")", k.OrganizationID, k.ExperimentID).Scan(&blocked); err != nil || blocked != (candidate.name == tc.name) {
					t.Fatalf("singleton %s: predicate %s=%v: %v", tc.name, candidate.name, blocked, err)
				}
			}
			if _, err := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); !errors.Is(err, core.ErrDenied) {
				t.Errorf("close with %s: want ErrDenied, got %v", tc.name, err)
			}
			closePhase(t, ctx, w, k, "open")
			closeExec(t, ctx, w, k, tc.clear)
			if _, err := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); err != nil {
				t.Fatal("clearing the only blocker did not permit close", err)
			}
			closePhase(t, ctx, w, k, "closing")
		})
	}
}

func TestRetentionStatusForFrozenClients(t *testing.T) {
	s, _ := database(t)
	ctx := closeContext(t)
	k := core.Scope{OrganizationID: "frozen", ExperimentID: "run"}
	if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
		t.Fatal(err)
	}
	h := httpapi.NewHandler(s, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{
		"reader": {OrganizationID: k.OrganizationID, Subject: "frozen-client", Role: httpapi.Reader},
	}))
	check := func(want string) {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/v1/experiments/run/retention", nil).WithContext(ctx)
		r.Header.Set("Authorization", "Bearer reader")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var fields map[string]json.RawMessage
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &fields) != nil {
			t.Fatal("retention HTTP response", w.Code, w.Body.String())
		}
		var phase string
		var pending bool
		if json.Unmarshal(fields["phase"], &phase) != nil || json.Unmarshal(fields["cleanup_pending"], &pending) != nil || phase != want || pending {
			t.Fatalf("frozen client fields: %s; want phase=%s, cleanup_pending=false", w.Body.String(), want)
		}
	}
	check("open")
	fenceRetention(t, s, k)
	closeRun(t, s, k) // Bounded drainRetention, not a single pass.
	check("closed")
}

func TestPinEvidenceIsRefused(t *testing.T) {
	s, _ := database(t)
	ctx := closeContext(t)
	w := closeWitness(t, s)
	k := core.Scope{OrganizationID: "pin", ExperimentID: "run"}
	if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
		t.Fatal(err)
	}
	fenceRetention(t, s, k)
	closeRun(t, s, k)
	var eligible bool
	if err := w.QueryRow(ctx, `SELECT e.retention_phase='closed' AND r.pin_state='none' AND r.expires_at>now() AND t.pins<c.tenant_pins AND t.pin_bytes+r.charge<=c.tenant_pin_bytes FROM experiments e JOIN run_retention r ON r.org=e.org AND r.run=e.id JOIN retention_tenants t ON t.org=e.org CROSS JOIN retention_config c WHERE e.org=$1 AND e.id=$2`, k.OrganizationID, k.ExperimentID).Scan(&eligible); err != nil || !eligible {
		t.Fatal("valid closed, unexpired, unpinned run with quota", eligible, err)
	}
	before := closeDigests(t, ctx, w, k)
	if _, err := s.Accept(ctx, k, retentionCommand("pin_evidence", 3)); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("pin_evidence must be removed: %v", err)
	}
	closeUnchanged(t, before, closeDigests(t, ctx, w, k))
}

func TestNoExpiryAfterThirtyDays(t *testing.T) {
	s, _ := database(t)
	ctx := closeContext(t)
	w := closeWitness(t, s)
	now := time.Now().UTC()
	s.retentionClock = func() time.Time { return now }
	k := core.Scope{OrganizationID: "no-expiry", ExperimentID: "run"}
	if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
		t.Fatal(err)
	}
	a := artifactSetup(t, s, k, "a")
	if _, err := s.DispatchAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	finishRetentionAgent(t, s, a)
	fenceRetention(t, s, k)
	closeRun(t, s, k)
	var id string
	var original []byte
	if err := w.QueryRow(ctx, `SELECT artifact,content FROM execution_artifacts WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&id, &original); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Artifact(ctx, k, id); err != nil || !bytes.Equal(got.Content, original) {
		t.Fatal("pre-clock read control", got, err)
	}
	now = now.Add(31 * 24 * time.Hour)
	if err := s.DrainRetention(ctx); err != nil {
		t.Fatal(err)
	}
	closePhase(t, ctx, w, k, "closed")
	if got, err := s.Artifact(ctx, k, id); err != nil || !bytes.Equal(got.Content, original) {
		t.Fatal("31-day read must retain the bytes", got, err)
	}
}

// Manifest removal may change integrity policy, but must preserve request
// identity checks, missing-run/expired errors, and exact-decision replay rules.
func TestReadsAfterManifestChecksGo(t *testing.T) {
	closeRequirePostgres(t)
	for _, fault := range []string{"unchanged", "open", "closing", "changed_terminal", "missing_manifest", "legacy", "missing_run", "expiring", "retired", "other_request", "other_configuration", "missing_model", "past_clock"} {
		t.Run(fault, func(t *testing.T) {
			s, _ := database(t)
			ctx := closeContext(t)
			w := closeWitness(t, s)
			k := core.Scope{OrganizationID: "read", ExperimentID: "run"}
			if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
				t.Fatal(err)
			}
			in := activeInput(t, s, k, "a")
			out := program.Output{State: []byte(`{"answer":42}`)}
			if _, err := s.RecordDecision(ctx, in, out); err != nil {
				t.Fatal(err)
			}
			finishRetentionAgent(t, s, activationFor(k, "a", 1))
			q := runtimewire.GatewayRequest{Scope: k, Key: "model", Agent: "a", Action: "action", Revision: 1, Digest: strings.Repeat("a", 64)}
			configuration := []byte(`{"model":"fixture"}`)
			digest := program.Digest(configuration)
			terminal := integration.Operation{State: "terminal", ProviderID: "original-provider", Status: "succeeded"}
			raw, err := json.Marshal(q)
			if err != nil {
				t.Fatal(err)
			}
			terminalBytes, err := json.Marshal(terminal)
			if err != nil {
				t.Fatal(err)
			}
			// Retained terminal read fixture, with no dispatched provider or liability.
			if _, err := w.Exec(ctx, `INSERT INTO model_operations(org,run,operation,request,config_digest,configuration,state,provider_id,count_allowance,terminal) VALUES($1,$2,$3,$4,$5,$6,'terminal','original-provider',0,$7)`, k.OrganizationID, k.ExperimentID, q.Key, raw, digest, configuration, terminalBytes); err != nil {
				t.Fatal(err)
			}
			if got, err := s.ReadModel(ctx, q, digest); err != nil || !reflect.DeepEqual(got, terminal) {
				t.Fatal("open model read control", got, err)
			}
			if got, found, err := s.ReadDecision(ctx, in); err != nil || !found || !bytes.Equal(got.State, out.State) {
				t.Fatal("open decision read control", got, found, err)
			}
			other := q
			other.Digest = strings.Repeat("b", 64)
			if _, err := s.ReadModel(ctx, other, digest); !errors.Is(err, core.ErrConflict) {
				t.Fatal("request identity control", err)
			}
			fenceRetention(t, s, k)
			closeRun(t, s, k)
			var modelError, decisionError error
			switch fault {
			case "open", "closing", "expiring", "retired":
				if _, err := w.Exec(ctx, `UPDATE experiments SET retention_phase=$3 WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID, fault); err != nil {
					t.Fatal(err)
				}
				if fault == "expiring" || fault == "retired" {
					modelError, decisionError = core.ErrExpired, core.ErrExpired
				}
			case "changed_terminal":
				closeExec(t, ctx, w, k, `UPDATE model_operations SET terminal=terminal||' '::bytea WHERE org=$1 AND run=$2`)
			case "missing_manifest":
				closeExec(t, ctx, w, k, `DELETE FROM retention_manifest WHERE org=$1 AND run=$2 AND table_index IN (2,17)`)
			case "legacy":
				ib, err := json.Marshal(in)
				if err != nil {
					t.Fatal(err)
				}
				ob, err := json.Marshal(out)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := w.Exec(ctx, `UPDATE agent_decisions SET input=$3,output=$4 WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID, ib, ob); err != nil {
					t.Fatal(err)
				}
				// A historically valid legacy manifest, not a corrupt envelope.
				var row string
				if err := w.QueryRow(ctx, `SELECT row_to_json(d)::text FROM agent_decisions d WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&row); err != nil {
					t.Fatal(err)
				}
				if _, err := w.Exec(ctx, `UPDATE retention_manifest SET digest=$3 WHERE org=$1 AND run=$2 AND table_index=2`, k.OrganizationID, k.ExperimentID, program.Digest([]byte(row))); err != nil {
					t.Fatal(err)
				}
				// Section 5.5 keeps decisions.go's legacy exact-replay refusal.
				// Inspection may return its semantic value without a metadata write.
				decisionError = core.ErrContentUnavailable
			case "missing_run":
				q.Scope.ExperimentID = "missing"
				in.Scope = q.Scope
				modelError, decisionError = core.ErrNotFound, core.ErrNotFound
			case "other_request":
				q = other
				modelError = core.ErrConflict
			case "other_configuration":
				digest = program.Digest([]byte(`{"model":"other"}`))
				modelError = core.ErrConflict
			case "missing_model":
				closeExec(t, ctx, w, k, `DELETE FROM model_operations WHERE org=$1 AND run=$2`)
				modelError = core.ErrNotFound
			case "past_clock":
				var closed time.Time
				if err := w.QueryRow(ctx, `SELECT closed_at FROM run_retention WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&closed); err != nil {
					t.Fatal(err)
				}
				s.retentionClock = func() time.Time { return closed.Add(31 * 24 * time.Hour) }
			}
			before := closeDigests(t, ctx, w, k)
			got, err := s.ReadModel(ctx, q, digest)
			if !errors.Is(err, modelError) || (modelError == nil && !reflect.DeepEqual(got, terminal)) {
				t.Errorf("ReadModel: %+v, %v; want error %v and original terminal value on success", got, err, modelError)
			}
			decision, found, err := s.ReadDecision(ctx, in)
			if !errors.Is(err, decisionError) || (decisionError == nil && (!found || !bytes.Equal(decision.State, out.State))) {
				t.Errorf("ReadDecision: %+v, found=%v, error=%v; want error %v", decision, found, err, decisionError)
			}
			if fault == "legacy" {
				got, err := s.Decision(ctx, k, in.AgentID, in.DecisionID)
				if err != nil || !bytes.Equal(got.Output.State, out.State) {
					t.Errorf("legacy inspection: %+v, %v", got, err)
				}
			}
			closeUnchanged(t, before, closeDigests(t, ctx, w, k))
		})
	}
}

func closeEndActivation(t *testing.T, ctx context.Context, s *Store, a execution.Activation, reason string) {
	t.Helper()
	a.Seal()
	c, err := s.ClaimActivation(ctx, a.CellID, a.RoutingGeneration, "close-fixture", time.Minute)
	if err != nil || c.Activation.ID() != a.ID() {
		t.Fatal("activation wakeup control", c, err)
	}
	if err := s.AckActivation(ctx, c); err != nil {
		t.Fatal(err)
	}
	if err := s.BlockActivation(ctx, a, reason); err != nil {
		t.Fatal(err)
	}
}

// The barrier holds an actual completed runner response, after its bytes have
// arrived but before the Store can persist them. It never invents an outcome.
type closeReplyBarrier struct {
	base    http.RoundTripper
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	result  runtimewire.Result
}

func (b *closeReplyBarrier) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := b.base.RoundTrip(r)
	if err != nil {
		return res, err
	}
	if r.URL.Path != "/v1/Execute" && r.URL.Path != "/v1/GetResult" {
		return res, nil
	}
	raw, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil {
		return nil, err
	}
	res.Body = io.NopCloser(bytes.NewReader(raw))
	var result runtimewire.Result
	if res.StatusCode == http.StatusOK && json.Unmarshal(raw, &result) == nil && result.State == "completed" {
		b.once.Do(func() {
			b.result = result
			close(b.entered)
			select {
			case <-b.release:
			case <-r.Context().Done():
			}
		})
		if err := r.Context().Err(); err != nil {
			return nil, err
		}
	}
	return res, nil
}

func closeRuntimeRace(t *testing.T, progress, saveFirst bool) {
	t.Helper()
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	w := closeWitness(t, s)
	barrier := &closeReplyBarrier{base: http.DefaultTransport, entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(barrier.release) }) }
	defer release()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	// Both variants read the step on progress version 1. Without progress, the runtimeProvider fixture keeps its pod
	// live until terminate.
	var cfg runtimewire.PoolConfig
	terminate := func() {}
	if progress {
		p := &progressProvider{t: t, launch: progressLauncher{started: make(chan struct{})}}
		cfg = progressConfig(p)
	} else {
		p := &runtimeProvider{t: t, s: s, live: true}
		p.launch.output = runtimewire.OutputBytes(program.Output{State: []byte(`{"answer":42}`), Actions: []program.Action{{Kind: "finish"}}})
		cfg = testRuntimeConfig(p)
		terminate = func() { p.live = false }
	}
	cfg.HTTP = &http.Client{Transport: barrier}
	if err := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, bytes.Repeat([]byte("k"), 32), true); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, k, core.Budget{Micros: 100}); err != nil {
		t.Fatal(err)
	}
	script := program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}}
	a := registerProgress(t, s, k, "a", script)
	if _, err := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{"answer":42}`)}); err != nil {
		t.Fatal(err)
	}
	n, err := s.NextInput(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	in := n.Input
	done := make(chan error, 1)
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			_, p, err := s.RemoteStepProgress(ctx, a, in)
			if err != nil || p.State == runtimewire.Completed {
				done <- err
				return
			}
			select {
			case <-time.After(5 * time.Millisecond):
			case <-ctx.Done():
				done <- ctx.Err()
				return
			}
		}
		done <- errors.New("runner did not complete within 100 observations")
	}()
	defer func() {
		release()
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("runtime call did not stop during cleanup")
		}
	}()
	select {
	case <-barrier.entered:
	case err := <-done:
		t.Fatal("runtime returned before completed-response barrier", err)
	case <-ctx.Done():
		t.Fatal("completed-response barrier not reached", ctx.Err())
	}
	var stored bool
	if err := w.QueryRow(ctx, `SELECT result IS NOT NULL FROM runtime_attempts WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&stored); err != nil || stored {
		t.Fatal("barrier was not before the result save", stored, err)
	}
	if saveFirst {
		release()
		if err := <-done; err != nil {
			t.Fatal("save-before-close control", err)
		}
		var raw []byte
		want, err := json.Marshal(barrier.result)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.QueryRow(ctx, `SELECT result FROM runtime_attempts WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&raw); err != nil || !bytes.Equal(raw, want) {
			t.Fatal("independent result-before-close witness", string(raw), err)
		}
	}
	closeEndActivation(t, ctx, s, a, "workflow_terminal")
	fenceRetention(t, s, k)
	terminate()
	if err := s.ReconcileRuntimeCleanup(ctx, k, a.AgentID, in.DecisionID); err != nil {
		t.Fatal("exact termination and cleanup", err)
	}
	var cleanup string
	var released bool
	var receipt, original []byte
	var reserved int64
	if err := w.QueryRow(ctx, `SELECT r.cleanup,r.released,r.cleanup_receipt,r.object,e.reserved_micros FROM runtime_attempts r JOIN experiments e ON e.org=r.org AND e.id=r.run WHERE r.org=$1 AND r.run=$2`, k.OrganizationID, k.ExperimentID).Scan(&cleanup, &released, &receipt, &original, &reserved); err != nil {
		t.Fatal(err)
	}
	var observed, prior runtimewire.Object
	if json.Unmarshal(receipt, &observed) != nil || json.Unmarshal(original, &prior) != nil || !observed.Terminated || !observed.BillingFinal || observed.Binding != prior.Binding || observed.ExecutionIdentity != prior.ExecutionIdentity || cleanup != "confirmed" || !released || reserved != 0 {
		t.Fatal("termination/identity/cleanup witness", cleanup, released, reserved, string(receipt))
	}
	closeRun(t, s, k)
	before := closeDigests(t, ctx, w, k)
	if saveFirst {
		_, _, err = s.RemoteStepProgress(ctx, a, in)
	} else {
		release()
		err = <-done
	}
	if err != nil && !errors.Is(err, core.ErrDenied) && !errors.Is(err, core.ErrConflict) && !errors.Is(err, core.ErrNotFound) {
		t.Errorf("result path returned an unexpected error: %v", err)
	}
	closeUnchanged(t, before, closeDigests(t, ctx, w, k))
}

// Every writer denial has an open-run control. A late runner response must
// never change a closed run, even after exact termination and settled cleanup.
func TestClosedRunRefusesEveryWriter(t *testing.T) {
	closeRequirePostgres(t)
	t.Run("blocked_retry", func(t *testing.T) {
		s, _ := database(t)
		ctx := closeContext(t)
		w := closeWitness(t, s)
		closed := core.Scope{OrganizationID: "retry", ExperimentID: "closed"}
		open := core.Scope{OrganizationID: "retry", ExperimentID: "open"}
		for _, k := range []core.Scope{closed, open} {
			if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
				t.Fatal(err)
			}
			activeInput(t, s, k, "a")
			closeEndActivation(t, ctx, s, activationFor(k, "a", 1), "progression_failed")
			due := `UPDATE agent_activations SET check_at=now()-interval '1 minute' WHERE org=$1 AND run=$2`
			if k == closed {
				due = `UPDATE agent_activations SET check_at=now()-interval '1 hour' WHERE org=$1 AND run=$2`
			}
			closeExec(t, ctx, w, k, due)
			if k == closed {
				fenceRetention(t, s, k)
				closeRun(t, s, k)
			}
		}
		before := closeDigests(t, ctx, w, closed)
		if err := s.DrainBlockedRetries(ctx); err != nil && !errors.Is(err, core.ErrNotFound) && !errors.Is(err, core.ErrDenied) {
			t.Error(err)
		}
		closeUnchanged(t, before, closeDigests(t, ctx, w, closed))
		var retries int
		if err := w.QueryRow(ctx, `SELECT count(*) FROM execution_retries WHERE org=$1 AND run=$2`, open.OrganizationID, open.ExperimentID).Scan(&retries); err != nil || retries != 1 {
			t.Errorf("closed candidate stalled the open retry control: retries=%d, error=%v", retries, err)
		}
	})
	for _, progress := range []bool{false, true} {
		for _, saveFirst := range []bool{false, true} {
			name := fmt.Sprintf("result/progress_%t/save_first_%t", progress, saveFirst)
			t.Run(name, func(t *testing.T) { closeRuntimeRace(t, progress, saveFirst) })
		}
	}
	for _, name := range []string{"update", "cancel", "revoke", "registration", "AppendEvent", "DispatchAction", "input_ingest", "input_grant", "Reserve", "BeginModel", "runtime_admission", "ClaimActivation"} {
		for _, closed := range []bool{false, true} {
			t.Run(fmt.Sprintf("request/%s/closed_%t", name, closed), func(t *testing.T) {
				s, _ := database(t)
				ctx := closeContext(t)
				w := closeWitness(t, s)
				k, call, prepareClose := closeRequest(t, ctx, s, name)
				if closed {
					prepareClose()
					fenceRetention(t, s, k)
					closeRun(t, s, k)
				}
				x, err := s.Get(ctx, k)
				if err != nil {
					t.Fatal(err)
				}
				before := closeDigests(t, ctx, w, k)
				err = call(x.Revision)
				after := closeDigests(t, ctx, w, k)
				if closed {
					if err != nil && !errors.Is(err, core.ErrDenied) && !errors.Is(err, core.ErrNotFound) {
						t.Errorf("valid closed-run writer: %v", err)
					}
					closeUnchanged(t, before, after)
				} else if err != nil || reflect.DeepEqual(before, after) {
					t.Errorf("open writer control did not write: %v", err)
				}
			})
		}
	}
}

// Prepare real request shapes before either branch. The open branch proves the
// payload and its prerequisites work; the closed branch clears only its setup
// obligations before requesting the unchanged asynchronous close.
func closeRequest(t *testing.T, ctx context.Context, s *Store, name string) (core.Scope, func(uint64) error, func()) {
	t.Helper()
	k := core.Scope{OrganizationID: "org", ExperimentID: "request"}
	noop := func() {}
	if name == "BeginModel" {
		q := modelRequest(t, s, k)
		c := integration.Admission{Configuration: []byte("config"), ConfigDigest: program.Digest([]byte("config")), Limits: integration.Limits{Calls: 8, Input: 24000, Output: 12000, Micros: 500000}, CountAllowance: 10}
		bindModelAdmission(t, s, q, c)
		return k, func(uint64) error { _, _, err := s.BeginModel(ctx, q, c); return err }, func() {
			// modelRequest seeds a dispatch boundary but sends no provider request.
			// Resolve that fixture's unused reservation through the public ledger.
			if err := s.Settle(ctx, k, q.Key, core.Failed, core.Budget{}); err != nil {
				t.Fatal(err)
			}
			w := closeWitness(t, s)
			closeExec(t, ctx, w, k, `UPDATE gateway_attempts SET state='result',result='{}' WHERE org=$1 AND run=$2; UPDATE proposed_actions SET state='fenced' WHERE org=$1 AND run=$2`)
			closeEndActivation(t, ctx, s, execution.Activation{SchedulingVersion: 1, ProgressVersion: 1, Scope: k, AgentID: "a", Generation: 1, CellID: "local", RoutingGeneration: 1}, "workflow_terminal")
		}
	}
	if _, err := s.Create(ctx, k, core.Budget{Tokens: 100000, Micros: 1000000}); err != nil {
		t.Fatal(err)
	}
	switch name {
	case "update", "cancel", "revoke":
		return k, func(revision uint64) error {
			payload := []byte(`{}`)
			if name == "update" {
				payload = []byte(`{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)
			}
			_, err := s.Accept(ctx, k, core.Command{OperationID: "request", IdempotencyKey: "request", Kind: core.CommandKind(name), ExpectedRevision: revision, Payload: payload})
			return err
		}, noop
	case "registration":
		return k, func(revision uint64) error {
			_, err := s.RegisterAgent(ctx, k, execution.Registration{Version: 1, OperationID: "register", IdempotencyKey: "register", ExpectedRevision: revision, AgentID: "new-agent", Program: program.Script{Version: "scripted/v1", CopyEvent: true}, InitialState: []byte(`{}`)})
			return err
		}, noop
	case "AppendEvent":
		registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
		return k, func(revision uint64) error {
			_, err := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "new-event", ExpectedRevision: revision, Kind: "input", Data: []byte(`{"value":42}`)})
			return err
		}, noop
	case "DispatchAction":
		a := artifactSetup(t, s, k, "a")
		return k, func(uint64) error { _, err := s.DispatchAction(ctx, a); return err }, func() {
			if _, err := s.DispatchAction(ctx, a); err != nil {
				t.Fatal(err)
			}
			finishRetentionAgent(t, s, a)
		}
	case "input_ingest":
		return k, func(revision uint64) error {
			q := inputRequest("ingest", []byte("retained bytes"))
			q.ExpectedRevision = revision
			_, err := s.IngestInput(ctx, k, "operator", q)
			return err
		}, noop
	case "input_grant":
		registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
		input, err := s.IngestInput(ctx, k, "operator", inputRequest("source", []byte("retained bytes")))
		if err != nil {
			t.Fatal(err)
		}
		return k, func(revision uint64) error {
			_, err := s.GrantArtifactRead(ctx, k, "operator", execution.ReadGrant{Version: 1, OperationID: "grant", IdempotencyKey: "grant", ExpectedRevision: revision, AgentID: "a", Ref: input.Ref, Allow: true})
			return err
		}, noop
	case "Reserve":
		return k, func(revision uint64) error {
			_, err := s.Reserve(ctx, k, core.EffectRequest{OperationID: "reserve", ExpectedRevision: revision, Maximum: core.Budget{Micros: 1}, Payload: []byte("bounded effect")})
			return err
		}, noop
	case "runtime_admission":
		p := &runtimeProvider{t: t, s: s}
		cfg := testRuntimeConfig(p)
		if err := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, bytes.Repeat([]byte("k"), 32), true); err != nil {
			t.Fatal(err)
		}
		a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}})
		if _, err := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); err != nil {
			t.Fatal(err)
		}
		n, err := s.NextInput(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		return k, func(revision uint64) error {
			in := n.Input
			in.PolicyRevision = revision
			_, err := s.admitRuntime(ctx, in, cfg)
			return err
		}, func() { closeEndActivation(t, ctx, s, a, "workflow_terminal") }
	case "ClaimActivation":
		activeInput(t, s, k, "a")
		return k, func(uint64) error {
			_, err := s.ClaimActivation(ctx, "local", 1, "writer", time.Minute)
			return err
		}, func() { closeEndActivation(t, ctx, s, activationFor(k, "a", 1), "workflow_terminal") }
	default:
		t.Fatalf("unknown writer %q", name)
		return k, nil, nil
	}
}
