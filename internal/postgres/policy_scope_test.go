package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
)

const patchHead = `{"schema_version":1,"type":"policy.patch",`
const limitsPatch = patchHead + `"limits":{"max_actions_per_step":3}}`

// launchPatch has the fields of the policy command that an application sends when it adds a participant.
func launchPatch(agent string) string {
	return patchHead + `"agent":{"id":"` + agent + `","role":"worker","recipients":["` + agent + `"],"gateway_targets":[],"gateway_uses":0}}`
}

// Intent: the rule passes only commands that cannot change the authority of agent a.
// Fault: each kind of command and of revision change after the input of agent a, as real rows in PostgreSQL.
// Witness: the command rows and the run revision that the store wrote.
// Verdict: policyUnchangedFor gives true only for patches of other agents, of the run limits and of the pause.
func TestPolicyScopeClassifiesEachCommandAfterTheInput(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	other, self := launchPatch("b"), launchPatch("a")
	many := func(n int) (out []string) {
		for range n {
			out = append(out, other)
		}
		return
	}
	cases := []struct {
		name  string
		steps []string
		from  uint64
		want  bool
	}{
		{"no command", nil, 1, true},
		{"another agent", []string{other}, 1, true},
		{"limits", []string{limitsPatch}, 1, true},
		{"limits with another agent", []string{patchHead + `"limits":{"max_actions_per_step":3},"agent":{"id":"b","role":"observer"}}`}, 1, true},
		{"32 commands", many(32), 1, true},
		{"control: a row that the test writes", []string{"first"}, 1, true},
		{"a later input reads only the later commands", []string{self, other}, 2, true},
		{"33 commands", many(33), 1, false},
		{"the agent", []string{self}, 1, false},
		{"another agent, then the agent", []string{other, self}, 1, false},
		{"the agent, then another agent", []string{self, other}, 1, false},
		{"limits with the agent", []string{patchHead + `"limits":{"max_actions_per_step":3},"agent":{"id":"a","role":"observer"}}`}, 1, false},
		{"pause", []string{pausePatch}, 1, true},
		{"resume", []string{resumePatch}, 1, true},
		{"pause, then resume", []string{pausePatch, resumePatch}, 1, true},
		{"another agent with the pause field", []string{patchHead + `"pause_new_admission":false,"agent":{"id":"b","role":"observer"}}`}, 1, true},
		{"the agent with the pause field", []string{patchHead + `"pause_new_admission":true,"agent":{"id":"a","role":"observer"}}`}, 1, false},
		{"pause, the agent, then resume", []string{pausePatch, self, resumePatch}, 1, false},
		{"pause, then cancel", []string{pausePatch, "cancel"}, 1, false},
		{"cancel", []string{"cancel"}, 1, false},
		{"revision with no command", []string{"bump"}, 1, false},
		{"another agent, then a revision with no command", []string{other, "bump"}, 1, false},
		{"a revision with no command, then another agent", []string{"bump", other}, 1, false},
		{"revoke", []string{"revoke"}, 1, false},
		{"retention command", []string{"retention"}, 1, false},
		{"command with no policy effect", []string{"legacy"}, 1, false},
		{"payload that the strict decoder refuses", []string{"malformed"}, 1, false},
		{"command with another expected revision", []string{"expected"}, 1, false},
		{"two commands with one revision", []string{"first", "twice"}, 1, false},
		{"input newer than the run", nil, 2, false},
		{"input with revision 0", []string{other}, 0, false},
	}
	for i, c := range cases {
		k := core.Scope{OrganizationID: "policy-org", ExperimentID: fmt.Sprintf("scope-%d", i)}
		if _, e := s.Create(ctx, k, core.Budget{Tokens: 10}); e != nil {
			t.Fatal(e)
		}
		registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
		registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
		rev := uint64(1)
		for j, step := range c.steps {
			op, e := fmt.Sprintf("c%d", j), error(nil)
			// A row that Accept cannot make. The run revision goes up by 1. The row gets the revision of the run minus `behind`,
			// and its expected revision is `back` below its revision. The default is a valid policy/v1 patch for agent b.
			row := func(kind, effect, payload string, behind, back int) {
				_, e = s.pool.Exec(ctx, `WITH x AS (UPDATE experiments SET revision=revision+1 WHERE org=$1 AND id=$2 RETURNING revision) INSERT INTO commands(org,run,operation,idempotency,kind,expected,payload,revision,state,policy_effect) SELECT $1,$2,$3,$3,$4,revision-$5::bigint-$6::bigint,$7,revision-$5::bigint,'accepted',$8 FROM x`, k.OrganizationID, k.ExperimentID, op, kind, behind, back, []byte(payload), effect)
			}
			switch step {
			case "bump":
				_, e = s.pool.Exec(ctx, `UPDATE experiments SET revision=revision+1 WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID)
			case "first":
				row("update", "policy/v1", other, 0, 1) // control for the row helper: this row alone passes the rule
			case "legacy":
				row("update", "legacy/no-policy-effect", other, 0, 1)
			case "malformed":
				row("update", "policy/v1", patchHead+`"agent":{"id":"b","role":"observer"},"program":{}}`, 0, 1)
			case "expected":
				row("update", "policy/v1", other, 0, 2)
			case "twice":
				row("update", "policy/v1", other, 1, 1)
			case "retention":
				row("close_for_retention", "retention/closed", `{}`, 0, 1)
			case "cancel", "revoke":
				_, e = s.Accept(ctx, k, core.Command{OperationID: op, IdempotencyKey: op, Kind: core.CommandKind(step), ExpectedRevision: rev, Payload: []byte(`{}`)})
			default:
				_, e = s.Accept(ctx, k, policyCommand(op, rev, step))
			}
			if e != nil {
				t.Fatal(c.name, j, e)
			}
			rev++
		}
		// The rule alone, with the lock that its callers hold. The retention guard of the callers is not a part of this test.
		var same bool
		var rows int
		e := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			x, e := scanExperiment(tx.QueryRow(ctx, "SELECT "+fields+" FROM experiments WHERE org=$1 AND id=$2 FOR SHARE", k.OrganizationID, k.ExperimentID))
			if e != nil {
				return e
			}
			if x.Revision != rev {
				return fmt.Errorf("the run has revision %d, the fault needs %d", x.Revision, rev)
			}
			if e = tx.QueryRow(ctx, `SELECT count(*) FROM commands WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&rows); e != nil {
				return e
			}
			same, e = policyUnchangedFor(ctx, tx, x, "a", c.from)
			return e
		})
		bumps := 0
		for _, step := range c.steps {
			if step == "bump" {
				bumps++
			}
		}
		if e != nil || rows != len(c.steps)-bumps {
			t.Fatal(c.name, "control: the fault is not in the database", rows, e)
		}
		if same != c.want {
			t.Errorf("%s: the authority of agent a is unchanged = %v, want %v", c.name, same, c.want)
		}
	}
}

// Intent: a new policy field gets a class in policyUnchangedFor before it can pass the rule.
// Fault: a developer adds a field to the patch, to the agent patch or to the run limits.
// Witness: the field count of each type.
// Verdict: the test fails until the developer examines the rule and corrects the count.
func TestPolicyScopeKnowsEachPolicyField(t *testing.T) {
	for _, c := range []struct {
		value any
		count int
	}{{core.PolicyPatch{}, 5}, {core.AgentPatch{}, 6}, {core.Limits{}, 11}} {
		if n := reflect.TypeOf(c.value).NumField(); n != c.count {
			t.Errorf("%T has %d fields, the rule knows %d: give the new field a class in policyUnchangedFor", c.value, n, c.count)
		}
	}
}

// Intent: a decision that agent a evaluated keeps its authority across a command for agent b.
// Fault: the application adds participant b between the input and the decision of agent a. Then a command changes agent a.
// Witness: the decision rows and the run revision in PostgreSQL.
// Verdict: the first decision commits with the revision of its input. The second gets ErrPolicyChanged and no row.
func TestDecisionKeepsItsAuthorityWhenAnotherAgentGetsAPolicy(t *testing.T) {
	s, k := policyFixture(t)
	ctx := context.Background()
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	for _, id := range []string{"one", "two"} {
		if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: id, ExpectedRevision: 1, Kind: "input", Data: []byte(`{}`)}); e != nil {
			t.Fatal(e)
		}
	}
	a := activationFor(k, "a", 1)
	evaluate := func() (program.Input, program.Output) {
		n, e := s.NextInput(ctx, a)
		if e != nil || n.Closed {
			t.Fatal(n, e)
		}
		out, e := (program.Scripted{}).Step(ctx, n.Input)
		if e != nil {
			t.Fatal(e)
		}
		return n.Input, out
	}
	in, out := evaluate()
	if _, e := s.Accept(ctx, k, policyCommand("launch-b", 1, launchPatch("b"))); e != nil {
		t.Fatal(e)
	}
	if _, e := s.RecordDecision(ctx, in, out); e != nil {
		t.Fatal("a command for agent b made the decision of agent a stale:", e)
	}
	var decided, run uint64
	if e := s.pool.QueryRow(ctx, `SELECT d.policy_revision,x.revision FROM agent_decisions d JOIN experiments x ON x.org=d.org AND x.id=d.run WHERE d.agent='a'`).Scan(&decided, &run); e != nil || decided != 1 || run != 2 {
		t.Fatal("the decision does not show the revision of its input", decided, run, e)
	}
	in, out = evaluate()
	if in.PolicyRevision != 2 {
		t.Fatal("control: the second input has revision", in.PolicyRevision)
	}
	if _, e := s.Accept(ctx, k, policyCommand("patch-a", 2, patchHead+`"agent":{"id":"a","role":"worker"}}`)); e != nil {
		t.Fatal(e)
	}
	if _, e := s.RecordDecision(ctx, in, out); !errors.Is(e, core.ErrPolicyChanged) {
		t.Fatal("a command for agent a did not make its decision stale:", e)
	}
	var decisions int
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&decisions); e != nil || decisions != 1 {
		t.Fatal(decisions, e)
	}
}

// Intent: a sandbox step in the state creating keeps its authority when the application adds another participant.
// This is the fault of an early trial: each observation after the command gave "policy changed".
// Fault: a command lands between the first observation and the next observation of the step of agent a.
// Witness: the attempt state, the run revision and the decision rows in PostgreSQL, and the provider counters.
// Verdict: for another agent, for run limits and for the pause field the step completes with one sandbox and one execution.
// For agent a and for a revision with no command the step gets ErrPolicyChanged and no decision.
func TestProgressStepKeepsItsAuthorityWhenAnotherAgentGetsAPolicy(t *testing.T) {
	for _, c := range []struct {
		name, fault string
		keeps       bool
	}{
		{"another agent", launchPatch("b"), true},
		{"limits", limitsPatch, true},
		{"the agent", patchHead + `"agent":{"id":"a","role":"worker"}}`, false},
		{"pause", pausePatch, true},
		{"resume", resumePatch, true},
		{"revision with no command", "bump", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, _ := database(t)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			p := &progressProvider{t: t, startup: 300 * time.Millisecond, launch: progressLauncher{started: make(chan struct{})}}
			cfg := progressConfig(p)
			if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, bytes.Repeat([]byte("k"), 32), true); e != nil {
				t.Fatal(e)
			}
			k := core.Scope{OrganizationID: "org", ExperimentID: "scope"}
			if _, e := s.Create(ctx, k, core.Budget{Micros: 100}); e != nil {
				t.Fatal(e)
			}
			a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}})
			registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
			if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
				t.Fatal(e)
			}
			next, e := s.NextInput(ctx, a)
			if e != nil {
				t.Fatal(e)
			}
			_, progress, e := s.RemoteStepProgress(ctx, a, next.Input)
			var state string
			if e == nil {
				e = s.pool.QueryRow(ctx, `SELECT state FROM runtime_attempts WHERE agent='a'`).Scan(&state)
			}
			if e != nil || progress.State != runtimewire.Provisioning || state != "creating" {
				t.Fatal("control: the step is not in the state creating", progress, state, e)
			}
			if c.fault == "bump" {
				_, e = s.pool.Exec(ctx, `UPDATE experiments SET revision=revision+1`)
			} else {
				_, e = s.Accept(ctx, k, policyCommand("fault", 1, c.fault))
			}
			if e != nil {
				t.Fatal(e)
			}
			var out program.Output
			for e == nil && progress.State != runtimewire.Completed {
				if progress.State == runtimewire.Failed {
					t.Fatal("the step failed", progress)
				}
				time.Sleep(10 * time.Millisecond)
				out, progress, e = s.RemoteStepProgress(ctx, a, next.Input)
			}
			if e == nil {
				_, e = s.RecordDecision(ctx, next.Input, out)
			}
			var decisions int
			var run uint64
			if x := s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_decisions WHERE policy_revision=1),revision FROM experiments`).Scan(&decisions, &run); x != nil || run != 2 {
				t.Fatal("control: the run revision did not change", run, x)
			}
			if c.keeps && (e != nil || decisions != 1 || p.creates.Load() != 1 || p.executes.Load() != 1) {
				t.Fatal("the command made the step of agent a stale:", e, decisions, p.creates.Load(), p.executes.Load())
			}
			if !c.keeps && (!errors.Is(e, core.ErrPolicyChanged) || decisions != 0 || p.executes.Load() != 0) {
				t.Fatal("the step kept an authority that the command changed:", e, decisions, p.executes.Load())
			}
		})
	}
}

// Intent: a model call keeps its authority when the application adds another participant after the gateway request.
// Fault: a command lands between the gateway reservation of agent a and the model operation.
// Witness: the model operation rows and the call count of the run in PostgreSQL.
// Verdict: for another agent, for run limits and for a resume the operation starts one time and is dispatched.
// For agent a and in a pause the ledger gives ErrDenied, with no operation and no call.
// A command after the start of the operation gets the same verdict at the dispatch.
func TestModelCallKeepsItsAuthorityWhenAnotherAgentGetsAPolicy(t *testing.T) {
	for _, c := range []struct {
		name, fault string
		keeps, late bool
	}{
		{"another agent", launchPatch("b"), true, false},
		{"limits", limitsPatch, true, false},
		{"the agent", patchHead + `"agent":{"id":"a","role":"worker"}}`, false, false},
		{"pause", pausePatch, false, false},
		{"resume", resumePatch, true, false},
		{"another agent, before the dispatch", launchPatch("b"), true, true},
		{"pause, before the dispatch", pausePatch, false, true},
		{"the agent, before the dispatch", patchHead + `"agent":{"id":"a","role":"worker"}}`, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			q := modelRequest(t, s)
			cfg := integration.Admission{ConfigDigest: program.Digest([]byte("config")), Configuration: []byte("config"), Limits: integration.Limits{Calls: 8, Input: 24000, Output: 12000, Micros: 500000}, CountAllowance: 10}
			bindModelAdmission(t, s, q, cfg)
			fault := func() {
				if _, e := s.Accept(ctx, q.Scope, policyCommand("fault", q.Revision, c.fault)); e != nil {
					t.Fatal(e)
				}
			}
			if !c.late {
				fault()
			}
			_, won, e := s.BeginModel(ctx, q, cfg)
			if c.late {
				if e != nil || !won {
					t.Fatal("control: the operation did not start", won, e)
				}
				fault()
			}
			if e == nil && won {
				won, e = s.DispatchModel(ctx, q, cfg, 100, 2048, 20980)
			}
			var operations, dispatched, calls int
			if x := s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM model_operations),(SELECT count(*) FROM model_operations WHERE state='dispatched'),(SELECT coalesce(sum(calls),0) FROM model_run_usage)`).Scan(&operations, &dispatched, &calls); x != nil {
				t.Fatal(x)
			}
			if c.keeps && (e != nil || !won || dispatched != 1 || calls != 1) {
				t.Fatal("the command made the model call of agent a stale:", won, e, dispatched, calls)
			}
			if !c.keeps && (!errors.Is(e, core.ErrDenied) || dispatched != 0 || !c.late && (operations != 0 || calls != 0)) {
				t.Fatal("the model call kept an authority that the command changed:", e, operations, dispatched, calls)
			}
		})
	}
}

// Intent: an application gives an agent a route to a participant that it adds next. The frozen launch order does this:
// it registers the first solver, sends its policy with both solvers as recipients, and then registers the second solver.
// Fault: the policy command of agent a names agent b before the run has agent b.
// Witness: the command receipt, the stored action policy, the action row and the input count of agent b in PostgreSQL.
// Verdict: the store accepts the command. After the registration of agent b, a message from agent a is delivered.
// A message to an agent that the run does not have fails as recipient_missing (TestMissingRecipientIsTerminalActionFailure).
func TestPolicyRecipientListCanNameALaterAgent(t *testing.T) {
	s, k := policyFixture(t)
	ctx := context.Background()
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: "b", FromEvent: true}}})
	r, e := s.Accept(ctx, k, policyCommand("launch-a", 1, patchHead+`"agent":{"id":"a","role":"worker","recipients":["a","b"],"gateway_targets":[],"gateway_uses":0}}`))
	if e != nil || r.Revision != 2 {
		t.Fatal("the store refused a route to an agent that the run gets next:", r, e)
	}
	var stored string
	if e = s.pool.QueryRow(ctx, `SELECT action_policy->>'recipients' FROM agent_states WHERE agent='a'`).Scan(&stored); e != nil || stored != `["a", "b"]` {
		t.Fatal("the stored policy does not have the route", stored, e)
	}
	script := program.Script{Version: "scripted/v1", CopyEvent: true}
	if _, e = s.RegisterAgent(ctx, k, execution.Registration{Version: 1, OperationID: "b", IdempotencyKey: "b", ExpectedRevision: 2, AgentID: "b", Program: script, ProgramDigest: script.Digest(), InitialState: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	if _, e = s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "one", ExpectedRevision: 2, Kind: "input", Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	a := activationFor(k, "a", 1)
	decide(t, s, a)
	for range 3 {
		if _, e = s.DispatchAction(ctx, a); e != nil {
			t.Fatal(e)
		}
	}
	actions, e := s.Actions(ctx, k, "a", 0, 10)
	var inputs int
	if e == nil {
		e = s.pool.QueryRow(ctx, `SELECT next_sequence FROM agent_states WHERE agent='b'`).Scan(&inputs)
	}
	if e != nil || len(actions) != 1 || actions[0].Status != "delivered" || inputs != 1 {
		t.Fatal("the message did not get to the later agent:", actions, inputs, e)
	}
}
