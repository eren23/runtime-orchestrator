package coordination

import (
	"context"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/postgres"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"net/url"
	"os"
	"testing"
	"time"
)

func integrationStore(t *testing.T) (*postgres.Store, string) {
	t.Helper()
	raw := os.Getenv("ORCHESTRATOR_TEST_POSTGRES_URL")
	if raw == "" {
		t.Skip("PostgreSQL URL absent: durable service recovery not verified")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, e := pgx.Connect(ctx, raw)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		conn.Close(ctx)
	})
	schema := fmt.Sprintf("coord_%d", time.Now().UnixNano())
	if _, e = conn.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, e := conn.Exec(ctx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE"); e != nil {
			t.Error(e)
		}
	})
	u, e := url.Parse(raw)
	if e != nil {
		t.Fatal(e)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	s, e := postgres.Open(ctx, u.String())
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(s.Close)
	if e = s.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	activation := recovery.Activation{Deployment: "coordination-fixture", Epoch: 1}
	if e = s.InstallRecovery(ctx, recovery.Install{Activation: activation, ExpectedEpoch: 1, Mode: "new", Actor: "fixture", Reason: "isolated new schema"}); e != nil {
		t.Fatal(e)
	}
	if e = s.ConfigureRecovery(ctx, activation); e != nil {
		t.Fatal(e)
	}
	return s, u.String()
}

type lostClient struct {
	client.Client
	failDescribe bool
}

func (c *lostClient) ExecuteWorkflow(ctx context.Context, o client.StartWorkflowOptions, w interface{}, args ...interface{}) (client.WorkflowRun, error) {
	r, e := c.Client.ExecuteWorkflow(ctx, o, w, args...)
	if e == nil {
		return r, errors.New("lost successful start reply")
	}
	return r, e
}
func (c *lostClient) DescribeWorkflowExecution(ctx context.Context, id, run string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if c.failDescribe {
		c.failDescribe = false
		return nil, errors.New("description unavailable")
	}
	return c.Client.DescribeWorkflowExecution(ctx, id, run)
}
func TestRealTemporalRestartAndDuplicateDelivery(t *testing.T) {
	address := os.Getenv("ORCHESTRATOR_TEST_TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("Temporal address absent: real Temporal recovery not verified")
	}
	s, dsn := integrationStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	tc, e := client.DialContext(ctx, client.Options{HostPort: address, Namespace: "default"})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(tc.Close)
	k := core.Scope{OrganizationID: "org", ExperimentID: fmt.Sprintf("run-%d", time.Now().UnixNano())}
	first := worker.New(tc, ControlTaskQueue("local"), worker.Options{WorkerStopTimeout: time.Second})
	Register(first, &Activities{Store: s, Routes: s})
	if e = first.Start(); e != nil {
		t.Fatal(e)
	}
	first.Stop()
	s.Create(ctx, k, core.Budget{})
	cmd := core.Command{OperationID: "cancel", IdempotencyKey: "key", Kind: core.CommandCancel, ExpectedRevision: 1}
	if _, e = s.Accept(ctx, k, cmd); e != nil {
		t.Fatal(e)
	}
	id := WorkflowID(k, "cancel")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		tc.TerminateWorkflow(ctx, id, "", "test cleanup")
		_, e := tc.WorkflowService().DeleteWorkflowExecution(ctx, &workflowservice.DeleteWorkflowExecutionRequest{Namespace: "default", WorkflowExecution: &common.WorkflowExecution{WorkflowId: id}})
		if e != nil {
			t.Error(e)
		}
	})
	// No worker: durable start survives dispatcher/process recreation before ack.
	d := Dispatcher{Store: postgres.Routed{Store: s, CellID: "local", RoutingGeneration: 1}, Delivery: TemporalDelivery{Client: &lostClient{Client: tc, failDescribe: true}}, Owner: "first", CellID: "local", RoutingGeneration: 1, Lease: time.Second}
	if e = d.Once(ctx); e == nil {
		t.Fatal("unknown start should retain pending lease")
	}
	desc, e := tc.DescribeWorkflowExecution(ctx, id, "")
	if e != nil {
		t.Fatal(e)
	}
	runID := desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	select {
	case <-time.After(1100 * time.Millisecond):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	reopened, e := postgres.Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close()
	if e = reopened.ConfigureRecovery(ctx, recovery.Activation{Deployment: "coordination-fixture", Epoch: 1}); e != nil {
		t.Fatal(e)
	}
	d.Store = postgres.Routed{Store: reopened, CellID: "local", RoutingGeneration: 1}
	d.Delivery = TemporalDelivery{Client: tc}
	d.Owner = "replacement"
	if e = d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	w := worker.New(tc, ControlTaskQueue("local"), worker.Options{WorkerStopTimeout: 2 * time.Second})
	Register(w, &Activities{Store: reopened, Routes: reopened})
	if e = w.Start(); e != nil {
		t.Fatal(e)
	}
	defer w.Stop()
	if e = tc.GetWorkflow(ctx, id, runID).Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	r, e := s.Receipt(ctx, k, "cancel")
	if e != nil || r.State != core.Completed {
		t.Fatal(r, e)
	}
	intent := Intent{SchedulingVersion: 1, Scope: k, Command: identity(cmd), CellID: "local", RoutingGeneration: 1}
	if e = (TemporalDelivery{Client: tc}).Deliver(ctx, intent); e != nil {
		t.Fatal(e)
	}
	again, e := tc.DescribeWorkflowExecution(ctx, id, "")
	if e != nil || again.GetWorkflowExecutionInfo().GetExecution().GetRunId() != runID || again.GetWorkflowExecutionInfo().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Fatal("completed workflow restarted", e)
	}
	bad := intent
	bad.Command.Digest = "foreign"
	if e = (TemporalDelivery{Client: tc}).Deliver(ctx, bad); !errors.Is(e, core.ErrConflict) {
		t.Fatal("collision accepted", e)
	}
	// Replay this actual service history with the registered deterministic code.
	iter := tc.GetWorkflowHistory(ctx, id, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	history := &historypb.History{}
	for iter.HasNext() {
		event, e := iter.Next()
		if e != nil {
			t.Fatal(e)
		}
		history.Events = append(history.Events, event)
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflow(CommandWorkflow)
	if e = replayer.ReplayWorkflowHistory(nil, history); e != nil {
		t.Fatal(e)
	}
}

func TestRealTwoCellsDisjointQueues(t *testing.T) {
	address := os.Getenv("ORCHESTRATOR_TEST_TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("Temporal address absent: two real cells not verified")
	}
	base, dsn := integrationStore(t)
	_ = base
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tc, e := client.DialContext(ctx, client.Options{HostPort: address})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(tc.Close)
	suffix := fmt.Sprint(time.Now().UnixNano())
	cells := []string{"cell-a-" + suffix, "cell-b-" + suffix}
	if ControlTaskQueue(cells[0]) == ControlTaskQueue(cells[1]) {
		t.Fatal("queue collision")
	}
	var scopes []core.Scope
	var stores []*postgres.Store
	var ids []string
	for i, cell := range cells {
		s, e := postgres.OpenForCell(ctx, dsn, cell, uint64(i+1))
		if e != nil {
			t.Fatal(e)
		}
		defer s.Close()
		if e = s.ConfigureRecovery(ctx, recovery.Activation{Deployment: "coordination-fixture", Epoch: 1}); e != nil {
			t.Fatal(e)
		}
		stores = append(stores, s)
		k := core.Scope{OrganizationID: "org", ExperimentID: cell}
		scopes = append(scopes, k)
		if _, e = s.Create(ctx, k, core.Budget{}); e != nil {
			t.Fatal(e)
		}
		if _, e = s.Accept(ctx, k, core.Command{OperationID: "op", IdempotencyKey: "key", Kind: core.CommandUpdate, ExpectedRevision: 1, Payload: []byte(`{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)}); e != nil {
			t.Fatal(e)
		}
		id := WorkflowID(k, "op")
		ids = append(ids, id)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			tc.TerminateWorkflow(ctx, id, "", "test cleanup")
			_, e := tc.WorkflowService().DeleteWorkflowExecution(ctx, &workflowservice.DeleteWorkflowExecutionRequest{Namespace: "default", WorkflowExecution: &common.WorkflowExecution{WorkflowId: id}})
			if e != nil {
				t.Error(e)
			}
		})
		d := Dispatcher{Store: postgres.Routed{Store: s, CellID: cell, RoutingGeneration: uint64(i + 1)}, Delivery: TemporalDelivery{Client: tc}, Owner: cell, CellID: cell, RoutingGeneration: uint64(i + 1), Lease: 10 * time.Second}
		if e = d.Once(ctx); e != nil {
			t.Fatal(e)
		}
	}
	// Cell A alone must not progress B, witnessed by the independent PG receipt.
	wa := worker.New(tc, ControlTaskQueue(cells[0]), worker.Options{WorkerStopTimeout: time.Second})
	Register(wa, &Activities{Store: stores[0], Routes: stores[0]})
	if e = wa.Start(); e != nil {
		t.Fatal(e)
	}
	defer wa.Stop()
	if e = tc.GetWorkflow(ctx, ids[0], "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	b, e := stores[1].Receipt(ctx, scopes[1], "op")
	if e != nil || b.State != core.Accepted {
		t.Fatal("foreign cell progressed", b, e)
	}
	wb := worker.New(tc, ControlTaskQueue(cells[1]), worker.Options{WorkerStopTimeout: time.Second})
	Register(wb, &Activities{Store: stores[1], Routes: stores[1]})
	if e = wb.Start(); e != nil {
		t.Fatal(e)
	}
	defer wb.Stop()
	if e = tc.GetWorkflow(ctx, ids[1], "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	b, e = stores[1].Receipt(ctx, scopes[1], "op")
	if e != nil || b.State != core.Completed {
		t.Fatal(b, e)
	}
}
