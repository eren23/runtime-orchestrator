package postgres

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/jackc/pgx/v5/pgxpool"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestReservedSQLLanesProgressWithExecutionPoolOccupied(t *testing.T) {
	s, dsn := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "quiet", ExperimentID: "run"}
	if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
		t.Fatal(err)
	}
	command, err := OpenLane(ctx, dsn, "local", 1, CommandLane)
	if err != nil {
		t.Fatal(err)
	}
	bindFixtureRecovery(t, command)
	defer command.Close()
	inspect, err := OpenLane(ctx, dsn, "local", 1, InspectionLane)
	if err != nil {
		t.Fatal(err)
	}
	bindFixtureRecovery(t, inspect)
	defer inspect.Close()
	control, err := OpenLane(ctx, dsn, "local", 1, ControlLane)
	if err != nil {
		t.Fatal(err)
	}
	bindFixtureRecovery(t, control)
	defer control.Close()
	execute, err := OpenLane(ctx, dsn, "local", 1, ExecutionLane)
	if err != nil {
		t.Fatal(err)
	}
	bindFixtureRecovery(t, execute)
	defer execute.Close()
	held := []*pgxpool.Conn{}
	defer func() {
		for _, c := range held {
			c.Release()
		}
	}()
	for i := 0; i < 4; i++ {
		c, err := execute.pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}
	timeout, stop := context.WithTimeout(ctx, 30*time.Millisecond)
	defer stop()
	if c, err := execute.pool.Acquire(timeout); err == nil {
		c.Release()
		t.Fatal("execution pool exceeded four actual leases")
	}
	handler := httpapi.NewHandler(command, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"token": {OrganizationID: k.OrganizationID, Subject: "operator", Role: httpapi.Admin}}), httpapi.WithInspectionStore(inspect))
	request := httptest.NewRequest("POST", "/v1/experiments/run/commands", strings.NewReader(`{"operation_id":"cancel","idempotency_key":"cancel","kind":"cancel","expected_revision":1,"payload":{}}`)).WithContext(ctx)
	request.Header.Set("Authorization", "Bearer token")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != 202 {
		t.Fatal("API command lane blocked by execution pool", response.Code, response.Body.String())
	}
	receipt, err := s.Receipt(ctx, k, "cancel")
	if err != nil || receipt.State != core.Accepted {
		t.Fatal("API acceptance was not durable", receipt, err)
	}
	// Occupy command SQL as well: inspection must use its separately reserved pool.
	commandLeases := []*pgxpool.Conn{}
	defer func() {
		for _, c := range commandLeases {
			c.Release()
		}
	}()
	for i := 0; i < 2; i++ {
		c, err := command.pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		commandLeases = append(commandLeases, c)
	}
	request = httptest.NewRequest("GET", "/v1/experiments/run", nil).WithContext(ctx)
	request.Header.Set("Authorization", "Bearer token")
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != 200 {
		t.Fatal("API inspection borrowed command/execution SQL", response.Code, response.Body.String())
	}
	for _, c := range commandLeases {
		c.Release()
	}
	commandLeases = nil

	got, err := inspect.Get(ctx, k)
	if err != nil || !got.Fenced {
		t.Fatal(got, err)
	}
	if err := control.Advance(ctx, k, "cancel", core.Applied); err != nil {
		t.Fatal("control ledger did not progress", err)
	}
	for _, c := range held {
		c.Release()
	}
	held = nil
	execute.Close()
	if _, err := inspect.Get(ctx, k); err != nil {
		t.Fatal("execution pool outage affected inspection", err)
	}
	if err := control.Advance(ctx, k, "cancel", core.Completed); err != nil {
		t.Fatal("execution pool outage affected control", err)
	}
}

func TestMaintenanceClaimsStayInOwningCell(t *testing.T) {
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
	s.cell = "foreign"
	_ = s.DrainRuntimeCleanup(ctx)
	var attempts int
	if err := s.pool.QueryRow(ctx, `SELECT attempts FROM runtime_cleanup_schedule`).Scan(&attempts); err != nil || attempts != 0 {
		t.Fatal("foreign maintenance claimed original ownership", attempts, err)
	}
	s.cell = "local"
	_ = s.DrainRuntimeCleanup(ctx)
	if err := s.pool.QueryRow(ctx, `SELECT attempts FROM runtime_cleanup_schedule`).Scan(&attempts); err != nil || attempts != 1 {
		t.Fatal("owning maintenance did not claim", attempts, err)
	}
}

func TestRuntimeReplicasMustAgreeOnOneSQLBudget(t *testing.T) {
	s, dsn := database(t)
	ctx := context.Background()
	budget := capacity.DefaultBudget()
	if err := s.ConfigureCapacityBudget(ctx, budget); err != nil {
		t.Fatal(err)
	}
	other, err := OpenLane(ctx, dsn, "local", 1, ExecutionLane)
	if err != nil {
		t.Fatal(err)
	}
	bindFixtureRecovery(t, other)
	defer other.Close()
	if err = other.ConfigureCapacityBudget(ctx, budget); err != nil {
		t.Fatal(err)
	}
	budget.ControlReplicas = 0
	budget.ExecutionReplicas = 0
	budget.MaintenanceReplicas = 0
	budget.CombinedReplicas = 2
	if err = other.ConfigureCapacityBudget(ctx, budget); !errors.Is(err, core.ErrConflict) {
		t.Fatal("split and combined topologies each claimed the same budget", err)
	}
}
