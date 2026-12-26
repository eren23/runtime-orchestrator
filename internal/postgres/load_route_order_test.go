package postgres

// Regression controls for the order of registrations and routes. An earlier store refused a route whose recipient had
// no agent_states row yet, so a load driver had to register every agent before its first route.
// testdata/load_route_order.json holds the register and route bodies of that driver in wire order. This repository
// does not have the driver. The store now accepts a route to an agent that the run gets later, because
// an application can send its routes in that order. Both orders must pass.
//
// Setup: an ordinary PostgreSQL store (calibrationDB is database(t), and it stops without the root-owned SQL fixture),
// with no calibration configuration and no U. One test-only runtime pool takes the OCI selection of the first register
// body. The run is an ordinary CreateExecution with the default limits and max_agents equal to the register count. The
// bodies go through the real httpapi handler as a development Admin (routeHTTP). The test needs a disposable
// PostgreSQL (ORCHESTRATOR_TEST_POSTGRES_URL).

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

type loadRouteOrder struct {
	Version  int    `json:"version"`
	Run      string `json:"run"`
	Requests []struct {
		Path string `json:"path"`
		Body string `json:"body"`
	} `json:"requests"`
}

// loadRouteStore configures one test pool with the OCI selection of the first registration, so that the store
// accepts the exact driver bytes, and creates the run with the default limits for the given number of agents.
func loadRouteStore(t *testing.T, f loadRouteOrder, agents int64) (*Store, func(string, []byte) (int, []byte)) {
	t.Helper()
	var r execution.Registration
	if e := json.Unmarshal([]byte(f.Requests[0].Body), &r); e != nil || r.Program.OCI == nil {
		t.Fatalf("the first fixture request must be an OCI registration: %v", e)
	}
	s, _ := calibrationDB(t)
	o, cfg := r.Program.OCI, testRuntimeConfig(&runtimeProvider{t: t, s: s})
	cfg.Pool.ID, cfg.Pool.Revision, cfg.Pool.ProfileRevision, cfg.Pool.Image = o.PoolID, o.PoolRevision, o.ProfileRevision, o.Image
	cfg.Pool.StepVersion, cfg.Pool.ProgressVersion, cfg.Pool.ProvisionSeconds, cfg.Pool.Seconds = 2, r.ProgressVersion, 60, 15
	if e := s.ConfigureRuntime(context.Background(), []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	l := execution.DefaultLimits()
	l.Agents = agents
	if _, e := s.CreateExecution(context.Background(), core.Scope{OrganizationID: "org", ExperimentID: f.Run}, core.Budget{Micros: 10000}, l); e != nil {
		t.Fatal(e)
	}
	return s, routeHTTP(t, s, routePrincipal{Organization: "org", Subject: "load"})
}

// loadRouteState reads the run revision, its agent_states rows and its command rows.
func loadRouteState(t *testing.T, s *Store, run string) (revision int64, agents, commands int) {
	t.Helper()
	if e := s.pool.QueryRow(context.Background(), `SELECT revision,(SELECT count(*) FROM agent_states WHERE org=$1 AND run=$2),(SELECT count(*) FROM commands WHERE org=$1 AND run=$2) FROM experiments WHERE org=$1 AND id=$2`, "org", run).Scan(&revision, &agents, &commands); e != nil {
		t.Fatal(e)
	}
	return revision, agents, commands
}

func TestLoadRouteOrder(t *testing.T) {
	raw, e := os.ReadFile("testdata/load_route_order.json")
	if e != nil {
		t.Fatal(e)
	}
	var f loadRouteOrder
	if e = json.Unmarshal(raw, &f); e != nil || f.Version != 1 || f.Run == "" {
		t.Fatalf("load route order fixture required: %v", e)
	}
	registers, routes, first := 0, 0, -1
	for i, r := range f.Requests {
		switch {
		case strings.HasSuffix(r.Path, "/agents"):
			registers++
		case strings.HasSuffix(r.Path, "/commands"):
			routes++
			if first < 0 {
				first = i
			}
		default:
			t.Fatalf("fixture request %d is not a register or a route: %s", i, r.Path)
		}
	}
	if first < 1 || !strings.HasSuffix(f.Requests[0].Path, "/agents") {
		t.Fatal("the fixture must start with a registration and contain a route")
	}
	t.Run("original_order", func(t *testing.T) {
		// An earlier driver sent these same two bodies first: the route of load-0 (expected revision 1) came
		// right after the registration of load-0, before its recipient registered.
		s, post := loadRouteStore(t, f, int64(registers))
		register, route := f.Requests[0], f.Requests[first]
		if status, out := post(register.Path, []byte(register.Body)); status != 202 {
			t.Fatalf("register: %d %s", status, out)
		}
		status, out := post(route.Path, []byte(route.Body))
		var receipt struct {
			Revision int64 `json:"revision"`
		}
		// An earlier store gave 400 "invalid" here. The store now accepts the route as one policy command.
		if json.Unmarshal(out, &receipt) != nil || status != 202 || receipt.Revision != 2 {
			t.Fatalf("original order: the store refused a route to a later agent: %d %s", status, out)
		}
		if revision, agents, commands := loadRouteState(t, s, f.Run); revision != 2 || agents != 1 || commands != 1 {
			t.Fatalf("the route did not become one command: revision=%d agent_states=%d commands=%d", revision, agents, commands)
		}
	})
	t.Run("corrected_order", func(t *testing.T) {
		s, post := loadRouteStore(t, f, int64(registers))
		revision := int64(1)
		for i, r := range f.Requests {
			status, out := post(r.Path, []byte(r.Body))
			if strings.HasSuffix(r.Path, "/agents") {
				if status != 202 {
					t.Fatalf("corrected order: register %d: %d %s", i, status, out)
				}
				continue
			}
			var receipt struct {
				Revision int64 `json:"revision"`
			}
			if json.Unmarshal(out, &receipt) != nil || status != 202 || receipt.Revision != revision+1 {
				t.Fatalf("corrected order: route %d: %d %s", i, status, out)
			}
			revision = receipt.Revision
		}
		if stored, agents, commands := loadRouteState(t, s, f.Run); stored != revision || agents != registers || commands != routes {
			t.Fatalf("corrected order: revision=%d agent_states=%d commands=%d", stored, agents, commands)
		}
	})
}

type routePrincipal struct{ Organization, Subject string }

func routeHTTP(t *testing.T, s *Store, c routePrincipal) func(string, []byte) (int, []byte) {
	t.Helper()
	server := httptest.NewServer(httpapi.NewHandler(s, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{
		"pilot": {OrganizationID: c.Organization, Subject: c.Subject, Role: httpapi.Admin},
	})))
	t.Cleanup(server.Close)
	return func(path string, body []byte) (int, []byte) {
		req, e := http.NewRequest("POST", server.URL+path, bytes.NewReader(body))
		if e != nil {
			t.Fatal(e)
		}
		req.Header.Set("Authorization", "Bearer pilot")
		req.Header.Set("Content-Type", "application/json")
		res, e := server.Client().Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		out, _ := io.ReadAll(res.Body)
		return res.StatusCode, out
	}
}
