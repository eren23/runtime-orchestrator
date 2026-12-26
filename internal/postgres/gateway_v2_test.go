package postgres

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// Actual Python authoring codec and HTTP gateway transport with a local gateway
// double; runtime provider/launcher doubles do not establish isolation.
func TestV2SDKGatewayResponseBoundPreservesPaidResult(t *testing.T) {
	for _, recipient := range []string{"a", "b"} {
		for _, size := range []int{8192, 16384} {
			t.Run(recipient+fmt.Sprint(size), func(t *testing.T) {
				s, _ := database(t)
				ctx := context.Background()
				in, cfg, _, a := progressV2RuntimeInput(t, s)
				python := func(code string, input []byte) []byte {
					t.Helper()
					cmd := exec.Command(cmp.Or(os.Getenv("PYTHON"), "python3"), "-c", code)
					cmd.Env = append(os.Environ(), "PYTHONPATH=../../sdk/python", "PYTHONDONTWRITEBYTECODE=1")
					cmd.Stdin = bytes.NewReader(input)
					raw, err := cmd.CombinedOutput()
					if err != nil {
						t.Fatalf("SDK: %v %s", err, raw)
					}
					return raw
				}
				if recipient == "b" {
					registerScript(t, s, in.Scope, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
				}
				output := python(`import sys
from runtime_orchestrator.authoring import gateway, encode_output
sys.stdout.buffer.write(encode_output(b'{}',[gateway('model','r1',b' {"n":9007199254740993} ','`+recipient+`',maximum_tokens=0,maximum_micros=5)]))`, nil)
				policy, _ := json.Marshal(core.AgentPolicy{Role: "worker", Recipients: []string{"a", "b"}, GatewayTargets: []string{"model"}, GatewayUses: 1})
				if _, err := s.pool.Exec(ctx, `UPDATE agent_states SET action_policy=$1 WHERE agent='a'`, policy); err != nil {
					t.Fatal(err)
				}
				provider := cfg.Provider.(*runtimeProvider)
				provider.launch.output = output
				out, pr, err := runtimeStepToEnd(ctx, s, a, in)
				if err != nil || pr.State != runtimewire.Completed {
					t.Fatal(pr, err)
				}
				// RemoteStep ran this cleanup pass inline. The progress path leaves it to the cleanup worker.
				if err = s.ReconcileRuntimeCleanup(ctx, in.Scope, in.AgentID, in.DecisionID); err != nil {
					t.Fatal(err)
				}
				if _, err = s.RecordDecision(ctx, in, out); err != nil {
					t.Fatal(err)
				}
				response := []byte(`"` + string(bytes.Repeat([]byte("x"), size-2)) + `"`)
				var creates atomic.Int32
				h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != "/v2/Invoke" {
						t.Error("unexpected gateway recreate/lookup", r.URL.Path)
					}
					creates.Add(1)
					var q runtimewire.GatewayRequest
					if json.NewDecoder(r.Body).Decode(&q) != nil || q.Deadline == nil {
						t.Error("request")
						return
					}
					json.NewEncoder(w).Encode(runtimewire.GatewayProgress{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Completed, Deadline: *q.Deadline}, Result: runtimewire.GatewayResult{Key: q.Key, Digest: q.Digest, Response: response, ResponseDigest: program.Digest(response), Usage: core.Budget{Micros: 2}}})
				}))
				defer h.Close()
				if err = s.ConfigureGateways(ctx, []runtimewire.GatewayConfig{{ProgressVersion: 1, ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Transport: runtimewire.GatewayHTTP{URL: h.URL, HTTP: h.Client()}, Reconcile: true}}); err != nil {
					t.Fatal(err)
				}
				for i := 0; i < 2; i++ {
					if p, err := s.DispatchActionProgress(ctx, a); err != nil || p.State != runtimewire.Completed {
						t.Fatal("gateway delivery", p, err)
					}
				}
				next := execution.Next{}
				if recipient == "a" {
					next, err = s.NextInput(ctx, a)
				} else {
					next, err = s.NextInput(ctx, activationFor(in.Scope, recipient, 1))
				}
				if err != nil || next.Closed || next.Input.MessageSender != "" { // The response of a gateway has no sender.
					t.Fatal("next", next.Input.MessageSender, err)
				}
				event := next.Input.Event.Data
				if recipient == "a" {
					event = python(`import sys
from runtime_orchestrator.authoring import StepInput
sys.stdout.buffer.write(StepInput.decode(sys.stdin.buffer.read()).event_bytes)`, runtimewire.InputBytes(next.Input))
				}
				if size == 8192 || recipient == "b" {
					if !bytes.Equal(event, response) {
						t.Fatal("inline bytes changed")
					}
				} else {
					var disposition struct {
						Version        int    `json:"version"`
						Status         string `json:"status"`
						ResponseDigest string `json:"response_digest"`
						ResponseBytes  int    `json:"response_bytes"`
					}
					if json.Unmarshal(event, &disposition) != nil || disposition.Version != 2 || disposition.Status != "observation_too_large" || disposition.ResponseDigest != program.Digest(response) || disposition.ResponseBytes != size {
						t.Fatal("untruthful disposition", string(event))
					}
				}
				var result []byte
				var state string
				var used, reserved int64
				if err = s.pool.QueryRow(ctx, `SELECT g.result,e.state,e.actual_micros,e.maximum_micros FROM gateway_attempts g JOIN effects e ON e.org=g.org AND e.run=g.run AND e.operation='gateway-'||g.action`).Scan(&result, &state, &used, &reserved); err != nil {
					t.Fatal(err)
				}
				var retained runtimewire.GatewayResult
				if json.Unmarshal(result, &retained) != nil || !bytes.Equal(retained.Response, response) || retained.ResponseDigest != program.Digest(response) || retained.Usage.Micros != 2 || state != "succeeded" || used != 2 {
					t.Fatal("paid result lost", state, used)
				}
				if creates.Load() != 1 || provider.creates != 1 || provider.launch.calls != 1 {
					t.Fatal("duplicate paid operation", creates.Load(), provider.creates, provider.launch.calls)
				}
				budget, err := s.Get(ctx, in.Scope)
				if err != nil || budget.Reserved.Micros != 0 {
					t.Fatal("unreleased hold", budget, err)
				}
			})
		}
	}

}
