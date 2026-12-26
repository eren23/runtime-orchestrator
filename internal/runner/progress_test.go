package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http/httptest"
	"testing"
	"time"
)

func TestProgressRunnerLiveProcessAndRestartAmbiguity(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte("k"), 32)
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	l := launchFunc(func(context.Context, []byte, int) ([]byte, error) {
		close(started)
		<-release
		defer close(finished)
		return []byte(`{}`), nil
	})
	s, err := New(dir, runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "a", UID: "u", PhysicalUID: "p"}, key, l, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	req := runtimewire.ExecuteRequest{ProgressVersion: 1, Binding: s.Identity(), Input: []byte(` {}`), Digest: program.Digest([]byte(` {}`)), Deadline: time.Now().Add(time.Minute), OutputLimit: 1024}
	call := func(s *Server, op string, q runtimewire.ExecuteRequest) (runtimewire.Result, int) {
		body, _ := json.Marshal(q)
		stamp := time.Now().Add(30 * time.Second).Format(time.RFC3339Nano)
		r := httptest.NewRequest("POST", "/v1/"+op, bytes.NewReader(body))
		r.Header.Set("X-Attempt-Expires", stamp)
		r.Header.Set("Authorization", "Attempt "+runtimewire.Signature(key, op, body, stamp))
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		var out runtimewire.Result
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return out, w.Code
	}
	done := make(chan runtimewire.Result, 1)
	go func() { r, _ := call(s, "Execute", req); done <- r }()
	select {
	case r := <-done:
		if r.State != "running" {
			t.Fatal(r)
		}
	case <-time.After(time.Second):
		close(release)
		t.Fatal("Execute occupied transport while child runs")
	}
	<-started
	for _, op := range []string{"GetResult", "Execute"} {
		r, status := call(s, op, req)
		if status != 200 || r.State != "running" {
			t.Fatal(op, status, r)
		}
	}
	changed := req
	changed.Deadline = changed.Deadline.Add(time.Second)
	if _, status := call(s, "GetResult", changed); status != 409 {
		t.Fatal("different request accepted", status)
	}
	restarted, err := New(dir, s.Identity(), key, l, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	r, status := call(restarted, "Execute", req)
	if status != 200 || r.State != "unknown" {
		t.Fatal("saved acceptance treated as live", status, r)
	}
	close(release)
	<-finished
	for i := 0; i < 100; i++ {
		r, _ = call(s, "GetResult", req)
		if r.State == "completed" {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("result not collected", r)
}

func TestProgressRunnerCancellationQuarantinesLateOutput(t *testing.T) {
	key := bytes.Repeat([]byte("k"), 32)
	started, release := make(chan struct{}), make(chan struct{})
	l := launchFunc(func(context.Context, []byte, int) ([]byte, error) {
		close(started)
		<-release
		return []byte(`{"late":true}`), nil
	})
	s, err := New(t.TempDir(), runtimewire.Binding{Attempt: "attempt", UID: "uid"}, key, l, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	req := runtimewire.ExecuteRequest{ProgressVersion: 1, Binding: s.Identity(), Input: []byte(`{}`), Digest: program.Digest([]byte(`{}`)), Deadline: time.Now().Add(time.Minute), OutputLimit: 1024}
	call := func(op string) runtimewire.Result {
		body, _ := json.Marshal(req)
		stamp := time.Now().Add(time.Second * 30).Format(time.RFC3339Nano)
		r := httptest.NewRequest("POST", "/v1/"+op, bytes.NewReader(body))
		r.Header.Set("X-Attempt-Expires", stamp)
		r.Header.Set("Authorization", "Attempt "+runtimewire.Signature(key, op, body, stamp))
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		var result runtimewire.Result
		_ = json.Unmarshal(w.Body.Bytes(), &result)
		return result
	}
	if r := call("Execute"); r.State != "running" {
		t.Fatal(r)
	}
	<-started
	if r := call("Cancel"); r.State != "unknown" {
		t.Fatal("cancellation claimed termination", r)
	}
	close(release)
	for i := 0; i < 100; i++ {
		r := call("GetResult")
		if r.State == "invalid" {
			if len(r.Output) != 0 {
				t.Fatal("late output published")
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("cancelled child did not finish")
}
