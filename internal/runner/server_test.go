package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type launcher struct{ calls int }

func (l *launcher) Run(ctx context.Context, b []byte, limit int) ([]byte, error) {
	l.calls++
	return []byte(`{"State":{"ok":true},"Actions":[]}`), nil
}
func TestDurableDedupAndLostState(t *testing.T) {
	dir := t.TempDir()
	l := &launcher{}
	binding := runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "attempt", UID: "uid"}
	key := []byte("01234567890123456789012345678901")
	req := runtimewire.ExecuteRequest{Binding: binding, Input: []byte(` {"n":9007199254740993} `), Deadline: time.Now().Add(time.Minute), OutputLimit: 65536}
	req.Digest = program.Digest(req.Input)
	open := func(dir string) *httptest.Server {
		s, e := New(dir, binding, key, l, 4<<20)
		if e != nil {
			t.Fatal(e)
		}
		binding = s.Identity()
		h := httptest.NewServer(s)
		t.Cleanup(h.Close)
		return h
	}
	h := open(dir)
	req.Binding = binding
	c := runtimewire.Client{URL: h.URL, HTTP: h.Client(), Key: key}
	out, e := c.Call(context.Background(), "Execute", req)
	if e != nil || out.State != "completed" {
		t.Fatal(out, e)
	}
	h.Close()
	h = open(dir)
	c.URL = h.URL
	out, e = c.Call(context.Background(), "Execute", req)
	if e != nil || out.State != "completed" || l.calls != 1 {
		t.Fatal(out, e, l.calls)
	}
	req.Input = []byte(`{"changed":true}`)
	req.Digest = program.Digest(req.Input)
	if _, e = c.Call(context.Background(), "Execute", req); e == nil {
		t.Fatal("changed input accepted")
	}
	req.Input = []byte(` {"n":9007199254740993} `)
	req.Digest = program.Digest(req.Input)
	h.Close()
	if _, e := New(t.TempDir(), binding, key, l, 4<<20); e == nil {
		t.Fatal("old incarnation initialized replacement store")
	}
	old := binding
	binding.Incarnation = ""
	h = open(t.TempDir())
	c.URL = h.URL
	if _, e := c.Call(context.Background(), "Execute", req); e == nil {
		t.Fatal("delayed Execute launched in replacement store")
	}
	req.Binding = binding
	_ = old
	out, e = c.Call(context.Background(), "GetResult", req)
	if e != nil || out.State != "unknown" || l.calls != 1 {
		t.Fatal(out, e, l.calls)
	}
	bad := req
	bad.Binding.Agent = "other"
	if _, e = c.Call(context.Background(), "Execute", bad); e == nil {
		t.Fatal("foreign agent accepted")
	}
	c.Key = []byte("wrong")
	if _, e = c.Call(context.Background(), "GetResult", req); e == nil {
		t.Fatal("wrong credential accepted")
	}
	var result program.Output
	if json.Unmarshal(out.Output, &result) == nil {
		t.Fatal("unknown disclosed output")
	}
}

func TestLostResultRecordNeverReadmitsSameIncarnation(t *testing.T) {
	dir := t.TempDir()
	l := &launcher{}
	key := []byte("01234567890123456789012345678901")
	s, e := New(dir, runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "a", UID: "uid", PhysicalUID: "pod"}, key, l, 4<<20)
	if e != nil {
		t.Fatal(e)
	}
	h := httptest.NewServer(s)
	defer h.Close()
	c := runtimewire.Client{URL: h.URL, HTTP: h.Client(), Key: key}
	req := runtimewire.ExecuteRequest{Binding: s.Identity(), Input: []byte(`{}`), Digest: program.Digest([]byte(`{}`)), Deadline: time.Now().Add(time.Minute), OutputLimit: 65536}
	if _, e = c.Call(context.Background(), "Execute", req); e != nil {
		t.Fatal(e)
	}
	if e = os.Remove(filepath.Join(dir, "record.json")); e != nil {
		t.Fatal(e)
	}
	got, e := c.Call(context.Background(), "Execute", req)
	if e != nil || got.State != "unknown" || l.calls != 1 {
		t.Fatal("lost record readmitted paid work", got, e, l.calls)
	}
}

type launchFunc func(context.Context, []byte, int) ([]byte, error)

func (f launchFunc) Run(c context.Context, b []byte, n int) ([]byte, error) { return f(c, b, n) }
func TestRunnerBoundsCredentialsAndTerminalRecords(t *testing.T) {
	for _, mode := range []string{"exact", "over", "malformed", "expired", "quota"} {
		t.Run(mode, func(t *testing.T) {
			calls := 0
			key := []byte("01234567890123456789012345678901")
			l := launchFunc(func(context.Context, []byte, int) ([]byte, error) {
				calls++
				switch mode {
				case "over":
					return []byte(`"` + strings.Repeat("a", 1023) + `"`), nil
				case "malformed":
					return []byte(`{broken`), nil
				default:
					return []byte(`"` + strings.Repeat("a", 1022) + `"`), nil
				}
			})
			s, e := New(t.TempDir(), runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "a", UID: "u", PhysicalUID: "pod"}, key, l, 1<<20)
			if e != nil {
				t.Fatal(e)
			}
			h := httptest.NewServer(s)
			defer h.Close()
			c := runtimewire.Client{URL: h.URL, HTTP: h.Client(), Key: key}
			req := runtimewire.ExecuteRequest{Binding: s.Identity(), Input: []byte(`{}`), Deadline: time.Now().Add(time.Minute), OutputLimit: 1024}
			if mode == "expired" {
				req.Deadline = time.Now().Add(-time.Second)
			}
			if mode == "quota" {
				req.Input = bytes.Repeat([]byte("x"), 262144)
				req.OutputLimit = 131072
			}
			req.Digest = program.Digest(req.Input)
			got, e := c.Call(context.Background(), "Execute", req)
			if mode == "expired" || mode == "quota" {
				if e == nil || calls != 0 {
					t.Fatal(mode, got, e, calls)
				}
				return
			}
			if e != nil || calls != 1 {
				t.Fatal(got, e, calls)
			}
			want := "completed"
			if mode != "exact" {
				want = "invalid"
			}
			if got.State != want {
				t.Fatal(got.State, want)
			}
			// Every operation is bound to its signed method; expiry and identity are independently enforced.
			body, _ := json.Marshal(req)
			expiry := time.Now().Add(time.Minute).Format(time.RFC3339Nano)
			signed := runtimewire.Signature(key, "Execute", body, expiry)
			r := httptest.NewRequest("POST", "/v1/Collect", bytes.NewReader(body))
			r.Header.Set("X-Attempt-Expires", expiry)
			r.Header.Set("Authorization", "Attempt "+signed)
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			if w.Code != 403 {
				t.Fatal("cross-operation token accepted", w.Code)
			}
			for _, op := range []string{"GetResult", "Cancel", "Collect"} {
				if _, e = c.Call(context.Background(), op, req); e != nil {
					t.Fatal(op, e)
				}
			}
		})
	}
}

func TestCancelBeforeExecuteIsDurableAdmissionFence(t *testing.T) {
	for _, cancelFirst := range []bool{false, true} {
		name := "authorized_control"
		if cancelFirst {
			name = "cancel_then_restart"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			l := &launcher{}
			key := []byte("01234567890123456789012345678901")
			binding := runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "a", UID: "uid", PhysicalUID: "pod"}
			s, e := New(dir, binding, key, l, 4<<20)
			if e != nil {
				t.Fatal(e)
			}
			h := httptest.NewServer(s)
			defer h.Close()
			req := runtimewire.ExecuteRequest{Binding: s.Identity(), Input: []byte(`{}`), Digest: program.Digest([]byte(`{}`)), Deadline: time.Now().Add(time.Minute), OutputLimit: 65536}
			c := runtimewire.Client{URL: h.URL, HTTP: h.Client(), Key: key}
			if cancelFirst {
				if _, e = c.Call(context.Background(), "Cancel", req); e != nil {
					t.Fatal(e)
				}
				h.Close()
				reopened, e := New(dir, req.Binding, key, l, 4<<20)
				if e != nil {
					t.Fatal(e)
				}
				h = httptest.NewServer(reopened)
				defer h.Close()
				c.URL = h.URL
				c.HTTP = h.Client()
			}
			out, e := c.Call(context.Background(), "Execute", req)
			if e != nil {
				t.Fatal(e)
			}
			if cancelFirst {
				if l.calls != 0 || out.State != "unknown" {
					t.Fatal("cancel did not durably fence Execute", l.calls, out.State)
				}
				changed := req
				changed.Input = []byte(` {}`)
				changed.Digest = program.Digest(changed.Input)
				if _, e = c.Call(context.Background(), "Execute", changed); e == nil {
					t.Fatal("cancel fence not bound to exact request")
				}
			} else if l.calls != 1 || out.State != "completed" {
				t.Fatal("authorized control", l.calls, out.State)
			}
		})
	}
}

func TestExpiredSignedHeaderDeniedWithValidCredentialControl(t *testing.T) {
	l := &launcher{}
	key := []byte("01234567890123456789012345678901")
	s, e := New(t.TempDir(), runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "a", UID: "uid", PhysicalUID: "pod"}, key, l, 4<<20)
	if e != nil {
		t.Fatal(e)
	}
	req := runtimewire.ExecuteRequest{Binding: s.Identity(), Input: []byte(`{}`), Digest: program.Digest([]byte(`{}`)), Deadline: time.Now().Add(time.Minute), OutputLimit: 65536}
	body, _ := json.Marshal(req)
	for _, expired := range []bool{true, false} {
		expiry := time.Now().Add(30 * time.Second)
		if expired {
			expiry = time.Now().Add(-time.Second)
		}
		stamp := expiry.UTC().Format(time.RFC3339Nano)
		r := httptest.NewRequest("POST", "/v1/Execute", bytes.NewReader(body))
		r.Header.Set("X-Attempt-Expires", stamp)
		r.Header.Set("Authorization", "Attempt "+runtimewire.Signature(key, "Execute", body, stamp))
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if expired {
			if w.Code != 403 || l.calls != 0 {
				t.Fatal("expired signature accepted", w.Code, l.calls)
			}
		} else if w.Code != 200 || l.calls != 1 {
			t.Fatal("valid signature denied", w.Code, l.calls)
		}
	}
}
