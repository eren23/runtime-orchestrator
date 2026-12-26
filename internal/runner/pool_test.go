package runner

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Intent: an idle pool runner serves one attempt only. Bind gives it the binding of the attempt one time, also after a
// lost reply and after a restart on the same store. Another binding, an Execute before Bind and a Bind on a fresh runner
// are refused. Witness: the launcher count. Verdict: one program start, for the bound attempt only.
func TestPoolRunnerBindsOnce(t *testing.T) {
	ctx := context.Background()
	key := []byte("01234567890123456789012345678901")
	pod := strings.Repeat("p", 64)
	pool := runtimewire.Binding{Attempt: pod, UID: "sandbox", PhysicalUID: "pod"}
	dir := t.TempDir()
	l := &launcher{}
	open := func() (*Server, runtimewire.Client) {
		s, e := New(dir, pool, key, l, 4<<20)
		if e != nil {
			t.Fatal(e)
		}
		s.BindDiscovery(pod)
		h := httptest.NewTLSServer(s)
		t.Cleanup(h.Close)
		return s, runtimewire.Client{URL: h.URL, HTTP: h.Client(), Key: key}
	}
	s, c := open()
	input := []byte(`{}`)
	step := runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "attempt", UID: "sandbox", PhysicalUID: "pod"}
	execute := func(c runtimewire.Client, b runtimewire.Binding) error {
		_, e := c.Call(ctx, "Execute", runtimewire.ExecuteRequest{Binding: b, Digest: program.Digest(input), Input: input, Deadline: time.Now().Add(time.Minute), OutputLimit: 65536})
		return e
	}
	if execute(c, s.Identity()) == nil || l.calls != 0 {
		t.Fatal("an unbound pool runner executed", l.calls)
	}
	got, e := c.Bind(ctx, step, program.Digest(input))
	want := step
	want.Incarnation, want.BootID = s.Identity().Incarnation, s.Identity().BootID
	if e != nil || got != want {
		t.Fatal("bind", got, e)
	}
	// A lost reply: the same Bind again gets the same binding.
	if again, e := c.Bind(ctx, step, program.Digest(input)); e != nil || again != want {
		t.Fatal("repeated bind", again, e)
	}
	other := step
	other.Attempt = "other"
	if _, e = c.Bind(ctx, other, program.Digest(input)); e == nil {
		t.Fatal("a second attempt bound the pod")
	}
	if _, e = c.Bind(ctx, step, program.Digest([]byte(`{"changed":1}`))); e == nil {
		t.Fatal("a changed digest bound the pod")
	}
	if _, e = c.Discover(ctx, step, program.Digest(input)); e != nil {
		t.Fatal("discover after bind", e)
	}
	// A restart on the same store keeps the first binding.
	_, restarted := open()
	if _, e = restarted.Bind(ctx, other, program.Digest(input)); e == nil {
		t.Fatal("a restart bound a second attempt")
	}
	if _, e = restarted.Bind(ctx, step, program.Digest(input)); e != nil {
		t.Fatal("a restart lost the binding", e)
	}
	if e = execute(c, want); e != nil || l.calls != 1 {
		t.Fatal("bound execute", e, l.calls)
	}
	fresh, e := New(t.TempDir(), step, key, l, 4<<20)
	if e != nil {
		t.Fatal(e)
	}
	fresh.BindDiscovery(program.Digest(input))
	h := httptest.NewTLSServer(fresh)
	defer h.Close()
	if _, e = (runtimewire.Client{URL: h.URL, HTTP: h.Client(), Key: key}).Bind(ctx, step, program.Digest(input)); e == nil {
		t.Fatal("a fresh runner accepted Bind")
	}
}
