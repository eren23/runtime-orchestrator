package runner

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// gatedLauncher counts program starts. A step waits for gate when it is set.
type gatedLauncher struct {
	mu    sync.Mutex
	calls int
	gate  chan struct{}
}

func (l *gatedLauncher) Run(ctx context.Context, b []byte, limit int) ([]byte, error) {
	l.mu.Lock()
	l.calls++
	gate := l.gate
	l.mu.Unlock()
	if gate != nil {
		<-gate
	}
	return []byte(`{"State":{"ok":true},"Actions":[]}`), nil
}
func (l *gatedLauncher) count() int { l.mu.Lock(); defer l.mu.Unlock(); return l.calls }

// Intent: a warm runner serves the steps of one agent, one step at a time. Preconditions: an idle pool runner with
// Warm. Actions: Bind and Execute three steps of agent a, a lost Bind reply, a Bind of another agent, a Bind while a
// program runs and before a final record, an Execute of an earlier step after the rebind, a failed end of the leftover
// processes and a Bind back to an earlier step. Witness: the launcher count, the count of leftover ends and the replies.
// Invariant: one program start for each step, only for the bound step of the bound agent. Each rebind ends the leftover
// processes first. Verdict: a pool runner with no Warm keeps its one binding.
func TestWarmRunnerRebindsForEachStep(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	key := []byte("01234567890123456789012345678901")
	pod := strings.Repeat("p", 64)
	l := &gatedLauncher{}
	ends, failEnd := 0, false
	end := func() error {
		ends++
		if failEnd {
			return errors.New("a leftover process did not end")
		}
		return nil
	}
	open := func(warm bool) (*Server, runtimewire.Client) {
		s, e := New(t.TempDir(), runtimewire.Binding{Attempt: pod, UID: "sandbox", PhysicalUID: "pod"}, key, l, 4<<20)
		if e != nil {
			t.Fatal(e)
		}
		s.BindDiscovery(pod)
		if warm {
			s.KeepWarm(end)
		}
		h := httptest.NewTLSServer(s)
		t.Cleanup(h.Close)
		return s, runtimewire.Client{URL: h.URL, HTTP: h.Client(), Key: key}
	}
	s, c := open(true)
	step := func(attempt string) (runtimewire.Binding, []byte) {
		return runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: attempt, UID: "sandbox", PhysicalUID: "pod"}, []byte(`{"step":"` + attempt + `"}`)
	}
	bound := func(b runtimewire.Binding) runtimewire.Binding {
		b.Incarnation, b.BootID = s.Identity().Incarnation, s.Identity().BootID
		return b
	}
	deadline := time.Now().Add(time.Minute)
	request := func(b runtimewire.Binding, input []byte, version int) runtimewire.ExecuteRequest {
		return runtimewire.ExecuteRequest{ProgressVersion: version, Binding: bound(b), Digest: program.Digest(input), Input: input, Deadline: deadline, OutputLimit: 65536}
	}
	execute := func(c runtimewire.Client, b runtimewire.Binding, input []byte, version int) (runtimewire.Result, error) {
		return c.Call(ctx, "Execute", request(b, input, version))
	}
	one, in1 := step("one")
	if got, e := c.Bind(ctx, one, program.Digest(in1)); e != nil || got != bound(one) {
		t.Fatal("first bind", got, e)
	}
	two, in2 := step("two")
	if _, e := c.Bind(ctx, two, program.Digest(in2)); e == nil {
		t.Fatal("a rebind before a final record of the step before")
	}
	if out, e := execute(c, one, in1, 0); e != nil || out.State != "completed" || l.count() != 1 {
		t.Fatal("step one", out, e, l.count())
	}
	other := two
	other.Agent = "b"
	if _, e := c.Bind(ctx, other, program.Digest(in2)); e == nil {
		t.Fatal("another agent bound the pod")
	}
	other = two
	other.Run = "r2"
	if _, e := c.Bind(ctx, other, program.Digest(in2)); e == nil {
		t.Fatal("another run bound the pod")
	}
	// A leftover process that does not end keeps the binding of step one.
	failEnd = true
	if _, e := c.Bind(ctx, two, program.Digest(in2)); e == nil || ends != 1 {
		t.Fatal("a rebind with a leftover process", e, ends)
	}
	if out, e := execute(c, one, in1, 0); e != nil || out.State != "completed" || l.count() != 1 {
		t.Fatal("step one after the failed rebind", out, e)
	}
	failEnd = false
	if got, e := c.Bind(ctx, two, program.Digest(in2)); e != nil || got != bound(two) || ends != 2 {
		t.Fatal("rebind for step two", got, e, ends)
	}
	// A lost reply: the same Bind again gets the same binding.
	if got, e := c.Bind(ctx, two, program.Digest(in2)); e != nil || got != bound(two) {
		t.Fatal("repeated rebind", got, e)
	}
	if _, e := execute(c, one, in1, 0); e == nil || l.count() != 1 {
		t.Fatal("an earlier step ran after the rebind", e, l.count())
	}
	if _, e := c.Discover(ctx, one, program.Digest(in1)); e == nil {
		t.Fatal("discover of an earlier step after the rebind")
	}
	gate := make(chan struct{})
	l.mu.Lock()
	l.gate = gate
	l.mu.Unlock()
	if out, e := execute(c, two, in2, 1); e != nil || out.State != "running" || l.count() != 2 {
		t.Fatal("step two", out, e, l.count())
	}
	three, in3 := step("three")
	if _, e := c.Bind(ctx, three, program.Digest(in3)); e == nil {
		t.Fatal("a rebind while a program runs")
	}
	close(gate)
	for {
		out, e := c.Call(ctx, "GetResult", request(two, in2, 1))
		if e == nil && out.State == "completed" {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("step two did not end", out, e)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, e := c.Bind(ctx, three, program.Digest(in3)); e != nil {
		t.Fatal("rebind for step three", e)
	}
	if out, e := execute(c, three, in3, 0); e != nil || out.State != "completed" || l.count() != 3 || ends != 3 {
		t.Fatal("step three", out, e, l.count(), ends)
	}
	// A Bind back to an earlier step is refused, so that step never runs again.
	if _, e := c.Bind(ctx, one, program.Digest(in1)); e == nil {
		t.Fatal("a rebind back to step one")
	}
	if _, e := execute(c, one, in1, 0); e == nil || l.count() != 3 {
		t.Fatal("step one ran again", e, l.count())
	}
	// The pool lane: a runner with no Warm keeps its first binding.
	l.gate = nil
	_, pool := open(false)
	if _, e := pool.Bind(ctx, one, program.Digest(in1)); e != nil {
		t.Fatal("pool bind", e)
	}
	if _, e := pool.Bind(ctx, two, program.Digest(in2)); e == nil {
		t.Fatal("a pool runner bound a second step")
	}
}
