package postgres

import (
	"bufio"
	"context"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// This subprocess entry is test-only. Production has no test control endpoint.
func TestBridgeWorkerProcess(t *testing.T) {
	if os.Getenv("ORCHESTRATOR_BRIDGE_CHILD") != "1" {
		t.Skip("test-only subprocess entry")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	s, e := Open(ctx, os.Getenv("ORCHESTRATOR_BRIDGE_DSN"))
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, s)
	defer s.Close()
	tc, e := client.DialContext(ctx, client.Options{HostPort: os.Getenv("ORCHESTRATOR_BRIDGE_TEMPORAL")})
	if e != nil {
		t.Fatal(e)
	}
	defer tc.Close()
	var store execution.RuntimeStore = s
	gateMode := os.Getenv("ORCHESTRATOR_BRIDGE_GATE")
	if stub, ok := strings.CutPrefix(gateMode, "model="); ok {
		configureAsking(t, s, stub)
	}
	if url, ok := strings.CutPrefix(gateMode, "tool="); ok {
		if e = s.ConfigureGateways(ctx, []runtimewire.GatewayConfig{timedTool(url)}); e != nil {
			t.Fatal(e)
		}
	}
	if gateMode == "1" || gateMode == "rollover" {
		reached := make(chan struct{})
		if gateMode == "rollover" {
			store = &rolloverCommitBarrier{Store: s, reached: reached}
		} else {
			store = &dispatchBarrier{Store: s, reached: reached}
		}
		go func() {
			select {
			case <-reached:
				fmt.Println("BRIDGE_COMMITTED")
			case <-ctx.Done():
			}
		}()
	}
	w := newSchedulingTestWorker(tc, os.Getenv("ORCHESTRATOR_BRIDGE_CELL"), worker.Options{WorkerStopTimeout: time.Second})
	execution.Register(w, &execution.Activities{Store: store})
	if e = w.Start(); e != nil {
		t.Fatal(e)
	}
	defer w.Stop()
	fmt.Println("BRIDGE_READY")
	<-ctx.Done()
}

type ownedWorkerProcess struct {
	committed chan struct{}
	stop      func()
}

func startWorkerProcess(t *testing.T, ctx context.Context, dsn, cell, address string, gate bool) *ownedWorkerProcess {
	t.Helper()
	flag := "0"
	if gate {
		flag = "1"
	}
	return startWorkerProcessWithGate(t, ctx, dsn, cell, address, flag)
}
func startWorkerProcessWithGate(t *testing.T, ctx context.Context, dsn, cell, address, flag string) *ownedWorkerProcess {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestBridgeWorkerProcess$", "-test.v")
	cmd.Env = append(os.Environ(), "ORCHESTRATOR_BRIDGE_CHILD=1", "ORCHESTRATOR_BRIDGE_DSN="+dsn, "ORCHESTRATOR_BRIDGE_CELL="+cell, "ORCHESTRATOR_BRIDGE_TEMPORAL="+address, "ORCHESTRATOR_BRIDGE_GATE="+flag, "GOMAXPROCS=2")
	stdout, e := cmd.StdoutPipe()
	if e != nil {
		t.Fatal(e)
	}
	cmd.Stderr = io.Discard
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	ready := make(chan struct{})
	committed := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			switch scanner.Text() {
			case "BRIDGE_READY":
				close(ready)
			case "BRIDGE_COMMITTED":
				close(committed)
			}
		}
		finished <- cmd.Wait()
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			if e := cmd.Process.Kill(); e != nil && e != os.ErrProcessDone {
				t.Error(e)
			}
			select {
			case <-finished:
			case <-time.After(5 * time.Second):
				t.Error("owned worker process failed to exit")
			}
			t.Logf("owned worker PID %d SIGKILL and exit witnessed", cmd.Process.Pid)
		})
	}
	t.Cleanup(stop)
	select {
	case <-ready:
	case e := <-finished:
		t.Fatal("worker exited before ready", e)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	t.Logf("owned worker PID %d ready", cmd.Process.Pid)
	return &ownedWorkerProcess{committed: committed, stop: stop}
}

// Commit the final decision of the first16-step batch, then withhold its activity
// response. The parent kills this exact process and a replacement replays it.
type rolloverCommitBarrier struct {
	*Store
	reached chan struct{}
	once    sync.Once
}

func (s *rolloverCommitBarrier) RecordDecision(ctx context.Context, in program.Input, out program.Output) (program.Output, error) {
	recorded, e := s.Store.RecordDecision(ctx, in, out)
	if e != nil {
		return recorded, e
	}
	if in.Cursor == 15 {
		s.once.Do(func() { close(s.reached) })
		<-ctx.Done()
		return recorded, ctx.Err()
	}
	return recorded, nil
}
