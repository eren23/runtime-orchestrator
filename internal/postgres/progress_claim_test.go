package postgres

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// Intent: a step runs one time when the Execute request of the read that won the execution claim is lost.
// Fault: in a load test a read wrote the claim, and its deadline ended before its Execute reached the runner.
// Each later read saw the state `executing` and only asked for the result, so the step failed at its window.
// The test loses the first Execute before the runner sees it, or loses only the reply after the runner saw it.
// Witness: the test runner counts the Execute requests and the program launches.
// Verdict: the step completes in both cases, and the program starts one time. A lost request needs one
// more Execute, which the runner accepts because it has no record. A lost reply needs no more Execute,
// also when the next read sees the program still running.
// A fence after a lost request stops the step: no read sends Execute again, and the program never starts.
// A pause does not stop it, because the step has its reservation.
// A claim that is released between the read of the attempt and the GetResult also stops the second Execute.
// This test needs PostgreSQL only.
func TestProgressStepRunsOnceWhenTheExecuteOfTheClaimIsLost(t *testing.T) {
	for _, c := range []struct {
		name     string
		lose     func(*progressProvider)
		executes int32
		delay    time.Duration
		stop     string // set on the experiment after the lost Execute
		release  bool   // release the claim before each GetResult
	}{
		{"request", func(p *progressProvider) { p.loseRequest.Store(true) }, 2, 0, "", false},
		{"reply", func(p *progressProvider) { p.loseReply.Store(true) }, 1, time.Second, "", false},
		{"request then fence", func(p *progressProvider) { p.loseRequest.Store(true) }, 1, 0, "fenced=true", false},
		{"request then pause", func(p *progressProvider) { p.loseRequest.Store(true) }, 2, 0, "pause", false},
		{"request then release", func(p *progressProvider) { p.loseRequest.Store(true) }, 1, 0, "", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, _ := database(t)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			p := &progressProvider{t: t, launch: progressLauncher{started: make(chan struct{}), delay: c.delay}}
			c.lose(p)
			cfg := progressConfig(p)
			if err := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, bytes.Repeat([]byte("k"), 32), true); err != nil {
				t.Fatal(err)
			}
			k := core.Scope{OrganizationID: "org", ExperimentID: "lost-" + strings.ReplaceAll(c.name, " ", "-")}
			if _, err := s.Create(ctx, k, core.Budget{Micros: 100}); err != nil {
				t.Fatal(err)
			}
			a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}})
			if _, err := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); err != nil {
				t.Fatal(err)
			}
			next, err := s.NextInput(ctx, a)
			if err != nil {
				t.Fatal(err)
			}
			if c.release {
				p.beforeGetResult = func() {
					if _, err := s.pool.Exec(ctx, `UPDATE runtime_attempts SET released=true WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID); err != nil {
						t.Error(err)
					}
				}
			}
			stopping, stopped := c.stop != "" || c.release, c.release
			for {
				_, progress, err := s.RemoteStepProgress(ctx, a, next.Input)
				if stopped && (err != nil || progress.State == runtimewire.Failed) {
					break
				}
				if c.stop == "pause" && stopping && p.executes.Load() == 1 {
					pauseRun(t, s, k, pausePatch)
					stopping = false
				}
				if stopping && !stopped && p.executes.Load() == 1 {
					if _, err = s.pool.Exec(ctx, `UPDATE experiments SET `+c.stop+`,revision=revision+1 WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID); err != nil {
						t.Fatal(err)
					}
					stopped = true
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				if progress.State == runtimewire.Failed {
					t.Fatal("the step failed after its Execute was lost", p.executes.Load(), p.getResults.Load(), p.launch.calls.Load())
				}
				if progress.State == runtimewire.Completed {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			launches := int32(1)
			if stopping {
				launches = 0
			}
			if p.launch.calls.Load() != launches || p.creates.Load() != 1 || p.executes.Load() != c.executes {
				t.Fatal("launches, creates and Execute requests", p.launch.calls.Load(), p.creates.Load(), p.executes.Load())
			}
		})
	}
}
