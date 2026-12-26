// Package workers defines the complete queue/registration matrix for a process.
package workers

import (
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/coordination"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"time"
)

type Group struct {
	workers []worker.Worker
	started int
}

func (g *Group) Start() error {
	for _, w := range g.workers {
		if err := w.Start(); err != nil {
			g.Stop()
			return err
		}
		g.started++
	}
	return nil
}
func (g *Group) Stop() {
	for g.started > 0 {
		g.started--
		g.workers[g.started].Stop()
	}
}
func fixed(n int) worker.SlotSupplier {
	s, err := worker.NewFixedSizeSlotSupplier(n)
	if err != nil {
		panic(err)
	}
	return s
}
func tuner(activity worker.SlotSupplier) worker.WorkerTuner {
	t, err := worker.NewCompositeTuner(worker.CompositeTunerOptions{WorkflowSlotSupplier: fixed(8), ActivitySlotSupplier: activity, LocalActivitySlotSupplier: fixed(2), NexusSlotSupplier: fixed(1), SessionActivitySlotSupplier: fixed(1)})
	if err != nil {
		panic(err)
	}
	return t
}
func workflows(w worker.Worker) {
	w.RegisterWorkflow(coordination.CommandWorkflow)
	w.RegisterWorkflow(execution.AgentActivationScheduled)
}

// One fixed supplier counts the active tasks and the idle poll reservations of the execution queue.
// Tenant allowances are shared through the execution gate.
func New(c client.Client, cell, role string, slots int, control *coordination.Activities, ledger *execution.Activities, execute *execution.Activities) (*Group, error) {
	g := &Group{}
	makeWorker := func(queue string, tuning worker.WorkerTuner, workflowOnly, disableWorkflow bool) worker.Worker {
		w := worker.New(c, queue, worker.Options{LocalActivityWorkerOnly: workflowOnly, DisableWorkflowWorker: disableWorkflow, Tuner: tuning, MaxConcurrentActivityTaskPollers: 2, WorkerStopTimeout: 10 * time.Second})
		g.workers = append(g.workers, w)
		return w
	}
	switch role {
	case "workflow-worker":
		workflows(makeWorker(capacity.ControlQueue(cell), tuner(fixed(1)), true, false))
	case "execution-worker", "worker":
		if execute == nil || control == nil || ledger == nil {
			return nil, fmt.Errorf("missing execution registrations")
		}
		current := makeWorker(capacity.ExecutionQueue(cell), tuner(fixed(slots)), false, true)
		current.RegisterActivity(execute.ExecutionDispatchScheduled)
		current.RegisterActivity(execute.ExecutionDecideScheduled)
		if role != "worker" {
			return g, nil
		}
		fallthrough
	case "control-worker":
		if control == nil || ledger == nil {
			return nil, fmt.Errorf("missing control registrations")
		}
		w := makeWorker(capacity.ControlQueue(cell), tuner(fixed(2)), false, role != "worker")
		w.RegisterActivity(control.Advance)
		w.RegisterActivity(ledger.ExecutionNext)
		w.RegisterActivity(ledger.ExecutionBlock)
		if role == "worker" {
			workflows(w)
		}
	default:
		return nil, fmt.Errorf("unknown worker role")
	}
	return g, nil
}
