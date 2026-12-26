package postgres

import (
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

// Existing persistence/fault scenarios use one fixture store and deliberately
// register their injected activities on both queues. Capacity/registration
// isolation is tested separately against the production workers.New matrix.
type schedulingTestWorker struct {
	worker.Worker
	all     []worker.Worker
	started int
}

// newSchedulingTestWorker polls the control queue and the execution queue of the cell.
func newSchedulingTestWorker(c client.Client, cell string, options worker.Options) worker.Worker {
	all := []worker.Worker{worker.New(c, capacity.ControlQueue(cell), options), worker.New(c, capacity.ExecutionQueue(cell), options)}
	return &schedulingTestWorker{Worker: all[0], all: all}
}
func (w *schedulingTestWorker) RegisterWorkflow(f interface{}) {
	for _, x := range w.all {
		x.RegisterWorkflow(f)
	}
}
func (w *schedulingTestWorker) RegisterActivity(a interface{}) {
	for _, x := range w.all {
		x.RegisterActivity(a)
	}
}
func (w *schedulingTestWorker) Start() error {
	for _, x := range w.all {
		if err := x.Start(); err != nil {
			w.Stop()
			return err
		}
		w.started++
	}
	return nil
}
func (w *schedulingTestWorker) Stop() {
	for w.started > 0 {
		w.started--
		w.all[w.started].Stop()
	}
}
