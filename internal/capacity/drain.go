package capacity

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"sync"
	"sync/atomic"
)

// Drain bounds claim attempts and concurrent starts. Each call retains its own
// lease, deadline and acknowledgment; no claimed item waits in a local queue.
func Drain(ctx context.Context, once func(context.Context) error) (int, error) {
	var attempted, completed atomic.Int32
	var mu sync.Mutex
	var failures []error
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				if attempted.Add(1) > 32 {
					return
				}
				err := once(ctx)
				if errors.Is(err, core.ErrNotFound) {
					return
				}
				if err != nil {
					mu.Lock()
					failures = append(failures, err)
					mu.Unlock()
					return
				}
				completed.Add(1)
			}
		}()
	}
	wg.Wait()
	return int(completed.Load()), errors.Join(failures...)
}
