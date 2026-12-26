package runner

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/program"
)

// Only this server's in-memory cancel handle witnesses a live child. Accepted
// records opened by another process remain unknown, even on the same disk.
func (s *Server) finishProgress(ctx context.Context, cancel context.CancelFunc, saved record) {
	output, err := s.launch.Run(ctx, saved.Request.Input, saved.Request.OutputLimit)
	cancelled := ctx.Err() != nil
	cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancel = nil
	saved.finish(output, !cancelled && err == nil)
	// Failed persistence leaves accepted on disk and no live process: unknown.
	_ = s.save(saved)
}

func (saved *record) finish(output []byte, ok bool) {
	saved.Result.State = "invalid"
	if ok && len(output) <= saved.Request.OutputLimit && json.Valid(output) {
		saved.Result.State = "completed"
		saved.Result.Output = output
		saved.Result.OutputDigest = program.Digest(output)
	}
}
