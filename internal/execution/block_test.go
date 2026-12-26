package execution

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"go.temporal.io/sdk/temporal"
	"testing"
)

type blockStore struct {
	RuntimeStore
	err   error
	calls int
}

func (s *blockStore) BlockActivation(context.Context, Activation, string) error {
	s.calls++
	return s.err
}
func TestBlockPermanentRetentionAndTransientFailure(t *testing.T) {
	transient := errors.New("transient storage failure")
	for _, cause := range []error{core.ErrExpired, core.ErrContentUnavailable, transient} {
		s := &blockStore{err: cause}
		err := (&Activities{Store: s}).ExecutionBlock(context.Background(), Activation{})
		var app *temporal.ApplicationError
		permanent := errors.As(err, &app) && app.NonRetryable()
		if permanent == (cause == transient) || !errors.Is(err, cause) || s.calls != 1 {
			t.Fatalf("cause %v permanent %v calls %d", cause, permanent, s.calls)
		}
	}
}
