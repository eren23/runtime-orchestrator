package runtimewire

import (
	"context"
	"time"
)

type authorityDeadlineKey struct{}

// WithAuthorityDeadline transports immutable original bounds, never a callback.
func WithAuthorityDeadline(ctx context.Context, d time.Time) context.Context {
	if prior, ok := ctx.Value(authorityDeadlineKey{}).(time.Time); ok && prior.Before(d) {
		d = prior
	}
	return context.WithValue(ctx, authorityDeadlineKey{}, d)
}

// Cleanup consumes its independently checked surviving authority, not useful D.
// The caller's cancellation/deadline remains binding.
func WithCleanupDeadline(ctx context.Context, d time.Time) context.Context {
	return context.WithValue(ctx, authorityDeadlineKey{}, d)
}

// BoundAuthorityContext clips transport cancellation to the same immutable cap.
// Call before constructing the final request context and final pure time sample.
func BoundAuthorityContext(ctx context.Context, phase time.Time) (context.Context, context.CancelFunc) {
	d, ok := ctx.Value(authorityDeadlineKey{}).(time.Time)
	if !ok {
		return ctx, func() {}
	}
	if !phase.IsZero() && phase.Before(d) {
		d = phase
	}
	return context.WithDeadline(ctx, d)
}

func FinalSendAllowed(ctx context.Context, phase time.Time) bool {
	d, ok := ctx.Value(authorityDeadlineKey{}).(time.Time)
	if !ok {
		return true
	}
	if !phase.IsZero() && phase.Before(d) {
		d = phase
	}
	if caller, ok := ctx.Deadline(); ok && caller.Before(d) {
		d = caller
	}
	if ctx.Err() != nil {
		return false
	}
	return time.Now().Before(d)
}
