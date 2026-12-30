package runtimewire

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"time"
)

// Progress is the opt-in v1 observation contract. Pending is successful activity
// completion, not a retryable failure and never authority to replace an operation.
type ProgressState string

const (
	WaitingCapacity ProgressState = "waiting_capacity"
	Provisioning    ProgressState = "provisioning"
	Running         ProgressState = "running"
	Completed       ProgressState = "completed"
	Failed          ProgressState = "failed"
	Unknown         ProgressState = "unknown"
)

type Progress struct {
	Phase     string    `json:",omitempty"`
	StartedAt time.Time `json:",omitzero"`
	Version   int
	State     ProgressState
	// Deadline is the original durable phase deadline, never a fresh poll timeout.
	Deadline time.Time
	// Operation names the gateway call. The next call of a decision has its own name and its own deadline.
	Operation string `json:",omitempty"`
}

func (p Progress) Validate() error {
	if p.Phase != "" && p.Phase != "provisioning" && p.Phase != "execution" && p.Phase != "gateway" {
		return core.ErrInvalid
	}
	if p.Phase == "execution" && (p.StartedAt.IsZero() || !p.Deadline.After(p.StartedAt) || p.Deadline.After(p.StartedAt.Add(15*time.Second))) {
		return core.ErrInvalid
	}
	if p.Version != 1 {
		return core.ErrInvalid
	}
	switch p.State {
	case Completed, Failed:
		return nil
	case WaitingCapacity, Provisioning, Running, Unknown:
		if !p.Deadline.IsZero() {
			return nil
		}
	}
	return core.ErrInvalid
}

// ProgressError bridges legacy internal dispatch signatures. Only v1 activities
// unwrap it into a successful observation; legacy transports never produce it.
type ProgressError struct{ Progress Progress }

func (e *ProgressError) Error() string { return "operation progress: " + string(e.Progress.State) }

// ProfileValid accepts only progress version 1. An OCI step on progress version 0 is removed.
func (p Pool) ProfileValid() bool {
	return p.ProgressVersion == 1 && p.ProvisionSeconds > 0 && p.ProvisionSeconds <= 60 && p.Seconds > 0 && p.Seconds <= 15
}

// ResourcesValid checks the CPU and the memory of a pod (docs/runtime-profiles.md).
func (p Pool) ResourcesValid() bool {
	return p.CPU > 0 && max(p.CPU, p.CPULimit) <= 4000 && (p.CPULimit == 0 || p.CPULimit >= p.CPU) && p.Memory >= 16<<20 && p.Memory <= 8<<30 && p.Memory%(1<<20) == 0
}

// ExposureSeconds reserves the entire resource lifetime, including the existing
// bounded cleanup observation allowance. Money is still operator-quoted Maximum.
func (p Pool) ExposureSeconds() int64 { return p.ProvisionSeconds + p.Seconds + 30 }

// IdleSeconds is the longest wait of a pool pod for its claim. A pool pod adds it to its pod deadline.
// It is also the longest wait of a warm pod for the next step of its agent.
const IdleSeconds = 120

// WarmSeconds is the life of a pod of a pool with start "warm". One agent of a run keeps the pod for its steps.
// ponytail: a fixed life. Make it a pool setting if runs need warm pods for longer.
const WarmSeconds = 600

// IdleLife is the pod deadline of an idle pool pod in seconds. A claim refuses a pool pod older than IdleSeconds, so
// each claimed step keeps its full exposure.
func (p Pool) IdleLife() int64 {
	life := p.ExposureSeconds() + IdleSeconds
	if p.Start == "warm" {
		life = max(life, WarmSeconds)
	}
	return life
}

// Idle tells if the placement is of an idle pool pod. Such a placement has no run until a claim.
func (p Placement) Idle() bool { return p.Binding.Organization == "" }

// OriginalInspector consumes only the caller's durable provider checkpoint.
// It never adopts missing history or changes provider state during inspection.
type OriginalInspector interface {
	InspectOriginal(context.Context, Placement, Object) (Object, error)
}

func InspectOriginal(ctx context.Context, provider Provider, p Placement, original Object) (Object, error) {
	if inspector, ok := provider.(OriginalInspector); ok {
		return inspector.InspectOriginal(ctx, p, original)
	}
	return provider.Inspect(ctx, p)
}
