// Package integration defines the private durable model boundary. It contains
// neither provider SDKs nor provider-specific request/price strategies.
package integration

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"time"
)

type Limits struct{ Calls, Input, Output, Micros int64 }

func (l Limits) Valid() bool {
	return l.Calls > 0 && l.Calls <= 1000000 && l.Input > 0 && l.Input <= 1000000000 && l.Output > 0 && l.Output <= 1000000000 && l.Micros > 0 && l.Micros <= 1000000000000
}

type Admission struct {
	ConfigDigest   string
	Configuration  []byte
	Limits         Limits
	CountAllowance int64
}
type Usage struct {
	Input, Cached, CacheWrite, Output, Reasoning, Total, Micros int64
	Raw                                                         []byte
}
type Operation struct {
	AuthorityGeneration                                    uint64 `json:"-"`
	State, ProviderID, Status, Disposition, ResponseDigest string
	Result                                                 runtimewire.GatewayResult
	Usage                                                  Usage
	CountAllowance                                         int64
}

// Ledger is implemented by shared PostgreSQL. Begin commits count ownership;
// Dispatch commits generation ownership. Neither ownership can be taken over.
type Ledger interface {
	FreshModelAuthority(context.Context, runtimewire.GatewayRequest, uint64) error
	RejectModel(context.Context, runtimewire.GatewayRequest, Admission, Operation) (Operation, error)
	BeginModel(context.Context, runtimewire.GatewayRequest, Admission) (Operation, bool, error)
	ReadModel(context.Context, runtimewire.GatewayRequest, string) (Operation, error)
	DispatchModel(context.Context, runtimewire.GatewayRequest, Admission, int64, int64, int64) (bool, error)
	BindModelID(context.Context, runtimewire.GatewayRequest, string, string) error
	CompleteModel(context.Context, runtimewire.GatewayRequest, string, Operation) error
}

// AccountingTransport is deliberately separate from useful-work progress. It
// may only reconcile/cancel an already recorded original operation.
type AccountingTransport interface {
	ReconcileAccounting(context.Context, runtimewire.GatewayRequest, bool) (runtimewire.GatewayResult, error)
}

// Bounded metadata used by trusted configuration; no endpoint or credential.
type Binding struct {
	Digest        string
	UsefulTimeout time.Duration
}

func (u Usage) Budget() core.Budget { return core.Budget{Tokens: u.Total, Micros: u.Micros} }
