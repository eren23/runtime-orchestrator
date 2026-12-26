package runtimewire

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"time"
)

type GatewayRequest struct {
	ProgressVersion            int        `json:",omitempty"`
	Deadline                   *time.Time `json:",omitempty"`
	Scope                      core.Scope
	Agent, Action, Key, Digest string
	Revision                   uint64
	Proposal                   program.Gateway
}
type GatewayResult struct {
	Key, Digest, ResponseDigest string
	Response                    []byte
	Usage                       core.Budget
}
type GatewayTransport interface {
	Invoke(context.Context, GatewayRequest) (GatewayResult, error)
	Lookup(context.Context, GatewayRequest) (GatewayResult, error)
}
type GatewayConfig struct {
	DeadlineSeconds     int    `json:",omitempty"`
	ConfigurationDigest string `json:",omitempty"`
	ProgressVersion     int    `json:",omitempty"`
	ID, Revision        string
	Organizations       []string
	Maximum             core.Budget
	Transport           GatewayTransport
	Reconcile           bool
}
