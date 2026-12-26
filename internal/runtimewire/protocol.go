// Package runtimewire contains bounded transport contracts only. It never launches processes.
package runtimewire

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"io"
	"net/http"
	"time"
)

const MaxEnvelope = 512 << 10

var ErrUnknown = errors.New("external outcome unknown; reconciliation required")

type Binding struct {
	Organization, Run, Agent, Attempt, UID, PhysicalUID, Incarnation string
	BootID                                                           string `json:",omitempty"`
}
type ExecuteRequest struct {
	StepVersion     int `json:",omitempty"`
	ProgressVersion int `json:",omitempty"`
	Binding         Binding
	Digest          string
	Input           []byte
	Deadline        time.Time
	OutputLimit     int
}
type Result struct {
	StepVersion     int `json:",omitempty"`
	ProgressVersion int `json:",omitempty"`
	Binding         Binding
	Digest          string
	State           string
	Output          []byte
	OutputDigest    string
	Usage           core.Budget
}

// Input bytes encode byte supplements, avoiding RawMessage normalization over transport.
func InputBytes(in program.Input) []byte {
	state, event := []byte(in.State), []byte(in.Event.Data)
	in.State = nil
	in.Event.Data = nil
	b, _ := json.Marshal(struct {
		Input        program.Input
		State, Event []byte
	}{in, state, event})
	return b
}
func DecodeInput(b []byte) (program.Input, error) {
	var w struct {
		Input        program.Input
		State, Event []byte
	}
	e := json.Unmarshal(b, &w)
	w.Input.State = w.State
	w.Input.Event.Data = w.Event
	return w.Input, e
}
func OutputBytes(o program.Output) []byte {
	o.Actions = append([]program.Action(nil), o.Actions...)
	state := []byte(o.State)
	o.State = nil
	messages := make([][]byte, len(o.Actions))
	for i := range o.Actions {
		messages[i] = bytes.Clone(o.Actions[i].Message)
		o.Actions[i].Message = nil
	}
	b, _ := json.Marshal(struct {
		Output   program.Output
		State    []byte
		Messages [][]byte
	}{o, state, messages})
	return b
}
func DecodeOutput(b []byte) (program.Output, error) {
	var w struct {
		Output   program.Output
		State    []byte
		Messages [][]byte
	}
	e := json.Unmarshal(b, &w)
	if e == nil && w.Output.Version == 2 {
		d := json.NewDecoder(bytes.NewReader(b))
		d.DisallowUnknownFields()
		if len(b) > program.MaxOutputV2 || d.Decode(&w) != nil || d.Decode(new(any)) != io.EOF || !bytes.Equal(w.Output.State, []byte("null")) || len(w.Messages) != len(w.Output.Actions) || w.State == nil {
			return program.Output{}, core.ErrInvalid
		}
		for i, a := range w.Output.Actions {
			if !bytes.Equal(a.Message, []byte("null")) || (a.Kind == "message") != (w.Messages[i] != nil) {
				return program.Output{}, core.ErrInvalid
			}
		}
	}
	w.Output.State = w.State
	for i := range w.Output.Actions {
		if i < len(w.Messages) {
			w.Output.Actions[i].Message = w.Messages[i]
		}
	}
	return w.Output, e
}
func Signature(key []byte, op string, body []byte, expiry string) string {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(op + "\n" + expiry + "\n"))
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

type Client struct {
	URL  string
	HTTP *http.Client
	Key  []byte
}

func (c Client) Call(ctx context.Context, op string, r ExecuteRequest) (Result, error) {
	var out Result
	b, e := json.Marshal(r)
	if e != nil || len(b) > EnvelopeLimit(r.StepVersion) {
		return out, core.ErrInvalid
	}
	q, e := http.NewRequestWithContext(ctx, "POST", c.URL+"/v1/"+op, bytes.NewReader(b))
	if e != nil {
		return out, e
	}
	expiry := time.Now().Add(30 * time.Second).UTC().Format(time.RFC3339Nano)
	q.Header.Set("Authorization", "Attempt "+Signature(c.Key, op, b, expiry))
	q.Header.Set("X-Attempt-Expires", expiry)
	q.Header.Set("Content-Type", "application/json")
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	copy := *client
	if copy.Timeout <= 0 || copy.Timeout > 5*time.Second {
		copy.Timeout = 5 * time.Second
	}
	copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	ctx, cancel := BoundAuthorityContext(ctx, r.Deadline)
	defer cancel()
	q = q.WithContext(ctx)
	if !FinalSendAllowed(ctx, r.Deadline) {
		return out, core.ErrDenied
	}
	res, e := copy.Do(q)
	if e != nil {
		return out, ErrUnknown
	}
	defer res.Body.Close()
	b, e = io.ReadAll(io.LimitReader(res.Body, int64(EnvelopeLimit(r.StepVersion))+1))
	if e != nil || len(b) > EnvelopeLimit(r.StepVersion) {
		return out, ErrUnknown
	}
	if res.StatusCode != 200 {
		switch res.StatusCode {
		case 400:
			return out, core.ErrInvalid
		case 403:
			return out, core.ErrDenied
		case 409:
			return out, core.ErrConflict
		default:
			return out, ErrUnknown
		}
	}
	if json.Unmarshal(b, &out) != nil || out.Binding != r.Binding || out.Digest != r.Digest || out.ProgressVersion != r.ProgressVersion || out.StepVersion != r.StepVersion {
		return out, core.ErrConflict
	}
	if out.State == "completed" && (len(out.Output) > r.OutputLimit || program.Digest(out.Output) != out.OutputDigest) {
		return out, core.ErrInvalid
	}
	return out, nil
}

// Pool is the tenant-visible immutable admission catalog. Transport addresses and credentials are separate.
type Pool struct {
	StepVersion      int         `json:"step_version,omitempty"`
	ProgressVersion  int         `json:"progress_version,omitempty"`
	ProvisionSeconds int64       `json:"provisioning_seconds,omitempty"`
	ID               string      `json:"pool_id"`
	Revision         string      `json:"pool_revision"`
	ProfileRevision  string      `json:"profile_revision"`
	Image            string      `json:"image"`
	ProviderBinding  string      `json:"provider_binding,omitempty"`
	Admission        string      `json:"admission,omitempty"`
	SettlementMode   string      `json:"settlement_mode,omitempty"`
	Qualification    string      `json:"qualification"`
	FinancialMode    string      `json:"financial_mode"`
	CPU              int64       `json:"cpu_millis"`
	CPULimit         int64       `json:"cpu_limit_millis,omitempty"` // 0 keeps the limit of a pod at CPU
	Memory           int64       `json:"memory_bytes"`
	Seconds          int64       `json:"deadline_seconds"`
	OutputLimit      int         `json:"output_bytes"`
	Maximum          core.Budget `json:"maximum_exposure"`
	// Start "pool" keeps PoolSize ready pods for the steps of the pool. Each pod serves one step.
	// Start "warm" also keeps PoolSize ready pods. The first step of an agent claims one, and the later steps of that
	// agent in the run use the same pod.
	// An empty start or "fresh" creates the pod of each step on its request path.
	Start    string `json:"start,omitempty"`
	PoolSize int    `json:"pool_size,omitempty"`
}
type Placement struct {
	ProvisionDeadline *time.Time `json:",omitempty"`
	Binding           Binding
	Pool              Pool
	InputDigest       string
	Deadline          time.Time
	Credential        []byte
	Pod               string `json:",omitempty"` // the pool pod of the attempt, which also gives the key
	// PodDeadline is the deadline of the pool placement of a warm pod. It limits the time a later step can claim it.
	PodDeadline *time.Time `json:",omitempty"`
}
type Object struct {
	ExecutionStartedAt *time.Time      `json:",omitempty"`
	ExecutionDeadline  *time.Time      `json:",omitempty"`
	ProviderState      json.RawMessage `json:",omitempty"`
	ExecutionIdentity  string          `json:",omitempty"`
	Pending            bool            `json:",omitempty"`
	CleanupComplete    bool            `json:",omitempty"`
	SettlementKind     string          `json:",omitempty"`
	SettlementSource   string          `json:",omitempty"`
	Binding            Binding
	InputDigest        string
	RunnerURL          string
	Terminated         bool
	BillingFinal       bool
	Usage              core.Budget
}

// Create must bind the deterministic attempt name, exact placement, and secret.
// Inspect must reconcile the same identity; Delete must use UID preconditions.
type Provider interface {
	Create(context.Context, Placement) (Object, error)
	Inspect(context.Context, Placement) (Object, error)
	Delete(context.Context, Placement, Object) (Object, error)
}
type PoolConfig struct {
	Pool          Pool
	Organizations []string
	Provider      Provider
	HTTP          *http.Client
	TestOnly      bool
}

// StagedProvider records each dependent dispatch through the coordinator's CAS.
// Inspect remains read-only. Save must complete before any corresponding mutation.
type StagedProvider interface {
	Provider
	Progress(context.Context, Placement, Object, func(Object) error) (Object, error)
	Cleanup(context.Context, Placement, Object, func(Object) error) (Object, error)
}
