// Package kubernetes implements the pinned Agent Sandbox v1beta1 REST boundary.
// Contract-tested transport is not physical runtime qualification.
package kubernetes

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

const finalizer = "runtime.local/termination-evidence"

var dns = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

type Config struct {
	PodPolicyVersion                                int `json:",omitempty"`
	Endpoint, Namespace, Token, TokenFile           string
	CA, RunnerCA, RunnerCAKey                       []byte
	RuntimeClass, Architecture, Isolation, Recovery string
	Argv                                            []string
}
type Client struct {
	config     Config
	http       *http.Client
	runnerHTTP *http.Client
	ca         *x509.Certificate
	signer     ed25519.PrivateKey
}
type Owner struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	UID        string `json:"uid"`
	Controller bool   `json:"controller"`
}
type Metadata struct {
	Name              string            `json:"name"`
	Namespace         string            `json:"namespace,omitempty"`
	UID               string            `json:"uid,omitempty"`
	ResourceVersion   string            `json:"resourceVersion,omitempty"`
	Generation        int64             `json:"generation,omitempty"`
	Annotations       map[string]string `json:"annotations,omitempty"`
	OwnerReferences   []Owner           `json:"ownerReferences,omitempty"`
	Finalizers        []string          `json:"finalizers,omitempty"`
	DeletionTimestamp *time.Time        `json:"deletionTimestamp,omitempty"`
}
type Resource struct {
	APIVersion string         `json:"apiVersion,omitempty"`
	Kind       string         `json:"kind,omitempty"`
	Metadata   Metadata       `json:"metadata"`
	Spec       map[string]any `json:"spec,omitempty"`
	Status     struct {
		Selector   string `json:"selector"`
		Phase      string `json:"phase"`
		PodIP      string `json:"podIP"`
		Conditions []struct {
			Type, Status       string
			ObservedGeneration int64 `json:"observedGeneration"`
		} `json:"conditions"`
		ContainerStatuses []struct {
			Name         string `json:"name"`
			ContainerID  string `json:"containerID"`
			RestartCount int    `json:"restartCount"`
			State        struct {
				Running    *json.RawMessage `json:"running"`
				Terminated *struct {
					FinishedAt time.Time `json:"finishedAt"`
				} `json:"terminated"`
			} `json:"state"`
		} `json:"containerStatuses"`
	} `json:"status,omitempty"`
	Data      map[string]string `json:"data,omitempty"`
	Immutable bool              `json:"immutable,omitempty"`
}

// Legacy checkpoint fields remain recognizable so decode can refuse reinterpretation.
type hostObservation struct {
	PodUID, NodeName, NodeUID, ProviderID, MappingSHA256, DeliverySHA256 string
}
type gateReleaseIntent struct{ PodUID, ResourceVersion string }
type stopIntent struct {
	SandboxUID, ResourceVersion string
	PodUID                      string `json:",omitempty"`
}
type terminationObservation struct {
	NodeUID, ProviderID                                                       string `json:",omitempty"`
	PodUID, PodName, PodResourceVersion, ContainerName, ContainerID, NodeName string
	RestartCount                                                              int
	FinishedAt, ObservedAt                                                    time.Time
}
type progress struct {
	Host              *hostObservation   `json:",omitempty"`
	GateRelease       *gateReleaseIntent `json:",omitempty"`
	Stop              *stopIntent        `json:",omitempty"`
	Version           int
	Phase             string
	Sandbox           Metadata
	Pod               Metadata
	Secret            Metadata
	Service           Metadata
	ContainerID       string
	Restarts          int
	Terminated        bool
	FinalizerAttempts int                     `json:",omitempty"`
	Termination       *terminationObservation `json:",omitempty"`
	Pool              *runtimewire.Placement  `json:",omitempty"` // the placement of a pool pod, with no key
	Absent            bool                    `json:",omitempty"` // each object of an idle pool pod is gone
}

func New(c Config) (*Client, error) {
	if c.PodPolicyVersion > 1 {
		return nil, core.ErrInvalid
	}
	return newClient(c)
}

func newClient(c Config) (*Client, error) {
	if c.TokenFile != "" {
		if c.Token != "" || c.TokenFile != "/var/run/secrets/kubernetes.io/serviceaccount/token" {
			return nil, core.ErrInvalid
		}
		token, e := readToken(c.TokenFile)
		if e != nil {
			return nil, e
		}
		c.Token = token
	}

	u, e := url.Parse(c.Endpoint)
	if c.PodPolicyVersion < 0 || c.PodPolicyVersion > 1 || e != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" || !dns.MatchString(c.Namespace) || len(c.Namespace) > 63 || c.Token == "" || strings.ContainsAny(c.Token, "\r\n") || c.RuntimeClass != "gvisor" || c.Architecture != "amd64" || c.Isolation != "gvisor" || c.Recovery != "none" || len(c.Argv) == 0 || len(c.Argv) > 32 || !strings.HasPrefix(c.Argv[0], "/") {
		return nil, core.ErrInvalid
	}
	for _, arg := range c.Argv {
		if len(arg) > 4096 {
			return nil, core.ErrInvalid
		}
	}
	roots := x509.NewCertPool()
	runnerRoots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(c.CA) || !runnerRoots.AppendCertsFromPEM(c.RunnerCA) {
		return nil, core.ErrInvalid
	}
	block, _ := pem.Decode(c.RunnerCA)
	if block == nil {
		return nil, core.ErrInvalid
	}
	ca, e := x509.ParseCertificate(block.Bytes)
	if e != nil || !ca.IsCA || !time.Now().Before(ca.NotAfter) {
		return nil, core.ErrInvalid
	}
	block, _ = pem.Decode(c.RunnerCAKey)
	if block == nil {
		return nil, core.ErrInvalid
	}
	k, e := x509.ParsePKCS8PrivateKey(block.Bytes)
	signer, ok := k.(ed25519.PrivateKey)
	pub, pubOK := ca.PublicKey.(ed25519.PublicKey)
	if e != nil || !ok || !pubOK || !bytes.Equal(signer.Public().(ed25519.PublicKey), pub) {
		return nil, core.ErrInvalid
	}
	transport := func(pool *x509.CertPool, name string) *http.Client {
		return &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }, Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool, ServerName: name}, MaxResponseHeaderBytes: 16384, ResponseHeaderTimeout: 5 * time.Second}}
	}
	return &Client{config: c, http: transport(roots, ""), runnerHTTP: transport(runnerRoots, "runner.internal"), ca: ca, signer: signer}, nil
}
func (c *Client) RunnerHTTP() *http.Client { return c.runnerHTTP }
func (c *Client) path(kind, name string) string {
	prefix := "/api/v1"
	if kind == "sandboxes" {
		prefix = "/apis/agents.x-k8s.io/v1beta1"
	}
	p := prefix + "/namespaces/" + c.config.Namespace + "/" + kind
	if name != "" {
		p += "/" + url.PathEscape(name)
	}
	return p
}
func (c *Client) call(ctx context.Context, method, path string, body any, out any) error {
	var raw []byte
	if body != nil {
		raw, _ = json.Marshal(body)
		if method == "POST" {
			var object map[string]any
			if json.Unmarshal(raw, &object) == nil {
				delete(object, "status")
				raw, _ = json.Marshal(object)
			}
		}
	}
	q, e := http.NewRequestWithContext(ctx, method, c.config.Endpoint+path, bytes.NewReader(raw))
	if e != nil {
		return core.ErrInvalid
	}
	token, e := c.token()
	if e != nil {
		return e
	}
	q.Header.Set("Authorization", "Bearer "+token)
	q.Header.Set("Content-Type", "application/json")
	if method == "PATCH" {
		q.Header.Set("Content-Type", "application/json-patch+json")
	}
	ctx, cancel := runtimewire.BoundAuthorityContext(ctx, time.Time{})
	defer cancel()
	q = q.WithContext(ctx)
	if !runtimewire.FinalSendAllowed(ctx, time.Time{}) {
		return core.ErrDenied
	}
	res, e := c.http.Do(q)
	if e != nil {
		return runtimewire.ErrUnknown
	}
	defer res.Body.Close()
	b, e := io.ReadAll(io.LimitReader(res.Body, 1<<20+1))
	if e != nil || len(b) > 1<<20 {
		return runtimewire.ErrUnknown
	}
	if res.StatusCode == 404 {
		return core.ErrNotFound
	}
	if res.StatusCode == 409 || res.StatusCode == 422 {
		return core.ErrConflict
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return runtimewire.ErrUnknown
	}
	if out != nil && json.Unmarshal(b, out) != nil {
		return runtimewire.ErrUnknown
	}
	return nil
}
func (c *Client) token() (string, error) {
	if c.config.TokenFile == "" {
		return c.config.Token, nil
	}
	return readToken(c.config.TokenFile)
}
func (c *Client) get(ctx context.Context, kind, name string) (Resource, error) {
	var r Resource
	e := c.call(ctx, "GET", c.path(kind, name), nil, &r)
	return r, e
}
func name(p runtimewire.Placement) string { return "rt-" + p.Binding.Attempt[:48] }
func valid(p runtimewire.Placement) bool {
	return len(p.Binding.Attempt) == 64 && len(p.InputDigest) == 64 && len(p.Credential) >= 32 && regexp.MustCompile(`^[a-zA-Z0-9./:_-]+@sha256:[0-9a-f]{64}$`).MatchString(p.Pool.Image) && p.Pool.ResourcesValid() && p.Pool.ProfileValid()
}
func decode(o runtimewire.Object) (progress, error) {
	var s progress
	if len(o.ProviderState) == 0 {
		return s, nil
	}
	if json.Unmarshal(o.ProviderState, &s) != nil || s.Version != 1 {
		return s, core.ErrInvalid
	}
	if s.Host != nil || s.GateRelease != nil || s.Stop != nil {
		return s, core.ErrDenied
	}
	return s, nil
}

// target is the placement that made the Kubernetes objects. A claimed pool pod keeps the placement of its pool. Its key
// is the key of the attempt, because the store takes the attempt key from the pod ID.
func target(p runtimewire.Placement, s progress) (runtimewire.Placement, error) {
	if s.Pool == nil {
		if p.Pod != "" {
			return p, core.ErrConflict
		}
		return p, nil
	}
	k := *s.Pool
	k.Credential = p.Credential
	if !k.Idle() || k.Pool != p.Pool || (k.Binding.Attempt != p.Binding.Attempt && k.Binding.Attempt != p.Pod) {
		return p, core.ErrConflict
	}
	return k, nil
}

// stale tells if the saved object of a claimed pod names its pool or an earlier step of the same agent, so the attempt
// must bind the pod first. Only a pod of a pool with start "warm" moves from one step to the next. An object of another
// organization, run or agent is a conflict.
func stale(p runtimewire.Placement, o runtimewire.Object) (bool, error) {
	b := o.Binding
	if p.Pod == "" || b.Attempt == p.Binding.Attempt {
		return false, nil
	}
	if b.Organization != "" && (p.Pool.Start != "warm" || b.Organization != p.Binding.Organization || b.Run != p.Binding.Run || b.Agent != p.Binding.Agent) {
		return false, core.ErrConflict
	}
	return true, nil
}

// rebound gives a pool pod object the binding and the input digest of the attempt of p. The Sandbox, the pod, the
// container and the runner incarnation stay the same.
func rebound(p runtimewire.Placement, o runtimewire.Object) runtimewire.Object {
	b := p.Binding
	b.UID, b.PhysicalUID, b.Incarnation, b.BootID = o.Binding.UID, o.Binding.PhysicalUID, o.Binding.Incarnation, o.Binding.BootID
	o.Binding, o.InputDigest = b, p.InputDigest
	return o
}
func checkpoint(o *runtimewire.Object, s progress, save func(runtimewire.Object) error) error {
	o.ProviderState, _ = json.Marshal(s)
	return save(*o)
}
func (c *Client) Create(ctx context.Context, p runtimewire.Placement) (runtimewire.Object, error) {
	return runtimewire.Object{}, core.ErrDenied
} // coordinator must use durable Progress
func (c *Client) Progress(ctx context.Context, p runtimewire.Placement, o runtimewire.Object, save func(runtimewire.Object) error) (runtimewire.Object, error) {
	if !valid(p) || (p.Pool.ProviderBinding != "" && p.Pool.ProviderBinding != c.ConfigurationDigest()) {
		return o, core.ErrInvalid
	}
	s, e := decode(o)
	if e != nil {
		return o, e
	}
	if s.Version == 0 {
		if p.Pod != "" {
			return o, core.ErrConflict
		}
		s = progress{Version: 1, Phase: "sandbox_dispatched"}
		if p.Idle() {
			pool := p
			pool.Credential = nil
			s.Pool = &pool
		}
		o.Binding = p.Binding
		o.InputDigest = p.InputDigest
		o.Pending = true
		if e = checkpoint(&o, s, save); e != nil {
			return o, e
		}
		var r Resource
		if e = c.call(ctx, "POST", c.path("sandboxes", ""), c.sandbox(p), &r); e != nil {
			return o, e
		}
	}
	k, e := target(p, s)
	if e != nil {
		return o, e
	}
	// The first call after a claim saves the binding of the attempt before Bind goes out. A lost reply leaves the phase
	// bind_dispatched, and the next call sends the same Bind again. A pool runner keeps the first binding only. A warm
	// runner takes the next step of the same agent after the step before ended.
	again, e := stale(p, o)
	if e != nil {
		return o, e
	}
	if s.Phase == "ready" && again {
		o = rebound(p, o)
		s.Phase, o.Pending = "bind_dispatched", true
		if e = checkpoint(&o, s, save); e != nil {
			return o, e
		}
	}
	if s.Phase == "bind_dispatched" {
		b := o.Binding
		b.Incarnation, b.BootID = "", ""
		got, e := (runtimewire.Client{URL: o.RunnerURL, HTTP: c.runnerHTTP, Key: p.Credential}).Bind(ctx, b, p.InputDigest)
		if e != nil {
			return o, e
		}
		if got != o.Binding {
			return o, core.ErrConflict
		}
	}
	sandbox, e := c.get(ctx, "sandboxes", name(k))
	if e != nil {
		return o, e
	}
	if !c.matches(k, sandbox) || sandbox.Metadata.DeletionTimestamp != nil {
		return o, core.ErrConflict
	}
	if s.Sandbox.UID != "" && (s.Sandbox.UID != sandbox.Metadata.UID || s.Sandbox.Generation != sandbox.Metadata.Generation) {
		return o, core.ErrConflict
	}
	if s.Phase == "sandbox_dispatched" {
		s.Sandbox = sandbox.Metadata
		s.Phase = "secret_dispatched"
		o.Binding.UID = sandbox.Metadata.UID
		if e = checkpoint(&o, s, save); e != nil {
			return o, e
		}
		secret, e := c.secret(k, sandbox.Metadata)
		if e != nil {
			return o, e
		}
		var r Resource
		if e = c.call(ctx, "POST", c.path("secrets", ""), secret, &r); e != nil {
			return o, e
		}
	}
	secret, e := c.get(ctx, "secrets", name(k))
	if e != nil {
		return o, e
	}
	expected, e := c.secret(k, sandbox.Metadata)
	if e != nil {
		return o, e
	}
	if !secret.Immutable || !owned(secret.Metadata, sandbox.Metadata, "Sandbox") || !equal(secret.Data, expected.Data) {
		return o, core.ErrConflict
	}
	if s.Secret.UID != "" && s.Secret.UID != secret.Metadata.UID {
		return o, core.ErrConflict
	}
	s.Secret = secret.Metadata
	s.Sandbox = sandbox.Metadata
	observed, e := c.observe(ctx, p, sandbox, s)
	if e != nil {
		return o, e
	}
	if observed.Pending {
		if e = save(observed); e != nil {
			return observed, e
		}
		return observed, nil
	}
	next, _ := decode(observed)
	if s.Phase == "secret_dispatched" || s.Phase == "finalizer_rejected" {
		if s.FinalizerAttempts >= 3 {
			return observed, runtimewire.ErrUnknown
		}
		next.FinalizerAttempts = s.FinalizerAttempts + 1
		next.Phase = "finalizer_dispatched"
		observed.Pending = true
		if e = checkpoint(&observed, next, save); e != nil {
			return observed, e
		}
		finals := append([]string{}, next.Pod.Finalizers...)
		found := false
		for _, f := range finals {
			if f == finalizer {
				found = true
			}
		}
		if !found {
			finals = append(finals, finalizer)
			patch := []any{map[string]any{"op": "test", "path": "/metadata/uid", "value": next.Pod.UID}, map[string]any{"op": "test", "path": "/metadata/resourceVersion", "value": next.Pod.ResourceVersion}, map[string]any{"op": "add", "path": "/metadata/finalizers", "value": finals}}
			if e = c.call(ctx, "PATCH", c.path("pods", next.Pod.Name), patch, nil); e != nil {
				// Only a definitive API rejection permits another durably numbered operation.
				// A lost reply (including a crash before this checkpoint) stays fenced.
				if errors.Is(e, core.ErrConflict) {
					next.Phase = "finalizer_rejected"
					if saveErr := checkpoint(&observed, next, save); saveErr != nil {
						return observed, saveErr
					}
					// The rejection is a known result with no effect on the pod. The object stays pending.
					// The next call sends the next numbered operation. An error here stops the step in the
					// store, and then no caller can send that operation.
					return observed, nil
				}
				return observed, e
			}
		}
	}
	verified, e := c.get(ctx, "pods", next.Pod.Name)
	if e != nil || verified.Metadata.UID != next.Pod.UID {
		return observed, core.ErrConflict
	}
	found := false
	for _, f := range verified.Metadata.Finalizers {
		if f == finalizer {
			found = true
		}
	}
	if !found {
		return observed, runtimewire.ErrUnknown
	}
	next.Pod = verified.Metadata
	if s.Phase == "ready" {
		if o.Binding != observed.Binding || o.ExecutionIdentity != observed.ExecutionIdentity {
			return o, core.ErrConflict
		}
		return observed, nil
	}
	next.Phase = "ready"
	observed.Pending = false
	e = checkpoint(&observed, next, save)
	return observed, e
}
func (c *Client) Inspect(ctx context.Context, p runtimewire.Placement) (runtimewire.Object, error) {
	return c.inspect(ctx, p, nil)
}

// InspectOriginal is Inspect for a saved object. A claimed pool pod keeps the Kubernetes names of its pool placement.
func (c *Client) InspectOriginal(ctx context.Context, p runtimewire.Placement, o runtimewire.Object) (runtimewire.Object, error) {
	s, e := decode(o)
	if e != nil || s.Pool == nil {
		return c.Inspect(ctx, p)
	}
	return c.inspect(ctx, p, s.Pool)
}
func (c *Client) inspect(ctx context.Context, p runtimewire.Placement, pool *runtimewire.Placement) (runtimewire.Object, error) {
	if !valid(p) || (p.Pool.ProviderBinding != "" && p.Pool.ProviderBinding != c.ConfigurationDigest()) {
		return runtimewire.Object{}, core.ErrInvalid
	}
	k, e := target(p, progress{Pool: pool})
	if e != nil {
		return runtimewire.Object{}, e
	}
	r, e := c.get(ctx, "sandboxes", name(k))
	if e != nil {
		return runtimewire.Object{}, e
	}
	if !c.matches(k, r) {
		return runtimewire.Object{}, core.ErrConflict
	}
	secret, e := c.get(ctx, "secrets", name(k))
	if e != nil {
		return runtimewire.Object{}, e
	}
	expected, e := c.secret(k, r.Metadata)
	if e != nil || !secret.Immutable || !owned(secret.Metadata, r.Metadata, "Sandbox") || !equal(secret.Data, expected.Data) {
		return runtimewire.Object{}, core.ErrConflict
	}
	o, e := c.observe(ctx, p, r, progress{Version: 1, Phase: "ready", Sandbox: r.Metadata, Secret: secret.Metadata, Pool: pool})
	if e != nil {
		return o, e
	}
	st, _ := decode(o)
	for _, f := range st.Pod.Finalizers {
		if f == finalizer {
			return o, nil
		}
	}
	return o, runtimewire.ErrUnknown
}
func owned(m, parent Metadata, kind string) bool {
	for _, o := range m.OwnerReferences {
		if o.Controller && o.UID == parent.UID && o.Name == parent.Name && o.Kind == kind && o.APIVersion == "agents.x-k8s.io/v1beta1" {
			return true
		}
	}
	return false
}
func equal(a, b any) bool { x, _ := json.Marshal(a); y, _ := json.Marshal(b); return bytes.Equal(x, y) }
func (c *Client) observe(ctx context.Context, p runtimewire.Placement, sandbox Resource, s progress) (runtimewire.Object, error) {
	var o runtimewire.Object
	k, e := target(p, s)
	if e != nil {
		return o, e
	}
	if !sandboxReady(sandbox) {
		if s.Pod.UID == "" {
			return pendingReadiness(p, sandbox, s), nil
		}
		return o, runtimewire.ErrUnknown
	}
	if sandbox.Status.Selector == "" {
		return o, runtimewire.ErrUnknown
	}
	var candidates struct {
		Items []Resource `json:"items"`
	}
	if e := c.call(ctx, "GET", c.path("pods", "")+"?labelSelector="+url.QueryEscape(sandbox.Status.Selector), nil, &candidates); e != nil {
		return o, e
	}
	pod, e := c.get(ctx, "pods", name(k))
	if e != nil {
		return o, e
	}
	if !owned(pod.Metadata, sandbox.Metadata, "Sandbox") || pod.Metadata.DeletionTimestamp != nil || pod.Metadata.UID == "" {
		return o, core.ErrConflict
	}
	identities := map[string]bool{pod.Metadata.UID: true}
	for _, candidate := range candidates.Items {
		if owned(candidate.Metadata, sandbox.Metadata, "Sandbox") {
			identities[candidate.Metadata.UID] = true
		}
	}
	if len(identities) != 1 {
		return o, core.ErrConflict
	}
	pending, wait, e := c.pendingPod(p, sandbox, s, pod)
	if e != nil {
		return o, e
	}
	if wait {
		return pending, nil
	}
	status := pod.Status.ContainerStatuses[0]
	if status.Name != "runner" || status.ContainerID == "" || status.State.Running == nil {
		return o, runtimewire.ErrUnknown
	}
	if s.Pod.UID != "" && (s.Pod.UID != pod.Metadata.UID || (s.ContainerID != "" && (s.ContainerID != status.ContainerID || s.Restarts != status.RestartCount))) {
		return o, core.ErrConflict
	}
	expectedSpec := c.sandbox(k).Spec["podTemplate"].(map[string]any)["spec"].(map[string]any)
	if !podSubset(expectedSpec, pod.Spec) || !safePod(pod.Spec) {
		return o, core.ErrConflict
	}
	b := p.Binding
	b.UID = sandbox.Metadata.UID
	b.PhysicalUID = pod.Metadata.UID
	endpoint := "https://" + net.JoinHostPort(pod.Status.PodIP, "8080")
	b, e = (runtimewire.Client{URL: endpoint, HTTP: c.runnerHTTP, Key: p.Credential}).Discover(ctx, b, p.InputDigest)
	if e != nil {
		return o, e
	}
	again, e := c.get(ctx, "pods", pod.Metadata.Name)
	if e != nil || again.Metadata.UID != pod.Metadata.UID || !equal(again.Status.ContainerStatuses, pod.Status.ContainerStatuses) {
		return o, core.ErrConflict
	}
	s.Pod = pod.Metadata
	s.ContainerID = status.ContainerID
	s.Restarts = status.RestartCount
	service, e := c.get(ctx, "services", name(k))
	if e == nil {
		if !owned(service.Metadata, sandbox.Metadata, "Sandbox") {
			return o, core.ErrConflict
		}
		s.Service = service.Metadata
	} else if !errors.Is(e, core.ErrNotFound) {
		return o, e
	}
	o = runtimewire.Object{Binding: b, InputDigest: p.InputDigest, RunnerURL: endpoint, ExecutionIdentity: status.ContainerID}
	o.ProviderState, _ = json.Marshal(s)
	return o, nil
}

// podSubset is subset for a pod spec that the API server returned. The server omits hostNetwork, hostPID and
// hostIPC when they are false. Thus an absent field of these three reads as false. Each other field stays exact.
func podSubset(expected any, actual map[string]any) bool {
	spec := map[string]any{"hostNetwork": false, "hostPID": false, "hostIPC": false}
	for k, v := range actual {
		spec[k] = v
	}
	return subset(expected, spec)
}

// subset allows API defaulting while rejecting changes to every authored security field.
func subset(expected, actual any) bool {
	switch x := expected.(type) {
	case map[string]any:
		y, ok := actual.(map[string]any)
		if !ok {
			return false
		}
		for k, v := range x {
			if !subset(v, y[k]) {
				return false
			}
		}
		return true
	case []any:
		y, ok := actual.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i, v := range x {
			if !subset(v, y[i]) {
				return false
			}
		}
		return true
	default:
		return equal(expected, actual)
	}
}

func safePod(spec map[string]any) bool {
	for _, key := range []string{"hostNetwork", "hostPID", "hostIPC", "shareProcessNamespace"} {
		if v, ok := spec[key]; ok && v != false {
			return false
		}
	}
	if spec["automountServiceAccountToken"] != false {
		return false
	}
	if volumes, ok := spec["volumes"].([]any); !ok || len(volumes) != 3 {
		return false
	} else {
		for _, v := range volumes {
			m, ok := v.(map[string]any)
			if !ok || len(m) != 2 {
				return false
			}
			if _, ok = m["emptyDir"]; !ok {
				if _, ok = m["secret"]; !ok {
					return false
				}
			}
		}
	}

	if sc, ok := spec["securityContext"].(map[string]any); ok {
		for _, k := range []string{"fsGroup", "supplementalGroups", "sysctls"} {
			if _, exists := sc[k]; exists {
				return false
			}
		}
	}
	if extras, ok := spec["ephemeralContainers"].([]any); ok && len(extras) > 0 {
		return false
	}
	allowed := map[string]bool{}
	for _, k := range []string{"name", "image", "imagePullPolicy", "command", "args", "securityContext", "resources", "volumeMounts", "env", "ports", "readinessProbe", "terminationMessagePath", "terminationMessagePolicy"} {
		allowed[k] = true
	}
	for _, key := range []string{"containers", "initContainers"} {
		containers, ok := spec[key].([]any)
		if !ok || len(containers) != 1 {
			return false
		}
		for _, entry := range containers {
			c, ok := entry.(map[string]any)
			if !ok {
				return false
			}
			for k := range c {
				if !allowed[k] {
					return false
				}
			}

			sc, ok := c["securityContext"].(map[string]any)
			if !ok || sc["allowPrivilegeEscalation"] != false || sc["readOnlyRootFilesystem"] != true || sc["privileged"] != false {
				return false
			}
			for key := range sc {
				switch key {
				case "runAsUser", "runAsGroup", "runAsNonRoot", "privileged", "allowPrivilegeEscalation", "readOnlyRootFilesystem", "capabilities", "seccompProfile":
				default:
					return false
				}
			}
			caps, ok := sc["capabilities"].(map[string]any)
			if !ok || !equal(caps["drop"], []any{"ALL"}) {
				return false
			}
			adds, ok := caps["add"].([]any)
			if !ok {
				return false
			}
			for _, cap := range adds {
				if key == "initContainers" {
					if cap != "CHOWN" {
						return false
					}
				} else if cap != "SETUID" && cap != "SETGID" && cap != "KILL" && cap != "CHOWN" {
					return false
				}
			}
			mounts, ok := c["volumeMounts"].([]any)
			if !ok {
				return false
			}
			for _, mount := range mounts {
				m, ok := mount.(map[string]any)
				if !ok {
					return false
				}
				for k := range m {
					if k != "name" && k != "mountPath" && k != "subPath" && k != "readOnly" {
						return false
					}
				}
			}
			resources, ok := c["resources"].(map[string]any)
			if !ok {
				return false
			}
			for _, k := range []string{"limits", "requests"} {
				m, ok := resources[k].(map[string]any)
				if !ok || (len(m) != 2 && len(m) != 3) || m["cpu"] == nil || m["memory"] == nil || len(m) == 3 && m["ephemeral-storage"] == nil {
					return false
				}
			}
		}
	}
	return true
}

// ConfigurationDigest freezes routing/trust/profile/entrypoint without persisting
// credentials. A changed provider binding requires a new immutable pool identity.
func (c *Client) ConfigurationDigest() string { return ConfigurationDigest(c.config) }

func ConfigurationDigest(config Config) string {
	config.Token = ""
	config.TokenFile = ""
	config.RunnerCAKey = nil
	raw, _ := json.Marshal(config)
	return program.Digest(raw)
}

// Reopen on every request: kubelet rotates ..data atomically. Never use a
// previously read token on an error, or retry a mutation after an unknown reply.
func readToken(path string) (string, error) {
	f, e := os.Open(path)
	if e != nil {
		return "", core.ErrDenied
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Size() > 16384 {
		return "", core.ErrDenied
	}
	raw, e := io.ReadAll(io.LimitReader(f, 16385))
	if e != nil || len(raw) > 16384 {
		return "", core.ErrDenied
	}
	token := strings.TrimSpace(string(raw))
	if token == "" || strings.ContainsAny(token, "\r\n\t ") {
		return "", core.ErrDenied
	}
	return token, nil
}

func sandboxReady(sandbox Resource) bool {
	for _, cond := range sandbox.Status.Conditions {
		if cond.Type == "Ready" && cond.Status == "True" && cond.ObservedGeneration == sandbox.Metadata.Generation {
			return true
		}
	}
	return false
}
