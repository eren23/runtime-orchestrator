// Package runner is sandbox-side code. Only cmd/runner links its process launcher.
package runner

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type Launcher interface {
	Run(context.Context, []byte, int) ([]byte, error)
}
type Server struct {
	dir             string
	binding         runtimewire.Binding
	key             []byte
	launch          Launcher
	quota           int64
	discoveryDigest string
	// pool is a runner of an idle pool pod: its binding has no organization until Bind.
	pool bool
	// warm is a pool runner that binds again for each step of the agent of its first Bind. endLeftovers ends the
	// processes that the step before left, before each rebind.
	warm         bool
	endLeftovers func() error
	mu           sync.Mutex
	cancel       context.CancelFunc
}
type record struct {
	Request runtimewire.ExecuteRequest
	Result  runtimewire.Result
}

func New(dir string, b runtimewire.Binding, key []byte, l Launcher, quota int64) (*Server, error) {
	if len(key) < 32 || l == nil || quota < runtimewire.MaxEnvelope*2 || b.Attempt == "" || b.UID == "" {
		return nil, core.ErrInvalid
	}
	if e := os.MkdirAll(dir, 0700); e != nil {
		return nil, e
	}
	identityPath := filepath.Join(dir, "identity.json")
	raw, e := os.ReadFile(identityPath)
	if errors.Is(e, os.ErrNotExist) {
		// A supplied old incarnation never initializes an empty replacement store.
		if b.Incarnation != "" {
			return nil, core.ErrConflict
		}
		nonce := make([]byte, 32)
		if _, e = rand.Read(nonce); e != nil {
			return nil, e
		}
		b.Incarnation = hex.EncodeToString(nonce)
		raw, _ = json.Marshal(b)
		f, e := os.OpenFile(identityPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if e != nil {
			return nil, e
		}
		_, e = f.Write(raw)
		if e == nil {
			e = f.Sync()
		}
		f.Close()
		if e != nil {
			return nil, e
		}
		d, e := os.Open(dir)
		if e != nil {
			return nil, e
		}
		e = d.Sync()
		d.Close()
		if e != nil {
			return nil, e
		}
	} else {
		if e != nil {
			return nil, e
		}
		var prior runtimewire.Binding
		if json.Unmarshal(raw, &prior) != nil {
			return nil, core.ErrInvalid
		}
		if b.Incarnation == "" {
			b.Incarnation = prior.Incarnation
		}
		if prior != b {
			return nil, core.ErrConflict
		}
	}
	return &Server{dir: dir, binding: b, key: bytes.Clone(key), launch: l, quota: quota, pool: b.Organization == ""}, nil
}
func (s *Server) save(r record) error {
	b, e := json.Marshal(r)
	if e != nil || int64(len(b)) > s.quota/2 {
		return core.ErrExhausted
	}
	return replaceFile(s.dir, "record.json", b)
}

// replaceFile writes name in dir with a temporary file, a rename and a directory sync.
func replaceFile(dir, name string, b []byte) error {
	f, e := os.CreateTemp(dir, ".record-")
	if e != nil {
		return e
	}
	temp := f.Name()
	defer os.Remove(temp)
	if e = f.Chmod(0600); e == nil {
		_, e = f.Write(b)
	}
	if e == nil {
		e = f.Sync()
	}
	ce := f.Close()
	if e == nil {
		e = ce
	}
	if e != nil {
		return e
	}
	if e = os.Rename(temp, filepath.Join(dir, name)); e != nil {
		return e
	}
	return syncDir(dir)
}
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "denied", 403)
		return
	}
	op := strings.TrimPrefix(r.URL.Path, "/v1/")
	if op != "Execute" && op != "GetResult" && op != "Cancel" && op != "Collect" && op != "Discover" && op != "Bind" {
		http.Error(w, "denied", 403)
		return
	}
	b, e := io.ReadAll(io.LimitReader(r.Body, runtimewire.MaxEnvelopeV2+1))
	expires := r.Header.Get("X-Attempt-Expires")
	exp, ee := time.Parse(time.RFC3339Nano, expires)
	if e != nil || len(b) > runtimewire.MaxEnvelopeV2 || ee != nil || !time.Now().Before(exp) || exp.After(time.Now().Add(time.Minute)) || !hmac.Equal([]byte(r.Header.Get("Authorization")), []byte("Attempt "+runtimewire.Signature(s.key, op, b, expires))) {
		http.Error(w, "denied", 403)
		return
	}
	if op == "Bind" {
		s.bind(w, b)
		return
	}
	// Bind changes the binding one time. Each request reads it under the lock.
	s.mu.Lock()
	binding, digest := s.binding, s.discoveryDigest
	s.mu.Unlock()
	if op == "Discover" {
		var req runtimewire.DiscoveryRequest
		d := json.NewDecoder(bytes.NewReader(b))
		d.DisallowUnknownFields()
		expected := binding
		expected.Incarnation = ""
		expected.BootID = ""
		if len(b) > runtimewire.MaxEnvelope || d.Decode(&req) != nil || d.Decode(new(any)) != io.EOF || req.Binding != expected || digest == "" || req.Digest != digest {
			http.Error(w, "denied", 403)
			return
		}
		json.NewEncoder(w).Encode(runtimewire.DiscoveryRequest{Binding: binding, Digest: digest})
		return
	}
	var req runtimewire.ExecuteRequest
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	// An unbound pool runner has the pod ID as its digest. No input has that digest, so it starts no program.
	if d.Decode(&req) != nil || (req.ProgressVersion != 0 && req.ProgressVersion != 1) || req.Binding != binding || (digest != "" && req.Digest != digest) || req.OutputLimit <= 0 || req.OutputLimit > runtimewire.OutputLimit(req.StepVersion) || len(req.Input) > runtimewire.InputLimit(req.StepVersion) || (req.StepVersion != 0 && req.StepVersion != 2) || len(b) > runtimewire.EnvelopeLimit(req.StepVersion) || program.Digest(req.Input) != req.Digest {
		http.Error(w, "denied", 403)
		return
	}
	if req.StepVersion == 2 {
		in, _, err := inputbundle.DecodeStepV2(req.Input)
		if err != nil || in.Scope.OrganizationID != req.Binding.Organization || in.Scope.ExperimentID != req.Binding.Run || in.AgentID != req.Binding.Agent {
			http.Error(w, "denied", 403)
			return
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var saved record
	raw, e := os.ReadFile(filepath.Join(s.dir, "record.json"))
	exists := e == nil
	if e != nil && !errors.Is(e, os.ErrNotExist) {
		http.Error(w, "unavailable", 503)
		return
	}
	if exists {
		if json.Unmarshal(raw, &saved) != nil {
			http.Error(w, "unavailable", 503)
			return
		}
		expected, _ := json.Marshal(saved.Request)
		given, _ := json.Marshal(req)
		if !bytes.Equal(expected, given) {
			http.Error(w, "conflict", 409)
			return
		}
	}
	if !exists {
		saved = record{Request: req, Result: runtimewire.Result{StepVersion: req.StepVersion, ProgressVersion: req.ProgressVersion, Binding: req.Binding, Digest: req.Digest, State: "unknown"}}
	}
	if op == "Cancel" && s.cancel != nil {
		s.cancel()
	}
	if (op == "Execute" || op == "Cancel") && !exists {
		// Separate immutable admission tombstone survives loss of the result record.
		// O_EXCL also serializes overlapping server instances on the same store.
		tombstone := filepath.Join(s.dir, "admitted.json")
		admission, err := os.OpenFile(tombstone, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if errors.Is(err, os.ErrExist) {
			prior, readErr := os.ReadFile(tombstone)
			expected, _ := json.Marshal(req)
			if readErr != nil || !bytes.Equal(prior, expected) {
				http.Error(w, "admission unknown", 409)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(saved.Result)
			return
		}
		if err != nil {
			http.Error(w, "storage unavailable", 503)
			return
		}
		admissionBytes, _ := json.Marshal(req)
		_, err = admission.Write(admissionBytes)
		if err == nil {
			err = admission.Sync()
		}
		admission.Close()
		if err != nil {
			http.Error(w, "admission unknown", 503)
			return
		}
		directory, err := os.Open(s.dir)
		if err != nil {
			http.Error(w, "storage unavailable", 503)
			return
		}
		err = directory.Sync()
		directory.Close()
		if err != nil {
			http.Error(w, "admission unknown", 503)
			return
		}

		// A cancel-first admission is a durable fence, even if the process never ran.
		// Retain the exact request and the separate tombstone before acknowledging it.
		if op == "Cancel" {
			if e = s.save(saved); e != nil {
				http.Error(w, "cancel persistence unknown", 503)
				return
			}
			exists = true
		}
	}
	if op == "Execute" && !exists {
		if !time.Now().Before(req.Deadline) || req.Deadline.After(time.Now().Add(5*time.Minute)) {
			http.Error(w, "expired", 403)
			return
		}
		saved.Result.State = "accepted"
		capacity, _ := json.Marshal(saved)
		if int64(len(capacity)+req.OutputLimit*2+2048) > s.quota/2 {
			http.Error(w, "storage quota", 503)
			return
		}
		if e = s.save(saved); e != nil {
			http.Error(w, "storage unavailable", 503)
			return
		}
		ctx, cancel := context.WithDeadline(context.Background(), req.Deadline)
		s.cancel = cancel
		if req.ProgressVersion == 1 {
			go s.finishProgress(ctx, cancel, saved)
			saved.Result.State = "running"
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(saved.Result)
			return
		}
		s.mu.Unlock()
		output, runErr := s.launch.Run(ctx, req.Input, req.OutputLimit)
		cancel()
		s.mu.Lock()
		s.cancel = nil
		saved.finish(output, runErr == nil)
		if e = s.save(saved); e != nil {
			http.Error(w, "result unknown", 503)
			return
		}
	}
	// accepted after a restart is ambiguous, never permission to launch again.
	if saved.Result.State == "accepted" {
		saved.Result.State = "unknown"
		if req.ProgressVersion == 1 && s.cancel != nil {
			saved.Result.State = "running"
		}
	}
	// Cancel acknowledges fencing only, never claims provider termination.
	if op == "Cancel" && saved.Result.State != "completed" {
		saved.Result.State = "unknown"
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(saved.Result)
}

// Identity is published only through the trusted provider startup channel.
func (s *Server) Identity() runtimewire.Binding {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.binding
}

// bind gives an idle pool runner the binding and the input digest of one attempt. The file bound.json keeps the first
// binding (O_EXCL), also over a restart on the same store. The same request again gets the same reply. Another binding
// gets 409. The Sandbox UID, the pod UID, the incarnation and the boot ID do not change.
func (s *Server) bind(w http.ResponseWriter, b []byte) {
	var req runtimewire.DiscoveryRequest
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.pool || len(b) > runtimewire.MaxEnvelope || d.Decode(&req) != nil || d.Decode(new(any)) != io.EOF || req.Binding.Organization == "" || req.Binding.Run == "" || req.Binding.Agent == "" || req.Binding.Attempt == "" || req.Binding.UID != s.binding.UID || req.Binding.PhysicalUID != s.binding.PhysicalUID || req.Binding.Incarnation != "" || req.Binding.BootID != "" || len(req.Digest) != 64 {
		http.Error(w, "denied", 403)
		return
	}
	path := filepath.Join(s.dir, "bound.json")
	f, e := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if errors.Is(e, os.ErrExist) {
		prior, e := os.ReadFile(path)
		if e != nil {
			http.Error(w, "conflict", 409)
			return
		}
		if !bytes.Equal(prior, b) {
			if !s.warm {
				http.Error(w, "conflict", 409)
				return
			}
			if e = s.rebind(prior, req, b); e != nil {
				if errors.Is(e, core.ErrConflict) {
					http.Error(w, "conflict", 409)
				} else {
					http.Error(w, "bind unknown", 503)
				}
				return
			}
		}
	} else if e != nil {
		http.Error(w, "storage unavailable", 503)
		return
	} else {
		_, e = f.Write(b)
		if e == nil {
			e = f.Sync()
		}
		f.Close()
		if e == nil {
			e = syncDir(s.dir)
		}
		if e != nil {
			// The file can hold the binding. A new Bind with the same request reads it.
			http.Error(w, "bind unknown", 503)
			return
		}
	}
	bound := req.Binding
	bound.Incarnation, bound.BootID = s.binding.Incarnation, s.binding.BootID
	s.binding, s.discoveryDigest = bound, req.Digest
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(runtimewire.DiscoveryRequest{Binding: s.binding, Digest: s.discoveryDigest})
}

// rebind moves a warm runner to the next step of the agent of its first Bind. The step before must have a final
// record and no running program. Each process that the step before left ends first. A file done-<digest of the attempt>
// marks each attempt that had the binding, so a Bind back to an earlier step gets 409 and that step never runs again.
// The new bound.json is durable before the records of the step before go away. A crash between the two leaves an old
// record, so an Execute of the new step gets 409 and starts no program.
func (s *Server) rebind(prior []byte, req runtimewire.DiscoveryRequest, b []byte) error {
	var current runtimewire.DiscoveryRequest
	var saved record
	raw, e := os.ReadFile(filepath.Join(s.dir, "record.json"))
	if json.Unmarshal(prior, &current) != nil || e != nil || json.Unmarshal(raw, &saved) != nil {
		return core.ErrConflict
	}
	c, n := current.Binding, req.Binding
	done := func(attempt string) string { return filepath.Join(s.dir, "done-"+program.Digest([]byte(attempt))) }
	if _, e = os.Stat(done(n.Attempt)); !errors.Is(e, os.ErrNotExist) {
		return core.ErrConflict
	}
	if c.Organization != n.Organization || c.Run != n.Run || c.Agent != n.Agent || c.Attempt == n.Attempt || s.cancel != nil || saved.Request.Binding.Attempt != c.Attempt || (saved.Result.State != "completed" && saved.Result.State != "invalid") {
		return core.ErrConflict
	}
	if e = s.endLeftovers(); e != nil {
		return e
	}
	// replaceFile syncs the directory, so the mark is durable before the records go away.
	if e = os.WriteFile(done(c.Attempt), nil, 0600); e != nil {
		return e
	}
	if e = replaceFile(s.dir, "bound.json", b); e != nil {
		return e
	}
	for _, name := range []string{"record.json", "admitted.json"} {
		if e = os.Remove(filepath.Join(s.dir, name)); e != nil && !errors.Is(e, os.ErrNotExist) {
			return e
		}
	}
	return syncDir(s.dir)
}

// KeepWarm is startup-only. It lets a pool runner bind again for each step of one agent. end ends the processes that a
// step left (runnerprocess.EndLeftovers in the pod).
func (s *Server) KeepWarm(end func() error) { s.warm, s.endLeftovers = true, end }

func syncDir(dir string) error {
	d, e := os.Open(dir)
	if e != nil {
		return e
	}
	defer d.Close()
	return d.Sync()
}

// BindDiscovery is startup-only; discovery cannot create admission or execute.
func (s *Server) BindDiscovery(digest string) {
	s.discoveryDigest = digest
	nonce := make([]byte, 32)
	if _, e := rand.Read(nonce); e != nil {
		panic("identity entropy unavailable")
	}
	s.binding.BootID = hex.EncodeToString(nonce)
}
