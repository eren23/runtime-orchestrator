// Package runtimetest contains independent loopback wire fixtures, never a runtime provider.
package runtimetest

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/runner"
	kube "github.com/eren23/runtime-orchestrator/internal/runtime/kubernetes"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type Kubernetes struct {
	T                                       *testing.T
	Mu                                      sync.Mutex
	Objects                                 map[string]map[string]any
	Requests                                []string
	Creates, Executes                       int
	GatePatches, StopDeletes                int
	LoseStop, AmbiguousStop                 bool
	BeforeGate, BeforeStop, BeforeDiscovery func() error
	Config                                  kube.Config
	LoseSecret                              bool
	LosePatch                               bool
	LoseRemove                              bool
	ConflictAdds                            int
	AddPatches                              int
	AmbiguousAdd                            bool
	BeforeCreate                            func() error
	BeforeRemove                            func() error
	BeforeAdd                               func() error
	Runner                                  *httptest.Server
	Server                                  *httptest.Server
	Provider                                *kube.Client
	Launch                                  runner.Launcher
	runners                                 []*httptest.Server
	dir                                     string
	// Distinct gives each Sandbox its own UIDs, pod IP and runner. Binds counts Bind requests. LoseBind loses one Bind reply.
	Distinct       bool
	Binds          int
	LoseBind       bool
	runnerByIP     map[string]*httptest.Server
	sandboxesCount int
	// NotReady keeps each new Sandbox not ready, with a pending pod. RefuseSandbox refuses each Sandbox create (403),
	// as a full quota does. GC removes a deleted Sandbox, its pod and its Secret when no finalizer holds the pod.
	// Foreground (with GC) removes the pod and the Secret first. The Sandbox then stays for one more GET.
	NotReady, RefuseSandbox, GC, Foreground bool
}

func NewKubernetes(t *testing.T, launch runner.Launcher, configure ...func(*kube.Config)) *Kubernetes {
	return newKubernetes(t, launch, configure...)
}

func newKubernetes(t *testing.T, launch runner.Launcher, configure ...func(*kube.Config)) *Kubernetes {
	f := &Kubernetes{T: t, Objects: map[string]map[string]any{}, Launch: launch, dir: t.TempDir()}
	f.Server = httptest.NewTLSServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.Server.Close)
	pub, key, _ := ed25519.GenerateKey(rand.Reader)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "fixture"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(48 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, _ := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	private, _ := x509.MarshalPKCS8PrivateKey(key)
	cfg := kube.Config{Endpoint: f.Server.URL, Namespace: "workloads", Token: "operator", CA: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: f.Server.Certificate().Raw}), RunnerCA: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), RunnerCAKey: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}), RuntimeClass: "gvisor", Architecture: "amd64", Isolation: "gvisor", Recovery: "none", Argv: []string{"/app"}}
	for _, change := range configure {
		change(&cfg)
	}
	var e error
	f.Config = cfg
	f.Provider, e = kube.New(cfg)
	if e != nil {
		t.Fatal(e)
	}
	tr := f.Provider.RunnerHTTP().Transport.(*http.Transport)
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		f.Mu.Lock()
		h := f.Runner
		if f.Distinct {
			host, _, _ := net.SplitHostPort(addr)
			h = f.runnerByIP[host]
		}
		f.Mu.Unlock()
		if h == nil {
			return nil, fmt.Errorf("runner pending")
		}
		return (&net.Dialer{}).DialContext(ctx, network, h.Listener.Addr().String())
	}
	t.Cleanup(func() {
		// The handler adds a runner with the lock held. Close runs without the lock, because a runner request takes the lock.
		f.Mu.Lock()
		runners := f.runners
		f.Mu.Unlock()
		for _, server := range runners {
			server.Close()
		}
	})
	return f
}
func (f *Kubernetes) handle(w http.ResponseWriter, r *http.Request) {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	f.Requests = append(f.Requests, r.Method+" "+r.URL.Path)
	if r.Header.Get("Authorization") != "Bearer operator" {
		http.Error(w, "denied", 403)
		return
	}
	if r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/pods") {
		items := []any{}
		for key, obj := range f.Objects {
			if strings.HasPrefix(key, "pods/") {
				items = append(items, obj)
			}
		}
		json.NewEncoder(w).Encode(map[string]any{"items": items})
		return
	}
	parts := strings.Split(r.URL.Path, "/")
	name := parts[len(parts)-1]
	kind := parts[len(parts)-2]
	if r.Method == "POST" {
		kind = name
	}
	if r.Method == "POST" {
		if f.BeforeCreate != nil {
			if e := f.BeforeCreate(); e != nil {
				f.T.Error(e)
				http.Error(w, "pre-create witness", 500)
				return
			}
		}
		if kind == "sandboxes" && f.RefuseSandbox {
			http.Error(w, "exceeded quota", 403)
			return
		}
		var obj map[string]any
		if json.NewDecoder(r.Body).Decode(&obj) != nil {
			http.Error(w, "bad", 400)
			return
		}
		m := obj["metadata"].(map[string]any)
		name = m["name"].(string)
		key := kind + "/" + name
		if f.Objects[key] != nil {
			http.Error(w, "exists", 409)
			return
		}
		m["uid"] = kind + "-uid"
		if f.Distinct {
			m["uid"] = fmt.Sprintf("%s-uid-%d", kind, f.Creates)
		}
		m["resourceVersion"] = "1"
		m["generation"] = 1
		f.Objects[key] = obj
		f.Creates++
		if kind == "sandboxes" {
			spec := obj["spec"].(map[string]any)
			raw, _ := json.Marshal(spec["podTemplate"])
			var pod map[string]any
			json.Unmarshal(raw, &pod)
			meta := pod["metadata"].(map[string]any)
			meta["name"] = name
			meta["namespace"] = m["namespace"]
			meta["uid"] = "pod-uid"
			ip := "127.0.0.1"
			if f.Distinct {
				f.sandboxesCount++
				meta["uid"] = "pod-uid-" + name
				ip = fmt.Sprintf("127.0.1.%d", f.sandboxesCount)
			}
			meta["resourceVersion"] = "1"
			meta["ownerReferences"] = []any{map[string]any{"apiVersion": "agents.x-k8s.io/v1beta1", "kind": "Sandbox", "name": name, "uid": m["uid"], "controller": true}}
			pod["spec"].(map[string]any)["nodeName"] = "fixture-node"
			// A real API server omits these three fields from a pod when they are false.
			for _, k := range []string{"hostNetwork", "hostPID", "hostIPC"} {
				if pod["spec"].(map[string]any)[k] == false {
					delete(pod["spec"].(map[string]any), k)
				}
			}
			pod["status"] = map[string]any{"podIP": ip, "containerStatuses": []any{map[string]any{"name": "runner", "containerID": "container-1", "restartCount": 0, "state": map[string]any{"running": map[string]any{}}}}}
			if _, gated := pod["spec"].(map[string]any)["schedulingGates"]; gated {
				delete(pod["spec"].(map[string]any), "nodeName")
				pod["status"] = map[string]any{"phase": "Pending"}
			}
			f.Objects["pods/"+name] = pod
			obj["status"] = map[string]any{"selector": "fixture=yes", "conditions": []any{map[string]any{"type": "Ready", "status": "True", "observedGeneration": 1}}}
			if f.NotReady {
				pod["status"] = map[string]any{"phase": "Pending"}
				obj["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": "False", "observedGeneration": 1}}}
			}
		}
		if kind == "secrets" {
			data := obj["data"].(map[string]any)
			get := func(k string) []byte { b, _ := base64.StdEncoding.DecodeString(data[k].(string)); return b }
			var config struct {
				Binding     runtimewire.Binding
				Credential  []byte
				InputDigest string
				Warm        bool
			}
			json.Unmarshal(get("config.json"), &config)
			config.Binding.PhysicalUID = "pod-uid"
			pod := f.Objects["pods/"+name]
			if f.Distinct && pod != nil {
				config.Binding.PhysicalUID = pod["metadata"].(map[string]any)["uid"].(string)
			}
			srv, e := runner.New(f.T.TempDir(), config.Binding, config.Credential, f.Launch, 4<<20)
			if e != nil {
				f.T.Error(e)
			}
			srv.BindDiscovery(config.InputDigest)
			if config.Warm {
				srv.KeepWarm(func() error { return nil }) // the fixture runs no program process
			}
			pair, e := tls.X509KeyPair(get("tls.crt"), get("tls.key"))
			if e != nil {
				f.T.Error(e)
			}
			f.Runner = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/Discover" && f.BeforeDiscovery != nil {
					if e := f.BeforeDiscovery(); e != nil {
						f.T.Error(e)
						http.Error(w, "discovery witness", 503)
						return
					}
				}
				if r.URL.Path == "/v1/Execute" {
					f.Mu.Lock()
					f.Executes++
					f.Mu.Unlock()
				}
				if r.URL.Path == "/v1/Bind" {
					f.Mu.Lock()
					f.Binds++
					lose := f.LoseBind
					f.LoseBind = false
					f.Mu.Unlock()
					if lose {
						srv.ServeHTTP(httptest.NewRecorder(), r)
						http.Error(w, "lost bind reply", 503)
						return
					}
				}
				srv.ServeHTTP(w, r)
			}))
			f.Runner.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
			f.Runner.StartTLS()
			f.runners = append(f.runners, f.Runner)
			if f.Distinct && pod != nil {
				if f.runnerByIP == nil {
					f.runnerByIP = map[string]*httptest.Server{}
				}
				ip, _ := pod["status"].(map[string]any)["podIP"].(string)
				f.runnerByIP[ip] = f.Runner
			}
			f.Provider.RunnerHTTP().CloseIdleConnections()
			if f.LoseSecret {
				f.LoseSecret = false
				http.Error(w, "lost reply", 503)
				return
			}
		}
		w.WriteHeader(201)
		json.NewEncoder(w).Encode(obj)
		return
	}
	key := kind + "/" + name
	obj := f.Objects[key]
	if obj == nil {
		http.NotFound(w, r)
		return
	}
	meta := obj["metadata"].(map[string]any)
	if r.Method == "DELETE" {
		var body struct {
			Preconditions struct{ UID, ResourceVersion string }
		}
		json.NewDecoder(r.Body).Decode(&body)
		if body.Preconditions.UID != meta["uid"] || body.Preconditions.ResourceVersion != meta["resourceVersion"] {
			http.Error(w, "precondition", 409)
			return
		}
		f.StopDeletes++
		if f.BeforeStop != nil {
			if e := f.BeforeStop(); e != nil {
				f.T.Error(e)
				http.Error(w, "stop witness", 503)
				return
			}
		}
		if f.AmbiguousStop {
			http.Error(w, "unknown stop", 503)
			return
		}
		meta["deletionTimestamp"] = time.Now().UTC().Format(time.RFC3339Nano)
		if kind == "sandboxes" {
			pod := f.Objects["pods/"+name]
			if statuses, ok := pod["status"].(map[string]any)["containerStatuses"].([]any); ok && len(statuses) == 1 {
				statuses[0].(map[string]any)["state"] = map[string]any{"terminated": map[string]any{"finishedAt": time.Now().UTC().Format(time.RFC3339Nano)}}
			}
			var finalizers []any
			if pod != nil {
				finalizers, _ = pod["metadata"].(map[string]any)["finalizers"].([]any)
			}
			if f.GC && len(finalizers) == 0 {
				delete(f.Objects, "pods/"+name)
				delete(f.Objects, "secrets/"+name)
				if !f.Foreground {
					delete(f.Objects, "sandboxes/"+name)
				}
			}
		}
		if f.LoseStop {
			f.LoseStop = false
			http.Error(w, "lost stop", 503)
			return
		}
		json.NewEncoder(w).Encode(obj)
		return
	}
	if r.Method == "PATCH" {
		var ops []map[string]any
		json.NewDecoder(r.Body).Decode(&ops)
		if len(ops) == 4 && ops[2]["op"] == "remove" && ops[2]["path"] == "/spec/schedulingGates" && ops[3]["op"] == "add" && ops[3]["path"] == "/metadata/finalizers" {
			f.GatePatches++
			if f.BeforeGate != nil {
				if e := f.BeforeGate(); e != nil {
					f.T.Error(e)
					http.Error(w, "gate witness", 503)
					return
				}
			}
			spec := obj["spec"].(map[string]any)
			if ops[0]["value"] != meta["uid"] || ops[1]["value"] != meta["resourceVersion"] || spec["schedulingGates"] == nil {
				http.Error(w, "gate precondition", 409)
				return
			}
			if f.AmbiguousAdd {
				http.Error(w, "unknown gate", 503)
				return
			}
			delete(spec, "schedulingGates")
			meta["finalizers"] = ops[3]["value"]
			meta["resourceVersion"] = "2"
			spec["nodeName"] = "fixture-node"
			obj["status"] = map[string]any{"phase": "Running", "podIP": "127.0.0.1", "containerStatuses": []any{map[string]any{"name": "runner", "containerID": "container-1", "restartCount": 0, "state": map[string]any{"running": map[string]any{}}}}}
			if f.LosePatch {
				f.LosePatch = false
				http.Error(w, "lost gate", 503)
				return
			}
			w.Write([]byte(`{}`))
			return
		}
		if len(ops) == 3 && ops[2]["op"] == "add" {
			f.AddPatches++
			if f.BeforeAdd != nil {
				if e := f.BeforeAdd(); e != nil {
					f.T.Error(e)
					http.Error(w, "dispatch witness failed", 503)
					return
				}
			}
			if f.ConflictAdds > 0 {
				f.ConflictAdds--
				meta["resourceVersion"] = fmt.Sprint(f.AddPatches + 1)
			}
			if f.AmbiguousAdd {
				http.Error(w, "unknown no-effect", 503)
				return
			}
		}
		if len(ops) != 3 || ops[0]["value"] != meta["uid"] || ops[1]["value"] != meta["resourceVersion"] {
			http.Error(w, "precondition", 409)
			return
		}
		if ops[2]["op"] == "add" {
			meta["finalizers"] = ops[2]["value"]
			if f.LosePatch {
				f.LosePatch = false
				http.Error(w, "lost patch", 503)
				return
			}
		} else {
			if f.BeforeRemove != nil {
				if e := f.BeforeRemove(); e != nil {
					f.T.Error(e)
					http.Error(w, "witness failed", 503)
					return
				}
			}
			meta["finalizers"] = ops[2]["value"]
			if len(ops[2]["value"].([]any)) == 0 {
				delete(f.Objects, key)
				delete(f.Objects, "sandboxes/"+name)
				delete(f.Objects, "secrets/"+name)
			}
			if f.LoseRemove {
				f.LoseRemove = false
				http.Error(w, "lost removal reply", 503)
				return
			}
		}
		w.Write([]byte(`{}`))
		return
	}
	if f.Foreground && kind == "sandboxes" && meta["deletionTimestamp"] != nil && f.Objects["pods/"+name] == nil {
		delete(f.Objects, key) // this GET still sees the Sandbox, the next one does not
	}
	json.NewEncoder(w).Encode(obj)
}
