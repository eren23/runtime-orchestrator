package kubernetes

import (
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"math/big"
	"time"
)

func normalized(v any) map[string]any {
	b, _ := json.Marshal(v)
	var m map[string]any
	json.Unmarshal(b, &m)
	return m
}
func (c *Client) sandbox(p runtimewire.Placement) Resource {
	mounts := []any{map[string]any{"name": "control", "mountPath": "/control"}, map[string]any{"name": "work", "mountPath": "/work"}}
	for _, file := range []string{"config.json", "tls.crt", "tls.key"} {
		mounts = append(mounts, map[string]any{"name": "credentials", "mountPath": "/control/" + file, "subPath": file, "readOnly": true})
	}
	security := map[string]any{"runAsUser": 0, "runAsGroup": 0, "runAsNonRoot": false, "privileged": false, "allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": map[string]any{"drop": []string{"ALL"}, "add": []string{"SETUID", "SETGID", "KILL"}}, "seccompProfile": map[string]any{"type": "RuntimeDefault"}}
	initSecurity := normalized(security)
	initSecurity["capabilities"] = map[string]any{"drop": []string{"ALL"}, "add": []string{"CHOWN"}}
	workVolume := map[string]string{"sizeLimit": "16Mi"}
	initCommand := []string{"/runner", "--prepare-work"}
	if p.Pool.StepVersion == 2 {
		workVolume["medium"] = "Memory"
		security["capabilities"] = map[string]any{"drop": []string{"ALL"}, "add": []string{"SETUID", "SETGID", "KILL", "CHOWN"}}
		initCommand = append(initCommand, "--step-version=2")
	}
	// An idle pool pod waits at most IdleSeconds for its claim. A claim refuses an older pod, so the step keeps the full exposure.
	deadline := p.Pool.ExposureSeconds()
	if p.Idle() {
		deadline = p.Pool.IdleLife()
	}
	resources := map[string]any{"requests": map[string]string{"cpu": cpuQuantity(p.Pool.CPU), "memory": memoryQuantity(p.Pool.Memory)}, "limits": map[string]string{"cpu": cpuQuantity(max(p.Pool.CPU, p.Pool.CPULimit)), "memory": memoryQuantity(p.Pool.Memory)}}
	spec := map[string]any{"restartPolicy": "Never", "runtimeClassName": c.config.RuntimeClass, "nodeSelector": map[string]string{"kubernetes.io/arch": c.config.Architecture, "kubernetes.io/os": "linux"}, "automountServiceAccountToken": false, "hostNetwork": false, "hostPID": false, "hostIPC": false, "shareProcessNamespace": false, "terminationGracePeriodSeconds": 10, "activeDeadlineSeconds": deadline,
		"volumes":        []any{map[string]any{"name": "control", "emptyDir": map[string]string{"sizeLimit": "8Mi"}}, map[string]any{"name": "work", "emptyDir": workVolume}, map[string]any{"name": "credentials", "secret": map[string]any{"secretName": name(p), "defaultMode": 384}}},
		"initContainers": []any{map[string]any{"name": "prepare-work", "image": p.Pool.Image, "command": initCommand, "securityContext": initSecurity, "resources": resources, "volumeMounts": []any{map[string]any{"name": "work", "mountPath": "/work"}}}},
		"containers":     []any{map[string]any{"name": "runner", "image": p.Pool.Image, "imagePullPolicy": "IfNotPresent", "command": []string{"/runner"}, "securityContext": security, "resources": resources, "volumeMounts": mounts, "env": []any{map[string]any{"name": "RUNNER_POD_UID", "valueFrom": map[string]any{"fieldRef": map[string]string{"apiVersion": "v1", "fieldPath": "metadata.uid"}}}}, "ports": []any{map[string]any{"name": "runner", "containerPort": 8080}}, "readinessProbe": map[string]any{"tcpSocket": map[string]string{"port": "runner"}, "periodSeconds": 2, "failureThreshold": 3}}}}
	if c.config.PodPolicyVersion == 1 {
		spec["nodeSelector"].(map[string]string)["runtime.local/role"] = "worker"
		for _, key := range []string{"requests", "limits"} {
			resources[key].(map[string]string)["ephemeral-storage"] = "64Mi"
		}
	}
	pod := map[string]any{"metadata": map[string]any{}, "spec": spec}
	r := Resource{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Metadata: Metadata{Name: name(p), Namespace: c.config.Namespace, Annotations: map[string]string{"runtime.local/intent": intent(p)}}, Spec: normalized(map[string]any{"podTemplate": pod, "service": false, "failedPodPolicy": "Retain", "operatingMode": "Running", "shutdownTime": p.Deadline.Add(30 * time.Second).UTC().Truncate(time.Second).Format(time.RFC3339), "shutdownPolicy": "Delete"})}
	return r
}
func intent(p runtimewire.Placement) string {
	p.Credential = nil
	raw, _ := json.Marshal(p)
	return program.Digest(raw)
}
func (c *Client) matches(p runtimewire.Placement, r Resource) bool {
	return r.Metadata.UID != "" && r.Metadata.ResourceVersion != "" && r.Metadata.Name == name(p) && r.Metadata.Namespace == c.config.Namespace && r.Metadata.Annotations["runtime.local/intent"] == intent(p) && subset(c.sandbox(p).Spec, r.Spec)
}
func (c *Client) secret(p runtimewire.Placement, parent Metadata) (Resource, error) {
	if c.ca.NotAfter.Before(p.Deadline.Add(24 * time.Hour)) {
		return Resource{}, core.ErrInvalid
	}
	h := hmac.New(sha256.New, p.Credential)
	h.Write([]byte("runner-tls-key/v1"))
	key := ed25519.NewKeyFromSeed(h.Sum(nil))
	serial := new(big.Int).SetBytes(h.Sum(nil)[:16])
	template := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: "runner.internal"}, DNSNames: []string{"runner.internal"}, NotBefore: p.Deadline.Add(-time.Hour), NotAfter: p.Deadline.Add(24 * time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, e := x509.CreateCertificate(nil, template, c.ca, key.Public(), c.signer)
	if e != nil {
		return Resource{}, core.ErrInvalid
	}
	private, _ := x509.MarshalPKCS8PrivateKey(key)
	b := p.Binding
	b.UID = parent.UID
	config, _ := json.Marshal(struct {
		StepVersion int `json:",omitempty"`
		Binding     runtimewire.Binding
		Credential  []byte
		Argv        []string
		UID, GID    uint32
		InputDigest string
		Warm        bool `json:",omitempty"` // the runner binds again for each step of one agent
	}{p.Pool.StepVersion, b, p.Credential, c.config.Argv, 65532, 65532, p.InputDigest, p.Idle() && p.Pool.Start == "warm"})
	return Resource{APIVersion: "v1", Kind: "Secret", Metadata: Metadata{Name: name(p), Namespace: c.config.Namespace, Annotations: map[string]string{"runtime.local/intent": intent(p)}, OwnerReferences: []Owner{{APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Name: parent.Name, UID: parent.UID, Controller: true}}}, Immutable: true, Data: map[string]string{"config.json": base64.StdEncoding.EncodeToString(config), "tls.crt": base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), "tls.key": base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}))}}, nil
}

func cpuQuantity(n int64) string {
	if n%1000 == 0 {
		return fmt.Sprint(n / 1000)
	}
	return fmt.Sprintf("%dm", n)
}
func memoryQuantity(n int64) string {
	for _, unit := range []struct {
		n int64
		s string
	}{{1 << 30, "Gi"}, {1 << 20, "Mi"}, {1 << 10, "Ki"}} {
		if n%unit.n == 0 {
			return fmt.Sprint(n/unit.n) + unit.s
		}
	}
	return fmt.Sprint(n)
}
