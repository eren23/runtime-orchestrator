package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/integration/openrouter"
	"github.com/eren23/runtime-orchestrator/internal/postgres"
	kube "github.com/eren23/runtime-orchestrator/internal/runtime/kubernetes"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"
)

type configuredPool struct {
	Pool          runtimewire.Pool
	Organizations []string
	Kubernetes    kube.Config
}
type configuredGateway struct {
	OpenRouter                    *openrouter.Config `json:",omitempty"`
	ProgressVersion               int                `json:",omitempty"`
	DeadlineSeconds               int                `json:",omitempty"` // The time limit of each call to a tool.
	ID, Revision, URL, Credential string
	Organizations                 []string
	Maximum                       core.Budget
	Reconcile                     bool
}

func (g *configuredGateway) UnmarshalJSON(raw []byte) error {
	type gateway configuredGateway
	var value gateway
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&value); err != nil {
		return fmt.Errorf("%w: unsupported model provider or gateway field: %v", core.ErrInvalid, err)
	}
	*g = configuredGateway(value)
	return nil
}

type runtimeConfiguration struct {
	ArtifactLimits *postgres.ArtifactStorageLimits `json:",omitempty"`
	PhysicalLimits *capacity.PhysicalLimits
	CatalogOnly    bool
	Version        int
	Mode           string
	MasterKey      []byte
	Pools          []configuredPool
	Gateways       []configuredGateway
}

func loadRuntime(path string) (runtimeConfiguration, error) {
	var c runtimeConfiguration
	f, e := os.Open(path)
	if e != nil {
		return c, core.ErrInvalid
	}
	defer f.Close()
	i, e := f.Stat()
	if e != nil || !i.Mode().IsRegular() || i.Mode().Perm()&0077 != 0 || i.Size() > 262144 {
		return c, core.ErrInvalid
	}
	d := json.NewDecoder(io.LimitReader(f, 262145))
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		return c, fmt.Errorf("%w: %v", core.ErrInvalid, err)
	}
	if c.ArtifactLimits != nil && !c.ArtifactLimits.Valid() {
		return c, core.ErrInvalid
	}
	if d.Decode(new(any)) != io.EOF || c.Version != 1 || (c.Mode != "production" && c.Mode != "disposable-smoke") || (!c.CatalogOnly && len(c.MasterKey) < 32) || len(c.Pools) == 0 || len(c.Pools) > 32 || len(c.Gateways) > 32 {
		return c, core.ErrInvalid
	}
	return c, nil
}

// runtimeRejected keeps the fixed startup message of a role, so no configuration detail reaches the log.
// Only the refusal of a progress version 0 pool adds the fixed text of that refusal, because it names the field to set.
func runtimeRejected(msg string, e error) error {
	if errors.Is(e, postgres.ErrProgressZeroPool) {
		return fmt.Errorf("%s: %w", msg, postgres.ErrProgressZeroPool)
	}
	return errors.New(msg)
}

func configureRuntime(ctx context.Context, s *postgres.Store, c config) error {
	if c.runtimeConfig == "" {
		return s.ConfigureArtifactLimits(ctx, nil)
	}
	r, e := loadRuntime(c.runtimeConfig)
	if e != nil {
		return e
	}
	if e = validateRuntimeCapability(r); e != nil {
		return e
	}
	if r.CatalogOnly && len(r.MasterKey) != 0 {
		return core.ErrInvalid
	}
	if r.CatalogOnly != (c.role == "serve") {
		return core.ErrInvalid
	}
	// Production mode required the removed S3 artifact store.
	if r.Mode == "production" {
		return core.ErrInvalid
	}
	if r.PhysicalLimits != nil {
		if e = s.ConfigurePhysicalLimits(ctx, *r.PhysicalLimits); e != nil {
			return e
		}
	}
	pools := []runtimewire.PoolConfig{}
	for _, p := range r.Pools {
		if r.CatalogOnly {
			if p.Kubernetes.Token != "" || p.Kubernetes.TokenFile != "" || len(p.Kubernetes.RunnerCAKey) != 0 {
				return core.ErrInvalid
			}
			var provider runtimewire.Provider = catalogProvider{}
			if p.Pool.Start == "pool" || p.Pool.Start == "warm" {
				provider = catalogPool{}
			}
			pools = append(pools, runtimewire.PoolConfig{Pool: p.Pool, Organizations: p.Organizations, Provider: provider})
			continue
		}
		provider, e := kube.New(p.Kubernetes)
		if e != nil {
			return e
		}
		if p.Pool.ProviderBinding != provider.ConfigurationDigest() {
			return core.ErrConflict
		}
		pools = append(pools, runtimewire.PoolConfig{Pool: p.Pool, Organizations: p.Organizations, Provider: provider, HTTP: provider.RunnerHTTP()})
	}
	key := r.MasterKey
	if r.CatalogOnly {
		key = make([]byte, 32)
	}
	if e = s.ConfigureRuntime(ctx, pools, key, false); e != nil {
		return e
	}
	gateways := []runtimewire.GatewayConfig{}
	for _, g := range r.Gateways {
		if g.OpenRouter != nil {
			cfg, e := configuredModelGateway(g, s, r.CatalogOnly)
			if e != nil {
				return e
			}
			gateways = append(gateways, cfg)
			continue
		}
		if r.CatalogOnly {
			if g.Credential != "" || g.URL != "" {
				return core.ErrInvalid
			}
			gateways = append(gateways, gatewayConfiguration(g, catalogGateway{}))
			continue
		}
		u, e := url.Parse(g.URL)
		if e != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || g.Credential == "" {
			return core.ErrInvalid
		}
		client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, MaxResponseHeaderBytes: 16384}}
		gateways = append(gateways, gatewayConfiguration(g, runtimewire.GatewayHTTP{URL: g.URL, Credential: g.Credential, HTTP: client}))
	}
	if e = s.ConfigureGateways(ctx, gateways); e != nil {
		return e
	}
	return s.ConfigureArtifactLimits(ctx, r.ArtifactLimits)
}
func validateServing(c config) error {
	if (c.tlsCert == "") != (c.tlsKey == "") {
		return errors.New("TLS certificate and key required together")
	}
	if !loopback(c.listen) && (c.dev || c.tlsCert == "" || c.issuer == "" || c.audience == "" || c.subjects == "") {
		return errors.New("exposed serving requires native TLS and OIDC")
	}
	if c.tlsCert != "" {
		i, e := os.Stat(c.tlsKey)
		if e != nil || !i.Mode().IsRegular() || i.Mode().Perm()&0077 != 0 {
			return errors.New("unsafe TLS private key")
		}
		if _, e = tls.LoadX509KeyPair(c.tlsCert, c.tlsKey); e != nil {
			return errors.New("invalid TLS keypair")
		}
	}
	return nil
}

// Catalog readers cannot dispatch. This is not a provider/transport fallback.
type catalogProvider struct{}

func (catalogProvider) Create(context.Context, runtimewire.Placement) (runtimewire.Object, error) {
	return runtimewire.Object{}, core.ErrDenied
}
func (catalogProvider) Inspect(context.Context, runtimewire.Placement) (runtimewire.Object, error) {
	return runtimewire.Object{}, core.ErrDenied
}
func (catalogProvider) Delete(context.Context, runtimewire.Placement, runtimewire.Object) (runtimewire.Object, error) {
	return runtimewire.Object{}, core.ErrDenied
}

// catalogPool is the catalog provider of a pool with start "pool" or "warm". The store accepts them only with a staged
// provider. A catalog reader cannot dispatch or clean up, so each call is refused.
type catalogPool struct{ catalogProvider }

func (catalogPool) Progress(context.Context, runtimewire.Placement, runtimewire.Object, func(runtimewire.Object) error) (runtimewire.Object, error) {
	return runtimewire.Object{}, core.ErrDenied
}
func (catalogPool) Cleanup(context.Context, runtimewire.Placement, runtimewire.Object, func(runtimewire.Object) error) (runtimewire.Object, error) {
	return runtimewire.Object{}, core.ErrDenied
}

type catalogGateway struct{}

func (catalogGateway) Invoke(context.Context, runtimewire.GatewayRequest) (runtimewire.GatewayResult, error) {
	return runtimewire.GatewayResult{}, core.ErrDenied
}
func (catalogGateway) Lookup(context.Context, runtimewire.GatewayRequest) (runtimewire.GatewayResult, error) {
	return runtimewire.GatewayResult{}, core.ErrDenied
}

// Active calibration delivery is absent. Retained ordinary pool checks still apply.
func validateRuntimeCapability(r runtimeConfiguration) error {
	for _, p := range r.Pools {
		if len(p.Pool.ProviderBinding) != 64 || p.Pool.Qualification != "contract-tested-unqualified" {
			return core.ErrInvalid
		}
		if p.Kubernetes.PodPolicyVersion < 0 || p.Kubernetes.PodPolicyVersion > 1 || p.Pool.Admission != "disabled" && (r.Mode != "disposable-smoke" || p.Pool.Admission != "disposable-smoke") {
			return core.ErrInvalid
		}
	}
	return nil
}
