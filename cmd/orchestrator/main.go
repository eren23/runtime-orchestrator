// orchestrator separates API serving, migration and workflow worker roles.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/postgres"
	kube "github.com/eren23/runtime-orchestrator/internal/runtime/kubernetes"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if e := run(ctx, os.Args[1:], os.Stdout); e != nil {
		json.NewEncoder(os.Stderr).Encode(map[string]string{"error": e.Error()})
		os.Exit(1)
	}
}

type config struct {
	budget                                                                       capacity.Budget
	maxAgents                                                                    int64
	role                                                                         string
	api, listen, database, temporal, namespace, cell, issuer, audience, subjects string
	artifactConfig                                                               string
	recoveryConfig                                                               string
	temporalConfig                                                               string
	deploymentConfig                                                             string
	runtimeConfig, tlsCert, tlsKey                                               string
	generation                                                                   uint64
	timeout                                                                      time.Duration
	dev                                                                          bool
}

func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("required subcommand: serve, migrate, worker, create, command, get, events")
	}
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	f.SetOutput(io.Discard)
	var c config
	c.role = args[0]
	c.budget = capacity.DefaultBudget()
	if c.role == "worker" {
		c.budget.ControlReplicas = 0
		c.budget.ExecutionReplicas = 0
		c.budget.MaintenanceReplicas = 0
		c.budget.CombinedReplicas = 2
	}
	f.IntVar(&c.budget.APIReplicas, "api-max-replicas", c.budget.APIReplicas, "maximum APIs including rolling overlap")
	f.IntVar(&c.budget.ControlReplicas, "control-max-replicas", c.budget.ControlReplicas, "maximum control workers including overlap")
	f.IntVar(&c.budget.ExecutionReplicas, "execution-max-replicas", c.budget.ExecutionReplicas, "maximum execution workers including legacy pollers")
	f.IntVar(&c.budget.MaintenanceReplicas, "maintenance-max-replicas", c.budget.MaintenanceReplicas, "maximum maintenance workers")
	f.IntVar(&c.budget.LegacyReplicas, "legacy-max-replicas", 0, "additional legacy-only replicas, charged execution cap")
	f.IntVar(&c.budget.CombinedReplicas, "combined-max-replicas", c.budget.CombinedReplicas, "maximum combined workers")
	f.IntVar(&c.budget.ProductConnections, "product-db-budget", 24, "product SQL connection budget")
	f.IntVar(&c.budget.TemporalConnections, "temporal-db-budget", 16, "distinct Temporal SQL allocation")
	f.IntVar(&c.budget.VisibilityConnections, "visibility-db-budget", 4, "distinct visibility SQL allocation")
	f.IntVar(&c.budget.AdminConnections, "admin-db-budget", 2, "distinct admin SQL allocation")
	f.Int64Var(&c.maxAgents, "max-logical-agents", 1000, "immutable finite server logical-agent ceiling (not active capacity)")
	f.StringVar(&c.deploymentConfig, "deployment-config", "", "protected accepted effective file hashes")
	f.StringVar(&c.temporalConfig, "temporal-config", "", "protected Temporal mTLS configuration; plaintext only on loopback")
	f.StringVar(&c.recoveryConfig, "recovery-config", "", "protected deployment activation/evidence registry")
	f.StringVar(&c.runtimeConfig, "runtime-config", "", "protected versioned runtime/gateway/retention config")
	f.StringVar(&c.tlsCert, "tls-cert", "", "API TLS certificate")
	f.StringVar(&c.tlsKey, "tls-key", "", "API TLS private key mode0600")
	f.StringVar(&c.artifactConfig, "artifact-config", "", "removed: the S3 artifact store is gone and any value is refused")
	f.StringVar(&c.api, "api", "http://127.0.0.1:8080", "API base URL")
	f.DurationVar(&c.timeout, "timeout", 10*time.Second, "bounded request/setup timeout")
	f.StringVar(&c.listen, "listen", "127.0.0.1:8080", "listen address")
	f.StringVar(&c.database, "database-url", os.Getenv("ORCHESTRATOR_DATABASE_URL"), "PostgreSQL URL (prefer environment)")
	f.StringVar(&c.temporal, "temporal-address", "127.0.0.1:7233", "Temporal frontend")
	f.StringVar(&c.namespace, "namespace", "default", "Temporal namespace")
	f.StringVar(&c.cell, "cell-id", "local", "persisted ownership cell")
	f.Uint64Var(&c.generation, "routing-generation", 1, "persisted ownership generation")
	f.BoolVar(&c.dev, "development-auth", false, "explicit loopback development authentication")
	f.StringVar(&c.issuer, "oidc-issuer", "", "HTTPS OIDC issuer")
	f.StringVar(&c.audience, "oidc-audience", "", "dedicated API audience")
	f.StringVar(&c.subjects, "subject-map", "", "server-owned subject map JSON file")
	var p requestFlags
	p.bind(f)
	if e := f.Parse(args[1:]); e != nil || f.NArg() != 0 {
		return errors.New("invalid flags")
	}
	if c.artifactConfig != "" {
		return errors.New("artifact-config refused: the S3 artifact store is removed and artifact bytes stay in PostgreSQL")
	}
	if c.maxAgents < 1 || c.maxAgents > core.MaximumLimits().Agents || c.timeout < time.Second || c.timeout > 30*time.Second || c.cell == "" || len(c.cell) > 128 || c.generation == 0 {
		return errors.New("invalid bounded configuration")
	}
	if _, err := c.budget.Validate(); err != nil || !c.budget.Allows(c.role) {
		return errors.New("SQL replica budget rejected")
	}
	if c.deploymentConfig != "" {
		if e := validateEffectiveOptions(c); e != nil {
			return e
		}
		if c.role != "workflow-worker" && c.role != "prepare-config" {
			if e := validateDeploymentValue(c.deploymentConfig, "database-url", c.database); e != nil {
				return e
			}
			if e := validateDeploymentDatabase(c.database); e != nil {
				return e
			}
			if e := validateDeployment(c.deploymentConfig, "/operator/postgres-ca.crt", "/operator/database-url"); e != nil {
				return e
			}
		}
		if e := validateDeployment(c.deploymentConfig, c.recoveryConfig, c.runtimeConfig, c.artifactConfig, c.temporalConfig, c.tlsCert, c.tlsKey, c.subjects); e != nil {
			return e
		}
	}
	switch args[0] {
	case "runtime-bindings":
		r, e := loadRuntime(c.runtimeConfig)
		if e != nil {
			return e
		}
		items := []map[string]string{}
		for _, p := range r.Pools {
			items = append(items, map[string]string{"pool_id": p.Pool.ID, "provider_binding": kube.ConfigurationDigest(p.Kubernetes)})
		}
		return json.NewEncoder(out).Encode(items)
	case "prepare-config":
		return prepareOperatorFiles()
	case "workflow-worker":
		return workflowWorker(ctx, c)
	case "create", "command", "get", "events", "inspect":
		return apiCall(ctx, c, args[0], p, out)
	case "serve":
		return serve(ctx, c)
	case "worker", "execution-worker", "control-worker", "maintenance-worker":
		return runWorkerRoles(ctx, c)
	case "migrate", "recovery-install":
	default:
		return errors.New("unknown subcommand")
	}
	setup, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	s, e := postgres.OpenLane(setup, c.database, c.cell, c.generation, postgres.AdminLane)
	if e != nil {
		return errors.New("database unavailable")
	}
	defer s.Close()
	if args[0] == "recovery-install" {
		v, e := loadRecovery(c.recoveryConfig)
		if e != nil {
			return e
		}
		if e = s.InstallRecovery(setup, v); e != nil {
			return e
		}
		return json.NewEncoder(out).Encode(map[string]string{"status": "recovery-installed"})
	}
	if args[0] == "migrate" {
		if e = s.Migrate(setup); e != nil {
			return errors.New("migration failed")
		}
		return json.NewEncoder(out).Encode(map[string]string{"status": "migrated"})
	}
	return nil
}

func loopback(address string) bool {
	host, _, e := net.SplitHostPort(address)
	if e != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
func serve(ctx context.Context, c config) error {
	if e := validateServing(c); e != nil {
		return e
	}
	if c.dev && (c.issuer != "" || c.audience != "" || c.subjects != "") {
		return errors.New("choose exactly one authentication mode")
	}
	setup, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var auth httpapi.Authenticator
	var e error
	if c.dev {
		token, org := os.Getenv("ORCHESTRATOR_DEV_TOKEN"), os.Getenv("ORCHESTRATOR_DEV_ORGANIZATION")
		if len(token) < 16 || len(token) > 4096 || org == "" || len(org) > 128 {
			return errors.New("development authentication requires scoped environment credentials")
		}
		principals := map[string]httpapi.Principal{token: {OrganizationID: org, Subject: "development", Role: httpapi.Admin}}
		if platform := os.Getenv("ORCHESTRATOR_DEV_PLATFORM_TOKEN"); platform != "" {
			if len(platform) < 16 || len(platform) > 4096 || platform == token {
				return errors.New("platform development credential must be distinct")
			}
			principals[platform] = httpapi.Principal{Subject: "development-platform", PlatformOperator: true}
		}
		auth = httpapi.NewDevelopmentAuthenticator(principals)
	} else {
		subjects := map[string]httpapi.Principal{}
		if c.subjects == "" {
			return errors.New("OIDC issuer, audience and subject map required")
		}
		b, err := os.ReadFile(c.subjects)
		if err != nil || len(b) > 1<<20 || json.Unmarshal(b, &subjects) != nil {
			return errors.New("invalid subject map")
		}
		auth, e = httpapi.NewOIDCAuthenticator(setup, httpapi.OIDCConfig{Issuer: c.issuer, Audience: c.audience, Subjects: subjects})
		if e != nil {
			return errors.New("OIDC configuration unavailable")
		}
	}
	s, e := postgres.OpenLane(setup, c.database, c.cell, c.generation, postgres.CommandLane)
	if e != nil {
		return errors.New("database unavailable")
	}
	defer s.Close()
	if e = configureRecovery(setup, s, c.recoveryConfig); e != nil {
		return errors.New("protected recovery activation unavailable")
	}
	if e = s.ConfigureCapacityBudget(setup, c.budget); e != nil {
		return errors.New("SQL replica budget conflict")
	}
	if e = s.ConfigureAdmission(setup, c.maxAgents); e != nil {
		return errors.New("admission configuration rejected")
	}
	if e = configureRuntime(setup, s, c); e != nil {
		return runtimeRejected("runtime configuration rejected", e)
	}
	if e = s.RequireDevelopmentArtifacts(setup); e != nil {
		return errors.New("database bound to the removed S3 artifact store")
	}
	inspection, e := postgres.OpenLane(setup, c.database, c.cell, c.generation, postgres.InspectionLane)
	if e != nil {
		return errors.New("inspection database unavailable")
	}
	defer inspection.Close()
	if e = configureRecovery(setup, inspection, c.recoveryConfig); e != nil {
		return errors.New("inspection activation unavailable")
	}
	if e = configureRuntime(setup, inspection, c); e != nil {
		return runtimeRejected("inspection runtime configuration rejected", e)
	}
	var handler http.Handler = httpapi.NewHandler(s, auth, httpapi.WithInspectionStore(inspection), httpapi.WithReadiness(inspection.Ready))
	srv := &http.Server{Addr: c.listen, Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16384}
	done := make(chan error, 1)
	srv.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	go func() {
		if c.tlsCert != "" {
			done <- srv.ListenAndServeTLS(c.tlsCert, c.tlsKey)
		} else {
			done <- srv.ListenAndServe()
		}
	}()
	select {
	case e := <-done:
		if !errors.Is(e, http.ErrServerClosed) {
			return errors.New("HTTP server failed")
		}
		return nil
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if e := srv.Shutdown(shutdown); e != nil {
			srv.Close()
			return errors.New("HTTP drain deadline exceeded")
		}
		return nil
	}
}

type quietLogger struct{}

func (quietLogger) Debug(string, ...interface{})           {}
func (quietLogger) Info(string, ...interface{})            {}
func (quietLogger) Warn(message string, _ ...interface{})  { temporalDiagnostic("warning", message) }
func (quietLogger) Error(message string, _ ...interface{}) { temporalDiagnostic("error", message) }
