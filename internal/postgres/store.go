// Package postgres implements the durable ledger. Every mutation and its event
// commit in one database transaction. There is no in-memory fallback.
package postgres

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"math"
	"net"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"
)

//go:embed schema.sql
var schema string

//go:embed physical_schema.sql
var physicalSchema string

//go:embed recovery_schema.sql
var recoverySchema string

type Store struct {
	recoveryMu                      sync.RWMutex
	recovery                        *recovery.Activation
	claimMu                         sync.Mutex
	commandTenant, activationTenant string
	retentionClock                  func() time.Time
	pool                            *pgxpool.Pool
	cell                            string
	generation                      uint64
	runtimePools                    map[string]runtimewire.PoolConfig
	runtimeKey                      []byte
	gateways                        map[string]runtimewire.GatewayConfig
}

var _ core.Store = (*Store)(nil)

func Open(ctx context.Context, url string) (*Store, error) { return openCapped(ctx, url, 8) }
func openCapped(ctx context.Context, url string, max int32) (*Store, error) {
	cfg, e := pgxpool.ParseConfig(url)
	if e != nil {
		return nil, e
	}
	cfg.MaxConns = max
	cfg.MinConns = 0
	// pgxpool gives a connection attempt 2 minutes, and the attempt keeps its pool slot for that time.
	// A connect_timeout in the URL wins.
	if cfg.ConnConfig.ConnectTimeout <= 0 {
		cfg.ConnConfig.ConnectTimeout = 5 * time.Second
	}
	// This dialer replaces the dialer of pgx, so it must set the same Timeout.
	// The keepalive values end a silent idle connection after 20 s. The Go default is 150 s.
	dial := (&net.Dialer{Timeout: cfg.ConnConfig.ConnectTimeout, KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: 5 * time.Second, Interval: 5 * time.Second, Count: 3}, Control: tcpUserTimeout}).DialContext
	cfg.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		if network == noCancel {
			return nil, errors.New("the product sends no cancel request")
		}
		c, e := dial(ctx, network, address)
		if e != nil {
			return nil, e
		}
		return noCancelConn{c}, nil
	}
	// pgx resolves the host before it starts the connect time, and the pool keeps an attempt after its caller stops.
	// The lookup thus gets the same bound.
	cfg.ConnConfig.LookupFunc = func(ctx context.Context, host string) ([]string, error) {
		ctx, cancel := context.WithTimeout(ctx, cfg.ConnConfig.ConnectTimeout)
		defer cancel()
		return net.DefaultResolver.LookupHost(ctx, host)
	}
	cfg.ConnConfig.Tracer = commitTracer{}
	// An autocommit write does not obey its caller (commitTracer), and it can wait for a row lock before its commit.
	// The server thus ends each wait for a lock after 10 s. A lock_timeout in the URL wins.
	// Do not set statement_timeout here: it ends the wait of a commit for a standby, as a cancel request does.
	if p := cfg.ConnConfig.RuntimeParams; p["lock_timeout"] == "" && !strings.Contains(strings.ReplaceAll(p["options"], "deadlock_timeout", ""), "lock_timeout") {
		p["lock_timeout"] = "10s"
	}
	p, e := pgxpool.NewWithConfig(ctx, cfg)
	if e != nil {
		return nil, e
	}
	// The network policy of a new pod can refuse its first connection.
	// Try again while the caller has a deadline and that deadline is not reached.
	e = p.Ping(ctx)
	for _, bounded := ctx.Deadline(); bounded && errors.Is(e, syscall.ECONNREFUSED); e = p.Ping(ctx) {
		select {
		case <-ctx.Done():
		case <-time.After(200 * time.Millisecond):
		}
		if ctx.Err() != nil {
			break
		}
	}
	if e != nil {
		p.Close()
		return nil, e
	}
	return &Store{pool: p, cell: "local", generation: 1}, nil
}

// tcpUserTimeout sets TCP_USER_TIMEOUT to 20 s on Linux. A commit does not obey its caller,
// so only the kernel can end a commit on a dead host. Without this option that takes about 15 minutes.
// The option is the literal 18 because package syscall does not name it on each platform.
func tcpUserTimeout(network, _ string, c syscall.RawConn) error {
	if runtime.GOOS != "linux" || !strings.HasPrefix(network, "tcp") {
		return nil
	}
	var e error
	if ce := c.Control(func(fd uintptr) { e = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, 18, 20000) }); ce != nil {
		return ce
	}
	return e
}

// noCancelConn hides the peer address of a connection, so pgx cannot send a cancel request.
// pgx sends that request after each connection error and after each context that ends during a statement.
// The request ends the wait of a commit for a synchronous standby, and other sessions then see a transaction that no standby has.
// pgx dials the request to RemoteAddr with the dial function of the pool, and that function refuses the name noCancel.
// Cost: the server gets no cancel for a statement that its caller left. Such a statement ends at lock_timeout
// when it waits for a lock. If not, it runs to its end, and the server then finds the closed connection.
// ponytail: this depends on pgx v5.11.0, which reads RemoteAddr only in pgconn.CancelRequest.
// TestCommitWaitIsNotCancelledByBrokenConnection fails when a later pgx finds the address in a different way.
type noCancelConn struct{ net.Conn }
type noCancelAddr struct{}

const noCancel = "no-cancel-request"

func (noCancelConn) RemoteAddr() net.Addr { return noCancelAddr{} }
func (noCancelAddr) Network() string      { return noCancel }
func (noCancelAddr) String() string       { return noCancel }

// commitTracer makes each commit continue after its caller cancels.
// Without it, a context that ends during a commit closes the connection, and the caller does not get the result.
// Rule: `commit`, and each statement outside a transaction that does not start with SELECT, ignore the context of the caller.
// Acquire, begin and each statement inside a transaction still obey the caller.
// The rule is here, in one place, so a new write site has it by default.
// ponytail: the rule reads the first word. A statement that starts with SELECT and writes is not covered.
// Give such a statement an explicit transaction.
type commitTracer struct{}

func (commitTracer) TraceQueryStart(ctx context.Context, c *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	autocommit := c.PgConn().TxStatus() == 'I' && !strings.HasPrefix(d.SQL, "SELECT") && !strings.HasPrefix(d.SQL, "begin")
	if d.SQL == "commit" || autocommit {
		return context.WithoutCancel(ctx)
	}
	return ctx
}
func (commitTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (s *Store) Close()                                                              { s.pool.Close() }
func (s *Store) Ready(ctx context.Context) error {
	return s.pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM experiments LIMIT 1)").Scan(new(bool))
}
func (s *Store) Migrate(ctx context.Context) error {
	tx, e := s.pool.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if _, e = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(727184902)"); e != nil {
		return e
	}
	var fresh, slim bool
	if e = tx.QueryRow(ctx, `SELECT to_regclass(format('%I.%I',current_schema(),'experiments')) IS NULL, to_regclass(format('%I.%I',current_schema(),'slim_schema')) IS NOT NULL`).Scan(&fresh, &slim); e != nil {
		return e
	}
	// Refuse old planes before DDL can change manifest-covered rows.
	if !fresh && !slim {
		return core.ErrDenied
	}
	if _, e = tx.Exec(ctx, schema+physicalSchema+recoverySchema+retentionIndexes()); e != nil {
		return e
	}
	if fresh {
		if _, e = tx.Exec(ctx, `INSERT INTO slim_schema(singleton) VALUES(true)`); e != nil {
			return e
		}
		if _, e = tx.Exec(ctx, `UPDATE recovery_authority SET virgin=true WHERE singleton AND deployment=''`); e != nil {
			return e
		}
	}
	return tx.Commit(ctx)
}

// CheckSlimSchema refuses a plane that this build cannot run: a database with no slim marker (old attempts would
// become held slots), or a run in a removed retention state or with a pin. The error names the rule.
func (s *Store) CheckSlimSchema(ctx context.Context) error {
	var slim, retained bool
	if e := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM slim_schema WHERE singleton), NOT EXISTS(SELECT 1 FROM experiments WHERE retention_phase NOT IN ('open','closing','closed')) AND NOT EXISTS(SELECT 1 FROM run_retention WHERE pin_state!='none')`).Scan(&slim, &retained); e != nil {
		return e
	}
	if !slim {
		return fmt.Errorf("no slim schema marker: %w", core.ErrDenied)
	}
	if !retained {
		return fmt.Errorf("a run has a removed retention state or a pin: %w", core.ErrDenied)
	}
	return nil
}

func validID(v string) bool {
	return len(v) > 0 && len(v) <= 128 && strings.TrimSpace(v) == v && strings.IndexFunc(v, func(r rune) bool { return r < 32 || r == 127 }) < 0
}
func validScope(k core.Scope) bool   { return validID(k.OrganizationID) && validID(k.ExperimentID) }
func validBudget(b core.Budget) bool { return b.Tokens >= 0 && b.Micros >= 0 }
func dbError(e error) error {
	if errors.Is(e, pgx.ErrNoRows) {
		return core.ErrNotFound
	}
	var p *pgconn.PgError
	if errors.As(e, &p) && p.Code == "23505" {
		return core.ErrConflict
	}
	return e
}

const fields = "org,id,revision,fenced,paused,limit_tokens,limit_micros,reserved_tokens,reserved_micros,used_tokens,used_micros"

func scanExperiment(row pgx.Row) (core.Experiment, error) {
	var x core.Experiment
	e := row.Scan(&x.Scope.OrganizationID, &x.Scope.ExperimentID, &x.Revision, &x.Fenced, &x.Paused, &x.Limit.Tokens, &x.Limit.Micros, &x.Reserved.Tokens, &x.Reserved.Micros, &x.Used.Tokens, &x.Used.Micros)
	return x, dbError(e)
}
func (s *Store) Get(ctx context.Context, k core.Scope) (core.Experiment, error) {
	if !validScope(k) {
		return core.Experiment{}, core.ErrInvalid
	}
	return scanExperiment(s.pool.QueryRow(ctx, "SELECT "+fields+" FROM experiments WHERE org=$1 AND id=$2", k.OrganizationID, k.ExperimentID))
}
func event(ctx context.Context, tx pgx.Tx, k core.Scope, kind, op string) error {
	_, e := tx.Exec(ctx, `WITH n AS (UPDATE experiments SET event_sequence=event_sequence+1 WHERE org=$1 AND id=$2 RETURNING event_sequence) INSERT INTO events(org,run,sequence,kind,operation) SELECT $1,$2,event_sequence,$3,$4 FROM n`, k.OrganizationID, k.ExperimentID, kind, op)
	return e
}
func (s *Store) Create(ctx context.Context, k core.Scope, b core.Budget) (core.Experiment, error) {
	l := execution.DefaultLimits()
	return s.create(ctx, k, b, &l)
}

// The run ID is the idempotency identity of a create: an identical repeat returns the stored run.
// A retry can start while the first create is in its commit. Its lookup does not see that row. It then waits
// for the first create and gets the unique violation, or the identity ceiling when the first create took the last slot.
// One more pass from the start applies the replay rule to the row that is now committed.
// A different stored run gives the same error again.
func (s *Store) create(ctx context.Context, k core.Scope, b core.Budget, l *execution.Limits) (core.Experiment, error) {
	x, e := s.createOnce(ctx, k, b, l)
	if errors.Is(e, core.ErrConflict) || errors.Is(e, core.ErrExhausted) {
		x, e = s.createOnce(ctx, k, b, l)
	}
	return x, e
}
func (s *Store) createOnce(ctx context.Context, k core.Scope, b core.Budget, l *execution.Limits) (core.Experiment, error) {
	if !validScope(k) || !validBudget(b) {
		return core.Experiment{}, core.ErrInvalid
	}
	tx, e := s.pool.Begin(ctx)
	if e != nil {
		return core.Experiment{}, e
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if e = s.freshAuthority(ctx, tx, k, true); e != nil {
		return core.Experiment{}, e
	}
	var ceiling int64
	if e = tx.QueryRow(ctx, `SELECT COALESCE((SELECT max_agents FROM admission_configuration WHERE singleton),1000)`).Scan(&ceiling); e != nil {
		return core.Experiment{}, e
	}
	if l != nil && l.Agents > ceiling {
		return core.Experiment{}, core.ErrInvalid
	}
	lb, _ := json.Marshal(l)
	// A replay has the same budget and limits as the stored run. No statement changes these columns while the run
	// is open. A changed specification ends in the conflict of the INSERT.
	// The replay commits and does not roll back: freshAuthority took a FOR SHARE lock, so this commit waits for a
	// synchronous standby. The answer thus never comes before a standby has the run.
	// A run that is not open for retention admits no mutation,
	// and its ID must not come back. Historical calibration IDs cannot become ordinary replays.
	// A replay also needs the route of this store and the current recovery scope. Each later mutation needs them.
	x, e := scanExperiment(tx.QueryRow(ctx, "SELECT "+fields+" FROM experiments WHERE org=$1 AND id=$2 AND limit_tokens=$3 AND limit_micros=$4 AND execution_ceiling=$5 AND cell_id=$6 AND routing_generation=$7 AND calibration_unit IS NULL AND retention_phase='open'", k.OrganizationID, k.ExperimentID, b.Tokens, b.Micros, lb, s.cell, s.generation))
	if e == nil {
		if e = s.freshAuthority(ctx, tx, k, false); e == nil {
			return x, tx.Commit(ctx)
		}
		if errors.Is(e, core.ErrDenied) {
			e = core.ErrConflict
		}
		return core.Experiment{}, e
	}
	if !errors.Is(e, core.ErrNotFound) {
		return core.Experiment{}, e
	}
	x, e = scanExperiment(tx.QueryRow(ctx, "INSERT INTO experiments(org,id,revision,limit_tokens,limit_micros,cell_id,routing_generation,execution_limits,execution_ceiling) VALUES($1,$2,1,$3,$4,$5,$6,$7,$7) RETURNING "+fields, k.OrganizationID, k.ExperimentID, b.Tokens, b.Micros, s.cell, s.generation, lb))
	if e != nil {
		return x, e
	}
	if _, e = tx.Exec(ctx, `INSERT INTO recovery_scopes(org,run,namespace,epoch) SELECT $1,$2,admission_namespace,epoch FROM recovery_authority WHERE singleton`, k.OrganizationID, k.ExperimentID); e != nil {
		return x, e
	}
	if e = event(ctx, tx, k, "created", ""); e != nil {
		return x, e
	}
	return x, tx.Commit(ctx)
}

// All control and liability writers take the experiment lock first. Future
// ordinary agent messages need their own partition and must not use this lock.
func (s *Store) mutate(ctx context.Context, k core.Scope, f func(pgx.Tx, core.Experiment) error) error {
	return s.mutateLifecycle(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		if e := retentionGuard(ctx, tx, k, false); e != nil {
			return e
		}
		return f(tx, x)
	})
}
func (s *Store) mutateLifecycle(ctx context.Context, k core.Scope, f func(pgx.Tx, core.Experiment) error) error {
	if !validScope(k) {
		return core.ErrInvalid
	}
	tx, e := s.pool.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	x, e := scanExperiment(tx.QueryRow(ctx, "SELECT "+fields+" FROM experiments WHERE org=$1 AND id=$2 FOR UPDATE", k.OrganizationID, k.ExperimentID))
	if e != nil {
		return e
	}
	if e = f(tx, x); e != nil {
		return e
	}
	return dbError(tx.Commit(ctx))
}
func revision(v uint64) bool { return v <= math.MaxInt64 }
func nonnil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// Stored grants outlive their removed producer. Never reinterpret them as ordinary authority.
func refuseLegacyCalibration(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, k core.Scope) error {
	var historical bool
	if err := q.QueryRow(ctx, `SELECT calibration_unit IS NOT NULL OR calibration_deadline IS NOT NULL FROM experiments WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID).Scan(&historical); err != nil {
		return err
	}
	if historical {
		return core.ErrDenied
	}
	return nil
}
