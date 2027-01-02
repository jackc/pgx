package pgxpool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/internal/connstring"
	"github.com/jackc/pgx/v5/pgconn"
)

// Options supplies pool lifecycle policy and connection inputs for New2.
// Non-nil pointer fields override the connection string, including explicit
// zeros. MaxConns and HealthCheckPeriod override it when nonzero.
type Options struct {
	Connection pgx.ConnectOptions2
	// MaxConns defaults to the greatest of 4, runtime.NumCPU(), MinConns, and MinIdleConns.
	MaxConns     int32
	MinConns     *int32
	MinIdleConns *int32
	// MaxConnLifetime defaults to one hour. Zero disables age-based expiration.
	MaxConnLifetime       *time.Duration
	MaxConnLifetimeJitter *time.Duration
	// MaxConnIdleTime defaults to 30 minutes. With zero, each health check
	// can close any idle connection not needed to satisfy MinConns or
	// MinIdleConns.
	MaxConnIdleTime *time.Duration
	// HealthCheckPeriod defaults to one minute.
	HealthCheckPeriod time.Duration
	PingTimeout       *time.Duration
	// ConnectTimeout limits physical connection creation through the pool's
	// AfterConnect callback, independently of libpq's per-address connect_timeout.
	// Nil defaults to two minutes. Explicit zero disables the outer limit.
	ConnectTimeout *time.Duration
	AfterConnect   func(context.Context, *pgx.Conn) error
	PrepareConn    func(context.Context, *pgx.Conn) (bool, error)
	AfterRelease   func(*pgx.Conn) bool
	BeforeClose    func(*pgx.Conn)
	ShouldPing     func(context.Context, ShouldPingParams) bool
}

// Copy returns independent input values. Callbacks and tracers retain their
// own synchronization obligations when shared across connections.
func (o Options) Copy() Options {
	o.Connection = o.Connection.Copy()
	o.MinConns = copyPointer(o.MinConns)
	o.MinIdleConns = copyPointer(o.MinIdleConns)
	o.MaxConnLifetime = copyPointer(o.MaxConnLifetime)
	o.MaxConnLifetimeJitter = copyPointer(o.MaxConnLifetimeJitter)
	o.MaxConnIdleTime = copyPointer(o.MaxConnIdleTime)
	o.PingTimeout = copyPointer(o.PingTimeout)
	o.ConnectTimeout = copyPointer(o.ConnectTimeout)
	return o
}

func copyPointer[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func valueOr[T any](p *T, fallback T) T {
	if p != nil {
		return *p
	}
	return fallback
}

// New2 accepts the pool settings described by [ParseConfig] in connString.
// Pool settings are read once. Service files can only supply pgconn settings.
// Each physical connection calls pgx.Connect2 and resolves fresh external inputs.
// Ordinary checkout reuses live sessions. Config returns captured inputs
// and effective pool settings; use its ConnString and New2Options with New2 to
// create another pool. The snapshot cannot be passed to NewWithConfig.
//
// No changes are planned, but this API is not yet covered by semantic version
// guarantees, to allow for improvements that require breaking changes.
func New2(ctx context.Context, connString string, opts Options) (*Pool, error) {
	opts = opts.Copy()
	connection := opts.Connection.Copy()
	settings, remaining, err := connstring.Extract(connString, []string{
		"pool_max_conns", "pool_min_conns", "pool_min_idle_conns", "pool_max_conn_lifetime",
		"pool_max_conn_idle_time", "pool_health_check_period", "pool_max_conn_lifetime_jitter", "pool_ping_timeout",
	}, connection.ConnStringAllowedKeys)
	if err != nil {
		return nil, &pgconn.ConnectionError{Phase: "input", Err: err}
	}

	// All three parse-origin flags remain unset: the pool, pgx, and embedded
	// pgconn snapshots are inspection data, not legacy connection configs.
	config := &Config{
		new2ConnString: connString,
		ConnConfig:     &pgx.ConnConfig{Connect2String: remaining, Connect2Options: &connection, Tracer: connection.Tracer},
		New2Options:    &opts,
		AfterConnect:   opts.AfterConnect,
		PrepareConn:    opts.PrepareConn,
		AfterRelease:   opts.AfterRelease,
		BeforeClose:    opts.BeforeClose,
		ShouldPing:     opts.ShouldPing,
	}
	_, explicitMaxConns := settings["pool_max_conns"] // parsePoolSettings consumes the settings.
	explicitMaxConns = explicitMaxConns || opts.MaxConns != 0
	if key, err := config.parsePoolSettings(settings); err != nil {
		// The underlying parse error may quote the input value.
		return nil, &pgconn.ConnectionError{Phase: "input", Err: fmt.Errorf("invalid %s", key)}
	}
	// Validate individual string values even when overridden. Only compare
	// minimums with the maximum after applying all overrides.
	if err := config.validatePoolValues(); err != nil {
		return nil, &pgconn.ConnectionError{Phase: "input", Err: err}
	}

	config.MaxConns = cmp.Or(opts.MaxConns, config.MaxConns)
	config.MinConns = valueOr(opts.MinConns, config.MinConns)
	config.MinIdleConns = valueOr(opts.MinIdleConns, config.MinIdleConns)
	if !explicitMaxConns {
		// The default depends on the CPU count, which must not decide whether the minimums are valid.
		config.MaxConns = max(config.MaxConns, config.MinConns, config.MinIdleConns)
	}
	config.MaxConnLifetime = valueOr(opts.MaxConnLifetime, config.MaxConnLifetime)
	config.MaxConnLifetimeJitter = valueOr(opts.MaxConnLifetimeJitter, config.MaxConnLifetimeJitter)
	config.MaxConnIdleTime = valueOr(opts.MaxConnIdleTime, config.MaxConnIdleTime)
	config.HealthCheckPeriod = cmp.Or(opts.HealthCheckPeriod, config.HealthCheckPeriod)
	config.PingTimeout = valueOr(opts.PingTimeout, config.PingTimeout)
	timeout := valueOr(opts.ConnectTimeout, 2*time.Minute)
	if err := config.validatePoolValues(); err != nil {
		return nil, err
	}
	if config.MinConns > config.MaxConns || config.MinIdleConns > config.MaxConns {
		return nil, errors.New("invalid pool size")
	}
	if timeout < 0 {
		return nil, errors.New("invalid pool duration")
	}
	factory := func(ctx context.Context) (*pgx.Conn, error) {
		return pgx.Connect2(ctx, remaining, connection)
	}
	return newPool(ctx, config, factory, timeout)
}

func (c *Config) validatePoolValues() error {
	if c.MaxConns <= 0 || c.MinConns < 0 || c.MinIdleConns < 0 {
		return errors.New("invalid pool size")
	}
	if c.MaxConnLifetime < 0 || c.MaxConnIdleTime < 0 || c.HealthCheckPeriod <= 0 ||
		c.MaxConnLifetimeJitter < 0 || c.PingTimeout < 0 {
		return errors.New("invalid pool duration")
	}
	return nil
}
