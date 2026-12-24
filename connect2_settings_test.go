package pgx_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func TestConnect2ExecutionSettings(t *testing.T) {
	for _, input := range []string{
		"host=192.0.2.1 user=test statement_cache_capacity='4' sslmode=disable description_cache_capacity=6 default_query_exec_mode=exec",
		"postgres://test@192.0.2.1/db?statement_cache_capacity=bad&sslmode=disable&statement_cache_capacit%79=4&description_cache_capacity=6&default_query_exec_mode=%65xec",
	} {
		t.Run(input, func(t *testing.T) {
			var opts pgx.ConnectOptions2
			opts.DialFunc = mockConnect2Sessions(t, "", "").Dial
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			conn, err := pgx.Connect2(ctx, input, opts)
			require.NoError(t, err)
			cfg := conn.Config()
			conn.Close(ctx)
			require.Equal(t, input, cfg.ConnString())
			require.Equal(t, 4, cfg.StatementCacheCapacity)
			require.Equal(t, 6, cfg.DescriptionCacheCapacity)
			require.Equal(t, pgx.QueryExecModeExec, cfg.DefaultQueryExecMode)
			require.Nil(t, cfg.Connect2Options.StatementCacheCapacity)

			zero, mode := 0, pgx.QueryExecModeSimpleProtocol
			opts.StatementCacheCapacity = &zero
			opts.DescriptionCacheCapacity = &zero
			opts.DefaultQueryExecMode = &mode
			conn, err = pgx.Connect2(ctx, input, opts)
			require.NoError(t, err)
			cfg = conn.Config()
			conn.Close(ctx)
			require.Zero(t, cfg.StatementCacheCapacity)
			require.Zero(t, cfg.DescriptionCacheCapacity)
			require.Equal(t, mode, cfg.DefaultQueryExecMode)
		})
	}
}

func TestConnect2ExecutionSettingsValidation(t *testing.T) {
	var opts pgx.ConnectOptions2
	opts.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		t.Fatal("invalid input reached dialer")
		return nil, errors.New("unexpected dial")
	}
	for _, input := range []string{
		"statement_cache_capacity=-1", "description_cache_capacity=2147483648", "default_query_exec_mode=secret",
		"postgres:///db?statement_cache_capacity=",
	} {
		_, err := pgx.Connect2(t.Context(), input, opts)
		var ce *pgconn.ConnectionError
		require.ErrorAs(t, err, &ce)
		require.Equal(t, "input", ce.Phase)
		require.NotContains(t, err.Error(), "secret")
	}
	opts.ConnStringAllowedKeys = []string{"host"}
	for _, input := range []string{"statement_cache_capacity=4", "postgres://h?description_cache_capacit%79=6", "default_query_exec_mode=exec"} {
		_, err := pgx.Connect2(t.Context(), input, opts)
		require.ErrorContains(t, err, "ConnStringAllowedKeys")
	}
	opts.ConnStringAllowedKeys = []string{"statement_cache_capacity"}
	_, err := pgx.Connect2(t.Context(), "statement_cache_capacity=2 user=''", opts)
	require.ErrorContains(t, err, `key "user" is not in ConnStringAllowedKeys`)
}

func TestConnect2ServiceSettings(t *testing.T) {
	file := filepath.Join(t.TempDir(), "pg_service.conf")
	t.Setenv("PGSERVICEFILE", file)
	var contents strings.Builder
	contents.WriteString("[ok]\nhost=192.0.2.1\nuser=test\nsslmode=disable\n")
	params := []string{
		"statement_cache_capacity=4", "description_cache_capacity=6", "default_query_exec_mode=exec",
		"pool_max_conns=7", "pool_min_conns=1", "pool_min_idle_conns=2", "pool_max_conn_lifetime=2h",
		"pool_max_conn_idle_time=3m", "pool_max_conn_lifetime_jitter=1s", "pool_health_check_period=5s", "pool_ping_timeout=500ms",
	}
	for _, param := range params {
		key, _, _ := strings.Cut(param, "=")
		contents.WriteString("[" + key + "]\n" + param + "\n")
	}
	contents.WriteString("[legacy]\nuser=test\nsslmode=disable\n" + strings.Join(params, "\n") + "\n")
	require.NoError(t, os.WriteFile(file, []byte(contents.String()), 0o600))

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var opts pgx.ConnectOptions2
	mock := mockConnect2Sessions(t, "")
	opts.DialFunc = mock.Dial
	for _, param := range params {
		key, _, _ := strings.Cut(param, "=")
		_, err := pgconn.Connect2(ctx, param, opts.ConnectOptions2)
		require.ErrorContains(t, err, "unknown connection parameter")
		_, err = pgx.Connect2(ctx, "service="+key, opts)
		require.ErrorContains(t, err, "invalid service settings")
		require.ErrorContains(t, err, key)
	}
	_, err := pgx.Connect2(ctx, "service=statement_cache_capacity statement_cache_capacity=5", opts)
	require.ErrorContains(t, err, "invalid service settings")
	_, err = pgx.Connect2(ctx, "pool_max_conns=2", opts)
	require.ErrorContains(t, err, "unknown connection parameter")
	pool, err := pgxpool.New2(ctx, "service=pool_max_conns pool_max_conns=2", pgxpool.Options{Connection: opts})
	require.NoError(t, err)
	err = pool.Ping(ctx)
	pool.Close()
	require.ErrorContains(t, err, "invalid service settings")
	require.ErrorContains(t, err, "pool_max_conns")
	require.Empty(t, mock.Calls)
	c, err := pgx.Connect2(ctx, "service=ok", opts)
	require.NoError(t, err)
	c.Close(ctx)

	legacy, err := pgxpool.ParseConfig("service=legacy")
	require.NoError(t, err)
	require.Equal(t, 4, legacy.ConnConfig.StatementCacheCapacity)
	require.Equal(t, 6, legacy.ConnConfig.DescriptionCacheCapacity)
	require.Equal(t, pgx.QueryExecModeExec, legacy.ConnConfig.DefaultQueryExecMode)
	require.EqualValues(t, 7, legacy.MaxConns)
	require.EqualValues(t, 1, legacy.MinConns)
	require.EqualValues(t, 2, legacy.MinIdleConns)
	require.Equal(t, 2*time.Hour, legacy.MaxConnLifetime)
	require.Equal(t, 3*time.Minute, legacy.MaxConnIdleTime)
	require.Equal(t, time.Second, legacy.MaxConnLifetimeJitter)
	require.Equal(t, 5*time.Second, legacy.HealthCheckPeriod)
	require.Equal(t, 500*time.Millisecond, legacy.PingTimeout)
}

func TestNew2ConnectionStringSettings(t *testing.T) {
	const all = "pool_max_conns=7 pool_min_conns=1 pool_min_idle_conns=2 pool_max_conn_lifetime=2h " +
		"pool_max_conn_idle_time=3m pool_health_check_period=5s pool_max_conn_lifetime_jitter=1s pool_ping_timeout=500ms"
	input := "host=192.0.2.1 user=test sslmode=disable " + all
	var opts pgxpool.Options
	// Initial background connections may start before we inspect the config.
	opts.Connection.DialFunc = func(context.Context, string, string) (net.Conn, error) { return nil, errors.New("fixture") }
	pool, err := pgxpool.New2(t.Context(), input, opts)
	require.NoError(t, err)
	cfg := pool.Config()
	pool.Close()
	require.Equal(t, input, cfg.ConnString())
	require.EqualValues(t, 7, cfg.MaxConns)
	require.EqualValues(t, 1, cfg.MinConns)
	require.EqualValues(t, 2, cfg.MinIdleConns)
	require.Equal(t, 2*time.Hour, cfg.MaxConnLifetime)
	require.Equal(t, 3*time.Minute, cfg.MaxConnIdleTime)
	require.Equal(t, 5*time.Second, cfg.HealthCheckPeriod)
	require.Equal(t, time.Second, cfg.MaxConnLifetimeJitter)
	require.Equal(t, 500*time.Millisecond, cfg.PingTimeout)
	require.Nil(t, cfg.New2Options.MinConns)
	require.Nil(t, cfg.New2Options.PingTimeout)

	var count int32
	var duration time.Duration
	opts = pgxpool.Options{
		Connection: opts.Connection,
		MaxConns:   3, MinConns: &count, MinIdleConns: &count,
		MaxConnLifetime: &duration, MaxConnIdleTime: &duration, MaxConnLifetimeJitter: &duration, PingTimeout: &duration,
		HealthCheckPeriod: time.Hour,
	}
	pool, err = pgxpool.New2(t.Context(), input, opts)
	require.NoError(t, err)
	defer pool.Close()
	count, duration = 9, 9*time.Second
	cfg = pool.Config()
	require.EqualValues(t, 3, cfg.MaxConns)
	require.Zero(t, cfg.MinConns)
	require.Zero(t, cfg.MinIdleConns)
	require.Zero(t, cfg.MaxConnLifetime)
	require.Zero(t, cfg.MaxConnIdleTime)
	require.Zero(t, cfg.MaxConnLifetimeJitter)
	require.Zero(t, cfg.PingTimeout)
	require.Equal(t, time.Hour, cfg.HealthCheckPeriod)
	for _, ptr := range []*int32{cfg.New2Options.MinConns, cfg.New2Options.MinIdleConns} {
		require.Zero(t, *ptr)
		*ptr = 1
	}
	for _, ptr := range []*time.Duration{cfg.New2Options.MaxConnLifetimeJitter, cfg.New2Options.PingTimeout} {
		require.Zero(t, *ptr)
		*ptr = time.Second
	}
	fresh := pool.Config().New2Options
	require.Zero(t, *fresh.MinConns)
	require.Zero(t, *fresh.MinIdleConns)
	require.Zero(t, *fresh.MaxConnLifetimeJitter)
	require.Zero(t, *fresh.PingTimeout)
}

func TestNew2DefaultMaxConnsCoversMinimums(t *testing.T) {
	var opts pgxpool.Options
	opts.Connection.DialFunc = func(context.Context, string, string) (net.Conn, error) { return nil, errors.New("fixture") }
	defaultMax := max(4, int32(runtime.NumCPU()))
	minimum := defaultMax + 1

	for _, key := range []string{"pool_min_conns", "pool_min_idle_conns"} {
		input := fmt.Sprintf("host=192.0.2.1 user=test sslmode=disable %s=%d", key, minimum)
		pool, err := pgxpool.New2(t.Context(), input, opts)
		require.NoError(t, err, key)
		require.Equal(t, minimum, pool.Config().MaxConns, key)
		pool.Close()

		// An explicit maximum still has to cover the minimums.
		explicit := opts
		explicit.MaxConns = defaultMax
		_, err = pgxpool.New2(t.Context(), input, explicit)
		require.ErrorContains(t, err, "invalid pool size", key)
	}

	// Only the effective minimums raise the default.
	var zero int32
	opts.MinConns = &zero
	pool, err := pgxpool.New2(t.Context(), fmt.Sprintf("host=192.0.2.1 user=test sslmode=disable pool_min_conns=%d", minimum), opts)
	require.NoError(t, err)
	defer pool.Close()
	require.Equal(t, defaultMax, pool.Config().MaxConns)
}

func TestNew2LayeredSettings(t *testing.T) {
	for _, input := range []string{
		"pool_max_conns=3 host=192.0.2.1 user=test sslmode=disable pool_max_conns=1 statement_cache_capacity=4 description_cache_capacity=6 default_query_exec_mode=exec",
		"postgresql://test@192.0.2.1/db?pool_max_conns=3&sslmode=disable&statement_cache_capacity=4&pool_max_conn%73=1&description_cache_capacity=6&default_query_exec_mode=exec",
	} {
		t.Run(input, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var opts pgxpool.Options
			opts.Connection.DialFunc = mockConnect2Sessions(t, "", "", "").Dial
			opts.Connection.ConnStringAllowedKeys = []string{"host", "user", "dbname", "sslmode", "pool_max_conns", "statement_cache_capacity", "description_cache_capacity", "default_query_exec_mode"}
			pool, err := pgxpool.New2(ctx, input, opts)
			require.NoError(t, err)
			defer pool.Close()
			require.EqualValues(t, 1, pool.Stat().MaxConns())
			snapshot := pool.Config()
			require.Equal(t, input, snapshot.ConnString())
			connInput := snapshot.ConnConfig.ConnString()
			require.NotContains(t, connInput, "pool_max_conn")
			require.Contains(t, connInput, "statement_cache_capacity=4")
			direct, err := pgx.Connect2(ctx, connInput, *snapshot.ConnConfig.Connect2Options)
			require.NoError(t, err)
			direct.Close(ctx)
			for range 2 {
				c, err := pool.Acquire(ctx)
				require.NoError(t, err)
				config := c.Conn().Config()
				c.Conn().Close(ctx)
				c.Release()
				require.Equal(t, 4, config.StatementCacheCapacity)
				require.Equal(t, 6, config.DescriptionCacheCapacity)
				require.Equal(t, pgx.QueryExecModeExec, config.DefaultQueryExecMode)
				require.Equal(t, connInput, config.ConnString())
			}
		})
	}
}

func TestNew2InvalidStringSettings(t *testing.T) {
	for _, input := range []string{
		"pool_max_conns=0", "pool_min_conns=-1", "pool_min_idle_conns=2147483648",
		"pool_max_conns=1 pool_min_conns=2", "pool_max_conns=1 pool_min_idle_conns=2",
		"pool_max_conn_lifetime=-1s", "pool_max_conn_idle_time=''", "pool_max_conn_lifetime_jitter=-1m",
		"pool_health_check_period=0", "postgres:///db?password=secret&pool_ping_timeout=secret",
	} {
		pool, err := pgxpool.New2(t.Context(), input, pgxpool.Options{})
		require.Nil(t, pool, input)
		require.Error(t, err, input)
		require.NotContains(t, err.Error(), "secret")
	}
	var opts pgxpool.Options
	opts.MaxConns = 1
	_, err := pgxpool.New2(t.Context(), "pool_max_conns=-1", opts)
	require.ErrorContains(t, err, "invalid pool size")
	opts.Connection.ConnStringAllowedKeys = []string{"host"}
	for _, input := range []string{"pool_max_conns=1 pool_max_conns=2", "postgres://h?pool_%6din_conns=1"} {
		pool, err := pgxpool.New2(t.Context(), input, opts)
		require.Nil(t, pool)
		require.ErrorContains(t, err, "ConnStringAllowedKeys")
	}
}
