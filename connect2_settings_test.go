package pgx_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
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
	require.NoError(t, os.WriteFile(file, []byte(contents.String()), 0600))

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
