package pgxpool_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/internal/pgmock"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/pgxtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConnect(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	connString := os.Getenv("PGX_TEST_DATABASE")
	pool, err := pgxpool.New(ctx, connString)
	require.NoError(t, err)
	assert.Equal(t, connString, pool.Config().ConnString())
	pool.Close()
}

func TestConnectConfig(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	connString := os.Getenv("PGX_TEST_DATABASE")
	config, err := pgxpool.ParseConfig(connString)
	require.NoError(t, err)
	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	assertConfigsEqual(t, config, pool.Config(), "Pool.Config() returns original config")
	pool.Close()
}

func TestPoolBackgroundConnectionsContext(t *testing.T) {
	for _, minimum := range []string{"MinConns", "MinIdleConns"} {
		for _, cancellation := range []string{"before NewWithConfig", "after NewWithConfig", "deadline"} {
			t.Run(minimum+"/"+cancellation, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx := context.WithValue(context.Background(), ctxKey("pool constructor"), "value")
					ctx, cancel := context.WithTimeout(ctx, time.Second)
					defer cancel()
					if cancellation == "before NewWithConfig" {
						cancel()
					}

					config, err := pgxpool.ParseConfig("")
					require.NoError(t, err)
					config.MaxConns = 1
					config.HealthCheckPeriod = time.Hour
					if minimum == "MinConns" {
						config.MinConns = 1
					} else {
						config.MinIdleConns = 1
					}

					hookContexts := make(chan context.Context, 1)
					hookErrors := make(chan error, 1)
					config.BeforeConnect = func(ctx context.Context, _ *pgx.ConnConfig) error {
						hookContexts <- ctx
						<-ctx.Done()
						hookErrors <- ctx.Err()
						return ctx.Err()
					}

					start := time.Now()
					pool, err := pgxpool.NewWithConfig(ctx, config)
					require.NoError(t, err)
					defer pool.Close()
					hookCtx := <-hookContexts
					if cancellation == "after NewWithConfig" {
						cancel()
					}

					require.Equal(t, "value", hookCtx.Value(ctxKey("pool constructor")))
					deadline, ok := hookCtx.Deadline()
					require.True(t, ok)
					require.Equal(t, start.Add(time.Minute), deadline)

					time.Sleep(59 * time.Second)
					synctest.Wait()
					require.Error(t, ctx.Err())
					require.NoError(t, hookCtx.Err())
					require.EqualValues(t, 1, pool.Stat().ConstructingConns())

					time.Sleep(time.Second)
					synctest.Wait()
					require.ErrorIs(t, <-hookErrors, context.DeadlineExceeded)
					require.Zero(t, pool.Stat().TotalConns())

					// The health check retries with a fresh 60-second timeout after the startup attempt fails.
					time.Sleep(config.HealthCheckPeriod)
					synctest.Wait()
					hookCtx = <-hookContexts
					deadline, ok = hookCtx.Deadline()
					require.True(t, ok)
					require.Equal(t, time.Now().Add(time.Minute), deadline)
					time.Sleep(59 * time.Second)
					synctest.Wait()
					require.NoError(t, hookCtx.Err())
					require.EqualValues(t, 1, pool.Stat().ConstructingConns())
					time.Sleep(time.Second)
					synctest.Wait()
					require.ErrorIs(t, <-hookErrors, context.DeadlineExceeded)
					require.Zero(t, pool.Stat().TotalConns())
				})
			})
		}
	}
}

func TestPoolInitialConnectionError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config, err := pgxpool.ParseConfig("")
		require.NoError(t, err)
		config.MinConns = 1
		config.MaxConns = 1
		config.HealthCheckPeriod = time.Hour

		initialErr := errors.New("initial connection failed")
		acquireErr := errors.New("acquired connection failed")
		finishInitial := make(chan struct{})
		var attempts atomic.Int32
		config.BeforeConnect = func(ctx context.Context, _ *pgx.ConnConfig) error {
			if attempts.Add(1) == 1 {
				<-finishInitial
				return initialErr
			}
			return acquireErr
		}

		pool, err := pgxpool.NewWithConfig(context.Background(), config)
		require.NoError(t, err)
		defer pool.Close()
		synctest.Wait()
		require.EqualValues(t, 1, pool.Stat().ConstructingConns())
		close(finishInitial)
		synctest.Wait()
		require.Zero(t, pool.Stat().TotalConns())

		// The initial error is discarded. Acquire makes a new attempt and returns its error.
		_, err = pool.Acquire(context.Background())
		require.ErrorIs(t, err, acquireErr)
		require.EqualValues(t, 2, attempts.Load())
	})
}

func TestParseConfigExtractsPoolArguments(t *testing.T) {
	t.Parallel()

	config, err := pgxpool.ParseConfig("pool_max_conns=42 pool_min_conns=1 pool_min_idle_conns=2 pool_ping_timeout=250ms")
	assert.NoError(t, err)
	assert.EqualValues(t, 42, config.MaxConns)
	assert.EqualValues(t, 1, config.MinConns)
	assert.EqualValues(t, 2, config.MinIdleConns)
	assert.Equal(t, 250*time.Millisecond, config.PingTimeout)

	// Anything left in RuntimeParams is sent to the server as a startup parameter, which makes every connection fail
	// with "unrecognized configuration parameter".
	assert.NotContains(t, config.ConnConfig.Config.RuntimeParams, "pool_max_conns")
	assert.NotContains(t, config.ConnConfig.Config.RuntimeParams, "pool_min_conns")
	assert.NotContains(t, config.ConnConfig.Config.RuntimeParams, "pool_min_idle_conns")
	assert.NotContains(t, config.ConnConfig.Config.RuntimeParams, "pool_ping_timeout")

	config, err = pgxpool.ParseConfig("")
	assert.NoError(t, err)
	assert.Zero(t, config.PingTimeout)

	for _, v := range []string{"abc", "250"} {
		_, err := pgxpool.ParseConfig("pool_ping_timeout=" + v)
		assert.Errorf(t, err, "pool_ping_timeout=%s should be rejected", v)
	}
}

func TestConstructorIgnoresContext(t *testing.T) {
	t.Parallel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	assert.NoError(t, err)
	var cancel func()
	config.BeforeConnect = func(context.Context, *pgx.ConnConfig) error {
		// cancel the query's context before we actually Dial to ensure the Dial's
		// context isn't cancelled
		cancel()
		return nil
	}

	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	require.NoError(t, err)

	assert.EqualValues(t, 0, pool.Stat().TotalConns())

	var ctx context.Context
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	_, err = pool.Exec(ctx, "SELECT 1")
	assert.ErrorIs(t, err, context.Canceled)
	assert.EqualValues(t, 1, pool.Stat().TotalConns())
}

func TestConnectConfigRequiresConnConfigFromParseConfig(t *testing.T) {
	t.Parallel()

	config := &pgxpool.Config{}

	require.PanicsWithValue(t, "config must be created by ParseConfig", func() { pgxpool.NewWithConfig(context.Background(), config) })
}

func TestConfigCopyReturnsEqualConfig(t *testing.T) {
	connString := "postgres://jack:secret@localhost:5432/mydb?application_name=pgxtest&search_path=myschema&connect_timeout=5"
	original, err := pgxpool.ParseConfig(connString)
	require.NoError(t, err)

	copied := original.Copy()

	assertConfigsEqual(t, original, copied, t.Name())
}

func TestConfigCopyCanBeUsedToConnect(t *testing.T) {
	connString := os.Getenv("PGX_TEST_DATABASE")
	original, err := pgxpool.ParseConfig(connString)
	require.NoError(t, err)

	copied := original.Copy()
	assert.NotPanics(t, func() {
		_, err = pgxpool.NewWithConfig(context.Background(), copied)
	})
	assert.NoError(t, err)
}

func TestPoolAcquireAndConnRelease(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	c, err := pool.Acquire(ctx)
	require.NoError(t, err)
	c.Release()
}

func TestPoolAcquireAndConnHijack(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	c, err := pool.Acquire(ctx)
	require.NoError(t, err)

	connsBeforeHijack := pool.Stat().TotalConns()

	conn := c.Hijack()
	defer conn.Close(ctx)

	connsAfterHijack := pool.Stat().TotalConns()
	require.Equal(t, connsBeforeHijack-1, connsAfterHijack)

	var n int32
	err = conn.QueryRow(ctx, `select 1`).Scan(&n)
	require.NoError(t, err)
	require.Equal(t, int32(1), n)
}

func TestPoolAcquireChecksIdleConns(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	controllerConn, err := pgx.Connect(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer controllerConn.Close(ctx)
	pgxtest.SkipCockroachDB(t, controllerConn, "Server does not support pg_terminate_backend() (https://github.com/cockroachdb/cockroach/issues/35897)")

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	var conns []*pgxpool.Conn
	for range 3 {
		c, err := pool.Acquire(ctx)
		require.NoError(t, err)
		conns = append(conns, c)
	}

	require.EqualValues(t, 3, pool.Stat().TotalConns())

	var pids []uint32
	var originalConns []*pgx.Conn
	for _, c := range conns {
		pids = append(pids, c.Conn().PgConn().PID())
		originalConns = append(originalConns, c.Conn())
		c.Release()
	}

	_, err = controllerConn.Exec(ctx, `select pg_terminate_backend(n) from unnest($1::int[]) n`, pids)
	require.NoError(t, err)

	// All conns are dead they don't know it and neither does the pool.
	require.EqualValues(t, 3, pool.Stat().TotalConns())

	// Wait long enough so the pool will realize it needs to check the connections.
	time.Sleep(time.Second)

	// Pool should try all existing connections and find them dead, then create a new connection which should successfully ping.
	err = pool.Ping(ctx)
	require.NoError(t, err)

	// The original 3 conns should have been terminated and the a new conn established for the ping.
	require.EqualValues(t, 1, pool.Stat().TotalConns())
	c, err := pool.Acquire(ctx)
	require.NoError(t, err)

	newConn := c.Conn()
	c.Release()

	// Compare connections by identity instead of by backend PID. PostgreSQL can assign a terminated backend's PID to a
	// new backend, which made this test flaky in CI.
	for _, originalConn := range originalConns {
		require.NotSame(t, originalConn, newConn)
	}
}

func TestPoolAcquireChecksIdleConnsWithShouldPing(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	controllerConn, err := pgx.Connect(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer controllerConn.Close(ctx)

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	// Replace the default ShouldPing func
	var shouldPingLastCalledWith *pgxpool.ShouldPingParams
	config.ShouldPing = func(ctx context.Context, params pgxpool.ShouldPingParams) bool {
		shouldPingLastCalledWith = &params
		return false
	}

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	const idleTime = 200 * time.Millisecond

	c, err := pool.Acquire(ctx)
	require.NoError(t, err)
	c.Release()

	time.Sleep(idleTime)

	c, err = pool.Acquire(ctx)
	require.NoError(t, err)
	conn := c.Conn()

	require.NotNil(t, shouldPingLastCalledWith)
	assert.Equal(t, conn, shouldPingLastCalledWith.Conn)
	// Only the lower bound can be asserted. A busy machine can delay the acquire arbitrarily long after the sleep,
	// which made an upper bound assertion flaky in CI.
	assert.GreaterOrEqual(t, shouldPingLastCalledWith.IdleDuration, idleTime)

	c.Release()
}

// https://github.com/jackc/pgx/issues/2379
func TestPoolAcquireWithMaxConnsEqualsMaxInt32(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	config.MaxConns = math.MaxInt32

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	c, err := pool.Acquire(ctx)
	require.NoError(t, err)
	c.Release()
}

func TestPoolAcquireFunc(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	var n int32
	err = pool.AcquireFunc(ctx, func(c *pgxpool.Conn) error {
		return c.QueryRow(ctx, "select 1").Scan(&n)
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
}

func TestPoolAcquireFuncReturnsFnError(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	err = pool.AcquireFunc(ctx, func(c *pgxpool.Conn) error {
		return fmt.Errorf("some error")
	})
	require.EqualError(t, err, "some error")
}

func TestPoolBeforeConnect(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	config.BeforeConnect = func(ctx context.Context, cfg *pgx.ConnConfig) error {
		cfg.Config.RuntimeParams["application_name"] = "pgx"
		return nil
	}

	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer db.Close()

	var str string
	err = db.QueryRow(ctx, "SHOW application_name").Scan(&str)
	require.NoError(t, err)
	assert.EqualValues(t, "pgx", str)
}

func TestPoolAfterConnect(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	config.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		_, err := c.Prepare(ctx, "ps1", "select 1")
		return err
	}

	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer db.Close()

	var n int32
	err = db.QueryRow(ctx, "ps1").Scan(&n)
	require.NoError(t, err)
	assert.EqualValues(t, 1, n)
}

func TestPoolBeforeAcquire(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	acquireAttempts := 0

	config.BeforeAcquire = func(ctx context.Context, c *pgx.Conn) bool {
		acquireAttempts++
		return acquireAttempts%2 == 0
	}

	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer db.Close()

	func() {
		for range 4 {
			conn, err := db.Acquire(ctx)
			require.NoError(t, err)
			defer conn.Release()
		}
	}()
	waitForReleaseToComplete()

	assert.EqualValues(t, 8, acquireAttempts)

	conns := db.AcquireAllIdle(ctx)
	assert.Len(t, conns, 2)

	for _, c := range conns {
		c.Release()
	}
	waitForReleaseToComplete()

	assert.EqualValues(t, 12, acquireAttempts)
}

func TestPoolPrepareConn(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	acquireAttempts := 0

	config.PrepareConn = func(context.Context, *pgx.Conn) (bool, error) {
		acquireAttempts++
		var err error
		if acquireAttempts%3 == 0 {
			err = errors.New("PrepareConn error")
		}
		return acquireAttempts%2 == 0, err
	}

	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(db.Close)

	var errorCount int
	conns := make([]*pgxpool.Conn, 0, 4)
	for {
		conn, err := db.Acquire(ctx)
		if err != nil {
			errorCount++
			continue
		}
		conns = append(conns, conn)
		if len(conns) == 4 {
			break
		}
	}
	const wantErrorCount = 3
	assert.Equal(t, wantErrorCount, errorCount, "Acquire() should have failed %d times", wantErrorCount)

	for _, c := range conns {
		c.Release()
	}
	waitForReleaseToComplete()

	assert.EqualValues(t, len(conns)*2+wantErrorCount-1, acquireAttempts)

	conns = db.AcquireAllIdle(ctx)
	assert.Len(t, conns, 1)

	for _, c := range conns {
		c.Release()
	}
	waitForReleaseToComplete()

	assert.EqualValues(t, 14, acquireAttempts)
}

func TestPoolAfterRelease(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	func() {
		pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
		require.NoError(t, err)
		defer pool.Close()
	}()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	afterReleaseCount := 0

	config.AfterRelease = func(c *pgx.Conn) bool {
		afterReleaseCount++
		return afterReleaseCount%2 == 1
	}

	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer db.Close()

	// Count distinct connections by identity instead of by backend PID. PostgreSQL can assign a terminated backend's
	// PID to a new backend, which made this test flaky in CI. Retaining the connections in the map also prevents them
	// from being garbage collected, so a destroyed connection's address cannot be reused either.
	distinctConns := map[*pgx.Conn]struct{}{}

	for range 10 {
		conn, err := db.Acquire(ctx)
		assert.NoError(t, err)
		distinctConns[conn.Conn()] = struct{}{}
		conn.Release()
		waitForReleaseToComplete()
	}

	assert.EqualValues(t, 5, len(distinctConns))
}

func TestPoolBeforeClose(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	func() {
		pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
		require.NoError(t, err)
		defer pool.Close()
	}()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	connPIDs := make(chan uint32, 5)
	config.BeforeClose = func(c *pgx.Conn) {
		connPIDs <- c.PgConn().PID()
	}

	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer db.Close()

	acquiredPIDs := make([]uint32, 0, 5)
	closedPIDs := make([]uint32, 0, 5)
	for range 5 {
		conn, err := db.Acquire(ctx)
		assert.NoError(t, err)
		acquiredPIDs = append(acquiredPIDs, conn.Conn().PgConn().PID())
		conn.Release()
		db.Reset()
		closedPIDs = append(closedPIDs, <-connPIDs)
	}

	assert.ElementsMatch(t, acquiredPIDs, closedPIDs)
}

func TestPoolAcquireAllIdle(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	db, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer db.Close()

	conns := make([]*pgxpool.Conn, 3)
	for i := range conns {
		conns[i], err = db.Acquire(ctx)
		assert.NoError(t, err)
	}

	for _, c := range conns {
		if c != nil {
			c.Release()
		}
	}
	waitForReleaseToComplete()

	conns = db.AcquireAllIdle(ctx)
	assert.Len(t, conns, 3)

	for _, c := range conns {
		c.Release()
	}
}

func TestPoolReset(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	db, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer db.Close()

	conns := make([]*pgxpool.Conn, 3)
	for i := range conns {
		conns[i], err = db.Acquire(ctx)
		assert.NoError(t, err)
	}

	db.Reset()

	for _, c := range conns {
		if c != nil {
			c.Release()
		}
	}
	waitForReleaseToComplete()

	require.EqualValues(t, 0, db.Stat().TotalConns())
}

func TestConnReleaseChecksMaxConnLifetime(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	config.MaxConnLifetime = 250 * time.Millisecond

	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer db.Close()

	c, err := db.Acquire(ctx)
	require.NoError(t, err)

	time.Sleep(config.MaxConnLifetime)

	c.Release()
	waitForReleaseToComplete()

	stats := db.Stat()
	assert.EqualValues(t, 0, stats.TotalConns())
}

func TestConnReleaseClosesBusyConn(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	db, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer db.Close()

	c, err := db.Acquire(ctx)
	require.NoError(t, err)

	_, err = c.Query(ctx, "select generate_series(1,10)")
	require.NoError(t, err)

	c.Release()
	waitForReleaseToComplete()

	// wait for the connection to actually be destroyed
	for range 1000 {
		if db.Stat().TotalConns() == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	stats := db.Stat()
	assert.EqualValues(t, 0, stats.TotalConns())
}

func TestPoolBackgroundChecksMaxConnLifetime(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	config.MaxConnLifetime = 100 * time.Millisecond
	config.HealthCheckPeriod = 100 * time.Millisecond

	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer db.Close()

	c, err := db.Acquire(ctx)
	require.NoError(t, err)
	c.Release()
	time.Sleep(config.MaxConnLifetime + 500*time.Millisecond)

	stats := db.Stat()
	assert.EqualValues(t, 0, stats.TotalConns())
	assert.EqualValues(t, 0, stats.MaxIdleDestroyCount())
	assert.EqualValues(t, 1, stats.MaxLifetimeDestroyCount())
	assert.EqualValues(t, 1, stats.NewConnsCount())
}

func TestPoolBackgroundChecksMaxConnIdleTime(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	config.MaxConnLifetime = 1 * time.Minute
	config.MaxConnIdleTime = 100 * time.Millisecond
	config.HealthCheckPeriod = 150 * time.Millisecond

	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer db.Close()

	c, err := db.Acquire(ctx)
	require.NoError(t, err)
	c.Release()
	time.Sleep(config.HealthCheckPeriod)

	for range 1000 {
		if db.Stat().TotalConns() == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	stats := db.Stat()
	assert.EqualValues(t, 0, stats.TotalConns())
	assert.EqualValues(t, 1, stats.MaxIdleDestroyCount())
	assert.EqualValues(t, 0, stats.MaxLifetimeDestroyCount())
	assert.EqualValues(t, 1, stats.NewConnsCount())
}

func TestPoolBackgroundChecksMinConns(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	config.HealthCheckPeriod = 100 * time.Millisecond
	config.MinConns = 2

	db, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer db.Close()

	stats := db.Stat()
	for !(stats.IdleConns() == 2 && stats.MaxLifetimeDestroyCount() == 0 && stats.NewConnsCount() == 2) && ctx.Err() == nil {
		time.Sleep(50 * time.Millisecond)
		stats = db.Stat()
	}
	require.EqualValues(t, 2, stats.IdleConns())
	require.EqualValues(t, 0, stats.MaxLifetimeDestroyCount())
	require.EqualValues(t, 2, stats.NewConnsCount())

	c, err := db.Acquire(ctx)
	require.NoError(t, err)

	stats = db.Stat()
	require.EqualValues(t, 1, stats.IdleConns())
	require.EqualValues(t, 0, stats.MaxLifetimeDestroyCount())
	require.EqualValues(t, 2, stats.NewConnsCount())

	err = c.Conn().Close(ctx)
	require.NoError(t, err)
	c.Release()

	stats = db.Stat()
	for !(stats.IdleConns() == 2 && stats.MaxIdleDestroyCount() == 0 && stats.NewConnsCount() == 3) && ctx.Err() == nil {
		time.Sleep(50 * time.Millisecond)
		stats = db.Stat()
	}
	require.EqualValues(t, 2, stats.TotalConns())
	require.EqualValues(t, 0, stats.MaxIdleDestroyCount())
	require.EqualValues(t, 3, stats.NewConnsCount())
}

func TestPoolExec(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	testExec(t, ctx, pool)
}

func TestPoolQuery(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	// Test common usage
	testQuery(t, ctx, pool)
	waitForReleaseToComplete()

	// Test expected pool behavior
	rows, err := pool.Query(ctx, "select generate_series(1,$1)", 10)
	require.NoError(t, err)

	stats := pool.Stat()
	assert.EqualValues(t, 1, stats.AcquiredConns())
	assert.EqualValues(t, 1, stats.TotalConns())

	rows.Close()
	assert.NoError(t, rows.Err())
	waitForReleaseToComplete()

	stats = pool.Stat()
	assert.EqualValues(t, 0, stats.AcquiredConns())
	assert.EqualValues(t, 1, stats.TotalConns())
}

func TestPoolQueryRow(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	testQueryRow(t, ctx, pool)
	waitForReleaseToComplete()

	stats := pool.Stat()
	assert.EqualValues(t, 0, stats.AcquiredConns())
	assert.EqualValues(t, 1, stats.TotalConns())
}

// https://github.com/jackc/pgx/issues/677
func TestPoolQueryRowErrNoRows(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	err = pool.QueryRow(ctx, "select n from generate_series(1,10) n where n=0").Scan(nil)
	require.Equal(t, pgx.ErrNoRows, err)
}

// https://github.com/jackc/pgx/issues/1628
func TestPoolQueryRowScanPanicReleasesConnection(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	require.Panics(t, func() {
		var greeting *string
		pool.QueryRow(ctx, "select 'Hello, world!'").Scan(greeting) // Note lack of &. This means that a typed nil is passed to Scan.
	})

	// If the connection is not released this will block forever in the defer pool.Close().
}

func TestPoolSendBatch(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	testSendBatch(t, ctx, pool)
	waitForReleaseToComplete()

	stats := pool.Stat()
	assert.EqualValues(t, 0, stats.AcquiredConns())
	assert.EqualValues(t, 1, stats.TotalConns())
}

func TestPoolCopyFrom(t *testing.T) {
	// Not able to use testCopyFrom because it relies on temporary tables and the pool may run subsequent calls under
	// different connections.
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	_, err = pool.Exec(ctx, `drop table if exists poolcopyfromtest`)
	require.NoError(t, err)

	_, err = pool.Exec(ctx, `create table poolcopyfromtest(a int2, b int4, c int8, d varchar, e text, f date, g timestamptz)`)
	require.NoError(t, err)
	defer pool.Exec(ctx, `drop table poolcopyfromtest`)

	tzedTime := time.Date(2010, 2, 3, 4, 5, 6, 0, time.Local)

	inputRows := [][]any{
		{int16(0), int32(1), int64(2), "abc", "efg", time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), tzedTime},
		{nil, nil, nil, nil, nil, nil, nil},
	}

	copyCount, err := pool.CopyFrom(ctx, pgx.Identifier{"poolcopyfromtest"}, []string{"a", "b", "c", "d", "e", "f", "g"}, pgx.CopyFromRows(inputRows))
	assert.NoError(t, err)
	assert.EqualValues(t, len(inputRows), copyCount)

	rows, err := pool.Query(ctx, "select * from poolcopyfromtest")
	assert.NoError(t, err)

	var outputRows [][]any
	for rows.Next() {
		row, err := rows.Values()
		if err != nil {
			t.Errorf("Unexpected error for rows.Values(): %v", err)
		}
		outputRows = append(outputRows, row)
	}

	assert.NoError(t, rows.Err())
	assert.Equal(t, inputRows, outputRows)
}

func TestConnReleaseClosesConnInFailedTransaction(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	c, err := pool.Acquire(ctx)
	require.NoError(t, err)

	pid := c.Conn().PgConn().PID()

	assert.Equal(t, byte('I'), c.Conn().PgConn().TxStatus())

	_, err = c.Exec(ctx, "begin")
	assert.NoError(t, err)

	assert.Equal(t, byte('T'), c.Conn().PgConn().TxStatus())

	_, err = c.Exec(ctx, "selct")
	assert.Error(t, err)

	assert.Equal(t, byte('E'), c.Conn().PgConn().TxStatus())

	c.Release()
	waitForReleaseToComplete()

	c, err = pool.Acquire(ctx)
	require.NoError(t, err)

	assert.NotEqual(t, pid, c.Conn().PgConn().PID())
	assert.Equal(t, byte('I'), c.Conn().PgConn().TxStatus())

	c.Release()
}

func TestConnReleaseClosesConnInTransaction(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	c, err := pool.Acquire(ctx)
	require.NoError(t, err)

	pid := c.Conn().PgConn().PID()

	assert.Equal(t, byte('I'), c.Conn().PgConn().TxStatus())

	_, err = c.Exec(ctx, "begin")
	assert.NoError(t, err)

	assert.Equal(t, byte('T'), c.Conn().PgConn().TxStatus())

	c.Release()
	waitForReleaseToComplete()

	c, err = pool.Acquire(ctx)
	require.NoError(t, err)

	assert.NotEqual(t, pid, c.Conn().PgConn().PID())
	assert.Equal(t, byte('I'), c.Conn().PgConn().TxStatus())

	c.Release()
}

func TestConnReleaseDestroysClosedConn(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	c, err := pool.Acquire(ctx)
	require.NoError(t, err)

	err = c.Conn().Close(ctx)
	require.NoError(t, err)

	assert.EqualValues(t, 1, pool.Stat().TotalConns())

	c.Release()
	waitForReleaseToComplete()

	// wait for the connection to actually be destroyed
	for range 1000 {
		if pool.Stat().TotalConns() == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	assert.EqualValues(t, 0, pool.Stat().TotalConns())
}

func TestConnPoolQueryConcurrentLoad(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	n := 100
	done := make(chan bool)

	for range n {
		go func() {
			defer func() { done <- true }()
			testQuery(t, ctx, pool)
			testQueryRow(t, ctx, pool)
		}()
	}

	for range n {
		<-done
	}
}

func TestConnReleaseWhenBeginFail(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	db, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer db.Close()

	tx, err := db.BeginTx(ctx, pgx.TxOptions{
		IsoLevel: pgx.TxIsoLevel("foo"),
	})
	require.Error(t, err)
	require.Zero(t, tx)

	require.EqualValues(t, 1, db.Stat().TotalConns())

	var n int
	require.NoError(t, db.QueryRow(ctx, "select 1").Scan(&n))
	require.EqualValues(t, 1, n)
}

func TestConnDestroyedWhenBeginFailsFatally(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	controllerConn, err := pgx.Connect(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer controllerConn.Close(ctx)
	pgxtest.SkipCockroachDB(t, controllerConn, "Server does not support pg_terminate_backend() (https://github.com/cockroachdb/cockroach/issues/35897)")

	db, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer db.Close()

	tx, err := db.BeginTx(ctx, pgx.TxOptions{BeginQuery: "select pg_terminate_backend(pg_backend_pid())"})
	require.Error(t, err)
	require.Zero(t, tx)

	for range 1000 {
		if db.Stat().TotalConns() == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	require.EqualValues(t, 0, db.Stat().TotalConns())
}

func TestTxBeginFuncNestedTransactionCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	db, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer db.Close()

	createSql := `
		drop table if exists pgxpooltx;
    create temporary table pgxpooltx(
      id integer,
      unique (id)
    );
  `

	_, err = db.Exec(ctx, createSql)
	require.NoError(t, err)

	defer func() {
		db.Exec(ctx, "drop table pgxpooltx")
	}()

	err = pgx.BeginFunc(ctx, db, func(db pgx.Tx) error {
		_, err := db.Exec(ctx, "insert into pgxpooltx(id) values (1)")
		require.NoError(t, err)

		err = pgx.BeginFunc(ctx, db, func(db pgx.Tx) error {
			_, err := db.Exec(ctx, "insert into pgxpooltx(id) values (2)")
			require.NoError(t, err)

			err = pgx.BeginFunc(ctx, db, func(db pgx.Tx) error {
				_, err := db.Exec(ctx, "insert into pgxpooltx(id) values (3)")
				require.NoError(t, err)
				return nil
			})
			require.NoError(t, err)
			return nil
		})
		require.NoError(t, err)
		return nil
	})
	require.NoError(t, err)

	var n int64
	err = db.QueryRow(ctx, "select count(*) from pgxpooltx").Scan(&n)
	require.NoError(t, err)
	require.EqualValues(t, 3, n)
}

func TestTxBeginFuncNestedTransactionRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	db, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer db.Close()

	createSql := `
		drop table if exists pgxpooltx;
    create temporary table pgxpooltx(
      id integer,
      unique (id)
    );
  `

	_, err = db.Exec(ctx, createSql)
	require.NoError(t, err)

	defer func() {
		db.Exec(ctx, "drop table pgxpooltx")
	}()

	err = pgx.BeginFunc(ctx, db, func(db pgx.Tx) error {
		_, err := db.Exec(ctx, "insert into pgxpooltx(id) values (1)")
		require.NoError(t, err)

		err = pgx.BeginFunc(ctx, db, func(db pgx.Tx) error {
			_, err := db.Exec(ctx, "insert into pgxpooltx(id) values (2)")
			require.NoError(t, err)
			return errors.New("do a rollback")
		})
		require.EqualError(t, err, "do a rollback")

		_, err = db.Exec(ctx, "insert into pgxpooltx(id) values (3)")
		require.NoError(t, err)

		return nil
	})
	require.NoError(t, err)

	var n int64
	err = db.QueryRow(ctx, "select count(*) from pgxpooltx").Scan(&n)
	require.NoError(t, err)
	require.EqualValues(t, 2, n)
}

func TestIdempotentPoolClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	// Close the open pool.
	require.NotPanics(t, func() { pool.Close() })

	// Close the already closed pool.
	require.NotPanics(t, func() { pool.Close() })
}

func TestConnectEagerlyReachesMinPoolSize(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	config.MinConns = int32(12)
	config.MaxConns = int32(15)

	var acquireAttempts atomic.Int64
	var connectAttempts atomic.Int64

	config.PrepareConn = func(ctx context.Context, conn *pgx.Conn) (bool, error) {
		acquireAttempts.Add(1)
		return true, nil
	}
	config.BeforeConnect = func(ctx context.Context, cfg *pgx.ConnConfig) error {
		connectAttempts.Add(1)
		return nil
	}

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	for range 500 {
		time.Sleep(10 * time.Millisecond)

		stat := pool.Stat()
		if stat.IdleConns() == 12 && stat.AcquireCount() == 0 && stat.TotalConns() == 12 && acquireAttempts.Load() == 0 && connectAttempts.Load() == 12 {
			return
		}
	}

	t.Fatal("did not reach min pool size")
}

func TestPoolSendBatchBatchCloseTwice(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	errChan := make(chan error)
	testCount := 5000

	for range testCount {
		go func() {
			batch := &pgx.Batch{}
			batch.Queue("select 1")
			batch.Queue("select 2")

			br := pool.SendBatch(ctx, batch)
			defer br.Close()

			var err error
			var n int32
			err = br.QueryRow().Scan(&n)
			if err != nil {
				errChan <- err
				return
			}
			if n != 1 {
				errChan <- fmt.Errorf("expected 1 got %v", n)
				return
			}

			err = br.QueryRow().Scan(&n)
			if err != nil {
				errChan <- err
				return
			}
			if n != 2 {
				errChan <- fmt.Errorf("expected 2 got %v", n)
				return
			}

			err = br.Close()
			errChan <- err
		}()
	}

	for range testCount {
		err := <-errChan
		assert.NoError(t, err)
	}
}

func TestPoolAcquireDestroysExpiredIdleConn(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	config.MaxConnLifetime = 250 * time.Millisecond
	config.HealthCheckPeriod = 10 * time.Second

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	// Acquire and release before expiry so the connection goes idle while still valid.
	c, err := pool.Acquire(ctx)
	require.NoError(t, err)
	c.Release()
	waitForReleaseToComplete()

	require.EqualValues(t, 1, pool.Stat().TotalConns())
	require.EqualValues(t, 0, pool.Stat().MaxLifetimeDestroyCount())

	// Wait for the idle connection to expire.
	time.Sleep(config.MaxConnLifetime + 100*time.Millisecond)

	// Acquire should pick up the expired idle conn, the new isExpired check in Acquire
	// destroys it, and a fresh connection is created.
	c, err = pool.Acquire(ctx)
	require.NoError(t, err)
	c.Release()

	// Give destroy time to settle.
	time.Sleep(500 * time.Millisecond)

	stats := pool.Stat()
	require.EqualValues(t, 1, stats.MaxLifetimeDestroyCount())
	require.EqualValues(t, 1, stats.TotalConns())
}

func TestPoolAcquireUnlimitedLifetimeDoesNotExpire(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	// A MaxConnLifetime of zero means connections never expire due to age. The
	// acquire-time expiry check must not treat such connections as expired,
	// otherwise Acquire destroys and recreates them in a loop and ultimately fails.
	config.MaxConnLifetime = 0
	// Wait for the health check to return the connection instead of creating another.
	config.MaxConns = 1
	config.HealthCheckPeriod = 100 * time.Millisecond

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	// Establish a single connection and remember its identity.
	c, err := pool.Acquire(ctx)
	require.NoError(t, err)
	firstConn := c.Conn()
	c.Release()
	waitForReleaseToComplete()

	require.EqualValues(t, 1, pool.Stat().TotalConns())

	// Give the background health check several chances to (wrongly) reap the conn.
	time.Sleep(500 * time.Millisecond)

	// Re-acquiring must succeed and hand back the very same connection: it was
	// neither expired at acquire time nor destroyed by the health check.
	for range 5 {
		c, err = pool.Acquire(ctx)
		require.NoError(t, err)
		currentConn := c.Conn()
		c.Release()
		require.Same(t, firstConn, currentConn)
		waitForReleaseToComplete()
	}

	stats := pool.Stat()
	require.EqualValues(t, 0, stats.MaxLifetimeDestroyCount())
	require.EqualValues(t, 1, stats.TotalConns())
}

func TestPoolAcquirePingTimeout(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	config.PingTimeout = 200 * time.Millisecond
	config.ConnConfig.DialFunc = newDelayProxyDialFunc(500 * time.Millisecond)

	var originalConn *pgx.Conn
	// Only ping the original connection to force creation of a new connection
	config.ShouldPing = func(_ context.Context, params pgxpool.ShouldPingParams) bool {
		return originalConn != nil && params.Conn == originalConn
	}

	// Limit to a single connection to ensure the same connection is reused
	config.MinConns = 1
	config.MaxConns = 1

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	c, err := pool.Acquire(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, pool.Stat().TotalConns())
	originalConn = c.Conn()

	c.Release()
	require.EqualValues(t, 1, pool.Stat().TotalConns())

	c, err = pool.Acquire(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, pool.Stat().TotalConns())
	newConn := c.Conn()

	c.Release()

	require.EqualValues(t, 1, pool.Stat().TotalConns())
	assert.Nil(t, ctx.Err())
	assert.NotSame(t, originalConn, newConn,
		"Expected new connection due to ping timeout, but got same connection")
}

// https://github.com/jackc/pgx/issues/2680
func TestPoolAcquireCanceledDuringPingKeepsConn(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	config, err := pgxpool.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	config.ConnConfig.DialFunc = newDelayProxyDialFunc(200 * time.Millisecond)
	config.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return true }
	config.MaxConns = 1

	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	defer pool.Close()

	c, err := pool.Acquire(ctx)
	require.NoError(t, err)
	originalConn := c.Conn()
	c.Release()

	acquireCtx, acquireCancel := context.WithCancel(ctx)
	defer acquireCancel()
	time.AfterFunc(50*time.Millisecond, acquireCancel)
	c, err = pool.Acquire(acquireCtx)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, c)

	c, err = pool.Acquire(ctx)
	require.NoError(t, err)
	newConn := c.Conn()
	c.Release()

	require.Same(t, originalConn, newConn)
	require.EqualValues(t, 1, pool.Stat().NewConnsCount())
}

func TestPoolAcquireCanceledDuringStalledPing(t *testing.T) {
	for _, pingTimeout := range []time.Duration{0, 10 * time.Second} {
		t.Run(pingTimeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				client, server := net.Pipe()
				defer client.Close()
				defer server.Close()
				pingStarted := make(chan struct{})
				serverDone := make(chan error, 1)
				go func() {
					defer server.Close()
					backend := pgproto3.NewBackend(server, server)
					script := pgmock.Script{Steps: append(pgmock.AcceptUnauthenticatedConnRequestSteps(),
						pgmock.ExpectAnyMessage(&pgproto3.Query{}))}
					if err := script.Run(backend); err != nil {
						serverDone <- err
						close(pingStarted)
						return
					}
					close(pingStarted)
					// Never answer the ping. Only connection cleanup can finish this.
					serverDone <- pgmock.WaitForClose().Step(backend)
				}()

				config, err := pgxpool.ParseConfig("host=127.0.0.1 sslmode=disable")
				require.NoError(t, err)
				config.MaxConns = 1
				config.HealthCheckPeriod = time.Hour
				config.PingTimeout = pingTimeout
				config.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return true }
				var dialed bool
				config.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
					if dialed {
						return nil, errors.New("no additional connections")
					}
					dialed = true
					return client, nil
				}
				pool, err := pgxpool.NewWithConfig(context.Background(), config)
				require.NoError(t, err)
				defer func() {
					client.Close()
					server.Close()
					pool.Close()
				}()

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				acquireDone := make(chan error, 1)
				go func() {
					c, err := pool.Acquire(ctx)
					if c != nil {
						c.Release()
					}
					acquireDone <- err
				}()
				<-pingStarted
				cancel()
				require.ErrorIs(t, <-acquireDone, context.Canceled)
				synctest.Wait()
				require.EqualValues(t, 1, pool.Stat().AcquiredConns())

				closeDone := make(chan struct{})
				go func() { pool.Close(); close(closeDone) }()
				timeout := time.Minute
				if pingTimeout > 0 {
					timeout = pingTimeout
				}
				time.Sleep(timeout - time.Second)
				synctest.Wait()
				require.EqualValues(t, 1, pool.Stat().AcquiredConns())
				time.Sleep(time.Second)
				synctest.Wait()
				require.Zero(t, pool.Stat().TotalConns())
				select {
				case <-closeDone:
				default:
					t.Fatal("Close is still waiting for the abandoned ping")
				}
				require.NoError(t, <-serverDone)
			})
		})
	}
}

// https://github.com/jackc/pgx/issues/2451
func TestPoolAcquirePreservesFinalPingError(t *testing.T) {
	t.Parallel()

	var dialCount atomic.Int32
	serverDone := make(chan error, 2)

	config, err := pgxpool.ParseConfig("host=127.0.0.1 sslmode=disable")
	require.NoError(t, err)
	config.MaxConns = 1
	config.HealthCheckPeriod = time.Hour
	config.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return true }
	config.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		attempt := dialCount.Add(1)
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			backend := pgproto3.NewBackend(server, server)
			script := pgmock.Script{Steps: append(pgmock.AcceptUnauthenticatedConnRequestSteps(),
				pgmock.ExpectAnyMessage(&pgproto3.Query{}),
				pgmock.SendMessage(&pgproto3.ErrorResponse{
					Severity: "ERROR",
					Code:     "08006",
					Message:  fmt.Sprintf("failure on ping %d", attempt),
				}),
				pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
			)}
			serverDone <- script.Run(backend)
		}()
		return client, nil
	}

	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	require.NoError(t, err)
	defer pool.Close()

	conn, err := pool.Acquire(context.Background())
	if conn != nil {
		conn.Release()
	}
	require.Nil(t, conn)
	require.Equal(t, int32(2), dialCount.Load())
	for range 2 {
		require.NoError(t, <-serverDone)
	}
	require.ErrorContains(t, err, "too many failed attempts acquiring connection")

	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "08006", pgErr.Code)
	require.Equal(t, "failure on ping 2", pgErr.Message)
}

// https://github.com/jackc/pgx/issues/2451
func TestPoolShouldPingIdleDurationExcludesConnectTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config, err := pgxpool.ParseConfig("host=127.0.0.1 sslmode=disable")
		require.NoError(t, err)
		config.MaxConns = 1
		config.HealthCheckPeriod = time.Hour
		config.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
			time.Sleep(5 * time.Second)
			client, server := net.Pipe()
			go func() {
				defer server.Close()
				backend := pgproto3.NewBackend(server, server)
				script := pgmock.Script{Steps: append(pgmock.AcceptUnauthenticatedConnRequestSteps(), pgmock.WaitForClose())}
				_ = script.Run(backend)
			}()
			return client, nil
		}
		config.AfterConnect = func(context.Context, *pgx.Conn) error {
			time.Sleep(5 * time.Second)
			return nil
		}
		var idleDurations []time.Duration
		config.ShouldPing = func(_ context.Context, params pgxpool.ShouldPingParams) bool {
			idleDurations = append(idleDurations, params.IdleDuration)
			return false
		}

		pool, err := pgxpool.NewWithConfig(context.Background(), config)
		require.NoError(t, err)
		defer pool.Close()

		// A new connection has not been idle, however long it took to establish.
		c, err := pool.Acquire(context.Background())
		require.NoError(t, err)
		time.Sleep(3 * time.Second)
		c.Release()

		// A released connection has been idle since its release.
		time.Sleep(2 * time.Second)
		c, err = pool.Acquire(context.Background())
		require.NoError(t, err)
		require.NoError(t, c.Conn().Close(context.Background()))
		c.Release()
		synctest.Wait()
		require.Zero(t, pool.Stat().TotalConns())

		// A connection abandoned by its acquirer while connecting has been idle since it was established.
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, err = pool.Acquire(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		time.Sleep(13 * time.Second) // 9 seconds until it is established, then 4 seconds idle.
		c, err = pool.Acquire(context.Background())
		require.NoError(t, err)
		c.Release()

		require.Equal(t, []time.Duration{0, 2 * time.Second, 4 * time.Second}, idleDurations)
	})
}

func TestPoolCollectRowsStructAndRowPlan(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pool.Close()

	type Item struct {
		ID   int32  `db:"id"`
		Name string `db:"name"`
	}

	rows, err := pool.Query(ctx, `select n as id, 'name_' || n as name from generate_series(1, 100) n`)
	require.NoError(t, err)

	items, err := pgx.CollectRows(rows, pgx.RowToStructByName[Item])
	require.NoError(t, err)
	require.Len(t, items, 100)
	require.EqualValues(t, 1, items[0].ID)
	require.Equal(t, "name_1", items[0].Name)

	type customPlan struct {
		targets [2]any
	}
	initCalls := 0
	rows2, err := pool.Query(ctx, `select n as id, 'name_' || n as name from generate_series(1, 50) n`)
	require.NoError(t, err)

	items2, err := pgx.CollectRows(rows2, func(row pgx.CollectableRow) (Item, error) {
		p, err := pgx.RowPlan(row, func(r pgx.CollectableRow) (*customPlan, error) {
			initCalls++
			return &customPlan{}, nil
		})
		if err != nil {
			return Item{}, err
		}
		var it Item
		p.targets[0] = &it.ID
		p.targets[1] = &it.Name
		err = row.Scan(p.targets[:]...)
		return it, err
	})
	require.NoError(t, err)
	require.Len(t, items2, 50)
	require.Equal(t, 1, initCalls)
	require.Equal(t, Item{ID: 50, Name: "name_50"}, items2[49])
}

// https://github.com/jackc/pgx/issues/2770
func TestNewWithConfigRejectsNonPositiveHealthCheckPeriod(t *testing.T) {
	t.Parallel()

	// No connection is attempted, so no server is needed.
	const connString = "host=127.0.0.1 port=1 user=x dbname=x"

	for _, period := range []string{"0s", "-1m"} {
		t.Run(period, func(t *testing.T) {
			t.Parallel()

			fromString, err := pgxpool.ParseConfig(connString + " pool_health_check_period=" + period)
			require.NoError(t, err)

			setAfterParse, err := pgxpool.ParseConfig(connString)
			require.NoError(t, err)
			setAfterParse.HealthCheckPeriod, err = time.ParseDuration(period)
			require.NoError(t, err)

			for _, config := range []*pgxpool.Config{fromString, setAfterParse} {
				pool, err := pgxpool.NewWithConfig(context.Background(), config)
				if pool != nil {
					defer pool.Close()
				}
				require.ErrorContains(t, err, "HealthCheckPeriod must be greater than 0")
			}
		})
	}
}

func TestNewWithConfigRejectsInvalidPoolSize(t *testing.T) {
	t.Parallel()

	// No connection is attempted, so no server is needed.
	const connString = "host=127.0.0.1 port=1 user=x dbname=x"

	for _, tt := range []struct {
		name   string
		mutate func(*pgxpool.Config)
	}{
		{"negative min conns", func(c *pgxpool.Config) { c.MinConns = -1 }},
		{"negative min idle conns", func(c *pgxpool.Config) { c.MinIdleConns = -1 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			config, err := pgxpool.ParseConfig(connString)
			require.NoError(t, err)
			tt.mutate(config)

			pool, err := pgxpool.NewWithConfig(context.Background(), config)
			if pool != nil {
				defer pool.Close()
			}
			require.ErrorContains(t, err, "invalid pool size")
		})
	}
}

// Minimums above MaxConns remain accepted for compatibility: MaxConns may be
// the CPU-dependent default, and the pool is simply capped at MaxConns.
func TestNewWithConfigAcceptsMinimumsAboveMaxConns(t *testing.T) {
	t.Parallel()

	config, err := pgxpool.ParseConfig("host=127.0.0.1 port=1 user=x dbname=x")
	require.NoError(t, err)
	config.MaxConns = 1
	config.MinConns = 2
	config.MinIdleConns = 2

	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	require.NoError(t, err)
	pool.Close()
}

// https://github.com/jackc/pgx/issues/2794
func TestPoolBackgroundChecksMinIdleConns(t *testing.T) {
	newMockPool := func(t *testing.T, configure func(*pgxpool.Config)) *pgxpool.Pool {
		t.Helper()

		config, err := pgxpool.ParseConfig("host=127.0.0.1 sslmode=disable")
		require.NoError(t, err)
		config.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return false }
		config.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
			client, server := net.Pipe()
			go func() {
				defer server.Close()
				backend := pgproto3.NewBackend(server, server)
				script := pgmock.Script{Steps: append(pgmock.AcceptUnauthenticatedConnRequestSteps(), pgmock.WaitForClose())}
				_ = script.Run(backend)
			}()
			return client, nil
		}
		configure(config)

		pool, err := pgxpool.NewWithConfig(context.Background(), config)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		return pool
	}

	t.Run("idle pool preserves MinIdleConns", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pool := newMockPool(t, func(c *pgxpool.Config) {
				c.MaxConns = 4
				c.MinConns = 0
				c.MinIdleConns = 2
				c.HealthCheckPeriod = 100 * time.Millisecond
				c.MaxConnIdleTime = 300 * time.Millisecond
				c.MaxConnLifetime = 30 * time.Second
			})

			time.Sleep(time.Second)
			synctest.Wait()

			stat := pool.Stat()
			require.EqualValues(t, 0, stat.MaxIdleDestroyCount())
			require.EqualValues(t, 0, stat.MaxLifetimeDestroyCount())
			require.EqualValues(t, 2, stat.NewConnsCount())
			require.EqualValues(t, 2, stat.IdleConns())
			require.EqualValues(t, 2, stat.TotalConns())
		})
	})

	t.Run("active load keeps MinIdleConns and evicts excess idle conns", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pool := newMockPool(t, func(c *pgxpool.Config) {
				c.MaxConns = 6
				c.MinConns = 1
				c.MinIdleConns = 3
				c.HealthCheckPeriod = 100 * time.Millisecond
				c.MaxConnIdleTime = 300 * time.Millisecond
				c.MaxConnLifetime = 30 * time.Second
			})

			// Hold 2 active connections and leave 4 idle (total 6).
			conns := make([]*pgxpool.Conn, 6)
			for i := range conns {
				var err error
				conns[i], err = pool.Acquire(context.Background())
				require.NoError(t, err)
			}
			defer conns[0].Release()
			defer conns[1].Release()
			for _, c := range conns[2:] {
				c.Release()
			}
			synctest.Wait()

			time.Sleep(time.Second)
			synctest.Wait()

			stat := pool.Stat()
			require.EqualValues(t, 1, stat.MaxIdleDestroyCount())
			require.EqualValues(t, 0, stat.MaxLifetimeDestroyCount())
			require.EqualValues(t, 6, stat.NewConnsCount())
			require.EqualValues(t, 2, stat.AcquiredConns())
			require.EqualValues(t, 3, stat.IdleConns())
			require.EqualValues(t, 5, stat.TotalConns())
		})
	})

	t.Run("MinConns still prevents idle eviction when above MinIdleConns", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pool := newMockPool(t, func(c *pgxpool.Config) {
				c.MaxConns = 6
				c.MinConns = 5
				c.MinIdleConns = 2
				c.HealthCheckPeriod = 100 * time.Millisecond
				c.MaxConnIdleTime = 300 * time.Millisecond
				c.MaxConnLifetime = 30 * time.Second
			})
			synctest.Wait()

			// Hold 1 active connection and leave 4 idle (total 5 == MinConns).
			c, err := pool.Acquire(context.Background())
			require.NoError(t, err)
			defer c.Release()

			time.Sleep(time.Second)
			synctest.Wait()

			stat := pool.Stat()
			require.EqualValues(t, 0, stat.MaxIdleDestroyCount())
			require.EqualValues(t, 5, stat.NewConnsCount())
			require.EqualValues(t, 1, stat.AcquiredConns())
			require.EqualValues(t, 4, stat.IdleConns())
			require.EqualValues(t, 5, stat.TotalConns())
		})
	})

	t.Run("MaxConnLifetime still evicts at MinIdleConns", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pool := newMockPool(t, func(c *pgxpool.Config) {
				c.MaxConns = 4
				c.MinConns = 0
				c.MinIdleConns = 2
				c.HealthCheckPeriod = 100 * time.Millisecond
				c.MaxConnIdleTime = 300 * time.Millisecond
				c.MaxConnLifetime = time.Second
			})

			time.Sleep(600 * time.Millisecond)
			synctest.Wait()
			stat := pool.Stat()
			require.EqualValues(t, 0, stat.MaxIdleDestroyCount())
			require.EqualValues(t, 0, stat.MaxLifetimeDestroyCount())
			require.EqualValues(t, 2, stat.IdleConns())

			time.Sleep(1100 * time.Millisecond)
			synctest.Wait()
			stat = pool.Stat()
			require.EqualValues(t, 0, stat.MaxIdleDestroyCount())
			require.EqualValues(t, 2, stat.MaxLifetimeDestroyCount())
			require.EqualValues(t, 4, stat.NewConnsCount())
			require.EqualValues(t, 2, stat.IdleConns())
		})
	})

	t.Run("MaxConnLifetime eviction prevents idle over-eviction below MinIdleConns", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			pool := newMockPool(t, func(c *pgxpool.Config) {
				c.MaxConns = 4
				c.MinConns = 0
				c.MinIdleConns = 2
				c.HealthCheckPeriod = 11 * time.Second
				c.MaxConnIdleTime = 4 * time.Second
				c.MaxConnLifetime = 10 * time.Second
			})
			synctest.Wait()

			// Acquire the 2 initial connections created at t=0 (maxAge=10s).
			c1, err := pool.Acquire(context.Background())
			require.NoError(t, err)
			c2, err := pool.Acquire(context.Background())
			require.NoError(t, err)

			// At t=5s, create 2 newer connections (maxAge=15s), destroy c2, and release c1, c3, c4.
			time.Sleep(5 * time.Second)
			c3, err := pool.Acquire(context.Background())
			require.NoError(t, err)
			c4, err := pool.Acquire(context.Background())
			require.NoError(t, err)

			require.NoError(t, c2.Conn().Close(context.Background()))
			c2.Release()
			c1.Release()
			c3.Release()
			c4.Release()
			synctest.Wait()

			// Wait past the t=11s health check (and its 500ms follow-up loop).
			// All 3 idle connections exceed MaxConnIdleTime, and c1 exceeds MaxConnLifetime.
			// Evicting c1 leaves 2 idle connections (== MinIdleConns), so c3 and c4 must not be evicted.
			time.Sleep(7 * time.Second)
			synctest.Wait()

			stat := pool.Stat()
			require.EqualValues(t, 1, stat.MaxLifetimeDestroyCount())
			require.EqualValues(t, 0, stat.MaxIdleDestroyCount())
			require.EqualValues(t, 4, stat.NewConnsCount())
			require.EqualValues(t, 2, stat.IdleConns())
			require.EqualValues(t, 2, stat.TotalConns())
		})
	})
}
