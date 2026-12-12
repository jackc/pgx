package pgx_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/internal/pgmock"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
)

// The shared legacy Cockroach fixture uses an arbitrary startup GUC. Translate
// that intent into the standard options parameter accepted by the new parser.
func newConnectionTestInput(t *testing.T) string {
	t.Helper()
	input := os.Getenv("PGX_TEST_DATABASE")
	if u, err := url.Parse(input); err == nil && (u.Scheme == "postgresql" || u.Scheme == "postgres") {
		q := u.Query()
		if value := q.Get("experimental_enable_temp_tables"); value != "" {
			q.Del("experimental_enable_temp_tables")
			q.Set("options", q.Get("options")+" -c experimental_enable_temp_tables="+value)
			u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")
			input = u.String()
		}
	}
	return input
}

func TestConnect2Integration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	input := newConnectionTestInput(t)
	if input == "" {
		t.Skip("PGX_TEST_DATABASE is not set")
	}
	tracer := &connect2Tracer{}
	c, err := pgx.Connect2(ctx, input, pgx.ConnectOptions2{Tracer: tracer})
	require.NoError(t, err)
	defer c.Close(ctx)
	require.Same(t, c, tracer.conn)
	require.Nil(t, tracer.err)
	require.Equal(t, input, c.Config().ConnString())
	require.NotNil(t, c.Config().Connect2Options)
	require.Equal(t, 512, c.Config().StatementCacheCapacity)
	var n int
	require.NoError(t, c.QueryRow(ctx, "select $1::int", 42).Scan(&n))
	require.Equal(t, 42, n)
	require.NoError(t, c.DeallocateAll(ctx))
	require.NoError(t, c.QueryRow(ctx, "select $1::int", 43).Scan(&n))
	require.Equal(t, 43, n)
	require.NotEmpty(t, c.PgConn().ConnectionInfo().Address)
	_, err = c.Exec(ctx, "create temporary table connect2_copy (n int)")
	require.NoError(t, err)
	copied, err := c.CopyFrom(ctx, pgx.Identifier{"connect2_copy"}, []string{"n"}, pgx.CopyFromRows([][]any{{1}, {2}}))
	require.NoError(t, err)
	require.EqualValues(t, 2, copied)
	batch := &pgx.Batch{}
	batch.Queue("select sum(n)::int from connect2_copy")
	results := c.SendBatch(ctx, batch)
	require.NoError(t, results.QueryRow().Scan(&n))
	require.Equal(t, 3, n)
	require.NoError(t, results.Close())
	tx, err := c.Begin(ctx)
	require.NoError(t, err)
	require.Same(t, c, tx.Conn())
	require.NoError(t, tx.QueryRow(ctx, "select 4").Scan(&n))
	require.NoError(t, tx.Rollback(ctx))
}

func mockConnect2Sessions(t *testing.T, payloads ...string) *pgmock.Connections {
	t.Helper()
	s := &pgmock.Connections{}
	t.Cleanup(func() {
		s.Close()
		require.Empty(t, s.Errors)
	})
	for _, payload := range payloads {
		s.Scripts = append(s.Scripts, pgmock.ConnectionScript{Run: func(c net.Conn) error {
			steps := []pgmock.Step{
				pgmock.ExpectAnyMessage(&pgproto3.StartupMessage{}),
				pgmock.SendMessage(&pgproto3.AuthenticationOk{}),
			}
			if payload != "" {
				steps = append(steps, pgmock.SendMessage(&pgproto3.NotificationResponse{Channel: "setup", Payload: payload}))
			}
			steps = append(steps, pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}))
			if err := (&pgmock.Script{Steps: steps}).Run(pgproto3.NewBackend(c, c)); err != nil {
				return err
			}
			// An expired pool deadline can interrupt the Terminate frame.
			// Drain the transport until close without requiring a complete frame.
			_, err := io.Copy(io.Discard, c)
			if errors.Is(err, io.ErrClosedPipe) {
				return nil
			}
			return err
		}})
	}
	return s
}

func TestConnect2AfterConnectHooks(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var opts pgx.ConnectOptions2
	opts.DialFunc = mockConnect2Sessions(t, "").Dial
	var low *pgconn.PgConn
	var high *pgx.Conn
	opts.ConnectOptions2.AfterConnect = func(_ context.Context, c *pgconn.PgConn) error {
		require.Nil(t, high)
		low = c
		return nil
	}
	opts.AfterConnect = func(_ context.Context, c *pgx.Conn) error {
		require.Same(t, low, c.PgConn())
		high = c
		return nil
	}
	conn, err := pgx.Connect2(ctx, "host=192.0.2.1 user=test sslmode=disable", opts)
	require.NoError(t, err)
	defer conn.Close(ctx)
	require.Same(t, high, conn)
}

func TestConnect2DiscardsRejectedNotifications(t *testing.T) {
	for _, payload := range []string{"accepted", ""} {
		t.Run("payload="+payload, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			s := mockConnect2Sessions(t, "rejected", payload)
			c, err := pgx.Connect2(ctx, "host=192.0.2.1,192.0.2.2 user=test sslmode=disable", pgx.ConnectOptions2{
				ConnectOptions2: pgconn.ConnectOptions2{
					DialFunc: s.Dial,
					ValidateConnect: func(_ context.Context, _ *pgconn.PgConn, info pgconn.ConnectionInfo) error {
						if info.Host == "192.0.2.1" {
							return errors.New("reject first session")
						}
						return nil
					},
				},
			})
			require.NoError(t, err)
			defer c.Close(context.Background())
			// Only read buffered notifications.
			cancel()
			if payload != "" {
				n, err := c.WaitForNotification(ctx)
				require.NoError(t, err)
				require.Equal(t, payload, n.Payload)
			}
			n, err := c.WaitForNotification(ctx)
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, n)
		})
	}
}

func TestConnect2CleanupAndSetupNotifications(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	input := newConnectionTestInput(t)
	if input == "" {
		t.Skip("PGX_TEST_DATABASE is not set")
	}
	calls := 0
	c, err := pgx.Connect2(ctx, input, pgx.ConnectOptions2{
		ConnectOptions2: pgconn.ConnectOptions2{AfterConnect: func(ctx context.Context, c *pgconn.PgConn) error {
			calls++
			if c.ParameterStatus("crdb_version") != "" {
				return nil
			}
			_, err := c.Exec(ctx, "listen handoff; notify handoff, 'from setup'").ReadAll()
			return err
		}},
	})
	require.NoError(t, err)
	defer c.Close(ctx)
	require.Equal(t, 1, calls)
	if c.PgConn().ParameterStatus("crdb_version") == "" {
		n, err := c.WaitForNotification(ctx)
		require.NoError(t, err)
		require.Equal(t, "from setup", n.Payload)
	}
	// The snapshot must retain the user's inputs, not a callback bound to c.
	config := c.Config()
	require.Nil(t, config.Connect2Options.OnNotification)
	reconnected, err := pgx.Connect2(ctx, config.ConnString(), *config.Connect2Options)
	require.NoError(t, err)
	defer reconnected.Close(ctx)
	if reconnected.PgConn().ParameterStatus("crdb_version") == "" {
		n, err := reconnected.WaitForNotification(ctx)
		require.NoError(t, err)
		require.Equal(t, "from setup", n.Payload)
	}
	var received []*pgconn.Notification
	explicit := config.Connect2Options.Copy()
	explicit.OnNotification = func(_ *pgconn.PgConn, n *pgconn.Notification) { received = append(received, n) }
	withHandler, err := pgx.Connect2(ctx, input, explicit)
	require.NoError(t, err)
	defer withHandler.Close(ctx)
	if withHandler.PgConn().ParameterStatus("crdb_version") == "" {
		require.Len(t, received, 1)
		require.Equal(t, "from setup", received[0].Payload)
	}

	sentinel := errors.New("hook failure")
	var low *pgconn.PgConn
	_, err = pgx.Connect2(ctx, input, pgx.ConnectOptions2{
		ConnectOptions2: pgconn.ConnectOptions2{AfterConnect: func(_ context.Context, c *pgconn.PgConn) error {
			low = c
			return sentinel
		}},
	})
	require.ErrorIs(t, err, sentinel)
	require.NotNil(t, low)
	require.True(t, low.IsClosed())
	_, err = pgx.Connect2(ctx, input, pgx.ConnectOptions2{
		AfterConnect: func(_ context.Context, c *pgx.Conn) error {
			low = c.PgConn()
			return sentinel
		},
	})
	require.ErrorIs(t, err, sentinel)
	require.True(t, low.IsClosed())
}

func TestConnect2PoolAdmissionTimeout(t *testing.T) {
	shortTimeout := 100 * time.Millisecond
	for _, tc := range []struct {
		name    string
		timeout *time.Duration
	}{
		{"default", nil},
		{"disabled", new(time.Duration)},
		{"expires during admission", &shortTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			s := mockConnect2Sessions(t, "")
			var creationDeadline, admissionDeadline time.Time
			var admitted *pgx.Conn
			pool, err := pgxpool.New2(ctx, "host=192.0.2.1 user=test sslmode=disable", pgxpool.Options{
				ConnectTimeout: tc.timeout,
				Connection: pgx.ConnectOptions2{
					ConnectOptions2: pgconn.ConnectOptions2{DialFunc: s.Dial},
					AfterConnect: func(ctx context.Context, _ *pgx.Conn) error {
						creationDeadline, _ = ctx.Deadline()
						return nil
					},
				},
				AfterConnect: func(ctx context.Context, c *pgx.Conn) error {
					admitted = c
					admissionDeadline, _ = ctx.Deadline()
					if tc.timeout != nil && *tc.timeout > 0 {
						if admissionDeadline.IsZero() || time.Until(admissionDeadline) > *tc.timeout {
							return errors.New("missing pool timeout")
						}
						// A hook returning nil after expiration must not admit the session.
						<-ctx.Done()
					}
					return nil
				},
			})
			require.NoError(t, err)
			defer pool.Close()
			conn, err := pool.Acquire(ctx)
			if conn != nil {
				conn.Release()
			}
			if tc.timeout != nil && *tc.timeout > 0 {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.NotNil(t, admitted)
				require.True(t, admitted.IsClosed())
				require.Zero(t, pool.Stat().TotalConns())
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.timeout != nil, admissionDeadline.IsZero())
			}
			require.Equal(t, creationDeadline, admissionDeadline)
		})
	}
}

func TestConnect2PoolAndStdlibRefresh(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	input := newConnectionTestInput(t)
	if input == "" {
		t.Skip("PGX_TEST_DATABASE is not set")
	}
	var maxConns int32 = 1
	var zero int
	opts := pgxpool.Options{MaxConns: maxConns, Connection: pgx.ConnectOptions2{StatementCacheCapacity: &zero}}
	t.Setenv("PGAPPNAME", "first")
	pool, err := pgxpool.New2(ctx, input, opts)
	require.NoError(t, err)
	defer pool.Close()
	require.Equal(t, input, pool.Config().ConnString())
	require.NotNil(t, pool.Config().New2Options)
	// The captured zero must survive caller mutation. Cache-statement queries
	// fail with the captured zero capacity, whereas Exec still works.
	zero = 512
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	_, err = conn.Query(ctx, "select 1")
	require.ErrorContains(t, err, "disabled statement cache")
	var app string
	require.NoError(t, conn.QueryRow(ctx, "show application_name", pgx.QueryExecModeSimpleProtocol).Scan(&app))
	require.Equal(t, "first", app)
	pid := conn.Conn().PgConn().PID()
	conn.Release()
	t.Setenv("PGAPPNAME", "second")
	conn, err = pool.Acquire(ctx)
	require.NoError(t, err)
	require.Equal(t, pid, conn.Conn().PgConn().PID())
	conn.Conn().Close(ctx)
	conn.Release()
	require.NoError(t, pool.QueryRow(ctx, "show application_name", pgx.QueryExecModeSimpleProtocol).Scan(&app))
	require.Equal(t, "second", app)

	db := stdlib.OpenDB2(input, stdlib.Options2{})
	defer db.Close()
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(0)
	require.NoError(t, db.QueryRowContext(ctx, "show application_name").Scan(&app))
	require.Equal(t, "second", app)
	t.Setenv("PGAPPNAME", "third")
	require.NoError(t, db.QueryRowContext(ctx, "show application_name").Scan(&app))
	require.Equal(t, "third", app)
	// Pool-backed stdlib retains pool ownership and its selected factory.
	pooledDB := stdlib.OpenDBFromPool(pool)
	defer pooledDB.Close()
	require.NoError(t, pooledDB.PingContext(ctx))
}

func TestConnect2ConcurrentFactory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	input := newConnectionTestInput(t)
	if input == "" {
		t.Skip("PGX_TEST_DATABASE is not set")
	}
	connector := stdlib.GetConnector2(input, stdlib.Options2{})
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			c, err := connector.Connect(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			c.Close()
		})
	}
	wg.Wait()
}

type (
	connect2TraceKey struct{}
	connect2Tracer   struct {
		started, ended bool
		conn           *pgx.Conn
		err            error
		config         *pgx.ConnConfig
		onStart        func(*pgx.ConnConfig)
	}
)

func (t *connect2Tracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}
func (t *connect2Tracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (t *connect2Tracer) TraceConnectStart(ctx context.Context, data pgx.TraceConnectStartData) context.Context {
	t.started = true
	t.config = data.ConnConfig.Copy()
	if t.onStart != nil {
		t.onStart(data.ConnConfig)
	}
	return context.WithValue(ctx, connect2TraceKey{}, "traced")
}

func (t *connect2Tracer) TraceConnectEnd(_ context.Context, data pgx.TraceConnectEndData) {
	t.ended = true
	t.conn = data.Conn
	t.err = data.Err
}

func TestConnect2ContextAndValidation(t *testing.T) {
	tracer := &connect2Tracer{}
	sentinel := errors.New("test")
	input := "host=127.0.0.1 sslmode=disable"
	_, err := pgx.Connect2(context.Background(), input, pgx.ConnectOptions2{
		ConnectOptions2: pgconn.ConnectOptions2{DialFunc: func(ctx context.Context, _, _ string) (net.Conn, error) {
			require.Equal(t, "traced", ctx.Value(connect2TraceKey{}))
			return nil, sentinel
		}},
		Tracer: tracer,
	})
	require.ErrorIs(t, err, sentinel)
	require.True(t, tracer.started)
	require.True(t, tracer.ended)
	require.Nil(t, tracer.conn)
	require.ErrorIs(t, tracer.err, sentinel)
	negative := -1
	_, err = pgx.Connect2(context.Background(), input, pgx.ConnectOptions2{
		ConnectOptions2: pgconn.ConnectOptions2{DialFunc: func(context.Context, string, string) (net.Conn, error) {
			t.Fatal("invalid options reached dialer")
			return nil, nil
		}},
		StatementCacheCapacity: &negative,
	})
	require.ErrorContains(t, err, "negative cache capacity")
}

func TestConnect2RealAuthentication(t *testing.T) {
	for _, key := range []string{"PGX_TEST_MD5_PASSWORD_CONN_STRING", "PGX_TEST_PLAIN_PASSWORD_CONN_STRING", "PGX_TEST_SCRAM_PASSWORD_CONN_STRING", "PGX_TEST_SCRAM_PLUS_CONN_STRING", "PGX_TEST_TLS_CONN_STRING", "PGX_TEST_TLS_CLIENT_CONN_STRING"} {
		t.Run(key, func(t *testing.T) {
			input := os.Getenv(key)
			if input == "" {
				t.Skip("connection string not set")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			c, err := pgx.Connect2(ctx, input, pgx.ConnectOptions2{ConnectOptions2: pgconn.ConnectOptions2{GetSSLPassword: func(context.Context) string { return os.Getenv("PGX_SSL_PASSWORD") }}})
			require.NoError(t, err)
			defer c.Close(ctx)
			require.NoError(t, c.Ping(ctx))
		})
	}
	input := os.Getenv("PGX_TEST_TLS_CONN_STRING")
	if input == "" {
		return
	}
	t.Run("SNI-independent-verification", func(t *testing.T) {
		ctx := context.Background()
		c, err := pgx.Connect2(ctx, input+" sslsni=0", pgx.ConnectOptions2{})
		require.NoError(t, err)
		defer c.Close(ctx)
		require.NotNil(t, c.PgConn().ConnectionInfo().TLS)
	})
	t.Run("direct-TLS", func(t *testing.T) {
		ctx := context.Background()
		check, err := pgx.Connect2(ctx, input, pgx.ConnectOptions2{})
		require.NoError(t, err)
		var version int
		err = check.QueryRow(ctx, "select current_setting('server_version_num')::int").Scan(&version)
		check.Close(ctx)
		require.NoError(t, err)
		if version < 170000 {
			t.Skip("direct TLS requires PostgreSQL 17+")
		}
		c, err := pgx.Connect2(ctx, input+" sslnegotiation=direct", pgx.ConnectOptions2{})
		require.NoError(t, err)
		defer c.Close(ctx)
		require.NotNil(t, c.PgConn().ConnectionInfo().TLS)
	})
}

func TestConnect2PoolHookOrderAndAdmissionCleanup(t *testing.T) {
	input := newConnectionTestInput(t)
	if input == "" {
		t.Skip("PGX_TEST_DATABASE is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var order []string
	var rejected *pgx.Conn
	sentinel := errors.New("reject admission")
	pool, err := pgxpool.New2(ctx, input, pgxpool.Options{
		Connection: pgx.ConnectOptions2{
			ConnectOptions2: pgconn.ConnectOptions2{AfterConnect: func(context.Context, *pgconn.PgConn) error { order = append(order, "pgconn"); return nil }},
			AfterConnect:    func(context.Context, *pgx.Conn) error { order = append(order, "pgx"); return nil },
		},
		AfterConnect: func(_ context.Context, c *pgx.Conn) error {
			order = append(order, "pool")
			rejected = c
			return sentinel
		},
	})
	require.NoError(t, err)
	defer pool.Close()
	_, err = pool.Acquire(ctx)
	require.ErrorIs(t, err, sentinel)
	require.Equal(t, []string{"pgconn", "pgx", "pool"}, order)
	require.True(t, rejected.IsClosed())
	require.Zero(t, pool.Stat().TotalConns())
}

func TestConnect2LegacyStdlibAdmissionCleanup(t *testing.T) {
	input := newConnectionTestInput(t)
	if input == "" {
		t.Skip("PGX_TEST_DATABASE is not set")
	}
	config, err := pgx.ParseConfig(input)
	require.NoError(t, err)
	sentinel := errors.New("legacy admission rejected")
	var rejected *pgx.Conn
	connector := stdlib.GetConnector(*config, stdlib.OptionAfterConnect(func(_ context.Context, c *pgx.Conn) error { rejected = c; return sentinel }))
	_, err = connector.Connect(context.Background())
	require.ErrorIs(t, err, sentinel)
	require.True(t, rejected.IsClosed())
}
