package pgxpool_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/internal/pgmock"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

type panicScanner struct{}

func (*panicScanner) Scan(any) error { panic("scan panic") }

type panicQueryRewriter struct{}

func (panicQueryRewriter) RewriteQuery(context.Context, *pgx.Conn, string, []any) (string, []any, error) {
	panic("rewrite panic")
}

func newPanicTestPool(t *testing.T, tracer pgx.QueryTracer, steps ...pgmock.Step) *pgxpool.Pool {
	t.Helper()

	config, err := pgxpool.ParseConfig("host=127.0.0.1 sslmode=disable")
	require.NoError(t, err)
	config.MaxConns = 1
	config.HealthCheckPeriod = time.Hour
	config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	config.ConnConfig.Tracer = tracer
	config.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			backend := pgproto3.NewBackend(server, server)
			accept := pgmock.AcceptUnauthenticatedConnRequestSteps()
			accept = append(accept[:len(accept)-1],
				pgmock.SendMessage(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"}),
				pgmock.SendMessage(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"}),
				accept[len(accept)-1],
			)
			script := pgmock.Script{Steps: append(accept, steps...)}
			_ = script.Run(backend)
		}()
		return client, nil
	}

	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func requirePanic(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		require.NotNil(t, recover(), "expected panic")
	}()
	f()
}

func TestPoolPanicDuringSendReleasesConn(t *testing.T) {
	for _, tc := range []struct {
		name string
		call func(*pgxpool.Pool)
	}{
		{"Query", func(pool *pgxpool.Pool) {
			_, _ = pool.Query(context.Background(), "select 1", panicQueryRewriter{})
		}},
		{"QueryRow", func(pool *pgxpool.Pool) {
			_ = pool.QueryRow(context.Background(), "select 1", panicQueryRewriter{})
		}},
		{"SendBatch", func(pool *pgxpool.Pool) {
			batch := &pgx.Batch{}
			batch.Queue("select 1", panicQueryRewriter{})
			_ = pool.SendBatch(context.Background(), batch)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := newPanicTestPool(t, nil, pgmock.WaitForClose())
			requirePanic(t, func() { tc.call(pool) })
			require.EqualValues(t, 0, pool.Stat().AcquiredConns())
			require.EqualValues(t, 1, pool.Stat().TotalConns())
		})
	}
}

func TestPoolRowsScanPanicReleasesConn(t *testing.T) {
	pool := newPanicTestPool(t, nil,
		pgmock.ExpectAnyMessage(&pgproto3.Query{}),
		pgmock.SendMessage(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("?column?"), DataTypeOID: 25, DataTypeSize: -1, TypeModifier: -1}}}),
		pgmock.SendMessage(&pgproto3.DataRow{Values: [][]byte{[]byte("x")}}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}),
		pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
		pgmock.WaitForClose(),
	)

	rows, err := pool.Query(context.Background(), "select 'x'")
	require.NoError(t, err)
	require.True(t, rows.Next())
	requirePanic(t, func() { _ = rows.Scan(&panicScanner{}) })
	require.EqualValues(t, 0, pool.Stat().AcquiredConns())
}

func TestPoolBatchQueryRowScanPanicReleasesConn(t *testing.T) {
	pool := newPanicTestPool(t, nil,
		pgmock.ExpectAnyMessage(&pgproto3.Query{}),
		pgmock.SendMessage(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("?column?"), DataTypeOID: 25, DataTypeSize: -1, TypeModifier: -1}}}),
		pgmock.SendMessage(&pgproto3.DataRow{Values: [][]byte{[]byte("x")}}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}),
		pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
		pgmock.WaitForClose(),
	)

	batch := &pgx.Batch{}
	batch.Queue("select 'x'")
	br := pool.SendBatch(context.Background(), batch)
	requirePanic(t, func() { _ = br.QueryRow().Scan(&panicScanner{}) })
	require.EqualValues(t, 0, pool.Stat().AcquiredConns())
}

type panicQueryTracer struct{ armed bool }

func (tr *panicQueryTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	if tr.armed {
		panic("trace panic")
	}
	return ctx
}
func (*panicQueryTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestPoolTxCommitPanicReleasesConn(t *testing.T) {
	tracer := &panicQueryTracer{}
	pool := newPanicTestPool(t, tracer,
		pgmock.ExpectAnyMessage(&pgproto3.Query{}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")}),
		pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'T'}),
		pgmock.WaitForClose(),
	)
	tx, err := pool.Begin(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, 1, pool.Stat().AcquiredConns())
	tracer.armed = true
	requirePanic(t, func() { _ = tx.Commit(context.Background()) })
	require.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == 0 }, time.Second, time.Millisecond)
}

func TestPoolBatchResultsClosePanicReleasesConn(t *testing.T) {
	pool := newPanicTestPool(t, nil,
		pgmock.ExpectAnyMessage(&pgproto3.Query{}),
		pgmock.SendMessage(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("?column?"), DataTypeOID: 23, DataTypeSize: 4, TypeModifier: -1}}}),
		pgmock.SendMessage(&pgproto3.DataRow{Values: [][]byte{[]byte("1")}}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}),
		pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
		pgmock.WaitForClose(),
	)

	batch := &pgx.Batch{}
	batch.Queue("select 1").Query(func(pgx.Rows) error { panic("callback panic") })
	br := pool.SendBatch(context.Background(), batch)
	requirePanic(t, func() { _ = br.Close() })
	require.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == 0 }, time.Second, time.Millisecond)
}

func TestPoolBatchBeginTxScanPanicRollsBackAndReleasesConn(t *testing.T) {
	remainingCallbackRan := false
	pool := newPanicTestPool(t, nil,
		pgmock.ExpectAnyMessage(&pgproto3.Query{}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")}),
		pgmock.SendMessage(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("?column?"), DataTypeOID: 25, DataTypeSize: -1, TypeModifier: -1}}}),
		pgmock.SendMessage(&pgproto3.DataRow{Values: [][]byte{[]byte("x")}}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}),
		pgmock.SendMessage(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("?column?"), DataTypeOID: 23, DataTypeSize: 4, TypeModifier: -1}}}),
		pgmock.SendMessage(&pgproto3.DataRow{Values: [][]byte{[]byte("1")}}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}),
		pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'T'}),
		pgmock.ExpectAnyMessage(&pgproto3.Query{}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")}),
		pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
		pgmock.WaitForClose(),
	)

	batch := &pgx.Batch{}
	batch.BeginTx(pgx.TxOptions{})
	batch.Queue("select 'x'")
	batch.Queue("select 1").Query(func(pgx.Rows) error { remainingCallbackRan = true; return nil })
	br := pool.SendBatch(context.Background(), batch)
	_, err := br.Exec()
	require.NoError(t, err)
	requirePanic(t, func() { _ = br.QueryRow().Scan(&panicScanner{}) })
	require.False(t, remainingCallbackRan)
	require.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == 0 }, time.Second, time.Millisecond)
	require.EqualValues(t, 1, pool.Stat().TotalConns())
}

func TestPoolBatchBeginTxCallbackPanicRollsBackAndReleasesConn(t *testing.T) {
	remainingCallbackRan := false
	pool := newPanicTestPool(t, nil,
		pgmock.ExpectAnyMessage(&pgproto3.Query{}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")}),
		pgmock.SendMessage(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("?column?"), DataTypeOID: 23, DataTypeSize: 4, TypeModifier: -1}}}),
		pgmock.SendMessage(&pgproto3.DataRow{Values: [][]byte{[]byte("1")}}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}),
		pgmock.SendMessage(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("?column?"), DataTypeOID: 23, DataTypeSize: 4, TypeModifier: -1}}}),
		pgmock.SendMessage(&pgproto3.DataRow{Values: [][]byte{[]byte("1")}}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}),
		pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'T'}),
		pgmock.ExpectAnyMessage(&pgproto3.Query{}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("ROLLBACK")}),
		pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
		pgmock.WaitForClose(),
	)

	batch := &pgx.Batch{}
	batch.BeginTx(pgx.TxOptions{})
	batch.Queue("select 1").Query(func(pgx.Rows) error { panic("callback panic") })
	batch.Queue("select 1").Query(func(pgx.Rows) error { remainingCallbackRan = true; return nil })
	br := pool.SendBatch(context.Background(), batch)
	requirePanic(t, func() { _ = br.Close() })
	require.False(t, remainingCallbackRan)
	require.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == 0 }, time.Second, time.Millisecond)
	require.EqualValues(t, 1, pool.Stat().TotalConns())
}
