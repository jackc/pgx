package pgxpool_test

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/internal/pgmock"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func newPanicTestPool(t *testing.T, mode pgx.QueryExecMode, steps ...pgmock.Step) *pgxpool.Pool {
	t.Helper()

	config, err := pgxpool.ParseConfig("host=127.0.0.1 sslmode=disable")
	require.NoError(t, err)
	config.MaxConns = 1
	config.HealthCheckPeriod = time.Hour
	config.ConnConfig.DefaultQueryExecMode = mode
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
	t.Cleanup(func() {
		// pool.Close waits for acquired connections. Bound it so a regression that leaks one fails this test
		// clearly instead of hanging until the test timeout.
		done := make(chan struct{})
		go func() {
			pool.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Errorf("pool.Close timed out: a connection was leaked")
		}
	})
	return pool
}

func requirePanic(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		require.NotNil(t, recover(), "expected panic")
	}()
	f()
}

// panicBatchSteps scripts the server side of a batch whose last query is
// "select 1" with a panicking callback, optionally preceded by a begin query,
// in simple protocol or in the default cache-statement (pipeline) mode.
func panicBatchSteps(mode pgx.QueryExecMode, beginTx bool) []pgmock.Step {
	if mode == pgx.QueryExecModeSimpleProtocol {
		status := byte('I')
		steps := []pgmock.Step{pgmock.ExpectAnyMessage(&pgproto3.Query{})}
		if beginTx {
			status = 'T'
			steps = append(steps, pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")}))
		}
		return append(steps,
			pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")}),
			pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: status}),
			pgmock.WaitForClose(),
		)
	}

	// Pipeline: prepare each distinct query, sync, then bind/execute each.
	queries := 1
	if beginTx {
		queries = 2
	}
	var steps []pgmock.Step
	for i := 0; i < queries; i++ {
		steps = append(steps,
			pgmock.ExpectAnyMessage(&pgproto3.Parse{}),
			pgmock.ExpectAnyMessage(&pgproto3.Describe{}),
		)
	}
	steps = append(steps, pgmock.ExpectAnyMessage(&pgproto3.Sync{}))
	for i := 0; i < queries; i++ {
		steps = append(steps,
			pgmock.SendMessage(&pgproto3.ParseComplete{}),
			pgmock.SendMessage(&pgproto3.ParameterDescription{}),
		)
		if beginTx && i == 0 {
			steps = append(steps, pgmock.SendMessage(&pgproto3.NoData{}))
		} else {
			steps = append(steps, pgmock.SendMessage(&pgproto3.RowDescription{
				Fields: []pgproto3.FieldDescription{{Name: []byte("?column?"), DataTypeOID: 23}},
			}))
		}
	}
	steps = append(steps, pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}))
	for i := 0; i < queries; i++ {
		steps = append(steps, pgmock.ExpectAnyMessage(&pgproto3.Bind{}))
		if beginTx && i == 0 {
			// No fields were described for the begin query, so a portal describe is sent.
			steps = append(steps, pgmock.ExpectAnyMessage(&pgproto3.Describe{}))
		}
		steps = append(steps, pgmock.ExpectAnyMessage(&pgproto3.Execute{}))
	}
	steps = append(steps, pgmock.ExpectAnyMessage(&pgproto3.Sync{}))
	if beginTx {
		steps = append(steps,
			pgmock.SendMessage(&pgproto3.BindComplete{}),
			pgmock.SendMessage(&pgproto3.NoData{}),
			pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")}),
		)
	}
	return append(steps,
		pgmock.SendMessage(&pgproto3.BindComplete{}),
		pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")}),
		pgmock.WaitForClose(),
	)
}

func TestPoolBatchClosePanicDestroysConn(t *testing.T) {
	for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeSimpleProtocol, pgx.QueryExecModeCacheStatement} {
		for _, beginTx := range []bool{false, true} {
			t.Run(fmt.Sprintf("mode=%v beginTx=%v", mode, beginTx), func(t *testing.T) {
				batch := &pgx.Batch{}
				if beginTx {
					batch.BeginTx(pgx.TxOptions{})
				}
				calls := 0
				batch.Queue("select 1").Query(func(pgx.Rows) error { calls++; panic("callback panic") })

				pool := newPanicTestPool(t, mode, panicBatchSteps(mode, beginTx)...)
				var br pgx.BatchResults
				var tx pgx.Tx
				requirePanic(t, func() {
					br = pool.SendBatch(context.Background(), batch)
					tx = br.Tx()
					defer br.Close()
					_ = br.Close()
				})

				// Reusing the aborted batch must fail without touching the destroyed connection or rerunning callbacks.
				_, err := br.Exec()
				require.ErrorContains(t, err, "batch aborted")
				rows, err := br.Query()
				require.ErrorContains(t, err, "batch aborted")
				require.False(t, rows.Next())
				require.ErrorContains(t, rows.Err(), "batch aborted")
				rows.Close()
				require.ErrorContains(t, br.QueryRow().Scan(), "batch aborted")
				require.ErrorContains(t, br.Close(), "batch aborted")

				if beginTx {
					ctx := context.Background()
					require.ErrorIs(t, tx.Rollback(ctx), pgx.ErrTxClosed)
					require.ErrorIs(t, tx.Commit(ctx), pgx.ErrTxClosed)
					_, err := tx.Exec(ctx, "select 1")
					require.ErrorIs(t, err, pgx.ErrTxClosed)
					txRows, err := tx.Query(ctx, "select 1")
					require.ErrorIs(t, err, pgx.ErrTxClosed)
					require.False(t, txRows.Next())
					txRows.Close()
					require.ErrorIs(t, tx.QueryRow(ctx, "select 1").Scan(), pgx.ErrTxClosed)
					_, err = tx.Begin(ctx)
					require.ErrorIs(t, err, pgx.ErrTxClosed)
					_, err = tx.Prepare(ctx, "s", "select 1")
					require.ErrorIs(t, err, pgx.ErrTxClosed)
					_, err = tx.CopyFrom(ctx, pgx.Identifier{"t"}, []string{"c"}, nil)
					require.ErrorIs(t, err, pgx.ErrTxClosed)
					require.ErrorIs(t, tx.SendBatch(ctx, &pgx.Batch{}).Close(), pgx.ErrTxClosed)
				}

				require.Equal(t, 1, calls)
				require.NotNil(t, batch.QueuedQueries[len(batch.QueuedQueries)-1].Fn, "the caller's batch must not change")
				// The undrained batch leaves the connection busy (or in a transaction), so Release destroys it.
				require.Eventually(t, func() bool {
					return pool.Stat().AcquiredConns() == 0 && pool.Stat().TotalConns() == 0
				}, time.Second, time.Millisecond)
			})
		}
	}
}
