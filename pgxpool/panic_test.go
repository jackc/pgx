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

func newPanicTestPool(t *testing.T, steps ...pgmock.Step) *pgxpool.Pool {
	t.Helper()

	config, err := pgxpool.ParseConfig("host=127.0.0.1 sslmode=disable")
	require.NoError(t, err)
	config.MaxConns = 1
	config.HealthCheckPeriod = time.Hour
	config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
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

func TestPoolBatchClosePanicDestroysConn(t *testing.T) {
	for _, beginTx := range []bool{false, true} {
		t.Run(fmt.Sprintf("beginTx=%v", beginTx), func(t *testing.T) {
			var steps []pgmock.Step
			batch := &pgx.Batch{}
			status := byte('I')
			steps = append(steps, pgmock.ExpectAnyMessage(&pgproto3.Query{}))
			if beginTx {
				batch.BeginTx(pgx.TxOptions{})
				status = 'T'
				steps = append(steps, pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")}))
			}
			steps = append(steps,
				pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 0")}),
				pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: status}),
				pgmock.WaitForClose(),
			)

			calls := 0
			batch.Queue("select 1").Query(func(pgx.Rows) error { calls++; panic("callback panic") })

			pool := newPanicTestPool(t, steps...)
			var tx pgx.Tx
			requirePanic(t, func() {
				br := pool.SendBatch(context.Background(), batch)
				tx = br.Tx()
				defer br.Close()
				_ = br.Close()
			})

			if beginTx {
				require.ErrorIs(t, tx.Rollback(context.Background()), pgx.ErrTxClosed)
				require.ErrorIs(t, tx.Commit(context.Background()), pgx.ErrTxClosed)
			}

			require.Equal(t, 1, calls)
			require.NotNil(t, batch.QueuedQueries[len(batch.QueuedQueries)-1].Fn, "the caller's batch must not change")
			require.Eventually(t, func() bool {
				return pool.Stat().AcquiredConns() == 0 && pool.Stat().TotalConns() == 0
			}, time.Second, time.Millisecond)
		})
	}
}
