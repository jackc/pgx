package pgconn

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/internal/pgmock"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

// https://github.com/jackc/pgx/issues/2782
func TestReadyForQueryBeforeCommandComplete(t *testing.T) {
	connect2TestEnv(t)

	// End the response with ReadyForQuery and keep the socket open until the client closes it.
	connect := func(t *testing.T, request pgmock.Step, response ...pgproto3.BackendMessage) (*PgConn, context.Context) {
		t.Helper()
		steps := []pgmock.Step{
			pgmock.ExpectAnyMessage(&pgproto3.StartupMessage{}),
			pgmock.SendMessage(&pgproto3.AuthenticationOk{}),
			pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
			request,
		}
		for _, msg := range response {
			steps = append(steps, pgmock.SendMessage(msg))
		}
		steps = append(steps, pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}), pgmock.WaitForClose())
		server := connect2Fixture(t, pgmock.ConnectionScript{Run: func(c net.Conn) error {
			return (&pgmock.Script{Steps: steps}).Run(pgproto3.NewBackend(c, c))
		}})
		config, err := ParseConfig("host=127.0.0.1 user=test sslmode=disable")
		require.NoError(t, err)
		config.DialFunc = server.Dial
		conn, err := ConnectConfig(connect2Context(t), config)
		require.NoError(t, err)

		// A read after Unwatch can outlive the query context. Bound it independently.
		guard := time.AfterFunc(time.Second, func() { conn.Conn().SetDeadline(time.Now()) })
		t.Cleanup(func() {
			defer guard.Stop()
			conn.Close(context.Background())
			select {
			case <-conn.CleanupDone():
			case <-time.After(time.Second):
				t.Fatal("connection cleanup timed out")
			}
		})
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		t.Cleanup(cancel)
		return conn, ctx
	}

	checkError := func(t *testing.T, conn *PgConn, ctx context.Context, err error) {
		t.Helper()
		if ctx.Err() != nil {
			t.Fatalf("reader waited past the query deadline: %v", err)
		}
		require.ErrorContains(t, err, "ReadyForQuery")
		require.True(t, conn.IsClosed())
	}

	query := pgmock.ExpectAnyMessage(&pgproto3.Query{})
	extended := &pgmock.Script{Steps: []pgmock.Step{
		pgmock.ExpectAnyMessage(&pgproto3.Parse{}),
		pgmock.ExpectAnyMessage(&pgproto3.Bind{}),
		pgmock.ExpectAnyMessage(&pgproto3.Describe{}),
		pgmock.ExpectAnyMessage(&pgproto3.Execute{}),
		pgmock.ExpectMessage(&pgproto3.Sync{}),
	}}
	desc := &pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
		{Name: []byte("n"), DataTypeOID: 23, DataTypeSize: 4, TypeModifier: -1},
	}}
	row := &pgproto3.DataRow{Values: [][]byte{[]byte("1")}}
	complete := &pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}

	t.Run("Exec", func(t *testing.T) {
		conn, ctx := connect(t, query, desc)
		results, err := conn.Exec(ctx, "SELECT 1").ReadAll()
		checkError(t, conn, ctx, err)
		require.Len(t, results, 1)
		require.ErrorIs(t, results[0].Err, err)
	})

	t.Run("Exec with notice and row", func(t *testing.T) {
		conn, ctx := connect(t, query, desc, &pgproto3.NoticeResponse{Message: "notice"}, row)
		results, err := conn.Exec(ctx, "SELECT 1").ReadAll()
		checkError(t, conn, ctx, err)
		require.Len(t, results, 1)
		require.ErrorIs(t, results[0].Err, err)
		require.Equal(t, [][][]byte{row.Values}, results[0].Rows)
	})

	t.Run("Exec second result", func(t *testing.T) {
		conn, ctx := connect(t, query, desc, row, complete, desc)
		results, err := conn.Exec(ctx, "SELECT 1; SELECT 2").ReadAll()
		checkError(t, conn, ctx, err)
		require.Len(t, results, 2)
		require.NoError(t, results[0].Err)
		require.Equal(t, [][][]byte{row.Values}, results[0].Rows)
		require.Equal(t, "SELECT 1", results[0].CommandTag.String())
		require.ErrorIs(t, results[1].Err, err)
	})

	t.Run("ExecBatch close unread result", func(t *testing.T) {
		conn, ctx := connect(t, extended, &pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, desc)
		var batch Batch
		batch.ExecParams("SELECT 1", nil, nil, nil, nil)
		mrr := conn.ExecBatch(ctx, &batch)
		require.True(t, mrr.NextResult())
		_, err := mrr.ResultReader().Close()
		checkError(t, conn, ctx, err)
		require.ErrorIs(t, mrr.Close(), err)
		_, receiveErr := mrr.receiveMessage()
		require.ErrorIs(t, receiveErr, err)
	})

	t.Run("closed multi result reader", func(t *testing.T) {
		conn, ctx := connect(t, query, desc, row, complete)
		mrr := conn.Exec(ctx, "SELECT 1")
		require.NoError(t, mrr.Close())
		_, err := mrr.receiveMessage()
		if ctx.Err() != nil {
			t.Fatal("closed multi-result reader tried to read from the socket")
		}
		require.ErrorIs(t, err, io.EOF)
		require.False(t, conn.IsClosed())
	})

	t.Run("ExecParams", func(t *testing.T) {
		conn, ctx := connect(t, extended, &pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, desc)
		result := conn.ExecParams(ctx, "SELECT 1", nil, nil, nil, nil).Read()
		checkError(t, conn, ctx, result.Err)
	})

	t.Run("ExecParams before RowDescription", func(t *testing.T) {
		conn, ctx := connect(t, extended)
		result := conn.ExecParams(ctx, "SELECT 1", nil, nil, nil, nil).Read()
		checkError(t, conn, ctx, result.Err)
	})

	t.Run("ExecParams after CommandComplete", func(t *testing.T) {
		conn, ctx := connect(t, extended, &pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, desc, row, complete)
		result := conn.ExecParams(ctx, "SELECT 1", nil, nil, nil, nil).Read()
		require.NoError(t, result.Err)
		require.Equal(t, [][][]byte{row.Values}, result.Rows)
		require.Equal(t, "SELECT 1", result.CommandTag.String())
		require.False(t, conn.IsClosed())
		require.False(t, conn.IsBusy())
	})

	t.Run("pipeline", func(t *testing.T) {
		conn, ctx := connect(t, extended, &pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, desc)
		p := conn.StartPipeline(ctx)
		p.SendQueryParams("SELECT 1", nil, nil, nil, nil)
		require.NoError(t, p.Sync())
		results, err := p.GetResults()
		require.NoError(t, err)
		require.IsType(t, &ResultReader{}, results)
		result := results.(*ResultReader).Read()
		closeErr := p.Close()
		checkError(t, conn, ctx, result.Err)
		require.ErrorContains(t, result.Err, "pipeline:")
		require.ErrorIs(t, closeErr, result.Err)
		require.ErrorIs(t, p.Close(), result.Err)
	})

	t.Run("pipeline close unread result", func(t *testing.T) {
		conn, ctx := connect(t, extended, &pgproto3.ParseComplete{}, &pgproto3.BindComplete{}, desc)
		p := conn.StartPipeline(ctx)
		p.SendQueryParams("SELECT 1", nil, nil, nil, nil)
		require.NoError(t, p.Sync())
		err := p.Close()
		checkError(t, conn, ctx, err)
		require.ErrorIs(t, p.Close(), err)
	})

	t.Run("ExecPrepared close unread result", func(t *testing.T) {
		request := &pgmock.Script{Steps: []pgmock.Step{
			pgmock.ExpectAnyMessage(&pgproto3.Bind{}),
			pgmock.ExpectAnyMessage(&pgproto3.Describe{}),
			pgmock.ExpectAnyMessage(&pgproto3.Execute{}),
			pgmock.ExpectMessage(&pgproto3.Sync{}),
		}}
		conn, ctx := connect(t, request, &pgproto3.BindComplete{}, desc)
		_, err := conn.ExecPrepared(ctx, "stmt", nil, nil, nil).Close()
		checkError(t, conn, ctx, err)
	})

	t.Run("ExecStatement with preloaded row", func(t *testing.T) {
		request := &pgmock.Script{Steps: []pgmock.Step{
			pgmock.ExpectAnyMessage(&pgproto3.Bind{}),
			pgmock.ExpectAnyMessage(&pgproto3.Execute{}),
			pgmock.ExpectMessage(&pgproto3.Sync{}),
		}}
		conn, ctx := connect(t, request, &pgproto3.BindComplete{}, row)
		sd := &StatementDescription{Name: "stmt", Fields: []FieldDescription{{Name: "n", DataTypeOID: 23}}}
		result := conn.ExecStatement(ctx, sd, nil, nil, nil).Read()
		checkError(t, conn, ctx, result.Err)
		require.Equal(t, [][][]byte{row.Values}, result.Rows)
	})
}

func TestDeallocateReadyForQuery(t *testing.T) {
	connect2TestEnv(t)

	errResponse := &pgproto3.ErrorResponse{Severity: "ERROR", Code: "XX000", Message: "deallocate failed"}
	for _, tc := range []struct {
		name         string
		response     pgproto3.BackendMessage
		closeOnError bool
	}{
		{name: "ErrorResponse", response: errResponse},
		{name: "CloseComplete", response: &pgproto3.CloseComplete{}},
		{name: "OnPgError closes connection", response: errResponse, closeOnError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := []pgmock.Step{
				pgmock.ExpectAnyMessage(&pgproto3.StartupMessage{}),
				pgmock.SendMessage(&pgproto3.AuthenticationOk{}),
				pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
				pgmock.ExpectMessage(&pgproto3.Close{ObjectType: 'S', Name: "stmt"}),
				pgmock.ExpectMessage(&pgproto3.Sync{}),
				pgmock.SendMessage(tc.response),
			}
			if !tc.closeOnError {
				steps = append(steps,
					pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
					pgmock.ExpectAnyMessage(&pgproto3.Parse{}),
					pgmock.ExpectAnyMessage(&pgproto3.Bind{}),
					pgmock.ExpectAnyMessage(&pgproto3.Describe{}),
					pgmock.ExpectAnyMessage(&pgproto3.Execute{}),
					pgmock.ExpectMessage(&pgproto3.Sync{}),
					pgmock.SendMessage(&pgproto3.ParseComplete{}),
					pgmock.SendMessage(&pgproto3.BindComplete{}),
					pgmock.SendMessage(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
						{Name: []byte("n"), DataTypeOID: 23, DataTypeSize: 4, TypeModifier: -1},
					}}),
					pgmock.SendMessage(&pgproto3.DataRow{Values: [][]byte{[]byte("1")}}),
					pgmock.SendMessage(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")}),
					pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
					pgmock.WaitForClose(),
				)
			}
			server := connect2Fixture(t, pgmock.ConnectionScript{Run: func(c net.Conn) error {
				return (&pgmock.Script{Steps: steps}).Run(pgproto3.NewBackend(c, c))
			}})
			config, err := ParseConfig("host=127.0.0.1 user=test sslmode=disable")
			require.NoError(t, err)
			config.DialFunc = server.Dial
			if tc.closeOnError {
				config.OnPgError = func(*PgConn, *PgError) bool { return false }
			}
			ctx := connect2Context(t)
			conn, err := ConnectConfig(ctx, config)
			require.NoError(t, err)
			t.Cleanup(func() {
				conn.Close(ctx)
				select {
				case <-conn.CleanupDone():
				case <-ctx.Done():
					t.Fatal("connection cleanup timed out")
				}
			})

			err = conn.Deallocate(ctx, "stmt")
			if tc.response == errResponse {
				require.Equal(t, &PgError{Severity: "ERROR", Code: "XX000", Message: "deallocate failed"}, err)
			} else {
				require.NoError(t, err)
			}
			if tc.closeOnError {
				require.True(t, conn.IsClosed())
				return
			}
			require.False(t, conn.IsClosed())
			require.False(t, conn.IsBusy())

			result := conn.ExecParams(ctx, "SELECT 1", nil, nil, nil, nil).Read()
			require.NoErrorf(t, result.Err, "ExecParams after Deallocate (closed=%t)", conn.IsClosed())
			require.Equal(t, [][][]byte{{[]byte("1")}}, result.Rows)
			require.Equal(t, "SELECT 1", result.CommandTag.String())
			require.False(t, conn.IsClosed())
			require.False(t, conn.IsBusy())
		})
	}
}
