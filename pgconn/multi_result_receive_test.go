package pgconn

import (
	"context"
	"io"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

// Interpose above the socket so that the asynchronous close can drain it
// independently. Subsequent reads succeed, exposing an ignored first error.
type resultReadFault struct {
	io.Reader
	armed   bool
	partial bool
	fault   error
	calls   int
}

func (r *resultReadFault) Read(b []byte) (int, error) {
	if !r.armed {
		return r.Reader.Read(b)
	}
	r.calls++
	if r.calls == 1 {
		if r.partial {
			n, err := r.Reader.Read(b[:1])
			if err != nil {
				return n, err
			}
			return n, r.fault
		}
		return 0, r.fault
	}
	return r.Reader.Read(b)
}

func TestMultiResultReceiveError(t *testing.T) {
	for _, tc := range []struct {
		name    string
		partial bool
		fault   error
	}{
		{"timeout", false, os.ErrDeadlineExceeded},
		{"partial", true, os.ErrDeadlineExceeded},
		{"other", false, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cfg, err := ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
			require.NoError(t, err)
			var reader *resultReadFault
			cfg.BuildFrontend = func(r io.Reader, w io.Writer) *pgproto3.Frontend {
				reader = &resultReadFault{Reader: r, partial: tc.partial, fault: tc.fault}
				return pgproto3.NewFrontend(reader, w)
			}
			conn, err := ConnectConfig(ctx, cfg)
			require.NoError(t, err)
			defer conn.Close(ctx)
			reader.armed = true
			results := conn.Exec(ctx, "select 1")
			require.False(t, results.NextResult())
			require.ErrorIs(t, results.Close(), tc.fault)
			require.ErrorIs(t, results.Close(), tc.fault)
			require.Equal(t, 1, reader.calls)
			require.True(t, conn.IsClosed())
			select {
			case <-conn.CleanupDone():
			case <-ctx.Done():
				t.Fatal("connection cleanup timeout")
			}
		})
	}
}

func TestMultiResultBufferedTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := Connect(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer conn.Close(ctx)
	results := conn.Exec(ctx, "select 1")
	// A buffered timeout is recoverable inside peekMessage. The foreground
	// receive must still consume the live response in this case.
	conn.bufferingReceive = true
	conn.bufferingReceiveErr = os.ErrDeadlineExceeded
	rows, err := results.ReadAll()
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "1", string(rows[0].Rows[0][0]))
	require.False(t, conn.IsClosed())
	require.NoError(t, conn.Ping(ctx))
}
