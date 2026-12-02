package pgconn

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCommandTag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		commandTag   CommandTag
		rowsAffected int64
		isInsert     bool
		isUpdate     bool
		isDelete     bool
		isSelect     bool
	}{
		{commandTag: CommandTag{s: "INSERT 0 5"}, rowsAffected: 5, isInsert: true},
		{commandTag: CommandTag{s: "UPDATE 0"}, rowsAffected: 0, isUpdate: true},
		{commandTag: CommandTag{s: "UPDATE 1"}, rowsAffected: 1, isUpdate: true},
		{commandTag: CommandTag{s: "DELETE 0"}, rowsAffected: 0, isDelete: true},
		{commandTag: CommandTag{s: "DELETE 1"}, rowsAffected: 1, isDelete: true},
		{commandTag: CommandTag{s: "DELETE 1234567890"}, rowsAffected: 1234567890, isDelete: true},
		{commandTag: CommandTag{s: "SELECT 1"}, rowsAffected: 1, isSelect: true},
		{commandTag: CommandTag{s: "SELECT 99999999999"}, rowsAffected: 99999999999, isSelect: true},
		{commandTag: CommandTag{s: "CREATE TABLE"}, rowsAffected: 0},
		{commandTag: CommandTag{s: "ALTER TABLE"}, rowsAffected: 0},
		{commandTag: CommandTag{s: "DROP TABLE"}, rowsAffected: 0},
	}

	for i, tt := range tests {
		ct := tt.commandTag
		assert.Equalf(t, tt.rowsAffected, ct.RowsAffected(), "%d. %v", i, tt.commandTag)
		assert.Equalf(t, tt.isInsert, ct.Insert(), "%d. %v", i, tt.commandTag)
		assert.Equalf(t, tt.isUpdate, ct.Update(), "%d. %v", i, tt.commandTag)
		assert.Equalf(t, tt.isDelete, ct.Delete(), "%d. %v", i, tt.commandTag)
		assert.Equalf(t, tt.isSelect, ct.Select(), "%d. %v", i, tt.commandTag)
	}
}

// timeoutNetError is a net.Error that always reports Timeout() == true.
type timeoutNetError struct{ msg string }

func (e *timeoutNetError) Error() string   { return e.msg }
func (e *timeoutNetError) Timeout() bool   { return true }
func (e *timeoutNetError) Temporary() bool { return false }

// wrappedDialError simulates a DialError wrapping a net.Error, like the error
// produced when a dial deadline is exceeded on a custom dialer.
type wrappedDialError struct {
	addr string
	err  error
}

func (e *wrappedDialError) Error() string { return fmt.Sprintf("dial %s: %s", e.addr, e.err) }
func (e *wrappedDialError) Unwrap() error { return e.err }

func TestNormalizeTimeoutError_PreservesErrorChain(t *testing.T) {
	t.Parallel()

	inner := &timeoutNetError{msg: "i/o timeout"}
	outer := &wrappedDialError{addr: "192.0.2.1:5432", err: inner}

	// Sanity check: errors.As finds the net.Error through the wrapper.
	var netErr net.Error
	require.True(t, errors.As(outer, &netErr))

	result := normalizeTimeoutError(context.Background(), outer)

	// The result should be an errTimeout and should still unwrap to the
	// original wrappedDialError so callers can inspect dial context (address, etc.).
	var te *errTimeout
	require.True(t, errors.As(result, &te))

	var dial *wrappedDialError
	assert.True(t, errors.As(result, &dial), "original dial error should be preserved in the chain")
	assert.Equal(t, "192.0.2.1:5432", dial.addr)
}

func TestPipelineQueue(t *testing.T) {
	t.Parallel()

	var q pipelineQueue[int]
	var want []int
	check := func() {
		t.Helper()
		require.Equal(t, len(want), q.size)
		for i, v := range want {
			require.Equal(t, v, *q.at(i))
		}
	}

	// Wrap the head around before the queue grows, so grow has to unwrap it.
	next := 0
	for round := range 40 {
		for range round%5 + 1 {
			q.pushBack(next)
			want = append(want, next)
			next++
		}
		if round%3 == 0 {
			q.pushFront(-round)
			want = append([]int{-round}, want...)
		}
		for range round % 4 {
			require.Equal(t, want[0], q.popFront())
			want = want[1:]
		}
		check()
	}

	for len(want) > 0 {
		require.Equal(t, want[0], q.popFront())
		want = want[1:]
	}
	require.Zero(t, q.popFront())
	check()
}

func TestPipelineQueueReset(t *testing.T) {
	t.Parallel()

	var q pipelineQueue[*int]
	for range 10 {
		q.pushBack(new(int))
	}
	buf := q.buf
	q.reset()
	require.Zero(t, q.size)
	require.Equal(t, cap(buf), cap(q.buf), "a small buffer is kept")
	for _, v := range buf {
		require.Nil(t, v, "reset releases the elements")
	}

	for range pipelineQueueMaxRetained + 1 {
		q.pushBack(new(int))
	}
	q.reset()
	require.Nil(t, q.buf, "a large buffer is released")
}

func TestPipelineStateInitStartsClean(t *testing.T) {
	t.Parallel()

	var s pipelineState
	s.PushBackRequestType(pipelineQueryParams)
	s.PushBackRequestType(pipelineSyncRequest)
	s.PushBackStatementData(&StatementDescription{}, []int16{1})
	s.HandleError(&PgError{})

	s.Init()

	require.Zero(t, s.requestEventQueue.size)
	require.Zero(t, s.statementDataQueue.size)
	s.requestEventQueue = pipelineQueue[pipelineRequestEvent]{}
	s.statementDataQueue = pipelineQueue[pipelineStatementData]{}
	require.Equal(t, pipelineState{}, s, "only the queue buffers survive Init")
}

func TestPipelineCloseReleasesLargeQueues(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pgConn, err := Connect(ctx, os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer pgConn.Close(ctx)

	runPipeline := func(queries int) {
		pipeline := pgConn.StartPipeline(ctx)
		for range queries {
			pipeline.SendQueryParams(`select 1`, nil, nil, nil, nil)
		}
		require.NoError(t, pipeline.Sync())
		require.NoError(t, pipeline.Close())
	}

	runPipeline(10)
	require.NotNil(t, pgConn.pipeline.state.requestEventQueue.buf, "a small buffer is kept for the next pipeline")

	runPipeline(pipelineQueueMaxRetained + 1)
	require.Nil(t, pgConn.pipeline.state.requestEventQueue.buf, "a large buffer is released when the pipeline closes")
}

func TestPipelineClosedByErrorReleasesLargeQueues(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name  string
		close func(t *testing.T, pgConn *PgConn, pipeline *Pipeline)
	}{
		{
			name: "unsynced requests",
			close: func(t *testing.T, pgConn *PgConn, pipeline *Pipeline) {
				require.Error(t, pipeline.Close())
			},
		},
		{
			name: "failed flush",
			close: func(t *testing.T, pgConn *PgConn, pipeline *Pipeline) {
				require.NoError(t, pgConn.conn.Close())
				require.Error(t, pipeline.Flush())
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
			defer cancel()

			pgConn, err := Connect(ctx, os.Getenv("PGX_TEST_DATABASE"))
			require.NoError(t, err)
			defer pgConn.Close(ctx)

			sd, err := pgConn.Prepare(ctx, "", `select 1`, nil)
			require.NoError(t, err)

			pipeline := pgConn.StartPipeline(ctx)
			for range pipelineQueueMaxRetained + 1 {
				pipeline.SendQueryStatement(sd, nil, nil, nil)
			}
			tt.close(t, pgConn, pipeline)

			require.Nil(t, pgConn.pipeline.state.requestEventQueue.buf)
			require.Nil(t, pgConn.pipeline.state.statementDataQueue.buf)
		})
	}
}
