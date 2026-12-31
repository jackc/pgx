package pgx

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/internal/pgmock"
	"github.com/jackc/pgx/v5/internal/stmtcache"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustParseConfig(t testing.TB, connString string) *ConnConfig {
	config, err := ParseConfig(connString)
	require.Nil(t, err)
	return config
}

func mustConnect(t testing.TB, config *ConnConfig) *Conn {
	conn, err := ConnectConfig(context.Background(), config)
	if err != nil {
		t.Fatalf("Unable to establish connection: %v", err)
	}
	return conn
}

// Ensures the connection limits the size of its cached objects.
// This test examines the internals of *Conn so must be in the same package.
func TestStmtCacheSizeLimit(t *testing.T) {
	const cacheLimit = 16

	connConfig := mustParseConfig(t, os.Getenv("PGX_TEST_DATABASE"))
	connConfig.StatementCacheCapacity = cacheLimit
	conn := mustConnect(t, connConfig)
	defer func() {
		err := conn.Close(context.Background())
		if err != nil {
			t.Fatal(err)
		}
	}()

	// run a set of unique queries that should overflow the cache
	ctx := context.Background()
	for i := range cacheLimit * 2 {
		uniqueString := fmt.Sprintf("unique %d", i)
		uniqueSQL := fmt.Sprintf("select '%s'", uniqueString)
		var output string
		err := conn.QueryRow(ctx, uniqueSQL).Scan(&output)
		require.NoError(t, err)
		require.Equal(t, uniqueString, output)
	}
	// preparedStatements contains cacheLimit+1 because deallocation happens before the query
	assert.Len(t, conn.preparedStatements, cacheLimit+1)
	assert.Equal(t, cacheLimit, conn.statementCache.Len())
}

// Ensures that a batch does not keep its encoded parameters in memory until the next query on the connection.
// This test examines the internals of *Conn so must be in the same package.
func TestSendBatchReleasesParams(t *testing.T) {
	const paramSize = 1 << 20

	for _, mode := range []QueryExecMode{
		QueryExecModeCacheStatement,
		QueryExecModeCacheDescribe,
		QueryExecModeDescribeExec,
		QueryExecModeExec,
	} {
		t.Run(mode.String(), func(t *testing.T) {
			ctx := context.Background()

			connConfig := mustParseConfig(t, os.Getenv("PGX_TEST_DATABASE"))
			connConfig.DefaultQueryExecMode = mode
			conn := mustConnect(t, connConfig)
			defer conn.Close(ctx)

			batch := &Batch{}
			batch.Queue("select length($1::text)", strings.Repeat("x", paramSize))
			br := conn.SendBatch(ctx, batch)

			requireParamsReleased(t, &conn.eqb, paramSize)

			var n int
			require.NoError(t, br.QueryRow().Scan(&n))
			require.Equal(t, paramSize, n)
			require.NoError(t, br.Close())
		})
	}
}

// Ensures deallocating invalidated cached statements does not panic when the
// invalidated slice is small enough for RemoveInvalidated to clear it in place.
func TestDeallocateInvalidatedCachedStatements(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, server := net.Pipe()
	defer client.Close()

	script := &pgmock.Script{Steps: []pgmock.Step{
		pgmock.ExpectAnyMessage(&pgproto3.StartupMessage{}),
		pgmock.SendMessage(&pgproto3.AuthenticationOk{}),
		pgmock.SendMessage(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"}),
		pgmock.SendMessage(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"}),
		pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
		pgmock.ExpectMessage(&pgproto3.Close{ObjectType: 'S', Name: "stmt1"}),
		pgmock.ExpectMessage(&pgproto3.Sync{}),
		pgmock.SendMessage(&pgproto3.CloseComplete{}),
		pgmock.SendMessage(&pgproto3.ReadyForQuery{TxStatus: 'I'}),
	}}
	serverDone := make(chan error, 1)
	go func() {
		defer server.Close()
		serverDone <- script.Run(pgproto3.NewBackend(server, server))
	}()

	config, err := ParseConfig("host=localhost sslmode=disable")
	require.NoError(t, err)
	config.DialFunc = func(context.Context, string, string) (net.Conn, error) { return client, nil }
	conn, err := ConnectConfig(ctx, config)
	require.NoError(t, err)

	conn.statementCache = stmtcache.NewLRUCache(1)
	sd1 := &pgconn.StatementDescription{Name: "stmt1", SQL: "select 1"}
	conn.statementCache.Put(sd1)
	conn.statementCache.Put(&pgconn.StatementDescription{Name: "stmt2", SQL: "select 2"})
	conn.preparedStatements = map[string]*pgconn.StatementDescription{"stmt1": sd1}

	require.NoError(t, conn.deallocateInvalidatedCachedStatements(ctx))
	assert.NotContains(t, conn.preparedStatements, "stmt1")
	require.NoError(t, <-serverDone)
}
