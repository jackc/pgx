package pgx

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/internal/stmtcache"
	"github.com/jackc/pgx/v5/pgconn"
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

func TestShouldInvalidateCache(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "non-PgError", err: errors.New("encode failed"), want: true},
		{name: "wrapped PgError", err: newErrPreprocessingBatch("prepare", "select 1", &pgconn.PgError{Code: "23505"}), want: true},
		{name: "short code", err: &pgconn.PgError{Code: "2"}, want: true},
		// Class-level retention (one representative per class).
		{name: "class 23 integrity_constraint_violation", err: &pgconn.PgError{Code: "23505"}, want: false},
		{name: "class 40 transaction_rollback", err: &pgconn.PgError{Code: "40001"}, want: false},
		{name: "class 53 insufficient_resources", err: &pgconn.PgError{Code: "53400"}, want: false},
		// Specific SQLSTATE retention.
		{name: "read_only_sql_transaction", err: &pgconn.PgError{Code: "25006"}, want: false},
		{name: "in_failed_sql_transaction", err: &pgconn.PgError{Code: "25P02"}, want: false},
		{name: "with_check_option_violation", err: &pgconn.PgError{Code: "44000"}, want: false},
		{name: "lock_not_available", err: &pgconn.PgError{Code: "55P03"}, want: false},
		{name: "query_canceled", err: &pgconn.PgError{Code: "57014"}, want: false},
		// Other codes in the same classes still invalidate.
		{name: "invalid_transaction_state", err: &pgconn.PgError{Code: "25000"}, want: true},
		{name: "object_not_in_prerequisite_state", err: &pgconn.PgError{Code: "55000"}, want: true},
		{name: "admin_shutdown", err: &pgconn.PgError{Code: "57P01"}, want: true},
		// Representative schema, protocol, and data errors still invalidate.
		{name: "protocol_violation", err: &pgconn.PgError{Code: "08P01"}, want: true},
		{name: "feature_not_supported", err: &pgconn.PgError{Code: "0A000"}, want: true},
		{name: "division_by_zero", err: &pgconn.PgError{Code: "22012"}, want: true},
		{name: "invalid_sql_statement_name", err: &pgconn.PgError{Code: "26000"}, want: true},
		{name: "undefined_table", err: &pgconn.PgError{Code: "42P01"}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, shouldInvalidateCache(tt.err))
		})
	}
}

func TestStmtCacheRetentionOnRuntimeError(t *testing.T) {
	for _, mode := range []QueryExecMode{
		QueryExecModeCacheStatement,
		QueryExecModeCacheDescribe,
	} {
		t.Run(mode.String(), func(t *testing.T) {
			ctx := context.Background()

			connConfig := mustParseConfig(t, os.Getenv("PGX_TEST_DATABASE"))
			connConfig.DefaultQueryExecMode = mode
			conn := mustConnect(t, connConfig)
			defer conn.Close(ctx)

			var cache stmtcache.Cache
			if mode == QueryExecModeCacheStatement {
				cache = conn.statementCache
			} else {
				cache = conn.descriptionCache
			}

			_, err := conn.Exec(ctx, "CREATE TEMPORARY TABLE stmt_cache_retention (id int PRIMARY KEY)")
			require.NoError(t, err)

			// Exec path: runtime unique violation should retain cache entry.
			execSQL := "INSERT INTO stmt_cache_retention (id) VALUES ($1)"
			_, err = conn.Exec(ctx, execSQL, 1)
			require.NoError(t, err)
			execSD := cache.Get(execSQL)
			require.NotNil(t, execSD)

			_, err = conn.Exec(ctx, execSQL, 1)
			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr)
			require.Equal(t, "23505", pgErr.Code)
			assert.Same(t, execSD, cache.Get(execSQL))
			assert.Empty(t, cache.GetInvalidated())

			_, err = conn.Exec(ctx, execSQL, 2)
			require.NoError(t, err)
			assert.Same(t, execSD, cache.Get(execSQL))

			// Query/QueryRow path: runtime unique violation should retain cache entry.
			querySQL := "INSERT INTO stmt_cache_retention (id) VALUES ($1) RETURNING id"
			var id int
			err = conn.QueryRow(ctx, querySQL, 3).Scan(&id)
			require.NoError(t, err)
			require.Equal(t, 3, id)
			querySD := cache.Get(querySQL)
			require.NotNil(t, querySD)

			err = conn.QueryRow(ctx, querySQL, 3).Scan(&id)
			require.ErrorAs(t, err, &pgErr)
			require.Equal(t, "23505", pgErr.Code)
			assert.Same(t, querySD, cache.Get(querySQL))
			assert.Empty(t, cache.GetInvalidated())

			// Warm up an unrelated query to verify batch errors do not invalidate
			// sibling queries in the same batch either.
			selectSQL := "SELECT id FROM stmt_cache_retention WHERE id = $1"
			err = conn.QueryRow(ctx, selectSQL, 1).Scan(&id)
			require.NoError(t, err)
			selectSD := cache.Get(selectSQL)
			require.NotNil(t, selectSD)

			// SendBatch Exec path: runtime unique violation should retain all batch entries.
			batch := &Batch{}
			batch.Queue(selectSQL, 1)
			batch.Queue(execSQL, 1)
			br := conn.SendBatch(ctx, batch)
			err = br.QueryRow().Scan(&id)
			require.NoError(t, err)
			_, err = br.Exec()
			require.ErrorAs(t, err, &pgErr)
			require.Equal(t, "23505", pgErr.Code)
			err = br.Close()
			require.ErrorAs(t, err, &pgErr)
			assert.Same(t, selectSD, cache.Get(selectSQL))
			assert.Same(t, execSD, cache.Get(execSQL))
			assert.Empty(t, cache.GetInvalidated())

			// SendBatch Query path: runtime unique violation should retain all batch entries.
			batch = &Batch{}
			batch.Queue(selectSQL, 1)
			batch.Queue(querySQL, 3)
			br = conn.SendBatch(ctx, batch)
			err = br.QueryRow().Scan(&id)
			require.NoError(t, err)
			err = br.QueryRow().Scan(&id)
			require.ErrorAs(t, err, &pgErr)
			require.Equal(t, "23505", pgErr.Code)
			err = br.Close()
			require.ErrorAs(t, err, &pgErr)
			assert.Same(t, selectSD, cache.Get(selectSQL))
			assert.Same(t, querySD, cache.Get(querySQL))
			assert.Empty(t, cache.GetInvalidated())
		})
	}
}
