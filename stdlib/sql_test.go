package stdlib_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/jackc/pgx/v5/tracelog"
)

func openDB(t testing.TB, opts ...stdlib.OptionOpenDB) *sql.DB {
	t.Helper()
	config, err := pgx.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	return stdlib.OpenDB(*config, opts...)
}

func closeDB(t testing.TB, db *sql.DB) {
	err := db.Close()
	require.NoError(t, err)
}

func skipCockroachDB(t testing.TB, db *sql.DB, msg string) {
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Close()

	err = conn.Raw(func(driverConn any) error {
		conn := driverConn.(*stdlib.Conn).Conn()
		if conn.PgConn().ParameterStatus("crdb_version") != "" {
			t.Skip(msg)
		}
		return nil
	})
	require.NoError(t, err)
}

func skipPostgreSQLVersionLessThan(t testing.TB, db *sql.DB, minVersion int64) {
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Close()

	err = conn.Raw(func(driverConn any) error {
		conn := driverConn.(*stdlib.Conn).Conn()
		serverVersionStr := conn.PgConn().ParameterStatus("server_version")
		serverVersionStr = regexp.MustCompile(`^[0-9]+`).FindString(serverVersionStr)
		// if not PostgreSQL do nothing
		if serverVersionStr == "" {
			return nil
		}

		serverVersion, err := strconv.ParseInt(serverVersionStr, 10, 64)
		if err != nil {
			return err
		}

		if serverVersion < minVersion {
			t.Skipf("Test requires PostgreSQL v%d+", minVersion)
		}

		return nil
	})
	require.NoError(t, err)
}

func testWithAllQueryExecModes(t *testing.T, f func(t *testing.T, db *sql.DB)) {
	for _, mode := range []pgx.QueryExecMode{
		pgx.QueryExecModeCacheStatement,
		pgx.QueryExecModeCacheDescribe,
		pgx.QueryExecModeDescribeExec,
		pgx.QueryExecModeExec,
		pgx.QueryExecModeSimpleProtocol,
	} {
		t.Run(mode.String(),
			func(t *testing.T) {
				config, err := pgx.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
				require.NoError(t, err)

				config.DefaultQueryExecMode = mode
				db := stdlib.OpenDB(*config)
				defer func() {
					err := db.Close()
					require.NoError(t, err)
				}()

				f(t, db)

				ensureDBValid(t, db)
			},
		)
	}
}

// Do a simple query to ensure the DB is still usable. This is of less use in stdlib as the connection pool should
// cover broken connections.
func ensureDBValid(t testing.TB, db *sql.DB) {
	var sum, rowCount int32

	rows, err := db.Query("select generate_series(1,$1)", 10)
	require.NoError(t, err)
	defer rows.Close()

	for rows.Next() {
		var n int32
		rows.Scan(&n)
		sum += n
		rowCount++
	}

	require.NoError(t, rows.Err())

	if rowCount != 10 {
		t.Error("Select called onDataRow wrong number of times")
	}
	if sum != 55 {
		t.Error("Wrong values returned")
	}
}

type preparer interface {
	Prepare(query string) (*sql.Stmt, error)
}

func prepareStmt(t *testing.T, p preparer, sql string) *sql.Stmt {
	stmt, err := p.Prepare(sql)
	require.NoError(t, err)
	return stmt
}

func closeStmt(t *testing.T, stmt *sql.Stmt) {
	err := stmt.Close()
	require.NoError(t, err)
}

func TestSQLOpen(t *testing.T) {
	tests := []struct {
		driverName string
	}{
		{driverName: "pgx"},
		{driverName: "pgx/v5"},
	}

	for _, tt := range tests {
		t.Run(tt.driverName, func(t *testing.T) {
			db, err := sql.Open(tt.driverName, os.Getenv("PGX_TEST_DATABASE"))
			require.NoError(t, err)
			closeDB(t, db)
		})
	}
}

func TestSQLOpenFromPool(t *testing.T) {
	pool, err := pgxpool.New(context.Background(), os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	db := stdlib.OpenDBFromPool(pool)
	ensureDBValid(t, db)

	db.Close()
}

func TestNormalLifeCycle(t *testing.T) {
	db := openDB(t)
	defer closeDB(t, db)

	skipCockroachDB(t, db, "Server issues incorrect ParameterDescription (https://github.com/cockroachdb/cockroach/issues/60907)")

	stmt := prepareStmt(t, db, "select 'foo', n from generate_series($1::int, $2::int) n")
	defer closeStmt(t, stmt)

	rows, err := stmt.Query(int32(1), int32(10))
	require.NoError(t, err)

	rowCount := int64(0)

	for rows.Next() {
		rowCount++

		var s string
		var n int64
		err := rows.Scan(&s, &n)
		require.NoError(t, err)

		if s != "foo" {
			t.Errorf(`Expected "foo", received "%v"`, s)
		}
		if n != rowCount {
			t.Errorf("Expected %d, received %d", rowCount, n)
		}
	}
	require.NoError(t, rows.Err())

	require.EqualValues(t, 10, rowCount)

	err = rows.Close()
	require.NoError(t, err)

	ensureDBValid(t, db)
}

func TestStmtExec(t *testing.T) {
	db := openDB(t)
	defer closeDB(t, db)

	tx, err := db.Begin()
	require.NoError(t, err)

	createStmt := prepareStmt(t, tx, "create temporary table t(a varchar not null)")
	_, err = createStmt.Exec()
	require.NoError(t, err)
	closeStmt(t, createStmt)

	insertStmt := prepareStmt(t, tx, "insert into t values($1::text)")
	result, err := insertStmt.Exec("foo")
	require.NoError(t, err)

	n, err := result.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	closeStmt(t, insertStmt)

	ensureDBValid(t, db)
}

func TestQueryCloseRowsEarly(t *testing.T) {
	db := openDB(t)
	defer closeDB(t, db)

	skipCockroachDB(t, db, "Server issues incorrect ParameterDescription (https://github.com/cockroachdb/cockroach/issues/60907)")

	stmt := prepareStmt(t, db, "select 'foo', n from generate_series($1::int, $2::int) n")
	defer closeStmt(t, stmt)

	rows, err := stmt.Query(int32(1), int32(10))
	require.NoError(t, err)

	// Close rows immediately without having read them
	err = rows.Close()
	require.NoError(t, err)

	// Run the query again to ensure the connection and statement are still ok
	rows, err = stmt.Query(int32(1), int32(10))
	require.NoError(t, err)

	rowCount := int64(0)

	for rows.Next() {
		rowCount++

		var s string
		var n int64
		err := rows.Scan(&s, &n)
		require.NoError(t, err)
		if s != "foo" {
			t.Errorf(`Expected "foo", received "%v"`, s)
		}
		if n != rowCount {
			t.Errorf("Expected %d, received %d", rowCount, n)
		}
	}
	require.NoError(t, rows.Err())
	require.EqualValues(t, 10, rowCount)

	err = rows.Close()
	require.NoError(t, err)

	ensureDBValid(t, db)
}

func TestConnExec(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		_, err := db.Exec("create temporary table t(a varchar not null)")
		require.NoError(t, err)

		result, err := db.Exec("insert into t values('hey')")
		require.NoError(t, err)

		n, err := result.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 1, n)
	})
}

func TestConnQuery(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		skipCockroachDB(t, db, "Server issues incorrect ParameterDescription (https://github.com/cockroachdb/cockroach/issues/60907)")

		rows, err := db.Query("select 'foo', n from generate_series($1::int, $2::int) n", int32(1), int32(10))
		require.NoError(t, err)

		rowCount := int64(0)

		for rows.Next() {
			rowCount++

			var s string
			var n int64
			err := rows.Scan(&s, &n)
			require.NoError(t, err)
			if s != "foo" {
				t.Errorf(`Expected "foo", received "%v"`, s)
			}
			if n != rowCount {
				t.Errorf("Expected %d, received %d", rowCount, n)
			}
		}
		require.NoError(t, rows.Err())
		require.EqualValues(t, 10, rowCount)

		err = rows.Close()
		require.NoError(t, err)
	})
}

func TestConnConcurrency(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		_, err := db.Exec("create table t (id integer primary key, str text, dur_str interval)")
		require.NoError(t, err)

		defer func() {
			_, err := db.Exec("drop table t")
			require.NoError(t, err)
		}()

		var wg sync.WaitGroup

		concurrency := 50
		errChan := make(chan error, concurrency)

		for i := 1; i <= concurrency; i++ {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
				defer cancel()

				str := strconv.Itoa(i)
				duration := time.Duration(i) * time.Second
				_, err := db.ExecContext(ctx, "insert into t values($1)", i)
				if err != nil {
					errChan <- fmt.Errorf("insert failed: %d %w", i, err)
					return
				}
				_, err = db.ExecContext(ctx, "update t set str = $1 where id = $2", str, i)
				if err != nil {
					errChan <- fmt.Errorf("update 1 failed: %d %w", i, err)
					return
				}
				_, err = db.ExecContext(ctx, "update t set dur_str = $1 where id = $2", duration, i)
				if err != nil {
					errChan <- fmt.Errorf("update 2 failed: %d %w", i, err)
					return
				}

				errChan <- nil
			})
		}
		wg.Wait()
		for i := 1; i <= concurrency; i++ {
			err := <-errChan
			require.NoError(t, err)
		}

		for i := 1; i <= concurrency; i++ {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
				defer cancel()

				var id int
				var str string
				var duration pgtype.Interval
				err := db.QueryRowContext(ctx, "select id,str,dur_str from t where id = $1", i).Scan(&id, &str, &duration)
				if err != nil {
					errChan <- fmt.Errorf("select failed: %d %w", i, err)
					return
				}
				if id != i {
					errChan <- fmt.Errorf("id mismatch: %d %d", i, id)
					return
				}
				if str != strconv.Itoa(i) {
					errChan <- fmt.Errorf("str mismatch: %d %s", i, str)
					return
				}
				expectedDuration := pgtype.Interval{
					Microseconds: int64(i) * time.Second.Microseconds(),
					Valid:        true,
				}
				if duration != expectedDuration {
					errChan <- fmt.Errorf("duration mismatch: %d %v", i, duration)
					return
				}

				errChan <- nil
			})
		}
		wg.Wait()
		for i := 1; i <= concurrency; i++ {
			err := <-errChan
			require.NoError(t, err)
		}
	})
}

// https://github.com/jackc/pgx/issues/781
func TestConnQueryDifferentScanPlansIssue781(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		var s string
		var b bool

		rows, err := db.Query("select true, 'foo'")
		require.NoError(t, err)

		require.True(t, rows.Next())
		require.NoError(t, rows.Scan(&b, &s))
		assert.Equal(t, true, b)
		assert.Equal(t, "foo", s)
	})
}

func TestConnQueryNull(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		rows, err := db.Query("select $1::int", nil)
		require.NoError(t, err)

		rowCount := int64(0)

		for rows.Next() {
			rowCount++

			var n sql.NullInt64
			err := rows.Scan(&n)
			require.NoError(t, err)
			if n.Valid != false {
				t.Errorf("Expected n to be null, but it was %v", n)
			}
		}
		require.NoError(t, rows.Err())
		require.EqualValues(t, 1, rowCount)

		err = rows.Close()
		require.NoError(t, err)
	})
}

func TestConnQueryRowByteSlice(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		expected := []byte{222, 173, 190, 239}
		var actual []byte

		err := db.QueryRow(`select E'\\xdeadbeef'::bytea`).Scan(&actual)
		require.NoError(t, err)
		require.EqualValues(t, expected, actual)
	})
}

func TestConnQueryFailure(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		_, err := db.Query("select 'foo")
		require.Error(t, err)
		require.ErrorAs(t, err, new(*pgconn.PgError))
	})
}

func TestConnSimpleSlicePassThrough(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		skipCockroachDB(t, db, "Server does not support cardinality function")

		var n int64
		err := db.QueryRow("select cardinality($1::text[])", []string{"a", "b", "c"}).Scan(&n)
		require.NoError(t, err)
		assert.EqualValues(t, 3, n)
	})
}

func TestConnQueryScanGoArray(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		m := pgtype.NewMap()

		var a []int64
		err := db.QueryRow("select '{1,2,3}'::bigint[]").Scan(m.SQLScanner(&a))
		require.NoError(t, err)
		assert.Equal(t, []int64{1, 2, 3}, a)
	})
}

func TestConnQueryScanArray(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		m := pgtype.NewMap()

		var a pgtype.Array[int64]
		err := db.QueryRow("select '{1,2,3}'::bigint[]").Scan(m.SQLScanner(&a))
		require.NoError(t, err)
		assert.Equal(t, pgtype.Array[int64]{Elements: []int64{1, 2, 3}, Dims: []pgtype.ArrayDimension{{Length: 3, LowerBound: 1}}, Valid: true}, a)

		err = db.QueryRow("select null::bigint[]").Scan(m.SQLScanner(&a))
		require.NoError(t, err)
		assert.Equal(t, pgtype.Array[int64]{Elements: nil, Dims: nil, Valid: false}, a)
	})
}

func TestConnQueryScanRange(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		skipCockroachDB(t, db, "Server does not support int4range")

		m := pgtype.NewMap()

		var r pgtype.Range[pgtype.Int4]
		err := db.QueryRow("select int4range(1, 5)").Scan(m.SQLScanner(&r))
		require.NoError(t, err)
		assert.Equal(
			t,
			pgtype.Range[pgtype.Int4]{
				Lower:     pgtype.Int4{Int32: 1, Valid: true},
				Upper:     pgtype.Int4{Int32: 5, Valid: true},
				LowerType: pgtype.Inclusive,
				UpperType: pgtype.Exclusive,
				Valid:     true,
			},
			r,
		)
	})
}

// Test type that pgx would handle natively in binary, but since it is not a
// database/sql native type should be passed through as a string
func TestConnQueryRowPgxBinary(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		sql := "select $1::int4[]"
		expected := "{1,2,3}"
		var actual string

		err := db.QueryRow(sql, expected).Scan(&actual)
		require.NoError(t, err)
		require.EqualValues(t, expected, actual)
	})
}

func TestConnQueryRowUnknownType(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		skipCockroachDB(t, db, "Server does not support point type")

		sql := "select $1::point"
		expected := "(1,2)"
		var actual string

		err := db.QueryRow(sql, expected).Scan(&actual)
		require.NoError(t, err)
		require.EqualValues(t, expected, actual)
	})
}

func TestConnQueryJSONIntoByteSlice(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		_, err := db.Exec(`
		create temporary table docs(
			body json not null
		);

		insert into docs(body) values('{"foo": "bar"}');
`)
		require.NoError(t, err)

		sql := `select * from docs`
		expected := []byte(`{"foo": "bar"}`)
		var actual []byte

		err = db.QueryRow(sql).Scan(&actual)
		if err != nil {
			t.Errorf("Unexpected failure: %v (sql -> %v)", err, sql)
		}

		if !bytes.Equal(actual, expected) {
			t.Errorf(`Expected "%v", got "%v" (sql -> %v)`, string(expected), string(actual), sql)
		}

		_, err = db.Exec(`drop table docs`)
		require.NoError(t, err)
	})
}

func TestConnExecInsertByteSliceIntoJSON(t *testing.T) {
	// Not testing with simple protocol because there is no way for that to work. A []byte will be considered binary data
	// that needs to escape. No way to know whether the destination is really a text compatible or a bytea.

	db := openDB(t)
	defer closeDB(t, db)

	_, err := db.Exec(`
		create temporary table docs(
			body json not null
		);
`)
	require.NoError(t, err)

	expected := []byte(`{"foo": "bar"}`)

	_, err = db.Exec(`insert into docs(body) values($1)`, expected)
	require.NoError(t, err)

	var actual []byte
	err = db.QueryRow(`select body from docs`).Scan(&actual)
	require.NoError(t, err)

	if !bytes.Equal(actual, expected) {
		t.Errorf(`Expected "%v", got "%v"`, string(expected), string(actual))
	}

	_, err = db.Exec(`drop table docs`)
	require.NoError(t, err)
}

func TestTransactionLifeCycle(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		_, err := db.Exec("create temporary table t(a varchar not null)")
		require.NoError(t, err)

		tx, err := db.Begin()
		require.NoError(t, err)

		_, err = tx.Exec("insert into t values('hi')")
		require.NoError(t, err)

		err = tx.Rollback()
		require.NoError(t, err)

		var n int64
		err = db.QueryRow("select count(*) from t").Scan(&n)
		require.NoError(t, err)
		require.EqualValues(t, 0, n)

		tx, err = db.Begin()
		require.NoError(t, err)

		_, err = tx.Exec("insert into t values('hi')")
		require.NoError(t, err)

		err = tx.Commit()
		require.NoError(t, err)

		err = db.QueryRow("select count(*) from t").Scan(&n)
		require.NoError(t, err)
		require.EqualValues(t, 1, n)
	})
}

func TestConnBeginTxIsolation(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		skipCockroachDB(t, db, "Server always uses serializable isolation level")

		var defaultIsoLevel string
		err := db.QueryRow("show transaction_isolation").Scan(&defaultIsoLevel)
		require.NoError(t, err)

		supportedTests := []struct {
			sqlIso sql.IsolationLevel
			pgIso  string
		}{
			{sqlIso: sql.LevelDefault, pgIso: defaultIsoLevel},
			{sqlIso: sql.LevelReadUncommitted, pgIso: "read uncommitted"},
			{sqlIso: sql.LevelReadCommitted, pgIso: "read committed"},
			{sqlIso: sql.LevelRepeatableRead, pgIso: "repeatable read"},
			{sqlIso: sql.LevelSnapshot, pgIso: "repeatable read"},
			{sqlIso: sql.LevelSerializable, pgIso: "serializable"},
		}
		for i, tt := range supportedTests {
			func() {
				tx, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: tt.sqlIso})
				if err != nil {
					t.Errorf("%d. BeginTx failed: %v", i, err)
					return
				}
				defer tx.Rollback()

				var pgIso string
				err = tx.QueryRow("show transaction_isolation").Scan(&pgIso)
				if err != nil {
					t.Errorf("%d. QueryRow failed: %v", i, err)
				}

				if pgIso != tt.pgIso {
					t.Errorf("%d. pgIso => %s, want %s", i, pgIso, tt.pgIso)
				}
			}()
		}

		unsupportedTests := []struct {
			sqlIso sql.IsolationLevel
		}{
			{sqlIso: sql.LevelWriteCommitted},
			{sqlIso: sql.LevelLinearizable},
		}
		for i, tt := range unsupportedTests {
			tx, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: tt.sqlIso})
			if err == nil {
				t.Errorf("%d. BeginTx should have failed", i)
				tx.Rollback()
			}
		}
	})
}

func TestConnBeginTxReadOnly(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		tx, err := db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
		require.NoError(t, err)
		defer tx.Rollback()

		var pgReadOnly string
		err = tx.QueryRow("show transaction_read_only").Scan(&pgReadOnly)
		if err != nil {
			t.Errorf("QueryRow failed: %v", err)
		}

		if pgReadOnly != "on" {
			t.Errorf("pgReadOnly => %s, want %s", pgReadOnly, "on")
		}
	})
}

func TestBeginTxContextCancel(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		skipCockroachDB(t, db, "CockroachDB auto commits DDL by default")

		_, err := db.Exec("drop table if exists t")
		require.NoError(t, err)

		ctx, cancelFn := context.WithCancel(context.Background())

		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)

		_, err = tx.Exec("create table t(id serial)")
		require.NoError(t, err)

		cancelFn()

		err = tx.Commit()
		if err != context.Canceled && err != sql.ErrTxDone {
			t.Fatalf("err => %v, want %v or %v", err, context.Canceled, sql.ErrTxDone)
		}

		var n int
		err = db.QueryRow("select count(*) from t").Scan(&n)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42P01" {
			t.Fatalf(`err => %v, want PgError{Code: "42P01"}`, err)
		}
	})
}

func TestConnRaw(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		conn, err := db.Conn(context.Background())
		require.NoError(t, err)

		var n int
		err = conn.Raw(func(driverConn any) error {
			conn := driverConn.(*stdlib.Conn).Conn()
			return conn.QueryRow(context.Background(), "select 42").Scan(&n)
		})
		require.NoError(t, err)
		assert.EqualValues(t, 42, n)
	})
}

func TestConnPingContextSuccess(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		err := db.PingContext(context.Background())
		require.NoError(t, err)
	})
}

func TestConnPrepareContextSuccess(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		stmt, err := db.PrepareContext(context.Background(), "select now()")
		require.NoError(t, err)
		err = stmt.Close()
		require.NoError(t, err)
	})
}

// https://github.com/jackc/pgx/issues/1753#issuecomment-1746033281
// https://github.com/jackc/pgx/issues/1754#issuecomment-1752004634
func TestConnMultiplePrepareAndDeallocate(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		skipCockroachDB(t, db, "Server does not support pg_prepared_statements")

		sql := "select 42"
		stmt1, err := db.PrepareContext(context.Background(), sql)
		require.NoError(t, err)
		stmt2, err := db.PrepareContext(context.Background(), sql)
		require.NoError(t, err)
		err = stmt1.Close()
		require.NoError(t, err)

		var preparedStmtCount int64
		err = db.QueryRowContext(context.Background(), "select count(*) from pg_prepared_statements where statement = $1", sql).Scan(&preparedStmtCount)
		require.NoError(t, err)
		require.EqualValues(t, 1, preparedStmtCount)

		err = stmt2.Close() // err isn't as useful as it should be as database/sql will ignore errors from Deallocate.
		require.NoError(t, err)

		err = db.QueryRowContext(context.Background(), "select count(*) from pg_prepared_statements where statement = $1", sql).Scan(&preparedStmtCount)
		require.NoError(t, err)
		require.EqualValues(t, 0, preparedStmtCount)
	})
}

func TestConnExecContextSuccess(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		_, err := db.ExecContext(context.Background(), "create temporary table exec_context_test(id serial primary key)")
		require.NoError(t, err)
	})
}

func TestConnQueryContextSuccess(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		rows, err := db.QueryContext(context.Background(), "select * from generate_series(1,10) n")
		require.NoError(t, err)

		for rows.Next() {
			var n int64
			err := rows.Scan(&n)
			require.NoError(t, err)
		}
		require.NoError(t, rows.Err())
	})
}

func TestRowsColumnTypeDatabaseTypeName(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		rows, err := db.Query("select 42::bigint")
		require.NoError(t, err)

		columnTypes, err := rows.ColumnTypes()
		require.NoError(t, err)
		require.Len(t, columnTypes, 1)

		if columnTypes[0].DatabaseTypeName() != "INT8" {
			t.Errorf("columnTypes[0].DatabaseTypeName() => %v, want %v", columnTypes[0].DatabaseTypeName(), "INT8")
		}

		err = rows.Close()
		require.NoError(t, err)
	})
}

func TestStmtExecContextSuccess(t *testing.T) {
	db := openDB(t)
	defer closeDB(t, db)

	_, err := db.Exec("create temporary table t(id int primary key)")
	require.NoError(t, err)

	stmt, err := db.Prepare("insert into t(id) values ($1::int4)")
	require.NoError(t, err)
	defer stmt.Close()

	_, err = stmt.ExecContext(context.Background(), 42)
	require.NoError(t, err)

	ensureDBValid(t, db)
}

func TestStmtExecContextCancel(t *testing.T) {
	db := openDB(t)
	defer closeDB(t, db)

	_, err := db.Exec("create temporary table t(id int primary key)")
	require.NoError(t, err)

	stmt, err := db.Prepare("insert into t(id) select $1::int4 from pg_sleep(5)")
	require.NoError(t, err)
	defer stmt.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err = stmt.ExecContext(ctx, 42)
	if !pgconn.Timeout(err) {
		t.Errorf("expected timeout error, got %v", err)
	}

	ensureDBValid(t, db)
}

func TestStmtQueryContextSuccess(t *testing.T) {
	db := openDB(t)
	defer closeDB(t, db)

	skipCockroachDB(t, db, "Server issues incorrect ParameterDescription (https://github.com/cockroachdb/cockroach/issues/60907)")

	stmt, err := db.Prepare("select * from generate_series(1,$1::int4) n")
	require.NoError(t, err)
	defer stmt.Close()

	rows, err := stmt.QueryContext(context.Background(), 5)
	require.NoError(t, err)

	for rows.Next() {
		var n int64
		if err := rows.Scan(&n); err != nil {
			t.Error(err)
		}
	}

	if rows.Err() != nil {
		t.Error(rows.Err())
	}

	ensureDBValid(t, db)
}

func TestRowsColumnTypes(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		columnTypesTests := []struct {
			Name     string
			TypeName string
			Length   struct {
				Len int64
				OK  bool
			}
			DecimalSize struct {
				Precision int64
				Scale     int64
				OK        bool
			}
			ScanType reflect.Type
		}{
			{
				Name:     "a",
				TypeName: "INT8",
				Length: struct {
					Len int64
					OK  bool
				}{
					Len: 0,
					OK:  false,
				},
				DecimalSize: struct {
					Precision int64
					Scale     int64
					OK        bool
				}{
					Precision: 0,
					Scale:     0,
					OK:        false,
				},
				ScanType: reflect.TypeFor[int64](),
			}, {
				Name:     "bar",
				TypeName: "TEXT",
				Length: struct {
					Len int64
					OK  bool
				}{
					Len: math.MaxInt64,
					OK:  true,
				},
				DecimalSize: struct {
					Precision int64
					Scale     int64
					OK        bool
				}{
					Precision: 0,
					Scale:     0,
					OK:        false,
				},
				ScanType: reflect.TypeFor[string](),
			}, {
				Name:     "dec",
				TypeName: "NUMERIC",
				Length: struct {
					Len int64
					OK  bool
				}{
					Len: 0,
					OK:  false,
				},
				DecimalSize: struct {
					Precision int64
					Scale     int64
					OK        bool
				}{
					Precision: 9,
					Scale:     2,
					OK:        true,
				},
				ScanType: reflect.TypeFor[float64](),
			}, {
				Name:     "d",
				TypeName: "1266",
				Length: struct {
					Len int64
					OK  bool
				}{
					Len: 0,
					OK:  false,
				},
				DecimalSize: struct {
					Precision int64
					Scale     int64
					OK        bool
				}{
					Precision: 0,
					Scale:     0,
					OK:        false,
				},
				ScanType: reflect.TypeFor[string](),
			},
		}

		rows, err := db.Query("SELECT 1::bigint AS a, text 'bar' AS bar, 1.28::numeric(9, 2) AS dec, '12:00:00'::timetz as d")
		require.NoError(t, err)

		columns, err := rows.ColumnTypes()
		require.NoError(t, err)
		assert.Len(t, columns, 4)

		for i, tt := range columnTypesTests {
			c := columns[i]
			if c.Name() != tt.Name {
				t.Errorf("(%d) got: %s, want: %s", i, c.Name(), tt.Name)
			}
			if c.DatabaseTypeName() != tt.TypeName {
				t.Errorf("(%d) got: %s, want: %s", i, c.DatabaseTypeName(), tt.TypeName)
			}
			l, ok := c.Length()
			if l != tt.Length.Len {
				t.Errorf("(%d) got: %d, want: %d", i, l, tt.Length.Len)
			}
			if ok != tt.Length.OK {
				t.Errorf("(%d) got: %t, want: %t", i, ok, tt.Length.OK)
			}
			p, s, ok := c.DecimalSize()
			if p != tt.DecimalSize.Precision {
				t.Errorf("(%d) got: %d, want: %d", i, p, tt.DecimalSize.Precision)
			}
			if s != tt.DecimalSize.Scale {
				t.Errorf("(%d) got: %d, want: %d", i, s, tt.DecimalSize.Scale)
			}
			if ok != tt.DecimalSize.OK {
				t.Errorf("(%d) got: %t, want: %t", i, ok, tt.DecimalSize.OK)
			}
			if c.ScanType() != tt.ScanType {
				t.Errorf("(%d) got: %v, want: %v", i, c.ScanType(), tt.ScanType)
			}
		}
	})
}

func TestQueryLifeCycle(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		skipCockroachDB(t, db, "Server issues incorrect ParameterDescription (https://github.com/cockroachdb/cockroach/issues/60907)")

		rows, err := db.Query("SELECT 'foo', n FROM generate_series($1::int, $2::int) n WHERE 3 = $3", 1, 10, 3)
		require.NoError(t, err)

		rowCount := int64(0)

		for rows.Next() {
			rowCount++
			var (
				s string
				n int64
			)

			err := rows.Scan(&s, &n)
			require.NoError(t, err)

			if s != "foo" {
				t.Errorf(`Expected "foo", received "%v"`, s)
			}

			if n != rowCount {
				t.Errorf("Expected %d, received %d", rowCount, n)
			}
		}
		require.NoError(t, rows.Err())

		err = rows.Close()
		require.NoError(t, err)

		rows, err = db.Query("select 1 where false")
		require.NoError(t, err)

		rowCount = int64(0)

		for rows.Next() {
			rowCount++
		}
		require.NoError(t, rows.Err())
		require.EqualValues(t, 0, rowCount)

		err = rows.Close()
		require.NoError(t, err)
	})
}

// https://github.com/jackc/pgx/issues/409
func TestScanJSONIntoJSONRawMessage(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		var msg json.RawMessage

		err := db.QueryRow("select '{}'::json").Scan(&msg)
		require.NoError(t, err)
		require.EqualValues(t, []byte("{}"), []byte(msg))
	})
}

type testLog struct {
	lvl  tracelog.LogLevel
	msg  string
	data map[string]any
}

type testLogger struct {
	logs []testLog
}

func (l *testLogger) Log(ctx context.Context, lvl tracelog.LogLevel, msg string, data map[string]any) {
	l.logs = append(l.logs, testLog{lvl: lvl, msg: msg, data: data})
}

func TestRegisterConnConfig(t *testing.T) {
	connConfig, err := pgx.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	logger := &testLogger{}
	connConfig.Tracer = &tracelog.TraceLog{Logger: logger, LogLevel: tracelog.LogLevelInfo}

	// Issue 947: Register and unregister a ConnConfig and ensure that the
	// returned connection string is not reused.
	connStr := stdlib.RegisterConnConfig(connConfig)
	require.Equal(t, "registeredConnConfig0", connStr)
	stdlib.UnregisterConnConfig(connStr)

	connStr = stdlib.RegisterConnConfig(connConfig)
	defer stdlib.UnregisterConnConfig(connStr)
	require.Equal(t, "registeredConnConfig1", connStr)

	db, err := sql.Open("pgx", connStr)
	require.NoError(t, err)
	defer closeDB(t, db)

	var n int64
	err = db.QueryRow("select 1").Scan(&n)
	require.NoError(t, err)

	l := logger.logs[len(logger.logs)-1]
	assert.Equal(t, "Query", l.msg)
	assert.Equal(t, "select 1", l.data["sql"])
}

// https://github.com/jackc/pgx/issues/958
func TestConnQueryRowConstraintErrors(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		skipPostgreSQLVersionLessThan(t, db, 11)
		skipCockroachDB(t, db, "Server does not support deferred constraint (https://github.com/cockroachdb/cockroach/issues/31632)")

		_, err := db.Exec(`create temporary table defer_test (
			id text primary key,
			n int not null, unique (n),
			unique (n) deferrable initially deferred )`)
		require.NoError(t, err)

		_, err = db.Exec(`drop function if exists test_trigger cascade`)
		require.NoError(t, err)

		_, err = db.Exec(`create function test_trigger() returns trigger language plpgsql as $$
		begin
		if new.n = 4 then
			raise exception 'n can''t be 4!';
		end if;
		return new;
	end$$`)
		require.NoError(t, err)

		_, err = db.Exec(`create constraint trigger test
			after insert or update on defer_test
			deferrable initially deferred
			for each row
			execute function test_trigger()`)
		require.NoError(t, err)

		_, err = db.Exec(`insert into defer_test (id, n) values ('a', 1), ('b', 2), ('c', 3)`)
		require.NoError(t, err)

		var id string
		err = db.QueryRow(`insert into defer_test (id, n) values ('e', 4) returning id`).Scan(&id)
		assert.Error(t, err)
	})
}

func TestOptionBeforeAfterConnect(t *testing.T) {
	config, err := pgx.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	var beforeConnConfigs []*pgx.ConnConfig
	var afterConns []*pgx.Conn
	db := stdlib.OpenDB(*config,
		stdlib.OptionBeforeConnect(func(ctx context.Context, connConfig *pgx.ConnConfig) error {
			beforeConnConfigs = append(beforeConnConfigs, connConfig)
			return nil
		}),
		stdlib.OptionAfterConnect(func(ctx context.Context, conn *pgx.Conn) error {
			afterConns = append(afterConns, conn)
			return nil
		}))
	defer closeDB(t, db)

	// Force it to close and reopen a new connection after each query
	db.SetMaxIdleConns(0)

	_, err = db.Exec("select 1")
	require.NoError(t, err)

	_, err = db.Exec("select 1")
	require.NoError(t, err)

	require.Len(t, beforeConnConfigs, 2)
	require.Len(t, afterConns, 2)

	// Note: BeforeConnect creates a shallow copy, so the config contents will be the same but we wean to ensure they
	// are different objects, so can't use require.NotEqual
	require.False(t, config == beforeConnConfigs[0])
	require.False(t, beforeConnConfigs[0] == beforeConnConfigs[1])
}

func TestRandomizeHostOrderFunc(t *testing.T) {
	config, err := pgx.ParseConfig("postgres://host1,host2,host3")
	require.NoError(t, err)

	// Test that at some point we connect to all 3 hosts
	hostsNotSeenYet := map[string]struct{}{
		"host1": {},
		"host2": {},
		"host3": {},
	}

	// If we don't succeed within this many iterations, something is certainly wrong
	for range 100_000 {
		connCopy := *config
		stdlib.RandomizeHostOrderFunc(context.Background(), &connCopy)

		delete(hostsNotSeenYet, connCopy.Host)
		if len(hostsNotSeenYet) == 0 {
			return
		}

	hostCheckLoop:
		for _, h := range []string{"host1", "host2", "host3"} {
			if connCopy.Host == h {
				continue
			}
			for _, f := range connCopy.Fallbacks {
				if f.Host == h {
					continue hostCheckLoop
				}
			}
			require.Failf(t, "got configuration from RandomizeHostOrderFunc that did not have all the hosts", "%+v", connCopy)
		}
	}

	require.Fail(t, "did not get all hosts as primaries after many randomizations")
}

// clearPgEnvvars empties the PG* environment variables that ParseConfig consults, so a value set
// in the environment (as on the Windows CI runners, where PGPASSWORD is set) cannot leak into a
// parse and override the password a test sets up.
func clearPgEnvvars(t *testing.T) {
	t.Helper()
	for _, envvar := range []string{"PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGAPPNAME", "PGSSLMODE", "PGCONNECT_TIMEOUT", "PGSSLSNI", "PGTZ", "PGOPTIONS"} {
		t.Setenv(envvar, "")
	}
}

func TestRandomizeHostOrderFuncPreservesPerHostPasswords(t *testing.T) {
	clearPgEnvvars(t)

	tfName := filepath.Join(t.TempDir(), "pgpass")
	err := os.WriteFile(tfName, []byte("host1:5432:db:user:secret1\nhost2:5432:db:user:secret2\nhost3:5432:db:user:secret3\n"), 0o600)
	require.NoError(t, err)

	// Escape backslashes in the path for the keyword/value parser: on Windows the
	// temp path contains them and each would otherwise escape the next character.
	config, err := pgx.ParseConfig(fmt.Sprintf("host=host1,host2,host3 dbname=db user=user sslmode=disable passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
	require.NoError(t, err)

	passwordByHost := map[string]string{
		"host1": "secret1",
		"host2": "secret2",
		"host3": "secret3",
	}

	// Whichever host becomes the primary, its password must move with it and
	// every fallback must keep its own password.
	for range 100 {
		connCopy := *config
		require.NoError(t, stdlib.RandomizeHostOrderFunc(context.Background(), &connCopy))

		assert.Equal(t, passwordByHost[connCopy.Host], connCopy.Password)
		for _, f := range connCopy.Fallbacks {
			assert.Equal(t, passwordByHost[f.Host], f.Password)
		}
	}
}

// TestRandomizeHostOrderFuncPreservesMissingPgpassEntry covers a host the
// .pgpass file has no entry for: shuffling must not give it another host's
// password, whichever host becomes the primary.
func TestRandomizeHostOrderFuncPreservesMissingPgpassEntry(t *testing.T) {
	clearPgEnvvars(t)

	tfName := filepath.Join(t.TempDir(), "pgpass")
	err := os.WriteFile(tfName, []byte("host1:5432:db:user:secret1\nhost3:5432:db:user:secret3\n"), 0o600)
	require.NoError(t, err)

	// Escape backslashes in the path for the keyword/value parser: on Windows the
	// temp path contains them and each would otherwise escape the next character.
	config, err := pgx.ParseConfig(fmt.Sprintf("host=host1,host2,host3 dbname=db user=user sslmode=disable passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
	require.NoError(t, err)

	passwordByHost := map[string]string{
		"host1": "secret1",
		"host2": "",
		"host3": "secret3",
	}

	for range 100 {
		connCopy := *config
		require.NoError(t, stdlib.RandomizeHostOrderFunc(context.Background(), &connCopy))

		assert.Equal(t, passwordByHost[connCopy.Host], connCopy.Password)
		for _, f := range connCopy.Fallbacks {
			assert.Equal(t, passwordByHost[f.Host], f.Password)
		}
	}
}

// TestRandomizeHostOrderFuncPreservesPromotedHostsEmptyPassword covers the #2708 fifth-round
// review: when the primary has a .pgpass entry and a fallback with only Host and Port (no
// password of its own) is promoted, Config.Password must become that host's empty effective
// password instead of keeping the old primary's .pgpass entry.
func TestRandomizeHostOrderFuncPreservesPromotedHostsEmptyPassword(t *testing.T) {
	clearPgEnvvars(t)

	tfName := filepath.Join(t.TempDir(), "pgpass")
	err := os.WriteFile(tfName, []byte("host1:5432:db:user:secret1\n"), 0o600)
	require.NoError(t, err)

	// Escape backslashes in the path for the keyword/value parser: on Windows the
	// temp path contains them and each would otherwise escape the next character.
	config, err := pgx.ParseConfig(fmt.Sprintf("host=host1,host2 dbname=db user=user sslmode=disable passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
	require.NoError(t, err)
	require.Equal(t, "secret1", config.Password)
	// A caller-appended fallback with only Host and Port: no password of its own, so its
	// effective password is empty.
	config.Fallbacks = append(config.Fallbacks, &pgconn.FallbackConfig{Host: "host3", Port: 5432})

	passwordByHost := map[string]string{
		"host1": "secret1",
		"host2": "",
		"host3": "",
	}

	sawHost1Primary := false
	sawHost2Primary := false
	sawHost3Primary := false
	for range 100 {
		connCopy := *config
		require.NoError(t, stdlib.RandomizeHostOrderFunc(context.Background(), &connCopy))

		assert.Equal(t, passwordByHost[connCopy.Host], connCopy.Password, "primary %s must keep its own effective password", connCopy.Host)
		for _, f := range connCopy.Fallbacks {
			assert.Equal(t, passwordByHost[f.Host], f.Password, "fallback %s must keep its own effective password", f.Host)
		}

		switch connCopy.Host {
		case "host1":
			sawHost1Primary = true
		case "host2":
			sawHost2Primary = true
		case "host3":
			sawHost3Primary = true
		}
	}
	require.True(t, sawHost1Primary, "host1 was never primary")
	require.True(t, sawHost2Primary, "host2 was never primary")
	require.True(t, sawHost3Primary, "host3 was never primary")
}

// TestRandomizeHostOrderFuncPreservesSharedPasswordRefresh covers the #2708 follow-up: a shared password
// (from the connection string) must not be pinned onto the demoted primary when hosts are reordered, so a
// credential refresh after randomization still applies to it.
func TestRandomizeHostOrderFuncPreservesSharedPasswordRefresh(t *testing.T) {
	config, err := pgx.ParseConfig("host=host1,host2,host3 dbname=db user=user password=old-password sslmode=disable")
	require.NoError(t, err)

	for range 100 {
		connCopy := *config
		require.NoError(t, stdlib.RandomizeHostOrderFunc(context.Background(), &connCopy))

		// The shared password itself is unchanged by reordering.
		assert.Equal(t, "old-password", connCopy.Password)

		// Whichever host was demoted from primary, it must not carry a pinned copy of the shared
		// password: an empty Password means it inherits Config.Password at connect time.
		for _, f := range connCopy.Fallbacks {
			assert.Equal(t, "", f.Password, "demoted host %s must not pin the shared password", f.Host)
		}
	}
}

// TestRandomizeHostOrderFuncPreservesRefreshedPasswordForPreferFallback covers the #2708 third-round
// follow-up: with a readable .pgpass file and sslmode=prefer, refreshing Config.Password and then
// randomizing must not restore the .pgpass entry when the same host's plaintext fallback becomes the
// primary. The plaintext retry is the primary host itself, so the password as it stands now is already
// that host's password.
func TestRandomizeHostOrderFuncPreservesPgpassPasswordOnPlaintextFallback(t *testing.T) {
	clearPgEnvvars(t)

	tfName := filepath.Join(t.TempDir(), "pgpass")
	err := os.WriteFile(tfName, []byte("host1:5432:db:user:secret1\nhost2:5432:db:user:secret2\n"), 0o600)
	require.NoError(t, err)

	// Escape backslashes in the path for the keyword/value parser: on Windows the
	// temp path contains them and each would otherwise escape the next character.
	config, err := pgx.ParseConfig(fmt.Sprintf("host=host1,host2 dbname=db user=user sslmode=prefer passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
	require.NoError(t, err)
	require.Equal(t, "secret1", config.Password)

	// With sslmode=prefer each host has a plaintext retry entry next to its TLS entry. Whichever
	// host is promoted, every entry for a host must keep that host's own .pgpass password. The
	// demoted primary's plaintext retry is the interesting one: it holds no password of its own
	// (it was resolved through the primary at parse time), so it must not lose host1's password
	// when host2 is promoted and Config.Password becomes host2's.
	hostPasswords := map[string]string{"host1": "secret1", "host2": "secret2"}
	sawHost1Primary := false
	sawHost2Primary := false
	for range 100 {
		connCopy := *config
		err := stdlib.RandomizeHostOrderFunc(context.Background(), &connCopy)
		require.NoError(t, err)
		require.Equal(t, hostPasswords[connCopy.Host], connCopy.Password)

		for _, fb := range connCopy.Fallbacks {
			want := hostPasswords[fb.Host]
			if fb.TLSConfig == nil && fb.Host == "host1" && connCopy.Host == "host1" {
				// host1 was the primary at parse time, so its plaintext retry holds no password of
				// its own and keeps inheriting Config.Password — which is still host1's password
				// while host1 is primary.
				want = ""
			}
			assert.Equal(t, want, fb.Password, "fallback host=%s tls=%v with primary %s", fb.Host, fb.TLSConfig != nil, connCopy.Host)
		}

		switch connCopy.Host {
		case "host1":
			sawHost1Primary = true
		case "host2":
			sawHost2Primary = true
		}
	}
	require.True(t, sawHost1Primary, "host1 was never primary")
	require.True(t, sawHost2Primary, "host2 was never primary")
}

func TestRandomizeHostOrderFuncPreservesRefreshedPasswordForPreferFallback(t *testing.T) {
	clearPgEnvvars(t)

	tfName := filepath.Join(t.TempDir(), "pgpass")
	err := os.WriteFile(tfName, []byte("primary.example.com:5432:app:app:pgpass-password\n"), 0o600)
	require.NoError(t, err)

	// Escape backslashes in the path for the keyword/value parser: on Windows the
	// temp path contains them and each would otherwise escape the next character.
	config, err := pgx.ParseConfig(fmt.Sprintf("host=primary.example.com dbname=app user=app sslmode=prefer passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
	require.NoError(t, err)
	config.Password = "refreshed-password"

	for range 100 {
		connCopy := *config
		require.NoError(t, stdlib.RandomizeHostOrderFunc(context.Background(), &connCopy))

		assert.Equal(t, "refreshed-password", connCopy.Password)
		for _, f := range connCopy.Fallbacks {
			assert.NotEqual(t, "pgpass-password", f.Password, "fallback %s must not carry the stale .pgpass entry", f.Host)
		}
	}
}

// TestRandomizeHostOrderFuncPreservesSharedPasswordOnPromotion covers the #2708 third-round follow-up:
// when a fallback with its own explicit password is promoted to primary, Config.Password is overwritten
// with it, so the hosts that inherit the shared password must be pinned to the shared password as it
// stood. Otherwise the demoted primary would inherit the new primary's password on the next attempt.
func TestRandomizeHostOrderFuncPreservesSharedPasswordOnPromotion(t *testing.T) {
	config, err := pgx.ParseConfig("host=primary.example.com,fallback.example.com,other.example.com user=app password=shared-password sslmode=disable")
	require.NoError(t, err)
	// The fallback host has its own password; the other host inherits the shared password.
	for _, f := range config.Fallbacks {
		if f.Host == "fallback.example.com" {
			f.Password = "fallback-explicit"
		}
	}

	for range 100 {
		connCopy := *config
		require.NoError(t, stdlib.RandomizeHostOrderFunc(context.Background(), &connCopy))

		switch connCopy.Host {
		case "primary.example.com", "other.example.com":
			// A host without its own password is the primary, so the shared password stays the config
			// password and the inheriting hosts keep an empty password.
			assert.Equal(t, "shared-password", connCopy.Password)
			for _, f := range connCopy.Fallbacks {
				switch f.Host {
				case "fallback.example.com":
					assert.Equal(t, "fallback-explicit", f.Password)
				default:
					assert.Equal(t, "", f.Password, "host %s must keep inheriting Config.Password", f.Host)
					assert.False(t, f.PasswordFromPassfile())
				}
			}
		case "fallback.example.com":
			assert.Equal(t, "fallback-explicit", connCopy.Password)
			// The hosts without their own password were pinned to the shared password when
			// Config.Password was overwritten, so they do not inherit the new primary's password.
			for _, f := range connCopy.Fallbacks {
				assert.Equal(t, "shared-password", f.Password, "host %s must keep the shared password", f.Host)
			}
		default:
			require.Failf(t, "unexpected primary host", "%s", connCopy.Host)
		}
	}

	// Pinning must not leak into the original config: the fallback structs are shared with the shallow
	// copies, so only clones may be mutated.
	for _, f := range config.Fallbacks {
		switch f.Host {
		case "fallback.example.com":
			assert.Equal(t, "fallback-explicit", f.Password)
		case "other.example.com":
			assert.Equal(t, "", f.Password)
		default:
			require.Failf(t, "unexpected fallback host in original config", "%s", f.Host)
		}
	}
}

// TestRandomizeHostOrderFuncPreservesEmptyPasswordsOnPromotion covers the #2708 fifth-round
// review: with no shared password or readable passfile, a caller can set FallbackConfig.Password
// for just one host. When that host becomes primary, the other hosts must keep their empty
// effective password instead of inheriting the promoted host's credential. It sits alongside
// TestRandomizeHostOrderFuncPreservesSharedPasswordOnPromotion, which covers the same shuffle
// with a nonempty shared password.
func TestRandomizeHostOrderFuncPreservesEmptyPasswordsOnPromotion(t *testing.T) {
	clearPgEnvvars(t)

	config, err := pgx.ParseConfig("host=primary.example.com,fallback.example.com,other.example.com user=app sslmode=disable")
	require.NoError(t, err)
	// The fallback host has its own password; the other hosts have none.
	for _, f := range config.Fallbacks {
		if f.Host == "fallback.example.com" {
			f.Password = "fallback-explicit"
		}
	}

	sawFallbackPrimary := false
	for range 100 {
		connCopy := *config
		require.NoError(t, stdlib.RandomizeHostOrderFunc(context.Background(), &connCopy))

		switch connCopy.Host {
		case "primary.example.com", "other.example.com":
			// A host without its own password is the primary, so the config password stays empty
			// and the inheriting hosts keep an empty password.
			assert.Equal(t, "", connCopy.Password)
			for _, f := range connCopy.Fallbacks {
				switch f.Host {
				case "fallback.example.com":
					assert.Equal(t, "fallback-explicit", f.Password)
				default:
					assert.Equal(t, "", f.Password, "host %s must keep inheriting Config.Password", f.Host)
					assert.False(t, f.PasswordFromPassfile())
				}
			}
		case "fallback.example.com":
			sawFallbackPrimary = true
			assert.Equal(t, "fallback-explicit", connCopy.Password)
			// The hosts without their own password were pinned to the empty password when
			// Config.Password was overwritten, so they do not inherit the new primary's password.
			for _, f := range connCopy.Fallbacks {
				assert.Equal(t, "", f.Password, "host %s must keep an empty password", f.Host)
				assert.True(t, f.PasswordFromPassfile(), "host %s must be marked as resolved to an empty password", f.Host)
			}
		default:
			require.Failf(t, "unexpected primary host", "%s", connCopy.Host)
		}
	}
	require.True(t, sawFallbackPrimary, "fallback.example.com was never primary")

	// Pinning must not leak into the original config: the fallback structs are shared with the shallow
	// copies, so only clones may be mutated.
	for _, f := range config.Fallbacks {
		switch f.Host {
		case "fallback.example.com":
			assert.Equal(t, "fallback-explicit", f.Password)
		case "other.example.com":
			assert.Equal(t, "", f.Password)
			assert.False(t, f.PasswordFromPassfile())
		default:
			require.Failf(t, "unexpected fallback host in original config", "%s", f.Host)
		}
	}
}

// TestRandomizeHostOrderFuncPromotesPassfilePasswordWithItsSource covers the #2708 sixth-round
// review: when only the second host has a .pgpass entry and the shuffle promotes it, the password
// and its source must move together. If Config.Password takes the promoted host's entry while the
// passfile flag stays false, a passwordless fallback appended after the shuffle would inherit the
// promoted host's credential.
func TestRandomizeHostOrderFuncPromotesPassfilePasswordWithItsSource(t *testing.T) {
	clearPgEnvvars(t)

	tfName := filepath.Join(t.TempDir(), "pgpass")
	err := os.WriteFile(tfName, []byte("host2:5432:db:user:secret2\n"), 0o600)
	require.NoError(t, err)

	// Escape backslashes in the path for the keyword/value parser: on Windows the
	// temp path contains them and each would otherwise escape the next character.
	config, err := pgx.ParseConfig(fmt.Sprintf("host=host1,host2 dbname=db user=user sslmode=disable passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
	require.NoError(t, err)
	require.Equal(t, "", config.Password)

	sawHost2Primary := false
	for range 100 {
		connCopy := *config
		require.NoError(t, stdlib.RandomizeHostOrderFunc(context.Background(), &connCopy))

		if connCopy.Host == "host2" {
			sawHost2Primary = true
			assert.Equal(t, "secret2", connCopy.Password)
			// The password moved, so its source must have moved with it: the config password
			// is host2's .pgpass entry, not a shared password.
			assert.True(t, connCopy.PrimaryFallback().PasswordFromPassfile(), "promoted host's .pgpass entry must stay marked as passfile-derived")
		}
	}
	require.True(t, sawHost2Primary, "host2 was never primary")
}

// TestRandomizeHostOrderFuncPreservesRefreshedPasswordOnPromotion covers the #2708 seventh-round
// review: when .pgpass matches only the primary and Config.Password is refreshed after parsing,
// promoting a replica with no entry of its own must not drop the refreshed password. The replica
// has no password of its own, so it inherits the shared refreshed password; the demoted primary
// keeps following the password as it stands and must not revert to its stale entry.
func TestRandomizeHostOrderFuncPreservesRefreshedPasswordOnPromotion(t *testing.T) {
	clearPgEnvvars(t)

	tfName := filepath.Join(t.TempDir(), "pgpass")
	err := os.WriteFile(tfName, []byte("host1:5432:db:user:secret1\n"), 0o600)
	require.NoError(t, err)

	// Escape backslashes in the path for the keyword/value parser: on Windows the
	// temp path contains them and each would otherwise escape the next character.
	config, err := pgx.ParseConfig(fmt.Sprintf("host=host1,host2 dbname=db user=user sslmode=disable passfile=%s", strings.ReplaceAll(tfName, "\\", "\\\\")))
	require.NoError(t, err)
	require.Equal(t, "secret1", config.Password)
	config.Password = "refreshed-password"

	sawHost2Primary := false
	for range 100 {
		connCopy := *config
		require.NoError(t, stdlib.RandomizeHostOrderFunc(context.Background(), &connCopy))

		// Whichever host is primary, Config.Password is the refreshed shared password:
		// host1 follows it as it stands, and host2 inherits it, having no entry of its own.
		assert.Equal(t, "refreshed-password", connCopy.Password, "primary %s must keep the refreshed password", connCopy.Host)
		for _, f := range connCopy.Fallbacks {
			assert.NotEqual(t, "secret1", f.Password, "fallback %s must not carry the stale .pgpass entry", f.Host)
		}

		if connCopy.Host == "host2" {
			sawHost2Primary = true
		}
	}
	require.True(t, sawHost2Primary, "host2 was never primary")
}

func TestResetSessionHookCalled(t *testing.T) {
	var mockCalled bool

	connConfig, err := pgx.ParseConfig(os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)

	db := stdlib.OpenDB(*connConfig, stdlib.OptionResetSession(func(ctx context.Context, conn *pgx.Conn) error {
		mockCalled = true

		return nil
	}))

	defer closeDB(t, db)

	err = db.Ping()
	require.NoError(t, err)

	err = db.Ping()
	require.NoError(t, err)

	require.True(t, mockCalled)
}

func TestCheckIdleConn(t *testing.T) {
	controllerConn, err := sql.Open("pgx", os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer closeDB(t, controllerConn)

	skipCockroachDB(t, controllerConn, "Server does not support pg_terminate_backend() (https://github.com/cockroachdb/cockroach/issues/35897)")

	db, err := sql.Open("pgx", os.Getenv("PGX_TEST_DATABASE"))
	require.NoError(t, err)
	defer closeDB(t, db)

	var conns []*sql.Conn
	for range 3 {
		c, err := db.Conn(context.Background())
		require.NoError(t, err)
		conns = append(conns, c)
	}

	require.EqualValues(t, 3, db.Stats().OpenConnections)

	var pids []uint32
	var originalConns []*pgx.Conn
	for _, c := range conns {
		err := c.Raw(func(driverConn any) error {
			pgxConn := driverConn.(*stdlib.Conn).Conn()
			pids = append(pids, pgxConn.PgConn().PID())
			originalConns = append(originalConns, pgxConn)
			return nil
		})
		require.NoError(t, err)
		err = c.Close()
		require.NoError(t, err)
	}

	// The database/sql connection pool seems to automatically close idle connections to only keep 2 alive.
	// require.EqualValues(t, 3, db.Stats().OpenConnections)

	_, err = controllerConn.ExecContext(context.Background(), `select pg_terminate_backend(n) from unnest($1::int[]) n`, pids)
	require.NoError(t, err)

	// All conns are dead they don't know it and neither does the pool. But because of database/sql automatically closing
	// idle connections we can't be sure how many we should have. require.EqualValues(t, 3, db.Stats().OpenConnections)

	// Wait long enough so the pool will realize it needs to check the connections.
	time.Sleep(time.Second)

	// Pool should try all existing connections and find them dead, then create a new connection which should successfully ping.
	err = db.PingContext(context.Background())
	require.NoError(t, err)

	// The original 3 conns should have been terminated and the a new conn established for the ping.
	require.EqualValues(t, 1, db.Stats().OpenConnections)
	c, err := db.Conn(context.Background())
	require.NoError(t, err)

	var newConn *pgx.Conn
	err = c.Raw(func(driverConn any) error {
		newConn = driverConn.(*stdlib.Conn).Conn()
		return nil
	})
	require.NoError(t, err)
	err = c.Close()
	require.NoError(t, err)

	// Compare connections by identity instead of by backend PID. PostgreSQL can assign a terminated backend's PID to a
	// new backend, which made the equivalent pgxpool test flaky in CI.
	for _, originalConn := range originalConns {
		require.NotSame(t, originalConn, newConn)
	}
}

func TestOptionShouldPing_HookCalledOnReuse(t *testing.T) {
	hookCalled := false

	db := openDB(t,
		stdlib.OptionShouldPing(func(context.Context, stdlib.ShouldPingParams) bool {
			hookCalled = true
			// Return false to avoid relying on actual ping behavior.
			return false
		}),
	)
	defer closeDB(t, db)

	// Ensure reuse (so ResetSession runs)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	// Establish the connection
	require.NoError(t, db.Ping())

	// Reuse the connection -> should trigger ResetSession -> ShouldPing
	_, err := db.Exec("select 1")
	require.NoError(t, err)

	require.True(t, hookCalled, "hook should be called on reuse")
}

// https://github.com/jackc/pgx/pull/2481
func TestOpenTransactionsDiscarded(t *testing.T) {
	db := openDB(t)
	defer closeDB(t, db)

	skipCockroachDB(t, db, "CockroachDB auto commits DDL by default")

	db.SetMaxOpenConns(1)
	ctx := context.Background()

	for range 3 {
		func() {
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()

			_, err = conn.ExecContext(ctx, "begin;")
			require.NoError(t, err)

			// If the open transaction is not discarded, the second time this is run it will fail.
			_, err = conn.ExecContext(ctx, "create temporary table in_tx_discard_test(id int);")
			require.NoError(t, err)
		}()
	}

	ensureDBValid(t, db)
}

func TestRowsColumnTypeLength(t *testing.T) {
	testWithAllQueryExecModes(t, func(t *testing.T, db *sql.DB) {
		skipCockroachDB(t, db, "Server does not support type")

		columnTypeLengthTests := []struct {
			Len int64
			OK  bool
		}{
			{
				math.MaxInt64,
				true,
			},
			{
				math.MaxInt64,
				true,
			},
			{
				255,
				true,
			},
			{
				10,
				true,
			},
			{
				50,
				true,
			},
			{
				0,
				false,
			},
		}

		_, err := db.Exec(`CREATE TEMPORARY TABLE temp_column_type_length (
						   text_column TEXT,
						   bytea_column BYTEA,
						   varchar_column VARCHAR(255),
						   bpchar_column BPCHAR(10),
						   varbit_column VARBIT(50),
						   int_column INT
					);`)
		require.NoError(t, err)

		rows, err := db.Query("SELECT * FROM temp_column_type_length")
		require.NoError(t, err)

		columns, err := rows.ColumnTypes()
		require.NoError(t, err)
		assert.Len(t, columns, 6)

		for i, tt := range columnTypeLengthTests {
			c := columns[i]

			l, ok := c.Length()
			if l != tt.Len {
				t.Errorf("(%d) got: %d, want: %d", i, l, tt.Len)
			}
			if ok != tt.OK {
				t.Errorf("(%d) got: %t, want: %t", i, ok, tt.OK)
			}

		}
	})
}
