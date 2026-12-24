package pgtype_test

import (
	"context"
	"database/sql/driver"
	"encoding/hex"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestArrayCodec(t *testing.T) {
	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		for i, tt := range []struct {
			expected any
		}{
			{[]int16(nil)},
			{[]int16{}},
			{[]int16{1, 2, 3}},
		} {
			var actual []int16
			err := conn.QueryRow(
				ctx,
				"select $1::smallint[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}

		newInt16 := func(n int16) *int16 { return &n }

		for i, tt := range []struct {
			expected any
		}{
			{[]*int16{newInt16(1), nil, newInt16(3), nil, newInt16(5)}},
		} {
			var actual []*int16
			err := conn.QueryRow(
				ctx,
				"select $1::smallint[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}

		for i, tt := range []struct {
			expected any
		}{
			{[]uint16(nil)},
			{[]uint16{}},
			{[]uint16{1, 2, 3}},
		} {
			var actual []uint16
			err := conn.QueryRow(
				ctx,
				"select $1::smallint[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}

		for i, tt := range []struct {
			expected any
		}{
			{[]uint32(nil)},
			{[]uint32{}},
			{[]uint32{1, 2, 3}},
		} {
			var actual []uint32
			err := conn.QueryRow(
				ctx,
				"select $1::int[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}

		for i, tt := range []struct {
			expected any
		}{
			{[]uint64(nil)},
			{[]uint64{}},
			{[]uint64{1, 2, 3}},
		} {
			var actual []uint64
			err := conn.QueryRow(
				ctx,
				"select $1::bigint[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}

		for i, tt := range []struct {
			expected []uint64
		}{
			{[]uint64(nil)},
			{[]uint64{}},
			{[]uint64{1, 2, 3}},
		} {
			var actual []uint64
			err := conn.QueryRow(
				ctx,
				"select $1::int[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}

		for i, tt := range []struct {
			expected any
		}{
			{[]uint(nil)},
			{[]uint{}},
			{[]uint{1, 2, 3}},
		} {
			var actual []uint
			err := conn.QueryRow(
				ctx,
				"select $1::int[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}

		for i, tt := range []struct {
			expected any
		}{
			{[]int(nil)},
			{[]int{}},
			{[]int{-1, 0, 1, 2, 3}},
		} {
			var actual []int
			err := conn.QueryRow(
				ctx,
				"select $1::int[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}

		for i, tt := range []struct {
			expected any
		}{
			{[]int8(nil)},
			{[]int8{}},
			{[]int8{-128, -1, 0, 1, 127}},
		} {
			var actual []int8
			err := conn.QueryRow(
				ctx,
				"select $1::smallint[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}

		for i, tt := range []struct {
			expected any
		}{
			{[]bool(nil)},
			{[]bool{}},
			{[]bool{true, false, true}},
		} {
			var actual []bool
			err := conn.QueryRow(
				ctx,
				"select $1::bool[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}

		for i, tt := range []struct {
			expected any
		}{
			{[][16]byte(nil)},
			{[][16]byte{}},
			{[][16]byte{
				{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
				{15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0},
			}},
		} {
			var actual [][16]byte
			err := conn.QueryRow(
				ctx,
				"select $1::uuid[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}
	})
}

func TestOID8Array(t *testing.T) {
	skipCockroachDB(t, "Server does not support oid8")
	skipPostgreSQLVersionLessThan(t, 19)

	max := uint64(1<<64 - 1)
	zero := uint64(0)
	values := []*uint64{&max, nil, &zero}
	queryModes := []pgx.QueryExecMode{pgx.QueryExecModeDescribeExec, pgx.QueryExecModeSimpleProtocol}
	pgxtest.RunValueRoundTripTests(context.Background(), t, defaultConnTestRunner, queryModes, "oid8[]", []pgxtest.ValueRoundTripTest{
		{
			Param:  values,
			Result: new([]*uint64),
			Test:   func(v any) bool { return reflect.DeepEqual(values, v) },
		},
	})
}

func TestArrayCodecFlatArrayString(t *testing.T) {
	testCases := []struct {
		input []string
	}{
		{nil},
		{[]string{}},
		{[]string{"a"}},
		{[]string{"a", "b"}},
		// previously had a bug with whitespace handling
		{[]string{"\v", "\t", "\n", "\r", "\f", " "}},
		{[]string{"a\vb", "a\tb", "a\nb", "a\rb", "a\fb", "a b"}},
	}

	queryModes := []pgx.QueryExecMode{pgx.QueryExecModeSimpleProtocol, pgx.QueryExecModeDescribeExec}

	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		for i, testCase := range testCases {
			for _, queryMode := range queryModes {
				var out []string
				err := conn.QueryRow(ctx, "select $1::text[]", queryMode, testCase.input).Scan(&out)
				if err != nil {
					t.Fatalf("i=%d input=%#v queryMode=%s: Scan failed: %s",
						i, testCase.input, queryMode, err)
				}
				if !reflect.DeepEqual(out, testCase.input) {
					t.Errorf("i=%d input=%#v queryMode=%s: not equal output=%#v",
						i, testCase.input, queryMode, out)
				}
			}
		}
	})
}

func TestArrayCodecEncodeTextArrayQuotesInternalWhitespace(t *testing.T) {
	buf, err := pgtype.NewMap().Encode(pgtype.TextArrayOID, pgtype.TextFormatCode, []string{"has space", "two words", "nospaces"}, nil)
	require.NoError(t, err)
	require.Equal(t, `{"has space","two words",nospaces}`, string(buf))
}

func TestArrayCodecDecodeTextBoxArrayUsesBoxDelimiter(t *testing.T) {
	var boxes []pgtype.Box
	err := pgtype.NewMap().Scan(pgtype.BoxArrayOID, pgtype.TextFormatCode, []byte(`{(2,2),(1,1);(4,4),(3,3)}`), &boxes)
	require.NoError(t, err)
	require.Equal(t, []pgtype.Box{
		{P: [2]pgtype.Vec2{{X: 2, Y: 2}, {X: 1, Y: 1}}, Valid: true},
		{P: [2]pgtype.Vec2{{X: 4, Y: 4}, {X: 3, Y: 3}}, Valid: true},
	}, boxes)
}

func TestArrayCodecEncodeTextBoxArrayUsesBoxDelimiter(t *testing.T) {
	buf, err := pgtype.NewMap().Encode(pgtype.BoxArrayOID, pgtype.TextFormatCode, []pgtype.Box{
		{P: [2]pgtype.Vec2{{X: 2, Y: 2}, {X: 1, Y: 1}}, Valid: true},
		{P: [2]pgtype.Vec2{{X: 4, Y: 4}, {X: 3, Y: 3}}, Valid: true},
	}, nil)
	require.NoError(t, err)
	require.Equal(t, `{"(2,2),(1,1)";"(4,4),(3,3)"}`, string(buf))
}

func TestArrayCodecBoxArrayRoundTrip(t *testing.T) {
	testCases := []struct {
		input []pgtype.Box
	}{
		{nil},
		{[]pgtype.Box{}},
		{[]pgtype.Box{
			{P: [2]pgtype.Vec2{{X: 2, Y: 2}, {X: 1, Y: 1}}, Valid: true},
		}},
		{[]pgtype.Box{
			{P: [2]pgtype.Vec2{{X: 2, Y: 2}, {X: 1, Y: 1}}, Valid: true},
			{P: [2]pgtype.Vec2{{X: 4, Y: 4}, {X: 3, Y: 3}}, Valid: true},
		}},
		{[]pgtype.Box{
			{P: [2]pgtype.Vec2{{X: 2, Y: 2}, {X: 1, Y: 1}}, Valid: true},
			{},
			{P: [2]pgtype.Vec2{{X: 4, Y: 4}, {X: 3, Y: 3}}, Valid: true},
		}},
	}

	ctr := defaultConnTestRunner
	ctr.AfterConnect = func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		pgxtest.SkipCockroachDB(t, conn, "Server does not support box type")
	}

	ctr.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		for i, testCase := range testCases {
			for _, queryMode := range pgxtest.AllQueryExecModes {
				var out []pgtype.Box
				err := conn.QueryRow(ctx, "select $1::box[]", queryMode, testCase.input).Scan(&out)
				if err != nil {
					t.Fatalf("i=%d input=%#v queryMode=%s: Scan failed: %s",
						i, testCase.input, queryMode, err)
				}
				if !reflect.DeepEqual(out, testCase.input) {
					t.Errorf("i=%d input=%#v queryMode=%s: not equal output=%#v",
						i, testCase.input, queryMode, out)
				}
			}
		}

		// The box delimiter only matters in the text format, so also confirm a
		// server-produced text box[] scans correctly in the modes that return
		// text format results.
		for _, queryMode := range []pgx.QueryExecMode{pgx.QueryExecModeSimpleProtocol, pgx.QueryExecModeExec} {
			var out []pgtype.Box
			err := conn.QueryRow(ctx, "select array['((2,2),(1,1))'::box, '((4,4),(3,3))'::box]", queryMode).Scan(&out)
			if err != nil {
				t.Fatalf("queryMode=%s: Scan failed: %s", queryMode, err)
			}
			expected := []pgtype.Box{
				{P: [2]pgtype.Vec2{{X: 2, Y: 2}, {X: 1, Y: 1}}, Valid: true},
				{P: [2]pgtype.Vec2{{X: 4, Y: 4}, {X: 3, Y: 3}}, Valid: true},
			}
			if !reflect.DeepEqual(out, expected) {
				t.Errorf("queryMode=%s: not equal output=%#v", queryMode, out)
			}
		}
	})
}

func TestArrayCodecArray(t *testing.T) {
	ctr := defaultConnTestRunner
	ctr.AfterConnect = func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		pgxtest.SkipCockroachDB(t, conn, "Server does not support multi-dimensional arrays")
	}

	ctr.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		for i, tt := range []struct {
			expected any
		}{
			{pgtype.Array[int32]{
				Elements: []int32{1, 2, 3, 4},
				Dims: []pgtype.ArrayDimension{
					{Length: 2, LowerBound: 2},
					{Length: 2, LowerBound: 2},
				},
				Valid: true,
			}},
		} {
			var actual pgtype.Array[int32]
			err := conn.QueryRow(
				ctx,
				"select $1::int[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}
	})
}

func TestArrayCodecPointerToNil(t *testing.T) {
	pgxtest.RunWithQueryExecModes(context.Background(), t, defaultConnTestRunner, nil, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		n := int32(42)
		input := []*int32{&n, nil}
		var actual []*int32
		err := conn.QueryRow(
			ctx,
			"select $1::int[]",
			input,
		).Scan(&actual)
		require.NoError(t, err)
		require.Equal(t, input, actual)
	})
}

type jsonbValuerSlice []int

func (v jsonbValuerSlice) Value() (driver.Value, error) {
	if v == nil {
		return []byte("[]"), nil
	}
	return []byte("[1]"), nil
}

func TestArrayCodecTypedNilElementWithValuer(t *testing.T) {
	pgxtest.RunWithQueryExecModes(context.Background(), t, defaultConnTestRunner, pgxtest.KnownOIDQueryExecModes, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		input := []jsonbValuerSlice{nil, nil}
		var actual []string
		err := conn.QueryRow(
			ctx,
			"select $1::jsonb[]::text[]",
			input,
		).Scan(&actual)
		require.NoError(t, err)
		require.Equal(t, []string{"[]", "[]"}, actual)
	})
}

func TestArrayCodecNamedSliceType(t *testing.T) {
	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		type _int16Slice []int16

		for i, tt := range []struct {
			expected any
		}{
			{_int16Slice(nil)},
			{_int16Slice{}},
			{_int16Slice{1, 2, 3}},
		} {
			var actual _int16Slice
			err := conn.QueryRow(
				ctx,
				"select $1::smallint[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}
	})
}

// https://github.com/jackc/pgx/issues/1488
func TestArrayCodecAnySliceArgument(t *testing.T) {
	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		type _int16Slice []int16

		for i, tt := range []struct {
			arg      any
			expected []int16
		}{
			{[]any{1, 2, 3}, []int16{1, 2, 3}},
		} {
			var actual []int16
			err := conn.QueryRow(
				ctx,
				"select $1::smallint[]",
				tt.arg,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}
	})
}

// https://github.com/jackc/pgx/issues/1442
func TestArrayCodecAnyArray(t *testing.T) {
	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		type _point3 [3]float32

		for i, tt := range []struct {
			expected any
		}{
			{_point3{0, 0, 0}},
			{_point3{1, 2, 3}},
		} {
			var actual _point3
			err := conn.QueryRow(
				ctx,
				"select $1::float4[]",
				tt.expected,
			).Scan(&actual)
			assert.NoErrorf(t, err, "%d", i)
			assert.Equalf(t, tt.expected, actual, "%d", i)
		}
	})
}

// https://github.com/jackc/pgx/issues/1273#issuecomment-1218262703
func TestArrayCodecSliceArgConversion(t *testing.T) {
	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		arg := []string{
			"3ad95bfd-ecea-4032-83c3-0c823cafb372",
			"951baf11-c0cc-4afc-a779-abff0611dbf1",
			"8327f244-7e2f-45e7-a10b-fbdc9d6f3378",
		}

		var expected []pgtype.UUID

		for _, s := range arg {
			buf, err := hex.DecodeString(strings.ReplaceAll(s, "-", ""))
			require.NoError(t, err)
			var u pgtype.UUID
			copy(u.Bytes[:], buf)
			u.Valid = true
			expected = append(expected, u)
		}

		var actual []pgtype.UUID
		err := conn.QueryRow(
			ctx,
			"select $1::uuid[]",
			arg,
		).Scan(&actual)
		require.NoError(t, err)
		require.Equal(t, expected, actual)
	})
}

func TestArrayCodecDecodeValue(t *testing.T) {
	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, _ testing.TB, conn *pgx.Conn) {
		for _, tt := range []struct {
			sql      string
			expected any
		}{
			{
				sql:      `select '{}'::int4[]`,
				expected: []any{},
			},
			{
				sql:      `select '{1,2}'::int8[]`,
				expected: []any{int64(1), int64(2)},
			},
			{
				sql:      `select '{foo,bar}'::text[]`,
				expected: []any{"foo", "bar"},
			},
		} {
			t.Run(tt.sql, func(t *testing.T) {
				rows, err := conn.Query(ctx, tt.sql)
				require.NoError(t, err)

				for rows.Next() {
					values, err := rows.Values()
					require.NoError(t, err)
					require.Len(t, values, 1)
					require.Equal(t, tt.expected, values[0])
				}

				require.NoError(t, rows.Err())
			})
		}
	})
}

func TestArrayCodecScanMultipleDimensions(t *testing.T) {
	skipCockroachDB(t, "Server does not support nested arrays (https://github.com/cockroachdb/cockroach/issues/36815)")

	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		rows, err := conn.Query(ctx, `select '{{1,2,3,4}, {5,6,7,8}, {9,10,11,12}}'::int4[]`)
		require.NoError(t, err)

		for rows.Next() {
			var ss [][]int32
			err := rows.Scan(&ss)
			require.NoError(t, err)
			require.Equal(t, [][]int32{{1, 2, 3, 4}, {5, 6, 7, 8}, {9, 10, 11, 12}}, ss)
		}

		require.NoError(t, rows.Err())
	})
}

func TestArrayCodecScanMultipleDimensionsEmpty(t *testing.T) {
	skipCockroachDB(t, "Server does not support nested arrays (https://github.com/cockroachdb/cockroach/issues/36815)")

	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		rows, err := conn.Query(ctx, `select '{}'::int4[]`)
		require.NoError(t, err)

		for rows.Next() {
			var ss [][]int32
			err := rows.Scan(&ss)
			require.NoError(t, err)
			require.Equal(t, [][]int32{}, ss)
		}

		require.NoError(t, rows.Err())
	})
}

func TestArrayCodecScanWrongMultipleDimensions(t *testing.T) {
	skipCockroachDB(t, "Server does not support nested arrays (https://github.com/cockroachdb/cockroach/issues/36815)")

	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		rows, err := conn.Query(ctx, `select '{{1,2,3,4}, {5,6,7,8}, {9,10,11,12}}'::int4[]`)
		require.NoError(t, err)

		for rows.Next() {
			var ss [][][]int32
			err := rows.Scan(&ss)
			require.Error(t, err, "can't scan into dest[0]: PostgreSQL array has 2 dimensions but slice has 3 dimensions")
		}
	})
}

func TestArrayCodecEncodeMultipleDimensions(t *testing.T) {
	skipCockroachDB(t, "Server does not support nested arrays (https://github.com/cockroachdb/cockroach/issues/36815)")

	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		rows, err := conn.Query(ctx, `select $1::int4[]`, [][]int32{{1, 2, 3, 4}, {5, 6, 7, 8}, {9, 10, 11, 12}})
		require.NoError(t, err)

		for rows.Next() {
			var ss [][]int32
			err := rows.Scan(&ss)
			require.NoError(t, err)
			require.Equal(t, [][]int32{{1, 2, 3, 4}, {5, 6, 7, 8}, {9, 10, 11, 12}}, ss)
		}

		require.NoError(t, rows.Err())
	})
}

func TestArrayCodecEncodeMultipleDimensionsRagged(t *testing.T) {
	skipCockroachDB(t, "Server does not support nested arrays (https://github.com/cockroachdb/cockroach/issues/36815)")

	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		rows, err := conn.Query(ctx, `select $1::int4[]`, [][]int32{{1, 2, 3, 4}, {5}, {9, 10, 11, 12}})
		require.Error(t, err, "cannot convert [][]int32 to ArrayGetter because it is a ragged multi-dimensional")
		defer rows.Close()
	})
}

// Sub-slices can each be rectangular without matching each other.
func TestArrayCodecEncodeThreeDimensionsRagged(t *testing.T) {
	for _, format := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
		for _, ragged := range [][][][]int32{
			{{{1}}, {{2, 3}}},
			{{{1, 2}}, {{3}}},
			{{{1}, {2}}, {{3}}},
		} {
			_, err := pgtype.NewMap().Encode(pgtype.Int4ArrayOID, format, ragged, nil)
			require.Errorf(t, err, "format %d: %v", format, ragged)
		}
	}
}

// The previous contents of a scan target are replaced, so it does not matter if they are ragged.
func TestArrayCodecScanMultipleDimensionsIntoRaggedTarget(t *testing.T) {
	m := pgtype.NewMap()
	want := [][]int32{{7, 8}, {9, 10}}

	for _, format := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
		buf, err := m.Encode(pgtype.Int4ArrayOID, format, want, nil)
		require.NoError(t, err)

		got := [][]int32{{1}, {2, 3}}
		err = m.Scan(pgtype.Int4ArrayOID, format, buf, &got)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

// Whether a slice is ragged depends on its value, but encode plans are memoized by type. A ragged slice must be rejected
// even when the plan for its type was memoized while encoding a rectangular slice.
func TestArrayCodecEncodeMultipleDimensionsRaggedAfterRectangular(t *testing.T) {
	formats := []struct {
		name string
		code int16
	}{
		{name: "binary", code: pgtype.BinaryFormatCode},
		{name: "text", code: pgtype.TextFormatCode},
	}

	tests := []struct {
		name        string
		rectangular any
		ragged      any
	}{
		{name: "first shorter", rectangular: [][]int32{{1, 2}, {3, 4}}, ragged: [][]int32{{1}, {2, 3}}},
		{name: "first longer", rectangular: [][]int32{{1, 2}, {3, 4}}, ragged: [][]int32{{1, 2}, {3}}},
		{name: "first empty", rectangular: [][]int32{{1, 2}, {3, 4}}, ragged: [][]int32{{}, {1}}},
		{name: "last nil", rectangular: [][]int32{{1, 2}, {3, 4}}, ragged: [][]int32{{1}, nil}},
		{name: "innermost of three dimensions", rectangular: [][][]int32{{{1}, {2}}}, ragged: [][][]int32{{{1}, {2, 3}}}},
		{name: "across three dimensions", rectangular: [][][]int32{{{1}}, {{2}}}, ragged: [][][]int32{{{1}}, {{2, 3}}}},
		{name: "pointer to slice", rectangular: &[][]int32{{1, 2}, {3, 4}}, ragged: &[][]int32{{1}, {2, 3}}},
	}

	for _, format := range formats {
		for _, tt := range tests {
			t.Run(tt.name+"/"+format.name, func(t *testing.T) {
				m := pgtype.NewMap()
				want, err := m.Encode(pgtype.Int4ArrayOID, format.code, tt.rectangular, nil)
				require.NoError(t, err)

				_, err = m.Encode(pgtype.Int4ArrayOID, format.code, tt.ragged, nil)
				require.ErrorContains(t, err, "ragged")

				// The memoized plan must still work for rectangular slices.
				got, err := m.Encode(pgtype.Int4ArrayOID, format.code, tt.rectangular, nil)
				require.NoError(t, err)
				require.Equal(t, want, got)
			})
		}
	}
}

// https://github.com/jackc/pgx/issues/2761
func TestArrayCodecEncodePlanMemoization(t *testing.T) {
	f := 3.0

	formats := []struct {
		name string
		code int16
	}{
		{name: "binary", code: pgtype.BinaryFormatCode},
		{name: "text", code: pgtype.TextFormatCode},
	}

	tests := []struct {
		name   string
		first  any
		second any
	}{
		{name: "pointer slice then multi-dimensional slice", first: []*float64{&f}, second: [][]float64{{3}}},
		{name: "any slice then multi-dimensional slice", first: []any{f}, second: [][]float64{{3}}},
		{name: "multi-dimensional slice then pointer slice", first: [][]float64{{3}}, second: []*float64{&f}},
	}

	for _, format := range formats {
		for _, tt := range tests {
			t.Run(tt.name+"/"+format.name, func(t *testing.T) {
				m := pgtype.NewMap()
				_, err := m.Encode(pgtype.Float8ArrayOID, format.code, tt.first, nil)
				require.NoError(t, err)

				got, err := m.Encode(pgtype.Float8ArrayOID, format.code, tt.second, nil)
				require.NoError(t, err)

				want, err := pgtype.NewMap().Encode(pgtype.Float8ArrayOID, format.code, tt.second, nil)
				require.NoError(t, err)

				require.Equal(t, want, got)
			})
		}
	}
}

// https://github.com/jackc/pgx/issues/1494
func TestArrayCodecDecodeTextArrayWithTextOfNULL(t *testing.T) {
	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		{
			var actual []string
			err := conn.QueryRow(ctx, `select '{"foo", "NULL", " NULL "}'::text[]`).Scan(&actual)
			require.NoError(t, err)
			require.Equal(t, []string{"foo", "NULL", " NULL "}, actual)
		}

		{
			var actual []pgtype.Text
			err := conn.QueryRow(ctx, `select '{"foo", "NULL", NULL, " NULL "}'::text[]`).Scan(&actual)
			require.NoError(t, err)
			require.Equal(t, []pgtype.Text{
				{String: "foo", Valid: true},
				{String: "NULL", Valid: true},
				{},
				{String: " NULL ", Valid: true},
			}, actual)
		}
	})
}

func TestArrayCodecDecodeTextArrayPrefersBinaryFormat(t *testing.T) {
	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		sd, err := conn.Prepare(ctx, "", `select '{"foo", "NULL", " NULL "}'::text[]`)
		require.NoError(t, err)
		require.Equal(t, int16(1), conn.TypeMap().FormatCodeForOID(sd.Fields[0].DataTypeOID))
	})
}
