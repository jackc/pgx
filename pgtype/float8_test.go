package pgtype_test

import (
	"context"
	"encoding/binary"
	"math"
	"strconv"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxtest"
	"github.com/stretchr/testify/require"
)

func TestFloat8Codec(t *testing.T) {
	pgxtest.RunValueRoundTripTests(context.Background(), t, defaultConnTestRunner, nil, "float8", []pgxtest.ValueRoundTripTest{
		{Param: pgtype.Float8{Float64: -1, Valid: true}, Result: new(pgtype.Float8), Test: isExpectedEq(pgtype.Float8{Float64: -1, Valid: true})},
		{Param: pgtype.Float8{Float64: 0, Valid: true}, Result: new(pgtype.Float8), Test: isExpectedEq(pgtype.Float8{Float64: 0, Valid: true})},
		{Param: pgtype.Float8{Float64: 1, Valid: true}, Result: new(pgtype.Float8), Test: isExpectedEq(pgtype.Float8{Float64: 1, Valid: true})},
		{Param: float64(0.00001), Result: new(float64), Test: isExpectedEq(float64(0.00001))},
		{Param: float64(9999.99), Result: new(float64), Test: isExpectedEq(float64(9999.99))},
		{Param: pgtype.Float8{}, Result: new(pgtype.Float8), Test: isExpectedEq(pgtype.Float8{})},
		{Param: int64(1), Result: new(int64), Test: isExpectedEq(int64(1))},
		// PostgreSQL's text format for these values uses scientific notation.
		{Param: float64(1e15), Result: new(int64), Test: isExpectedEq(int64(1_000_000_000_000_000))},
		{Param: float64(-1e15), Result: new(int64), Test: isExpectedEq(int64(-1_000_000_000_000_000))},
		{Param: float64(1 << 60), Result: new(int64), Test: isExpectedEq(int64(1 << 60))},
		{Param: "1.23", Result: new(string), Test: isExpectedEq("1.23")},
		{Param: nil, Result: new(*float64), Test: isExpectedEq((*float64)(nil))},
	})
}

func TestFloat8ScanInt64TextMatchesBinary(t *testing.T) {
	m := pgtype.NewMap()

	for _, tt := range []struct {
		text   string
		result int64
		ok     bool
	}{
		{text: "0", result: 0, ok: true},
		{text: "-0", result: 0, ok: true},
		{text: "42", result: 42, ok: true},
		{text: "-42", result: -42, ok: true},
		{text: "1e+15", result: 1_000_000_000_000_000, ok: true},
		{text: "-1e+15", result: -1_000_000_000_000_000, ok: true},
		{text: "1.152921504606847e+18", result: 1 << 60, ok: true},
		{text: "9.223372036854775e+18", result: 1<<63 - 1<<10, ok: true}, // largest float64 below 2^63
		{text: "-9.223372036854775808e+18", result: math.MinInt64, ok: true},
		{text: "9.223372036854775808e+18"}, // 2^63
		{text: "1.5"},
		{text: "1e-05"},
		{text: "1e+30"},
		{text: "NaN"},
		{text: "Infinity"},
		{text: "-Infinity"},
	} {
		t.Run(tt.text, func(t *testing.T) {
			f, err := strconv.ParseFloat(tt.text, 64)
			require.NoError(t, err)
			src := binary.BigEndian.AppendUint64(nil, math.Float64bits(float64(f)))

			var fromText, fromBinary int64
			textErr := m.Scan(pgtype.Float8OID, pgtype.TextFormatCode, []byte(tt.text), &fromText)
			binaryErr := m.Scan(pgtype.Float8OID, pgtype.BinaryFormatCode, src, &fromBinary)

			if !tt.ok {
				require.Error(t, binaryErr)
				require.EqualError(t, textErr, binaryErr.Error())
				return
			}

			require.NoError(t, textErr)
			require.NoError(t, binaryErr)
			require.Equal(t, tt.result, fromText)
			require.Equal(t, tt.result, fromBinary)
		})
	}

	var n pgtype.Int8
	require.NoError(t, m.Scan(pgtype.Float8OID, pgtype.TextFormatCode, nil, &n))
	require.Equal(t, pgtype.Int8{}, n)

	require.Error(t, m.Scan(pgtype.Float8OID, pgtype.TextFormatCode, []byte("abc"), new(int64)))
}

func TestFloat8MarshalJSON(t *testing.T) {
	successfulTests := []struct {
		source pgtype.Float8
		result string
	}{
		{source: pgtype.Float8{Float64: 0}, result: "null"},
		{source: pgtype.Float8{Float64: 1.23, Valid: true}, result: "1.23"},
	}
	for i, tt := range successfulTests {
		r, err := tt.source.MarshalJSON()
		if err != nil {
			t.Errorf("%d: %v", i, err)
		}

		if string(r) != tt.result {
			t.Errorf("%d: expected %v to convert to %v, but it was %v", i, tt.source, tt.result, string(r))
		}
	}
}

func TestFloat8UnmarshalJSON(t *testing.T) {
	successfulTests := []struct {
		source string
		result pgtype.Float8
	}{
		{source: "null", result: pgtype.Float8{Float64: 0}},
		{source: "1.23", result: pgtype.Float8{Float64: 1.23, Valid: true}},
	}
	for i, tt := range successfulTests {
		var r pgtype.Float8
		err := r.UnmarshalJSON([]byte(tt.source))
		if err != nil {
			t.Errorf("%d: %v", i, err)
		}

		if r != tt.result {
			t.Errorf("%d: expected %v to convert to %v, but it was %v", i, tt.source, tt.result, r)
		}
	}
}
