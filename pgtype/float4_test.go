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

func TestFloat4Codec(t *testing.T) {
	pgxtest.RunValueRoundTripTests(context.Background(), t, defaultConnTestRunner, nil, "float4", []pgxtest.ValueRoundTripTest{
		{Param: pgtype.Float4{Float32: -1, Valid: true}, Result: new(pgtype.Float4), Test: isExpectedEq(pgtype.Float4{Float32: -1, Valid: true})},
		{Param: pgtype.Float4{Float32: 0, Valid: true}, Result: new(pgtype.Float4), Test: isExpectedEq(pgtype.Float4{Float32: 0, Valid: true})},
		{Param: pgtype.Float4{Float32: 1, Valid: true}, Result: new(pgtype.Float4), Test: isExpectedEq(pgtype.Float4{Float32: 1, Valid: true})},
		{Param: float32(0.00001), Result: new(float32), Test: isExpectedEq(float32(0.00001))},
		{Param: float32(9999.99), Result: new(float32), Test: isExpectedEq(float32(9999.99))},
		{Param: pgtype.Float4{}, Result: new(pgtype.Float4), Test: isExpectedEq(pgtype.Float4{})},
		{Param: int64(1), Result: new(int64), Test: isExpectedEq(int64(1))},
		// PostgreSQL's text format for these values uses scientific notation.
		{Param: float32(1e6), Result: new(int64), Test: isExpectedEq(int64(1_000_000))},
		{Param: float32(-1e6), Result: new(int32), Test: isExpectedEq(int32(-1_000_000))},
		{Param: float32(123_456_792), Result: new(int64), Test: isExpectedEq(int64(123_456_792))},
		{Param: "1.23", Result: new(string), Test: isExpectedEq("1.23")},
		{Param: nil, Result: new(*float32), Test: isExpectedEq((*float32)(nil))},
	})
}

func TestFloat4ScanInt64TextMatchesBinary(t *testing.T) {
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
		{text: "1e+06", result: 1_000_000, ok: true},
		{text: "-1e+06", result: -1_000_000, ok: true},
		// Parsing this as a float64 would give 123456790.
		{text: "1.2345679e+08", result: 123_456_792, ok: true},
		{text: "9.2233715e+18", result: 1<<63 - 1<<39, ok: true}, // largest float32 below 2^63
		{text: "-9.223372e+18", result: math.MinInt64, ok: true},
		{text: "9.223372e+18"}, // 2^63
		{text: "1.5"},
		{text: "1e-05"},
		{text: "1e+30"},
		{text: "NaN"},
		{text: "Infinity"},
		{text: "-Infinity"},
	} {
		t.Run(tt.text, func(t *testing.T) {
			f, err := strconv.ParseFloat(tt.text, 32)
			require.NoError(t, err)
			src := binary.BigEndian.AppendUint32(nil, math.Float32bits(float32(f)))

			var fromText, fromBinary int64
			textErr := m.Scan(pgtype.Float4OID, pgtype.TextFormatCode, []byte(tt.text), &fromText)
			binaryErr := m.Scan(pgtype.Float4OID, pgtype.BinaryFormatCode, src, &fromBinary)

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
	require.NoError(t, m.Scan(pgtype.Float4OID, pgtype.TextFormatCode, nil, &n))
	require.Equal(t, pgtype.Int8{}, n)

	require.Error(t, m.Scan(pgtype.Float4OID, pgtype.TextFormatCode, []byte("abc"), new(int64)))
}

func TestFloat4MarshalJSON(t *testing.T) {
	successfulTests := []struct {
		source pgtype.Float4
		result string
	}{
		{source: pgtype.Float4{Float32: 0}, result: "null"},
		{source: pgtype.Float4{Float32: 1.23, Valid: true}, result: "1.23"},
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

func TestFloat4UnmarshalJSON(t *testing.T) {
	successfulTests := []struct {
		source string
		result pgtype.Float4
	}{
		{source: "null", result: pgtype.Float4{Float32: 0}},
		{source: "1.23", result: pgtype.Float4{Float32: 1.23, Valid: true}},
	}
	for i, tt := range successfulTests {
		var r pgtype.Float4
		err := r.UnmarshalJSON([]byte(tt.source))
		if err != nil {
			t.Errorf("%d: %v", i, err)
		}

		if r != tt.result {
			t.Errorf("%d: expected %v to convert to %v, but it was %v", i, tt.source, tt.result, r)
		}
	}
}
