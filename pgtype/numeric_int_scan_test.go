package pgtype_test

import (
	"math"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
)

func scanNumericText(t *testing.T, dst any, src []byte) error {
	t.Helper()
	m := pgtype.NewMap()
	plan := m.PlanScan(pgtype.NumericOID, pgtype.TextFormatCode, dst)
	require.NotNil(t, plan)
	return plan.Scan(src, dst)
}

func scanNumericBinary(t *testing.T, dst any, n pgtype.Numeric) error {
	t.Helper()
	m := pgtype.NewMap()
	encodePlan := m.PlanEncode(pgtype.NumericOID, pgtype.BinaryFormatCode, n)
	require.NotNil(t, encodePlan)
	buf, err := encodePlan.Encode(n, nil)
	require.NoError(t, err)

	scanPlan := m.PlanScan(pgtype.NumericOID, pgtype.BinaryFormatCode, dst)
	require.NotNil(t, scanPlan)
	return scanPlan.Scan(buf, dst)
}

func TestNumericTextScanIntegerTrailingZeros(t *testing.T) {
	tests := []struct {
		src  string
		want int64
	}{
		{src: "5.00", want: 5},
		{src: "0.000", want: 0},
		{src: "-0.00", want: 0},
		{src: "-42.0", want: -42},
		{src: "-12.00", want: -12},
		{src: "5", want: 5},
		{src: "0", want: 0},
		{src: "-7", want: -7},
		{src: "100.0000", want: 100},
		{src: "+5.00", want: 5},
	}

	for _, tt := range tests {
		t.Run(tt.src, func(t *testing.T) {
			var n int64
			require.NoError(t, scanNumericText(t, &n, []byte(tt.src)))
			require.Equal(t, tt.want, n)

			var i int
			require.NoError(t, scanNumericText(t, &i, []byte(tt.src)))
			require.Equal(t, int(tt.want), i)

			var i8 pgtype.Int8
			require.NoError(t, scanNumericText(t, &i8, []byte(tt.src)))
			require.Equal(t, pgtype.Int8{Int64: tt.want, Valid: true}, i8)

			if tt.want >= 0 && tt.want <= math.MaxUint8 {
				var u8 uint8
				require.NoError(t, scanNumericText(t, &u8, []byte(tt.src)))
				require.Equal(t, uint8(tt.want), u8)
			}
		})
	}
}

func TestNumericCodecTextScanInt64ScannerTrailingZeros(t *testing.T) {
	plan := pgtype.NumericCodec{}.PlanScan(nil, pgtype.NumericOID, pgtype.TextFormatCode, &pgtype.Int8{})
	require.NotNil(t, plan)

	var got pgtype.Int8
	require.NoError(t, plan.Scan([]byte("5.00"), &got))
	require.Equal(t, pgtype.Int8{Int64: 5, Valid: true}, got)
}

func TestNumericTextScanIntegerMatchesBinary(t *testing.T) {
	values := []pgtype.Numeric{
		mustParseNumeric(t, "5.00"),
		mustParseNumeric(t, "0.000"),
		mustParseNumeric(t, "-0.00"),
		mustParseNumeric(t, "-42.0"),
		mustParseNumeric(t, "5"),
	}

	for _, n := range values {
		text, err := pgtype.NumericCodec{}.PlanEncode(nil, pgtype.NumericOID, pgtype.TextFormatCode, n).Encode(n, nil)
		require.NoError(t, err)

		t.Run(string(text), func(t *testing.T) {
			var textInt, binaryInt int64
			require.NoError(t, scanNumericText(t, &textInt, text))
			require.NoError(t, scanNumericBinary(t, &binaryInt, n))
			require.Equal(t, binaryInt, textInt)

			var textI8, binaryI8 pgtype.Int8
			require.NoError(t, scanNumericText(t, &textI8, text))
			require.NoError(t, scanNumericBinary(t, &binaryI8, n))
			require.Equal(t, binaryI8, textI8)
		})
	}
}

func TestNumericTextScanIntegerRejectsFraction(t *testing.T) {
	for _, src := range []string{"5.01", "0.5", "-1.25", "0.0001"} {
		t.Run(src, func(t *testing.T) {
			n := mustParseNumeric(t, src)

			var textInt, binaryInt int64
			textErr := scanNumericText(t, &textInt, []byte(src))
			binaryErr := scanNumericBinary(t, &binaryInt, n)
			require.Error(t, textErr)
			require.Error(t, binaryErr)
			require.Equal(t, binaryErr.Error(), textErr.Error())

			var i8 pgtype.Int8
			require.Error(t, scanNumericText(t, &i8, []byte(src)))
		})
	}
}

func TestNumericTextScanIntegerRejectsNaNAndInfinity(t *testing.T) {
	for _, src := range []string{"NaN", "nan", "Infinity", "inf", "-Infinity", "-inf"} {
		t.Run(src, func(t *testing.T) {
			n := mustParseNumeric(t, src)

			var textInt, binaryInt int64
			textErr := scanNumericText(t, &textInt, []byte(src))
			binaryErr := scanNumericBinary(t, &binaryInt, n)
			require.Error(t, textErr)
			require.Error(t, binaryErr)
			require.Equal(t, binaryErr.Error(), textErr.Error())

			var i8 pgtype.Int8
			require.Error(t, scanNumericText(t, &i8, []byte(src)))
		})
	}
}

func TestNumericTextScanIntegerOverflow(t *testing.T) {
	for _, src := range []string{
		"9223372036854775808",
		"9223372036854775808.00",
		"-9223372036854775809.00",
		"18446744073709551615.00",
	} {
		t.Run(src, func(t *testing.T) {
			n := mustParseNumeric(t, src)

			var textInt, binaryInt int64
			textErr := scanNumericText(t, &textInt, []byte(src))
			binaryErr := scanNumericBinary(t, &binaryInt, n)
			require.Error(t, textErr)
			require.Error(t, binaryErr)
			require.Equal(t, binaryErr.Error(), textErr.Error())
		})
	}

	t.Run("uint8 overflow", func(t *testing.T) {
		var u8 uint8
		require.Error(t, scanNumericText(t, &u8, []byte("256.00")))
		require.Error(t, scanNumericText(t, &u8, []byte("-1.00")))
	})
}

func TestNumericTextScanIntegerNull(t *testing.T) {
	t.Run("int64", func(t *testing.T) {
		n := int64(7)
		err := scanNumericText(t, &n, nil)
		require.EqualError(t, err, "cannot scan NULL into *int64")
	})

	t.Run("int", func(t *testing.T) {
		n := 7
		err := scanNumericText(t, &n, nil)
		require.EqualError(t, err, "cannot scan NULL into *int")
	})

	t.Run("uint8", func(t *testing.T) {
		n := uint8(7)
		err := scanNumericText(t, &n, nil)
		require.EqualError(t, err, "cannot scan NULL into *uint8")
	})

	t.Run("Int8", func(t *testing.T) {
		n := pgtype.Int8{Int64: 7, Valid: true}
		require.NoError(t, scanNumericText(t, &n, nil))
		require.Equal(t, pgtype.Int8{}, n)
	})
}

func TestNumericTextScanUint64TrailingZeros(t *testing.T) {
	var n uint64
	require.NoError(t, scanNumericText(t, &n, []byte("5.00")))
	require.Equal(t, uint64(5), n)

	require.NoError(t, scanNumericText(t, &n, []byte("0.000")))
	require.Equal(t, uint64(0), n)

	require.Error(t, scanNumericText(t, &n, []byte("-1.00")))
	require.Error(t, scanNumericText(t, &n, []byte("1.5")))
}

func TestNumericTextScanIntegerScientificNotation(t *testing.T) {
	// PostgreSQL numeric_out never emits scientific notation, and the numeric
	// text scanner currently rejects it. Integer targets should fail the same
	// way Numeric does, unless text scanning of Numeric starts accepting it.
	var numeric pgtype.Numeric
	numericErr := scanNumericText(t, &numeric, []byte("1e2"))

	var n int64
	intErr := scanNumericText(t, &n, []byte("1e2"))
	if numericErr != nil {
		require.Error(t, intErr)
		return
	}

	require.NoError(t, intErr)
	require.Equal(t, int64(100), n)
}
