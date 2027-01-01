package pgtype_test

import (
	"context"
	"testing"

	pgx "github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type anyScanner struct{ v any }

func (s *anyScanner) Scan(v any) error { s.v = v; return nil }

// A sql.Scanner, string or pgtype.Text must receive the same text whether PostgreSQL sent the numeric as text or as binary.
func TestNumericBinaryToSQLScannerMatchesServerText(t *testing.T) {
	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		pgxtest.SkipCockroachDB(t, conn, "Server formats some numerics differently in text")

		for _, s := range []string{
			"0", "0.00", "1", "-1", "10", "10000", "100000000", "-100010001", "1.50", "-1.5", "0.1",
			"0.0001", "0.00001", "-0.000000000123", "9999.9999", "10000.00000001", "123456789012345678901234567890.123456789",
			"1e100", "-1e-100", "NaN", "Infinity", "-Infinity",
		} {
			var fromText, fromBinary anyScanner
			err := conn.QueryRow(ctx, "select $1::text::numeric", pgx.QueryResultFormats{pgx.TextFormatCode}, s).Scan(&fromText)
			require.NoError(t, err, s)
			err = conn.QueryRow(ctx, "select $1::text::numeric", pgx.QueryResultFormats{pgx.BinaryFormatCode}, s).Scan(&fromBinary)
			require.NoError(t, err, s)
			assert.Equal(t, fromText.v, fromBinary.v, s)

			var strFromText, strFromBinary string
			err = conn.QueryRow(ctx, "select $1::text::numeric", pgx.QueryResultFormats{pgx.TextFormatCode}, s).Scan(&strFromText)
			require.NoError(t, err, s)
			err = conn.QueryRow(ctx, "select $1::text::numeric", pgx.QueryResultFormats{pgx.BinaryFormatCode}, s).Scan(&strFromBinary)
			require.NoError(t, err, s)
			assert.Equal(t, strFromText, strFromBinary, s)

			var textFromText, textFromBinary pgtype.Text
			err = conn.QueryRow(ctx, "select $1::text::numeric", pgx.QueryResultFormats{pgx.TextFormatCode}, s).Scan(&textFromText)
			require.NoError(t, err, s)
			err = conn.QueryRow(ctx, "select $1::text::numeric", pgx.QueryResultFormats{pgx.BinaryFormatCode}, s).Scan(&textFromBinary)
			require.NoError(t, err, s)
			assert.Equal(t, textFromText, textFromBinary, s)
		}
	})
}

// The reference is the general conversion: binary to Numeric, then Numeric to text. This holds for any input, including
// non-canonical and malformed values that PostgreSQL would not send.
func FuzzNumericBinaryToSQLScanner(f *testing.F) {
	for _, seed := range [][]byte{
		{0, 0, 0, 0, 0, 0, 0, 0},
		{0, 0, 0, 0, 0x40, 0, 0, 2},                // zero with a sign
		{0, 1, 0xff, 0xff, 0x40, 0, 0, 2, 0, 1},    // negative value truncated to zero
		{0, 2, 0, 0, 0, 0, 0, 0, 0, 1, 0x13, 0x88}, // fraction digits without a display scale
		{0, 2, 0, 1, 0, 0, 0, 1, 0, 0, 0x13, 0x88}, // leading zero digit
		{0, 1, 0, 3, 0, 0, 0, 0, 0, 7},             // trailing zeros implied by weight
		{0, 1, 0, 0, 0, 0, 0, 0, 0xff, 0xff},       // digit out of range
		{0, 1, 0, 0, 0x12, 0x34, 0, 0, 0, 1},       // unknown sign
		{0, 0, 0, 0, 0xc0, 0, 0, 0},                // NaN
		{0, 2, 0, 0, 0, 0, 0xff, 0xff, 0, 1, 0, 1}, // negative display scale
		{0, 1, 0, 48, 0, 0, 0, 0, 0, 0},            // zero digit with a large weight
	} {
		f.Add(seed)
	}

	m := pgtype.NewMap()
	f.Fuzz(func(t *testing.T, src []byte) {
		// Large weights and display scales are valid but make the fuzzer slow.
		if len(src) >= 8 && (int8(src[2]) > 1 || int8(src[6]) > 1) {
			return
		}

		var got anyScanner
		gotErr := m.Scan(pgtype.NumericOID, pgtype.BinaryFormatCode, src, &got)

		var n pgtype.Numeric
		if err := m.Scan(pgtype.NumericOID, pgtype.BinaryFormatCode, src, &n); err != nil {
			require.EqualError(t, gotErr, err.Error())
			var str string
			require.EqualError(t, m.Scan(pgtype.NumericOID, pgtype.BinaryFormatCode, src, &str), err.Error())
			var text pgtype.Text
			require.EqualError(t, m.Scan(pgtype.NumericOID, pgtype.BinaryFormatCode, src, &text), err.Error())
			return
		}
		require.NoError(t, gotErr)

		if src == nil {
			require.Nil(t, got.v)
			return
		}
		want, err := m.Encode(pgtype.NumericOID, pgtype.TextFormatCode, n, nil)
		require.NoError(t, err)
		require.Equal(t, string(want), got.v)

		var str string
		require.NoError(t, m.Scan(pgtype.NumericOID, pgtype.BinaryFormatCode, src, &str))
		require.Equal(t, string(want), str)

		var text pgtype.Text
		require.NoError(t, m.Scan(pgtype.NumericOID, pgtype.BinaryFormatCode, src, &text))
		require.Equal(t, pgtype.Text{String: string(want), Valid: true}, text)
	})
}
