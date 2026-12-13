package pgtype_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxtest"
	"github.com/stretchr/testify/require"
)

func isExpectedEqBits(a any) func(any) bool {
	return func(v any) bool {
		ab := a.(pgtype.Bits)
		vb := v.(pgtype.Bits)
		return bytes.Equal(ab.Bytes, vb.Bytes) && ab.Len == vb.Len && ab.Valid == vb.Valid
	}
}

func TestBitsCodecBit(t *testing.T) {
	pgxtest.RunValueRoundTripTests(context.Background(), t, defaultConnTestRunner, nil, "bit(40)", []pgxtest.ValueRoundTripTest{
		{
			Param:  pgtype.Bits{Bytes: []byte{0, 0, 0, 0, 0}, Len: 40, Valid: true},
			Result: new(pgtype.Bits),
			Test:   isExpectedEqBits(pgtype.Bits{Bytes: []byte{0, 0, 0, 0, 0}, Len: 40, Valid: true}),
		},
		{
			Param:  pgtype.Bits{Bytes: []byte{0, 1, 128, 254, 255}, Len: 40, Valid: true},
			Result: new(pgtype.Bits),
			Test:   isExpectedEqBits(pgtype.Bits{Bytes: []byte{0, 1, 128, 254, 255}, Len: 40, Valid: true}),
		},
		{Param: pgtype.Bits{}, Result: new(pgtype.Bits), Test: isExpectedEqBits(pgtype.Bits{})},
		{Param: nil, Result: new(pgtype.Bits), Test: isExpectedEqBits(pgtype.Bits{})},
	})
}

func TestBitsCodecVarbit(t *testing.T) {
	pgxtest.RunValueRoundTripTests(context.Background(), t, defaultConnTestRunner, nil, "varbit", []pgxtest.ValueRoundTripTest{
		{
			Param:  pgtype.Bits{Bytes: []byte{}, Len: 0, Valid: true},
			Result: new(pgtype.Bits),
			Test:   isExpectedEqBits(pgtype.Bits{Bytes: []byte{}, Len: 0, Valid: true}),
		},
		{
			Param:  pgtype.Bits{Bytes: []byte{0, 1, 128, 254, 255}, Len: 40, Valid: true},
			Result: new(pgtype.Bits),
			Test:   isExpectedEqBits(pgtype.Bits{Bytes: []byte{0, 1, 128, 254, 255}, Len: 40, Valid: true}),
		},
		{
			Param:  pgtype.Bits{Bytes: []byte{0, 1, 128, 254, 128}, Len: 33, Valid: true},
			Result: new(pgtype.Bits),
			Test:   isExpectedEqBits(pgtype.Bits{Bytes: []byte{0, 1, 128, 254, 128}, Len: 33, Valid: true}),
		},
		{Param: pgtype.Bits{}, Result: new(pgtype.Bits), Test: isExpectedEqBits(pgtype.Bits{})},
		{Param: nil, Result: new(pgtype.Bits), Test: isExpectedEqBits(pgtype.Bits{})},
	})
}

func TestBitsCodecVarbitEmptyText(t *testing.T) {
	m := pgtype.NewMap()
	bits := pgtype.Bits{Len: 0, Valid: true}

	buf, err := m.Encode(pgtype.VarbitOID, pgtype.TextFormatCode, bits, []byte("prefix"))
	require.NoError(t, err)
	require.Equal(t, []byte("prefix"), buf)

	buf, err = m.Encode(pgtype.VarbitOID, pgtype.TextFormatCode, pgtype.Bits{}, []byte("prefix"))
	require.NoError(t, err)
	require.Nil(t, buf)

	buf, err = m.Encode(pgtype.VarbitOID, pgtype.BinaryFormatCode, bits, nil)
	require.NoError(t, err)
	require.Equal(t, []byte{0, 0, 0, 0}, buf)

	buf, err = m.Encode(pgtype.VarbitOID, pgtype.TextFormatCode, bits, nil)
	require.NoError(t, err)
	require.Equal(t, []byte{}, buf)

	var got pgtype.Bits
	require.NoError(t, m.Scan(pgtype.VarbitOID, pgtype.TextFormatCode, buf, &got))
	require.True(t, got.Valid)
	require.Zero(t, got.Len)
}

func TestBitsLenExceedsBytes(t *testing.T) {
	bits := pgtype.Bits{Bytes: []byte{0xff}, Len: 9, Valid: true}

	_, err := bits.Value()
	require.Error(t, err)

	_, err = pgtype.NewMap().Encode(pgtype.VarbitOID, pgtype.TextFormatCode, bits, nil)
	require.Error(t, err)
}

func TestBitsTextScanRejectsInvalidCharacters(t *testing.T) {
	m := pgtype.NewMap()

	// Every character of a text bit string must be '0' or '1'. Anything else
	// used to be silently treated as '0', so invalid input decoded to a
	// wrong value instead of an error.
	for _, src := range []string{"2", "10x01", "abc", "1 0", "10\n01"} {
		var got pgtype.Bits
		err := m.Scan(pgtype.VarbitOID, pgtype.TextFormatCode, []byte(src), &got)
		require.Error(t, err, "src %q", src)
	}

	// The database/sql Scanner path uses the same text scan plan.
	var scanned pgtype.Bits
	require.Error(t, scanned.Scan("2"))

	// DecodeValue goes through the same plan.
	_, err := pgtype.BitsCodec{}.DecodeValue(m, pgtype.VarbitOID, pgtype.TextFormatCode, []byte("2"))
	require.Error(t, err)

	// Valid inputs still scan exactly as before, including the empty string.
	var got pgtype.Bits
	require.NoError(t, m.Scan(pgtype.VarbitOID, pgtype.TextFormatCode, []byte("1010"), &got))
	require.Equal(t, pgtype.Bits{Bytes: []byte{0xa0}, Len: 4, Valid: true}, got)

	require.NoError(t, m.Scan(pgtype.VarbitOID, pgtype.TextFormatCode, []byte(""), &got))
	require.Equal(t, pgtype.Bits{Bytes: []byte{}, Len: 0, Valid: true}, got)
}
