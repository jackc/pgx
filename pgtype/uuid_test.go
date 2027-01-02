package pgtype_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxtest"
	"github.com/stretchr/testify/require"
)

type renamedUUIDByteArray [16]byte

func TestUUIDCodec(t *testing.T) {
	pgxtest.RunValueRoundTripTests(context.Background(), t, defaultConnTestRunner, nil, "uuid", []pgxtest.ValueRoundTripTest{
		{
			Param:  pgtype.UUID{Bytes: [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, Valid: true},
			Result: new(pgtype.UUID),
			Test:   isExpectedEq(pgtype.UUID{Bytes: [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, Valid: true}),
		},
		{
			Param:  "00010203-0405-0607-0809-0a0b0c0d0e0f",
			Result: new(pgtype.UUID),
			Test:   isExpectedEq(pgtype.UUID{Bytes: [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, Valid: true}),
		},
		{
			Param:  "000102030405060708090a0b0c0d0e0f",
			Result: new(pgtype.UUID),
			Test:   isExpectedEq(pgtype.UUID{Bytes: [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, Valid: true}),
		},
		{
			Param:  pgtype.UUID{Bytes: [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, Valid: true},
			Result: new(string),
			Test:   isExpectedEq("00010203-0405-0607-0809-0a0b0c0d0e0f"),
		},
		{Param: pgtype.UUID{}, Result: new([]byte), Test: isExpectedEqBytes([]byte(nil))},
		{Param: pgtype.UUID{}, Result: new(pgtype.UUID), Test: isExpectedEq(pgtype.UUID{})},
		{Param: nil, Result: new(pgtype.UUID), Test: isExpectedEq(pgtype.UUID{})},
	})

	pgxtest.RunValueRoundTripTests(context.Background(), t, defaultConnTestRunner, pgxtest.KnownOIDQueryExecModes, "uuid", []pgxtest.ValueRoundTripTest{
		{
			Param:  []byte("00010203-0405-0607-0809-0a0b0c0d0e0f"),
			Result: new(string),
			Test:   isExpectedEq("00010203-0405-0607-0809-0a0b0c0d0e0f"),
		},
		{
			// Braces require the query to fall back to text format.
			Param:  []byte("{00010203-0405-0607-0809-0a0b0c0d0e0f}"),
			Result: new(string),
			Test:   isExpectedEq("00010203-0405-0607-0809-0a0b0c0d0e0f"),
		},
		{
			Param:  [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
			Result: new(pgtype.UUID),
			Test:   isExpectedEq(pgtype.UUID{Bytes: [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, Valid: true}),
		},
		{
			Param:  renamedUUIDByteArray{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
			Result: new(pgtype.UUID),
			Test:   isExpectedEq(pgtype.UUID{Bytes: [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, Valid: true}),
		},
		{
			Param:  []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
			Result: new(renamedUUIDByteArray),
			Test:   isExpectedEq(renamedUUIDByteArray{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}),
		},
		{
			Param:  []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
			Result: new(pgtype.UUID),
			Test:   isExpectedEq(pgtype.UUID{Bytes: [16]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, Valid: true}),
		},
	})
}

// https://github.com/jackc/pgx/issues/2796
func TestUUIDEncodeByteSlice(t *testing.T) {
	m := pgtype.NewMap()
	raw := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}

	// A UUID scanned into []byte in text format must round-trip as a binary parameter.
	var text []byte
	require.NoError(t, m.Scan(pgtype.UUIDOID, pgtype.TextFormatCode, []byte("00010203-0405-0607-0809-0a0b0c0d0e0f"), &text))

	for _, src := range [][]byte{raw, text, []byte("000102030405060708090a0b0c0d0e0f")} {
		buf, err := m.Encode(pgtype.UUIDOID, pgtype.BinaryFormatCode, src, nil)
		require.NoError(t, err)
		require.Equal(t, raw, buf)
	}

	for _, n := range []int{0, 15, 17} {
		_, err := m.Encode(pgtype.UUIDOID, pgtype.BinaryFormatCode, make([]byte, n), nil)
		require.ErrorContains(t, err, fmt.Sprintf("invalid length for UUID: %d", n))
	}

	_, err := m.Encode(pgtype.UUIDOID, pgtype.BinaryFormatCode, []byte("00010203-0405-0607-0809-0a0b0c0d0e0z"), nil)
	require.Error(t, err)

	zero := make([]byte, 16)
	buf, err := m.Encode(pgtype.UUIDArrayOID, pgtype.BinaryFormatCode, [][]byte{zero, text, nil}, nil)
	require.NoError(t, err)
	var got [][]byte
	require.NoError(t, m.Scan(pgtype.UUIDArrayOID, pgtype.BinaryFormatCode, buf, &got))
	require.Equal(t, [][]byte{zero, raw, nil}, got)
}

func TestUUID_String(t *testing.T) {
	tests := []struct {
		name string
		src  pgtype.UUID
		want string
	}{
		{
			name: "first",
			src: pgtype.UUID{
				Bytes: [16]byte{29, 72, 90, 122, 109, 24, 69, 153, 140, 108, 52, 66, 86, 22, 136, 122},
				Valid: true,
			},
			want: "1d485a7a-6d18-4599-8c6c-34425616887a",
		},
		{
			name: "third",
			src: pgtype.UUID{
				Bytes: [16]byte{},
			},
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.src.String()
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("MarshalJSON() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestUUID_MarshalJSON(t *testing.T) {
	tests := []struct {
		name string
		src  pgtype.UUID
		want []byte
	}{
		{
			name: "first",
			src: pgtype.UUID{
				Bytes: [16]byte{29, 72, 90, 122, 109, 24, 69, 153, 140, 108, 52, 66, 86, 22, 136, 122},
				Valid: true,
			},
			want: []byte(`"1d485a7a-6d18-4599-8c6c-34425616887a"`),
		},
		{
			name: "third",
			src: pgtype.UUID{
				Bytes: [16]byte{},
			},
			want: []byte("null"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.src.MarshalJSON()
			require.NoError(t, err)
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("MarshalJSON() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestUUID_UnmarshalJSON(t *testing.T) {
	tests := []struct {
		name    string
		want    *pgtype.UUID
		src     []byte
		wantErr bool
	}{
		{
			name: "first",
			want: &pgtype.UUID{
				Bytes: [16]byte{29, 72, 90, 122, 109, 24, 69, 153, 140, 108, 52, 66, 86, 22, 136, 122},
				Valid: true,
			},
			src:     []byte(`"1d485a7a-6d18-4599-8c6c-34425616887a"`),
			wantErr: false,
		},
		{
			name: "second",
			want: &pgtype.UUID{
				Bytes: [16]byte{},
			},
			src:     []byte("null"),
			wantErr: false,
		},
		{
			name: "third",
			want: &pgtype.UUID{
				Bytes: [16]byte{},
				Valid: false,
			},
			src:     []byte("1d485a7a-6d18-4599-8c6c-34425616887a"),
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := &pgtype.UUID{}
			if err := got.UnmarshalJSON(tt.src); (err != nil) != tt.wantErr {
				t.Errorf("UnmarshalJSON() error = %v, wantErr %v", err, tt.wantErr)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("UnmarshalJSON() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestUUIDRejectsMisplacedHyphens(t *testing.T) {
	for _, s := range []string{
		"a0eebc99X9c0bX4ef8Xbb6dX6bb9bd380a11",
		"a0eebc999c0b4ef8bb6d6bb9bd380a11abcd",
	} {
		var u pgtype.UUID
		require.Errorf(t, u.Scan(s), "Scan(%q)", s)
		require.Errorf(t, u.UnmarshalJSON([]byte(`"`+s+`"`)), "UnmarshalJSON(%q)", s)
	}
}

func TestUUIDSeparators(t *testing.T) {
	const canonical = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
	for _, s := range []string{canonical, strings.ToUpper(canonical), strings.ReplaceAll(canonical, "-", "")} {
		t.Run(s, func(t *testing.T) {
			var u pgtype.UUID
			require.NoError(t, u.Scan(s))
			require.Equal(t, canonical, u.String())
		})
	}

	m := pgtype.NewMap()
	for _, pos := range []int{8, 13, 18, 23} {
		s := canonical[:pos] + "a" + canonical[pos+1:]
		t.Run(s, func(t *testing.T) {
			var u pgtype.UUID
			require.Error(t, u.Scan(s))
			require.Error(t, json.Unmarshal([]byte(`"`+s+`"`), &u))
			require.Error(t, m.Scan(pgtype.UUIDOID, pgtype.TextFormatCode, []byte(s), &u))
		})
	}
}

func parseUUIDReference(src string) (dst [16]byte, err error) {
	switch len(src) {
	case 36:
		if src[8] != '-' || src[13] != '-' || src[18] != '-' || src[23] != '-' {
			return dst, fmt.Errorf("cannot parse UUID %v", src)
		}
		src = src[0:8] + src[9:13] + src[14:18] + src[19:23] + src[24:]
	case 32:
	default:
		return dst, fmt.Errorf("cannot parse UUID %v", src)
	}
	buf, err := hex.DecodeString(src)
	if err != nil {
		return dst, err
	}
	copy(dst[:], buf)
	return dst, nil
}

func encodeUUIDReference(src [16]byte) string {
	var buf [36]byte
	hex.Encode(buf[0:8], src[:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], src[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], src[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], src[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:], src[10:])
	return string(buf[:])
}

func TestUUIDDifferentialParity(t *testing.T) {
	m := pgtype.NewMap()
	rng := rand.New(rand.NewSource(42))

	// 500 seeded random UUIDs covering encode, text/binary scan, JSON, and Value/String.
	for range 500 {
		var raw [16]byte
		for i := range raw {
			raw[i] = byte(rng.Intn(256))
		}
		wantStr := encodeUUIDReference(raw)
		u := pgtype.UUID{Bytes: raw, Valid: true}

		require.Equal(t, wantStr, u.String())

		val, err := u.Value()
		require.NoError(t, err)
		require.Equal(t, wantStr, val)

		jBytes, err := u.MarshalJSON()
		require.NoError(t, err)
		require.Equal(t, `"`+wantStr+`"`, string(jBytes))

		var fromJSON pgtype.UUID
		require.NoError(t, fromJSON.UnmarshalJSON(jBytes))
		require.Equal(t, u, fromJSON)

		// Text codec encode & scan (both lowercase, uppercase, and 32-char compact forms).
		textPlan := m.PlanEncode(pgtype.UUIDOID, pgtype.TextFormatCode, u)
		require.NotNil(t, textPlan)
		encoded, err := textPlan.Encode(u, []byte("prefix:"))
		require.NoError(t, err)
		require.Equal(t, "prefix:"+wantStr, string(encoded))

		compact := strings.ReplaceAll(wantStr, "-", "")
		for _, form := range []string{wantStr, strings.ToUpper(wantStr), compact, strings.ToUpper(compact)} {
			var scanned pgtype.UUID
			require.NoError(t, scanned.Scan(form))
			require.Equal(t, u, scanned)

			var mapScanned pgtype.UUID
			require.NoError(t, m.Scan(pgtype.UUIDOID, pgtype.TextFormatCode, []byte(form), &mapScanned))
			require.Equal(t, u, mapScanned)
		}

		// Binary scan into both UUID and Text.
		var binUUID pgtype.UUID
		require.NoError(t, m.Scan(pgtype.UUIDOID, pgtype.BinaryFormatCode, raw[:], &binUUID))
		require.Equal(t, u, binUUID)

		var binText pgtype.Text
		require.NoError(t, m.Scan(pgtype.UUIDOID, pgtype.BinaryFormatCode, raw[:], &binText))
		require.Equal(t, pgtype.Text{String: wantStr, Valid: true}, binText)
	}

	// Exhaustive invalid byte parity across all 256 byte values at both even (hi)
	// and odd (lo) nibble positions in 36-char and 32-char UUIDs.
	const base36 = "01234567-89ab-cdef-0123-456789abcdef"
	const base32 = "0123456789abcdef0123456789abcdef"
	for b := range 256 {
		ch := byte(b)
		for _, pos := range []int{0, 1, 9, 10, 34, 35} {
			cand := []byte(base36)
			cand[pos] = ch
			wantBytes, wantErr := parseUUIDReference(string(cand))

			var gotStr pgtype.UUID
			errStr := gotStr.Scan(string(cand))
			var gotMap pgtype.UUID
			errMap := m.Scan(pgtype.UUIDOID, pgtype.TextFormatCode, cand, &gotMap)

			if wantErr != nil {
				require.Error(t, errStr)
				require.Equal(t, wantErr.Error(), errStr.Error())
				var wantHexErr hex.InvalidByteError
				if errors.As(wantErr, &wantHexErr) {
					var gotHexErr hex.InvalidByteError
					require.ErrorAs(t, errStr, &gotHexErr)
					require.Equal(t, wantHexErr, gotHexErr)
				}
				require.Error(t, errMap)
				require.Equal(t, wantErr.Error(), errMap.Error())
				require.Equal(t, pgtype.UUID{}, gotStr)
				require.Equal(t, pgtype.UUID{}, gotMap)
			} else {
				require.NoError(t, errStr)
				require.NoError(t, errMap)
				require.Equal(t, pgtype.UUID{Bytes: wantBytes, Valid: true}, gotStr)
				require.Equal(t, pgtype.UUID{Bytes: wantBytes, Valid: true}, gotMap)
			}
		}
		for _, pos := range []int{0, 1, 30, 31} {
			cand := []byte(base32)
			cand[pos] = ch
			wantBytes, wantErr := parseUUIDReference(string(cand))

			var gotStr pgtype.UUID
			errStr := gotStr.Scan(string(cand))
			var gotMap pgtype.UUID
			errMap := m.Scan(pgtype.UUIDOID, pgtype.TextFormatCode, cand, &gotMap)

			if wantErr != nil {
				require.Error(t, errStr)
				require.Equal(t, wantErr.Error(), errStr.Error())
				require.Error(t, errMap)
				require.Equal(t, wantErr.Error(), errMap.Error())
			} else {
				require.NoError(t, errStr)
				require.NoError(t, errMap)
				require.Equal(t, pgtype.UUID{Bytes: wantBytes, Valid: true}, gotStr)
				require.Equal(t, pgtype.UUID{Bytes: wantBytes, Valid: true}, gotMap)
			}
		}
	}

	// Verify bad-length, nil, invalid binary length, and non-string Scan error parity.
	for _, bad := range []string{"", "short", base36 + "0", "01234567X89ab-cdef-0123-456789abcdef"} {
		_, wantErr := parseUUIDReference(bad)
		var u pgtype.UUID
		err := u.Scan(bad)
		require.EqualError(t, err, wantErr.Error())
		errMap := m.Scan(pgtype.UUIDOID, pgtype.TextFormatCode, []byte(bad), &u)
		require.EqualError(t, errMap, wantErr.Error())
	}
	var u pgtype.UUID
	require.NoError(t, u.Scan(nil))
	require.False(t, u.Valid)
	require.Error(t, u.Scan(12345))
	require.Error(t, m.Scan(pgtype.UUIDOID, pgtype.BinaryFormatCode, []byte{1, 2, 3}, &u))
	var txt pgtype.Text
	require.NoError(t, m.Scan(pgtype.UUIDOID, pgtype.BinaryFormatCode, nil, &txt))
	require.False(t, txt.Valid)
	require.Error(t, m.Scan(pgtype.UUIDOID, pgtype.BinaryFormatCode, []byte{1, 2, 3}, &txt))
	require.NoError(t, m.Scan(pgtype.UUIDOID, pgtype.TextFormatCode, nil, &u))
	require.False(t, u.Valid)
}

func TestUUIDAllocationsBounded(t *testing.T) {
	m := pgtype.NewMap()
	rawText := []byte("1d485a7a-6d18-4599-8c6c-34425616887a")
	rawCompact := []byte("1d485a7a6d1845998c6c34425616887a")
	rawJSON := []byte(`"1d485a7a-6d18-4599-8c6c-34425616887a"`)
	strText := "1d485a7a-6d18-4599-8c6c-34425616887a"

	var dst pgtype.UUID
	textScanPlan := m.PlanScan(pgtype.UUIDOID, pgtype.TextFormatCode, &dst)
	require.NotNil(t, textScanPlan)

	if allocs := testing.AllocsPerRun(100, func() {
		if err := textScanPlan.Scan(rawText, &dst); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Errorf("text ScanPlan.Scan(36B) allocs = %v, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		if err := textScanPlan.Scan(rawCompact, &dst); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Errorf("text ScanPlan.Scan(32B) allocs = %v, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		if err := dst.Scan(strText); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Errorf("UUID.Scan(string) allocs = %v, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		if err := dst.UnmarshalJSON(rawJSON); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Errorf("UUID.UnmarshalJSON allocs = %v, want 0", allocs)
	}

	u := pgtype.UUID{
		Bytes: [16]byte{29, 72, 90, 122, 109, 24, 69, 153, 140, 108, 52, 66, 86, 22, 136, 122},
		Valid: true,
	}
	var uAny any = u
	textEncodePlan := m.PlanEncode(pgtype.UUIDOID, pgtype.TextFormatCode, uAny)
	require.NotNil(t, textEncodePlan)
	buf := make([]byte, 0, 64)
	if allocs := testing.AllocsPerRun(100, func() {
		var err error
		buf, err = textEncodePlan.Encode(uAny, buf[:0])
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Errorf("text EncodePlan.Encode allocs = %v, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		if _, err := u.MarshalJSON(); err != nil {
			t.Fatal(err)
		}
	}); allocs > 1 {
		t.Errorf("UUID.MarshalJSON allocs = %v, want <= 1", allocs)
	}
}

func BenchmarkUUIDCodec(b *testing.B) {
	m := pgtype.NewMap()
	u := pgtype.UUID{
		Bytes: [16]byte{29, 72, 90, 122, 109, 24, 69, 153, 140, 108, 52, 66, 86, 22, 136, 122},
		Valid: true,
	}
	rawText := []byte("1d485a7a-6d18-4599-8c6c-34425616887a")
	rawCompact := []byte("1d485a7a6d1845998c6c34425616887a")
	rawJSON := []byte(`"1d485a7a-6d18-4599-8c6c-34425616887a"`)
	strText := "1d485a7a-6d18-4599-8c6c-34425616887a"

	b.Run("ScanText_36B", func(b *testing.B) {
		var dst pgtype.UUID
		plan := m.PlanScan(pgtype.UUIDOID, pgtype.TextFormatCode, &dst)
		b.ReportAllocs()
		for b.Loop() {
			if err := plan.Scan(rawText, &dst); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ScanText_32B", func(b *testing.B) {
		var dst pgtype.UUID
		plan := m.PlanScan(pgtype.UUIDOID, pgtype.TextFormatCode, &dst)
		b.ReportAllocs()
		for b.Loop() {
			if err := plan.Scan(rawCompact, &dst); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("SQLScan_String", func(b *testing.B) {
		var dst pgtype.UUID
		b.ReportAllocs()
		for b.Loop() {
			if err := dst.Scan(strText); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("UnmarshalJSON", func(b *testing.B) {
		var dst pgtype.UUID
		b.ReportAllocs()
		for b.Loop() {
			if err := dst.UnmarshalJSON(rawJSON); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("EncodeText", func(b *testing.B) {
		var uAny any = u
		plan := m.PlanEncode(pgtype.UUIDOID, pgtype.TextFormatCode, uAny)
		buf := make([]byte, 0, 64)
		b.ReportAllocs()
		for b.Loop() {
			var err error
			buf, err = plan.Encode(uAny, buf[:0])
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("MarshalJSON", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := u.MarshalJSON(); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("String", func(b *testing.B) {
		b.ReportAllocs()
		var sink string
		for b.Loop() {
			sink = u.String()
		}
		_ = sink
	})
	b.Run("BinaryToTextScan", func(b *testing.B) {
		var dst pgtype.Text
		plan := m.PlanScan(pgtype.UUIDOID, pgtype.BinaryFormatCode, &dst)
		b.ReportAllocs()
		for b.Loop() {
			if err := plan.Scan(u.Bytes[:], &dst); err != nil {
				b.Fatal(err)
			}
		}
	})
}
