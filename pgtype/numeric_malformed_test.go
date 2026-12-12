package pgtype_test

import (
	"encoding/binary"
	"math/big"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/internal/pgio"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
)

// The binary numeric digit loop ran (ndigits+3)/4 times, computed in the
// uint16 ndigits was read into. A count above 65532 wrapped that addition to a
// small number, so the loop ran too few times or not at all and the digits
// were silently dropped rather than reported as an error.
func TestNumericBinaryDecodeLargeNDigits(t *testing.T) {
	const ndigits = 65533 // ndigits+3 overflows uint16

	buf := make([]byte, 0, 8+ndigits*2)
	buf = pgio.AppendUint16(buf, ndigits)
	buf = pgio.AppendInt16(buf, 0)  // weight
	buf = pgio.AppendUint16(buf, 0) // sign: positive
	buf = pgio.AppendInt16(buf, 0)  // dscale

	// All digits zero except the least significant, so the accumulated value is
	// exactly 1 and the big.Int multiplications stay cheap.
	buf = append(buf, make([]byte, ndigits*2)...)
	binary.BigEndian.PutUint16(buf[len(buf)-2:], 1)

	m := pgtype.NewMap()
	var n pgtype.Numeric
	plan := m.PlanScan(pgtype.NumericOID, pgtype.BinaryFormatCode, &n)
	require.NotNil(t, plan)
	require.NoError(t, plan.Scan(buf, &n))

	require.True(t, n.Valid)
	require.NotNil(t, n.Int)
	// Before the fix the digits were skipped entirely and this was 0.
	require.Equal(t, int64(1), n.Int.Int64())
	require.Equal(t, int32((0-ndigits+1)*4), n.Exp)
}

// Trailing bytes after the digits a numeric declares are malformed.
func TestNumericBinaryDecodeTrailingBytes(t *testing.T) {
	buf := make([]byte, 0, 12)
	buf = pgio.AppendUint16(buf, 1) // ndigits
	buf = pgio.AppendInt16(buf, 0)  // weight
	buf = pgio.AppendUint16(buf, 0) // sign: positive
	buf = pgio.AppendInt16(buf, 0)  // dscale
	buf = pgio.AppendUint16(buf, 1) // the single digit
	buf = pgio.AppendUint16(buf, 0) // trailing

	m := pgtype.NewMap()
	var n pgtype.Numeric
	plan := m.PlanScan(pgtype.NumericOID, pgtype.BinaryFormatCode, &n)
	require.NotNil(t, plan)
	require.Error(t, plan.Scan(buf, &n))
}

func encodeBinaryNumericForTest(weight int16, sign uint16, dscale int16, digits []uint16) []byte {
	buf := make([]byte, 0, 8+len(digits)*2)
	buf = pgio.AppendUint16(buf, uint16(len(digits)))
	buf = pgio.AppendInt16(buf, weight)
	buf = pgio.AppendUint16(buf, sign)
	buf = pgio.AppendInt16(buf, dscale)
	for _, d := range digits {
		buf = pgio.AppendUint16(buf, d)
	}
	return buf
}

// decodeBinaryNumericDigitByDigit is the binary numeric decoder as it was before the
// scaling and trailing-zero loops were replaced: it changes the scale and strips zeros one
// decimal digit at a time. It is the reference the faster decoder must agree with.
func decodeBinaryNumericDigitByDigit(weight int16, sign uint16, dscale int16, digits []uint16) pgtype.Numeric {
	ndigits := len(digits)
	if ndigits == 0 {
		return pgtype.Numeric{Int: big.NewInt(0), Exp: -int32(max(dscale, 0)), Valid: true}
	}

	big10 := big.NewInt(10)
	accum := new(big.Int)
	for _, d := range digits {
		accum.Mul(accum, big.NewInt(10000))
		accum.Add(accum, big.NewInt(int64(d)))
	}

	exp := (int32(weight) - int32(ndigits) + 1) * 4
	if dscale > 0 {
		fracDecimalDigits := (ndigits - int(weight) - 1) * 4
		for i := int(dscale); i > fracDecimalDigits; i-- {
			accum.Mul(accum, big10)
			exp--
		}
		for i := int(dscale); i < fracDecimalDigits; i++ {
			accum.Div(accum, big10)
			exp++
		}
	}

	if exp >= 0 && accum.Sign() != 0 {
		reduced, remainder := new(big.Int), new(big.Int)
		for {
			reduced.DivMod(accum, big10, remainder)
			if remainder.Sign() != 0 {
				break
			}
			accum.Set(reduced)
			exp++
		}
	}

	if sign != 0 {
		accum.Neg(accum)
	}
	return pgtype.Numeric{Int: accum, Exp: exp, Valid: true}
}

// The binary decoder must give the same Int and Exp, not just an equal value, as the
// digit-by-digit algorithm it replaced: callers can see the representation.
func TestNumericBinaryDecodeMatchesDigitByDigit(t *testing.T) {
	type input struct {
		weight int16
		sign   uint16
		dscale int16
		digits []uint16
	}

	inputs := []input{
		{0, 0, 0, []uint16{1}},
		{0, 0, 0, []uint16{1000}},
		{2, 0, 0, []uint16{1500}},
		{3, 0, 0, []uint16{1, 0, 0, 0}},
		{3, 0, 0, []uint16{9999, 9999, 10, 0}},
		{5, 0x4000, 0, []uint16{1, 0}},
		{0, 0, 0, []uint16{1, 0}},      // fractional zero digit with dscale 0
		{0, 0, 2, []uint16{1, 5000}},   // 1.50
		{0, 0, 3, []uint16{1, 5}},      // 1.000 truncated from 1.0005
		{-2, 0, 9, []uint16{12, 3400}}, // 0.000000123
		{-2, 0, 2, []uint16{12, 3400}}, // truncated to 0.00
		{1, 0x4000, 6, []uint16{12, 3456, 7800}},
		{3, 0, 4, []uint16{7}},
		{-1, 0, 1, []uint16{0, 0}},
		{0, 0, 0, []uint16{0}},
		{0, 0, 3, []uint16{}},
	}

	r := rand.New(rand.NewPCG(1, 2))
	for range 2000 {
		digits := make([]uint16, r.IntN(12)+1)
		for i := range digits {
			switch r.IntN(4) {
			case 0:
				digits[i] = 0
			case 1:
				digits[i] = uint16(r.IntN(10)) * uint16([]int{1, 10, 100, 1000}[r.IntN(4)])
			default:
				digits[i] = uint16(r.IntN(10000))
			}
		}
		inputs = append(inputs, input{
			weight: int16(r.IntN(40) - 20),
			sign:   uint16(r.IntN(2)) * 0x4000,
			dscale: int16(r.IntN(90) - 10),
			digits: digits,
		})
	}

	m := pgtype.NewMap()
	for _, in := range inputs {
		src := encodeBinaryNumericForTest(in.weight, in.sign, in.dscale, in.digits)
		var got pgtype.Numeric
		require.NoError(t, m.Scan(pgtype.NumericOID, pgtype.BinaryFormatCode, src, &got), "%+v", in)

		want := decodeBinaryNumericDigitByDigit(in.weight, in.sign, in.dscale, in.digits)
		require.Equal(t, want.Exp, got.Exp, "%+v", in)
		require.Zero(t, want.Int.Cmp(got.Int), "%+v: want %v, got %v", in, want.Int, got.Int)
	}
}

// A few bytes of binary numeric can describe a value with a very large scale.
// '1e131071'::numeric * 1.5 is sent by PostgreSQL as ten bytes (weight 32767, dscale 1),
// and scaling it one decimal digit at a time took about 0.3s of CPU per value. The other
// inputs here are not produced by PostgreSQL but could be sent by a hostile server.
func TestNumericBinaryDecodeLargeScale(t *testing.T) {
	ones := func(n int) []uint16 {
		digits := make([]uint16, n)
		for i := range digits {
			digits[i] = 9999
		}
		return digits
	}
	oneThenZeros := make([]uint16, 16383)
	oneThenZeros[0] = 1

	pow10 := func(n int64) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(n), nil) }
	tests := []struct {
		name    string
		weight  int16
		dscale  int16
		digits  []uint16
		wantInt *big.Int
		wantExp int32
	}{
		{
			name:    "1.5e131071 with dscale 1",
			weight:  32767,
			dscale:  1,
			digits:  []uint16{1500},
			wantInt: new(big.Int).Mul(big.NewInt(15), pow10(131071)),
			wantExp: -1,
		},
		{
			name:    "1.5e131071 with dscale 16383",
			weight:  32767,
			dscale:  16383,
			digits:  []uint16{1500},
			wantInt: new(big.Int).Mul(big.NewInt(15), pow10(131071+16382)),
			wantExp: -16383,
		},
		{
			name:    "65532 fractional digits truncated to dscale 1",
			weight:  -1,
			dscale:  1,
			digits:  ones(16383),
			wantInt: big.NewInt(9),
			wantExp: -1,
		},
		{
			name:    "65528 trailing zeros",
			weight:  16382,
			dscale:  0,
			digits:  oneThenZeros,
			wantInt: big.NewInt(1),
			wantExp: 65528,
		},
		{
			name:    "fractional digits far beyond the value",
			weight:  -32768,
			dscale:  1,
			digits:  []uint16{1},
			wantInt: big.NewInt(0),
			wantExp: -1,
		},
	}

	m := pgtype.NewMap()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := encodeBinaryNumericForTest(tt.weight, 0, tt.dscale, tt.digits)

			start := time.Now()
			var n pgtype.Numeric
			require.NoError(t, m.Scan(pgtype.NumericOID, pgtype.BinaryFormatCode, src, &n))
			elapsed := time.Since(start)

			require.Equal(t, tt.wantExp, n.Exp)
			require.Zero(t, tt.wantInt.Cmp(n.Int))
			// Digit-by-digit scaling took 300-500ms for each of these. The bound is loose so
			// slow or instrumented test runs do not fail it.
			require.Less(t, elapsed, 5*time.Second)
		})
	}
}
