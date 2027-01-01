package pgtype

import (
	"bytes"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/internal/pgio"
)

// PostgreSQL internal numeric storage uses 16-bit "digits" with base of 10,000
const nbase = 10_000

// Numeric's binary representation stores the exponent through a base-10,000
// weight and an int16 dscale. These are also the largest exponents that can be
// safely materialized by the text encoders.
const (
	minNumericExponent = -math.MaxInt16
	maxNumericExponent = math.MaxInt16*4 + 3
)

const (
	pgNumericNegSign = 0x4000

	pgNumericNaN     = 0x00000000c0000000
	pgNumericNaNSign = 0xc000

	pgNumericPosInf     = 0x00000000d0000000
	pgNumericPosInfSign = 0xd000

	pgNumericNegInf     = 0x00000000f0000000
	pgNumericNegInfSign = 0xf000
)

var (
	big1    *big.Int = big.NewInt(1)
	big10   *big.Int = big.NewInt(10)
	big100  *big.Int = big.NewInt(100)
	big1000 *big.Int = big.NewInt(1000)
)

var (
	bigNBase   *big.Int = big.NewInt(nbase)
	bigNBaseX2 *big.Int = big.NewInt(nbase * nbase)
	bigNBaseX3 *big.Int = big.NewInt(nbase * nbase * nbase)
	bigNBaseX4 *big.Int = big.NewInt(nbase * nbase * nbase * nbase)
)

type NumericScanner interface {
	ScanNumeric(v Numeric) error
}

type NumericValuer interface {
	NumericValue() (Numeric, error)
}

type Numeric struct {
	Int              *big.Int
	Exp              int32
	NaN              bool
	InfinityModifier InfinityModifier
	Valid            bool
}

// ScanNumeric implements the [NumericScanner] interface.
func (n *Numeric) ScanNumeric(v Numeric) error {
	*n = v
	return nil
}

// NumericValue implements the [NumericValuer] interface.
func (n Numeric) NumericValue() (Numeric, error) {
	return n, nil
}

// Float64Value implements the [Float64Valuer] interface.
func (n Numeric) Float64Value() (Float8, error) {
	switch {
	case !n.Valid:
		return Float8{}, nil
	case n.NaN:
		return Float8{Float64: math.NaN(), Valid: true}, nil
	case n.InfinityModifier == Infinity:
		return Float8{Float64: math.Inf(1), Valid: true}, nil
	case n.InfinityModifier == NegativeInfinity:
		return Float8{Float64: math.Inf(-1), Valid: true}, nil
	}

	buf := make([]byte, 0, 32)

	if n.Int == nil {
		buf = append(buf, '0')
	} else {
		buf = append(buf, n.Int.String()...)
	}
	buf = append(buf, 'e')
	buf = strconv.AppendInt(buf, int64(n.Exp), 10)

	f, err := strconv.ParseFloat(string(buf), 64)
	if err != nil {
		return Float8{}, err
	}

	return Float8{Float64: f, Valid: true}, nil
}

// ScanInt64 implements the [Int64Scanner] interface.
func (n *Numeric) ScanInt64(v Int8) error {
	if !v.Valid {
		*n = Numeric{}
		return nil
	}

	*n = Numeric{Int: big.NewInt(v.Int64), Valid: true}
	return nil
}

// Int64Value implements the [Int64Valuer] interface.
func (n Numeric) Int64Value() (Int8, error) {
	if !n.Valid {
		return Int8{}, nil
	}

	bi, err := n.toBigInt()
	if err != nil {
		return Int8{}, err
	}

	if !bi.IsInt64() {
		return Int8{}, fmt.Errorf("cannot convert %v to int64", n)
	}

	return Int8{Int64: bi.Int64(), Valid: true}, nil
}

func (n *Numeric) ScanScientific(src string) error {
	if !strings.ContainsAny(src, "eE") {
		return scanPlanTextAnyToNumericScanner{}.Scan([]byte(src), n)
	}

	num, exp, err := parseScientificNumericString(src)
	if err != nil {
		return err
	}

	*n = Numeric{Int: num, Exp: exp, Valid: true}

	return nil
}

func parseScientificNumericString(str string) (n *big.Int, exp int32, err error) {
	idx := strings.IndexAny(str, "eE")
	if idx == -1 {
		return parseNumericString(str)
	}

	mantissa := str[:idx]
	scientificExp, err := strconv.ParseInt(str[idx+1:], 10, 32)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return nil, 0, fmt.Errorf("%s exponent out of range", str)
		}
		return nil, 0, fmt.Errorf("%s is not a number", str)
	}

	num, mantissaExp, err := parseNumericString(mantissa)
	if err != nil {
		return nil, 0, fmt.Errorf("%s is not a number", str)
	}

	combinedExp := int64(mantissaExp) + scientificExp
	if combinedExp < minNumericExponent || combinedExp > maxNumericExponent {
		return nil, 0, fmt.Errorf("%s exponent out of range", str)
	}

	return num, int32(combinedExp), nil
}

func (n *Numeric) toBigInt() (*big.Int, error) {
	if n.NaN {
		return nil, fmt.Errorf("cannot convert NaN to integer")
	} else if n.InfinityModifier != Finite {
		return nil, fmt.Errorf("cannot convert %v to integer", n.InfinityModifier)
	}

	if n.Int == nil {
		return big.NewInt(0), nil
	}

	if n.Exp == 0 {
		return n.Int, nil
	}

	num := &big.Int{}
	num.Set(n.Int)
	if n.Exp > 0 {
		mul := &big.Int{}
		mul.Exp(big10, big.NewInt(int64(n.Exp)), nil)
		num.Mul(num, mul)
		return num, nil
	}

	div := &big.Int{}
	div.Exp(big10, big.NewInt(int64(-n.Exp)), nil)
	remainder := &big.Int{}
	num.DivMod(num, div, remainder)
	if remainder.Sign() != 0 {
		return nil, fmt.Errorf("cannot convert %v to integer", n)
	}
	return num, nil
}

func parseNumericString(str string) (n *big.Int, exp int32, err error) {
	// Keep str intact so errors report what the caller actually passed in.
	digits := str
	idx := strings.IndexByte(digits, '.')

	if idx == -1 {
		for len(digits) > 1 && digits[len(digits)-1] == '0' && digits[len(digits)-2] != '-' {
			digits = digits[:len(digits)-1]
			exp++
		}
	} else {
		exp = int32(-(len(digits) - idx - 1))
		digits = digits[:idx] + digits[idx+1:]
	}

	accum := &big.Int{}
	if _, ok := accum.SetString(digits, 10); !ok {
		return nil, 0, fmt.Errorf("%s is not a number", str)
	}

	return accum, exp, nil
}

// nbaseDigitsToInt64 reads up to 4 nbase digits and packs them into an int64.
// It stops early at digitsLeft or at the end of r, whichever comes first.
func nbaseDigitsToInt64(r *pgio.Reader, digitsLeft int) (accum int64, digitsRead int) {
	digits := min(digitsLeft, r.Remaining()/2, 4)

	for i := range digits {
		if i > 0 {
			accum *= nbase
		}
		accum += int64(r.Uint16())
	}

	return accum, digits
}

// smallBigPow10 holds 10**0 through 10**19, the powers that fit in a uint64.
var smallBigPow10 = func() []*big.Int {
	pows := make([]*big.Int, 20)
	p := uint64(1)
	for i := range pows {
		pows[i] = new(big.Int).SetUint64(p)
		p *= 10
	}
	return pows
}()

// bigPow10 returns 10**n. n must not be negative. The result may be shared, so it must
// only be read, never modified.
func bigPow10(n int) *big.Int {
	if n < len(smallBigPow10) {
		return smallBigPow10[n]
	}
	return new(big.Int).Exp(big10, big.NewInt(int64(n)), nil)
}

// trimTrailingDecimalZeros divides x, which must be positive, by the largest power of ten
// that divides it, and returns that power.
//
// Removing the zeros one division at a time is quadratic in the length of x. Instead, the
// count of zeros is found bit by bit from the most significant end, so it takes about
// log2(count) divisions.
func trimTrailingDecimalZeros(x *big.Int) int {
	if x.IsUint64() {
		u := x.Uint64()
		n := 0
		for u%10 == 0 {
			u /= 10
			n++
		}
		x.SetUint64(u)
		return n
	}

	// 10**k has k factors of 2, so x has at most TrailingZeroBits trailing decimal zeros.
	maxZeros := int(x.TrailingZeroBits())
	if maxZeros == 0 {
		return 0
	}

	// pows[i] is 10**(1<<i), for every 1<<i that does not exceed maxZeros.
	pows := []*big.Int{big10}
	for 1<<len(pows) <= maxZeros {
		k := 1 << len(pows)
		if k < len(smallBigPow10) {
			pows = append(pows, smallBigPow10[k])
		} else {
			last := pows[len(pows)-1]
			pows = append(pows, new(big.Int).Mul(last, last))
		}
	}

	// x is divisible by 10**k exactly when k is at most its count of trailing zeros, so
	// trying each power from largest to smallest builds that count one bit at a time.
	n := 0
	quo := &big.Int{}
	rem := &big.Int{}
	for i := len(pows) - 1; i >= 0; i-- {
		quo.QuoRem(x, pows[i], rem)
		if rem.Sign() == 0 {
			x.Set(quo)
			n += 1 << i
		}
	}

	return n
}

// Scan implements the [database/sql.Scanner] interface.
func (n *Numeric) Scan(src any) error {
	if src == nil {
		*n = Numeric{}
		return nil
	}

	if src, ok := src.(string); ok {
		return scanPlanTextAnyToNumericScanner{}.Scan([]byte(src), n)
	}

	return fmt.Errorf("cannot scan %T", src)
}

// Value implements the [database/sql/driver.Valuer] interface.
func (n Numeric) Value() (driver.Value, error) {
	if !n.Valid {
		return nil, nil
	}

	buf, err := NumericCodec{}.PlanEncode(nil, 0, TextFormatCode, n).Encode(n, nil)
	if err != nil {
		return nil, err
	}
	return string(buf), err
}

// MarshalJSON implements the [encoding/json.Marshaler] interface.
func (n Numeric) MarshalJSON() ([]byte, error) {
	if !n.Valid {
		return []byte("null"), nil
	}

	switch {
	case n.NaN:
		return []byte(`"NaN"`), nil
	case n.InfinityModifier == Infinity:
		return []byte(`"Infinity"`), nil
	case n.InfinityModifier == NegativeInfinity:
		return []byte(`"-Infinity"`), nil
	}

	return n.numberTextBytes(), nil
}

// UnmarshalJSON implements the [encoding/json.Unmarshaler] interface.
func (n *Numeric) UnmarshalJSON(src []byte) error {
	if bytes.Equal(src, []byte(`null`)) {
		*n = Numeric{}
		return nil
	}
	if bytes.Equal(src, []byte(`"NaN"`)) {
		*n = Numeric{NaN: true, Valid: true}
		return nil
	}
	if bytes.Equal(src, []byte(`"Infinity"`)) {
		*n = Numeric{InfinityModifier: Infinity, Valid: true}
		return nil
	}
	if bytes.Equal(src, []byte(`"-Infinity"`)) {
		*n = Numeric{InfinityModifier: NegativeInfinity, Valid: true}
		return nil
	}
	// JSON numbers may use scientific notation even when the producer did not
	// write it that way: encoding/json emits 1e+21 for float64(1e21).
	return n.ScanScientific(string(src))
}

// numberString returns a string of the number. undefined if NaN, infinite, or NULL
func (n Numeric) numberTextBytes() []byte {
	if n.Int == nil {
		return []byte("0")
	}

	intStr := n.Int.String()

	buf := &bytes.Buffer{}

	if len(intStr) > 0 && intStr[:1] == "-" {
		intStr = intStr[1:]
		buf.WriteByte('-')
	}

	exp := int(n.Exp)
	switch {
	case exp > 0:
		buf.WriteString(intStr)
		for range exp {
			buf.WriteByte('0')
		}
	case exp < 0:
		if len(intStr) <= -exp {
			buf.WriteString("0.")
			leadingZeros := -exp - len(intStr)
			for range leadingZeros {
				buf.WriteByte('0')
			}
			buf.WriteString(intStr)
		} else if len(intStr) > -exp {
			dpPos := len(intStr) + exp
			buf.WriteString(intStr[:dpPos])
			buf.WriteByte('.')
			buf.WriteString(intStr[dpPos:])
		}
	default:
		buf.WriteString(intStr)
	}

	return buf.Bytes()
}

type NumericCodec struct{}

func (NumericCodec) FormatSupported(format int16) bool {
	return format == TextFormatCode || format == BinaryFormatCode
}

func (NumericCodec) PreferredFormat() int16 {
	return BinaryFormatCode
}

func (NumericCodec) PlanEncode(m *Map, oid uint32, format int16, value any) EncodePlan {
	switch format {
	case BinaryFormatCode:
		switch value.(type) {
		case NumericValuer:
			return encodePlanNumericCodecBinaryNumericValuer{}
		case Float64Valuer:
			return encodePlanNumericCodecBinaryFloat64Valuer{}
		case Int64Valuer:
			return encodePlanNumericCodecBinaryInt64Valuer{}
		}
	case TextFormatCode:
		switch value.(type) {
		case NumericValuer:
			return encodePlanNumericCodecTextNumericValuer{}
		case Float64Valuer:
			return encodePlanNumericCodecTextFloat64Valuer{}
		case Int64Valuer:
			return encodePlanNumericCodecTextInt64Valuer{}
		}
	}

	return nil
}

type encodePlanNumericCodecBinaryNumericValuer struct{}

func (encodePlanNumericCodecBinaryNumericValuer) Encode(value any, buf []byte) (newBuf []byte, err error) {
	n, err := value.(NumericValuer).NumericValue()
	if err != nil {
		return nil, err
	}

	return encodeNumericBinary(n, buf)
}

type encodePlanNumericCodecBinaryFloat64Valuer struct{}

func (encodePlanNumericCodecBinaryFloat64Valuer) Encode(value any, buf []byte) (newBuf []byte, err error) {
	n, err := value.(Float64Valuer).Float64Value()
	if err != nil {
		return nil, err
	}

	if !n.Valid {
		return nil, nil
	}

	switch {
	case math.IsNaN(n.Float64):
		return encodeNumericBinary(Numeric{NaN: true, Valid: true}, buf)
	case math.IsInf(n.Float64, 1):
		return encodeNumericBinary(Numeric{InfinityModifier: Infinity, Valid: true}, buf)
	case math.IsInf(n.Float64, -1):
		return encodeNumericBinary(Numeric{InfinityModifier: NegativeInfinity, Valid: true}, buf)
	}
	num, exp, err := parseNumericString(strconv.FormatFloat(n.Float64, 'f', -1, 64))
	if err != nil {
		return nil, err
	}

	return encodeNumericBinary(Numeric{Int: num, Exp: exp, Valid: true}, buf)
}

type encodePlanNumericCodecBinaryInt64Valuer struct{}

func (encodePlanNumericCodecBinaryInt64Valuer) Encode(value any, buf []byte) (newBuf []byte, err error) {
	n, err := value.(Int64Valuer).Int64Value()
	if err != nil {
		return nil, err
	}

	if !n.Valid {
		return nil, nil
	}

	return encodeNumericBinary(Numeric{Int: big.NewInt(n.Int64), Valid: true}, buf)
}

func encodeNumericBinary(n Numeric, buf []byte) (newBuf []byte, err error) {
	if !n.Valid {
		return nil, nil
	}

	switch {
	case n.NaN:
		buf = pgio.AppendUint64(buf, pgNumericNaN)
		return buf, nil
	case n.InfinityModifier == Infinity:
		buf = pgio.AppendUint64(buf, pgNumericPosInf)
		return buf, nil
	case n.InfinityModifier == NegativeInfinity:
		buf = pgio.AppendUint64(buf, pgNumericNegInf)
		return buf, nil
	}

	var sign int16
	if n.Int != nil && n.Int.Sign() < 0 {
		sign = 16384
	}

	// The binary format stores ndigits as uint16 and weight and dscale as int16,
	// so values that do not fit must be rejected rather than silently truncated.
	// Exp maps directly onto dscale, so check it before doing any big.Int work: a very
	// negative exponent would otherwise build an enormous divisor below.
	if n.Exp < -math.MaxInt16 {
		return nil, fmt.Errorf("cannot encode numeric: exponent %d is out of range", n.Exp)
	}

	absInt := &big.Int{}
	wholePart := &big.Int{}
	fracPart := &big.Int{}
	remainder := &big.Int{}
	if n.Int != nil {
		absInt.Abs(n.Int)
	}

	// Normalize absInt and exp to where exp is always a multiple of 4. This makes
	// converting to 16-bit base 10,000 digits easier.
	var exp int32
	switch n.Exp % 4 {
	case 1, -3:
		exp = n.Exp - 1
		absInt.Mul(absInt, big10)
	case 2, -2:
		exp = n.Exp - 2
		absInt.Mul(absInt, big100)
	case 3, -1:
		exp = n.Exp - 3
		absInt.Mul(absInt, big1000)
	default:
		exp = n.Exp
	}

	if exp < 0 {
		divisor := &big.Int{}
		divisor.Exp(big10, big.NewInt(-int64(exp)), nil)
		wholePart.DivMod(absInt, divisor, fracPart)
		fracPart.Add(fracPart, divisor)
	} else {
		wholePart = absInt
	}

	var wholeDigits, fracDigits []int16

	for wholePart.Sign() != 0 {
		wholePart.DivMod(wholePart, bigNBase, remainder)
		wholeDigits = append(wholeDigits, int16(remainder.Int64()))
	}

	if fracPart.Sign() != 0 {
		for fracPart.Cmp(big1) != 0 {
			fracPart.DivMod(fracPart, bigNBase, remainder)
			fracDigits = append(fracDigits, int16(remainder.Int64()))
		}
	}

	ndigits := len(wholeDigits) + len(fracDigits)
	if ndigits > math.MaxUint16 {
		return nil, fmt.Errorf("cannot encode numeric: %d digits is out of range", ndigits)
	}
	buf = pgio.AppendUint16(buf, uint16(ndigits))

	var weight int64
	if len(wholeDigits) > 0 {
		weight = int64(len(wholeDigits) - 1)
		if exp > 0 {
			weight += int64(exp) / 4
		}
	} else {
		weight = int64(exp)/4 - 1 + int64(len(fracDigits))
	}
	if weight > math.MaxInt16 || weight < math.MinInt16 {
		return nil, fmt.Errorf("cannot encode numeric: exponent %d is out of range", n.Exp)
	}
	buf = pgio.AppendInt16(buf, int16(weight))

	buf = pgio.AppendInt16(buf, sign)

	var dscale int16
	if n.Exp < 0 {
		dscale = int16(-n.Exp)
	}
	buf = pgio.AppendInt16(buf, dscale)

	for i := len(wholeDigits) - 1; i >= 0; i-- {
		buf = pgio.AppendInt16(buf, wholeDigits[i])
	}

	for i := len(fracDigits) - 1; i >= 0; i-- {
		buf = pgio.AppendInt16(buf, fracDigits[i])
	}

	return buf, nil
}

type encodePlanNumericCodecTextNumericValuer struct{}

func (encodePlanNumericCodecTextNumericValuer) Encode(value any, buf []byte) (newBuf []byte, err error) {
	n, err := value.(NumericValuer).NumericValue()
	if err != nil {
		return nil, err
	}

	return encodeNumericText(n, buf)
}

type encodePlanNumericCodecTextFloat64Valuer struct{}

func (encodePlanNumericCodecTextFloat64Valuer) Encode(value any, buf []byte) (newBuf []byte, err error) {
	n, err := value.(Float64Valuer).Float64Value()
	if err != nil {
		return nil, err
	}

	if !n.Valid {
		return nil, nil
	}

	switch {
	case math.IsNaN(n.Float64):
		buf = append(buf, "NaN"...)
	case math.IsInf(n.Float64, 1):
		buf = append(buf, "Infinity"...)
	case math.IsInf(n.Float64, -1):
		buf = append(buf, "-Infinity"...)
	default:
		buf = strconv.AppendFloat(buf, n.Float64, 'f', -1, 64)
	}
	return buf, nil
}

type encodePlanNumericCodecTextInt64Valuer struct{}

func (encodePlanNumericCodecTextInt64Valuer) Encode(value any, buf []byte) (newBuf []byte, err error) {
	n, err := value.(Int64Valuer).Int64Value()
	if err != nil {
		return nil, err
	}

	if !n.Valid {
		return nil, nil
	}

	buf = strconv.AppendInt(buf, n.Int64, 10)
	return buf, nil
}

func encodeNumericText(n Numeric, buf []byte) (newBuf []byte, err error) {
	if !n.Valid {
		return nil, nil
	}

	switch {
	case n.NaN:
		buf = append(buf, "NaN"...)
		return buf, nil
	case n.InfinityModifier == Infinity:
		buf = append(buf, "Infinity"...)
		return buf, nil
	case n.InfinityModifier == NegativeInfinity:
		buf = append(buf, "-Infinity"...)
		return buf, nil
	}

	buf = append(buf, n.numberTextBytes()...)

	return buf, nil
}

func (NumericCodec) PlanScan(m *Map, oid uint32, format int16, target any) ScanPlan {
	switch format {
	case BinaryFormatCode:
		switch target.(type) {
		case NumericScanner:
			return scanPlanBinaryNumericToNumericScanner{}
		case Float64Scanner:
			return scanPlanBinaryNumericToFloat64Scanner{}
		case Int64Scanner:
			return scanPlanBinaryNumericToInt64Scanner{}
		case TextScanner:
			return scanPlanBinaryNumericToTextScanner{}
		}
	case TextFormatCode:
		switch target.(type) {
		case NumericScanner:
			return scanPlanTextAnyToNumericScanner{}
		case Float64Scanner:
			return scanPlanTextAnyToFloat64Scanner{}
		case Int64Scanner:
			return scanPlanTextNumericToInt64Scanner{}
		}
	}

	return nil
}

type scanPlanBinaryNumericToNumericScanner struct{}

func (scanPlanBinaryNumericToNumericScanner) Scan(src []byte, dst any) error {
	scanner := dst.(NumericScanner)

	if src == nil {
		return scanner.ScanNumeric(Numeric{})
	}

	r := pgio.NewReader(src)

	ndigits := r.Uint16()
	weight := r.Int16()
	sign := r.Uint16()
	dscale := r.Int16()
	if err := r.Err(); err != nil {
		return fmt.Errorf("numeric incomplete: %w", err)
	}

	switch sign {
	case pgNumericNaNSign:
		return scanner.ScanNumeric(Numeric{NaN: true, Valid: true})
	case pgNumericPosInfSign:
		return scanner.ScanNumeric(Numeric{InfinityModifier: Infinity, Valid: true})
	case pgNumericNegInfSign:
		return scanner.ScanNumeric(Numeric{InfinityModifier: NegativeInfinity, Valid: true})
	}

	if ndigits == 0 {
		// Keep the display scale so 0.00 does not come back as 0, as for non-zero values.
		return scanner.ScanNumeric(Numeric{Int: big.NewInt(0), Exp: -int32(max(dscale, 0)), Valid: true})
	}

	if r.Remaining() < int(ndigits)*2 {
		return fmt.Errorf("numeric incomplete %v", src)
	}

	accum := &big.Int{}

	// int(ndigits) before the addition: ndigits is a uint16, so ndigits+3
	// would wrap for counts above 65532 and skip the loop entirely.
	for i := 0; i < (int(ndigits)+3)/4; i++ {
		int64accum, digitsRead := nbaseDigitsToInt64(r, int(ndigits)-i*4)

		if i > 0 {
			var mul *big.Int
			switch digitsRead {
			case 1:
				mul = bigNBase
			case 2:
				mul = bigNBaseX2
			case 3:
				mul = bigNBaseX3
			case 4:
				mul = bigNBaseX4
			default:
				return fmt.Errorf("invalid digitsRead: %d (this can't happen)", digitsRead)
			}
			accum.Mul(accum, mul)
		}

		accum.Add(accum, big.NewInt(int64accum))
	}

	if err := r.Finish(); err != nil {
		return fmt.Errorf("numeric: %w", err)
	}

	exp := (int32(weight) - int32(ndigits) + 1) * 4

	// Scale by a power of ten in one operation. Doing it one digit at a time is quadratic
	// in the length of the result, and a 10-byte value such as 1.5e131071 (weight 32767,
	// dscale 1) needs over 131,000 digits of scaling.
	if dscale > 0 {
		fracNBaseDigits := int(ndigits) - int(weight) - 1
		fracDecimalDigits := fracNBaseDigits * 4
		dscaleInt := int(dscale)

		if dscaleInt > fracDecimalDigits {
			multCount := dscaleInt - fracDecimalDigits
			accum.Mul(accum, bigPow10(multCount))
			exp -= int32(multCount)
		} else if dscaleInt < fracDecimalDigits {
			divCount := fracDecimalDigits - dscaleInt
			if divCount >= int(ndigits)*4 {
				// accum has at most ndigits*4 decimal digits, so the quotient is 0. Skip
				// building a power of ten that may be far larger than accum.
				accum.SetInt64(0)
			} else {
				accum.Quo(accum, bigPow10(divCount))
			}
			exp += int32(divCount)
		}
	}

	if exp >= 0 && accum.Sign() != 0 {
		exp += int32(trimTrailingDecimalZeros(accum))
	}

	if sign != 0 {
		accum.Neg(accum)
	}

	return scanner.ScanNumeric(Numeric{Int: accum, Exp: exp, Valid: true})
}

type scanPlanBinaryNumericToFloat64Scanner struct{}

func (scanPlanBinaryNumericToFloat64Scanner) Scan(src []byte, dst any) error {
	scanner := dst.(Float64Scanner)

	if src == nil {
		return scanner.ScanFloat64(Float8{})
	}

	var n Numeric

	err := scanPlanBinaryNumericToNumericScanner{}.Scan(src, &n)
	if err != nil {
		return err
	}

	f8, err := n.Float64Value()
	if err != nil {
		return err
	}

	return scanner.ScanFloat64(f8)
}

type scanPlanBinaryNumericToInt64Scanner struct{}

func (scanPlanBinaryNumericToInt64Scanner) Scan(src []byte, dst any) error {
	scanner := dst.(Int64Scanner)

	if src == nil {
		return scanner.ScanInt64(Int8{})
	}

	var n Numeric

	err := scanPlanBinaryNumericToNumericScanner{}.Scan(src, &n)
	if err != nil {
		return err
	}

	return scanNumericToInt64Scanner(&n, scanner)
}

// scanNumericToInt64Scanner scans n, which must be valid, into scanner. It returns an error if n is not a whole number in
// the range of int64.
func scanNumericToInt64Scanner(n *Numeric, scanner Int64Scanner) error {
	bigInt, err := n.toBigInt()
	if err != nil {
		return err
	}

	if !bigInt.IsInt64() {
		return fmt.Errorf("%v is out of range for int64", bigInt)
	}

	return scanner.ScanInt64(Int8{Int64: bigInt.Int64(), Valid: true})
}

type scanPlanBinaryNumericToTextScanner struct{}

func (scanPlanBinaryNumericToTextScanner) Scan(src []byte, dst any) error {
	scanner := dst.(TextScanner)

	if src == nil {
		return scanner.ScanText(Text{})
	}

	if s, ok := numericBinaryToText(src); ok {
		return scanner.ScanText(Text{String: s, Valid: true})
	}

	var n Numeric

	err := scanPlanBinaryNumericToNumericScanner{}.Scan(src, &n)
	if err != nil {
		return err
	}

	sbuf, err := encodeNumericText(n, nil)
	if err != nil {
		return err
	}

	return scanner.ScanText(Text{String: string(sbuf), Valid: true})
}

// parseNumericInfinityModifier parses the spellings PostgreSQL accepts for a
// numeric infinity: "inf" or "infinity" (case-insensitive) with an optional
// leading sign. It returns false if str is not an infinity spelling.
func parseNumericInfinityModifier(str string) (InfinityModifier, bool) {
	modifier := Infinity
	if len(str) > 0 && (str[0] == '+' || str[0] == '-') {
		if str[0] == '-' {
			modifier = NegativeInfinity
		}
		str = str[1:]
	}

	if strings.EqualFold(str, "inf") || strings.EqualFold(str, "infinity") {
		return modifier, true
	}

	return Finite, false
}

type scanPlanTextAnyToNumericScanner struct{}

func (scanPlanTextAnyToNumericScanner) Scan(src []byte, dst any) error {
	scanner := dst.(NumericScanner)

	if src == nil {
		return scanner.ScanNumeric(Numeric{})
	}

	// PostgreSQL accepts the special values case-insensitively. NaN does not
	// allow a sign, while the infinity values accept "inf" or "infinity" with
	// an optional sign.
	str := string(src)
	if strings.EqualFold(str, "NaN") {
		return scanner.ScanNumeric(Numeric{NaN: true, Valid: true})
	}

	if modifier, ok := parseNumericInfinityModifier(str); ok {
		return scanner.ScanNumeric(Numeric{InfinityModifier: modifier, Valid: true})
	}

	num, exp, err := parseNumericString(str)
	if err != nil {
		return err
	}

	return scanner.ScanNumeric(Numeric{Int: num, Exp: exp, Valid: true})
}

type scanPlanTextNumericToInt64Scanner struct{}

func (scanPlanTextNumericToInt64Scanner) Scan(src []byte, dst any) error {
	scanner := dst.(Int64Scanner)

	if src == nil {
		return scanner.ScanInt64(Int8{})
	}

	// Avoid the cost of a Numeric when there is no decimal point.
	if n, err := strconv.ParseInt(string(src), 10, 64); err == nil {
		return scanner.ScanInt64(Int8{Int64: n, Valid: true})
	}

	var n Numeric

	err := scanPlanTextAnyToNumericScanner{}.Scan(src, &n)
	if err != nil {
		return err
	}

	return scanNumericToInt64Scanner(&n, scanner)
}

// numericBinaryToText converts a finite numeric from the binary format to the text format without building a Numeric.
// ok is false for anything else, such as NaN, infinity or malformed input, which the caller must handle.
func numericBinaryToText(src []byte) (text string, ok bool) {
	r := pgio.NewReader(src)
	ndigits := int(r.Uint16())
	weight := int(r.Int16())
	sign := r.Uint16()
	dscale := int(r.Int16())
	digits := r.Bytes(ndigits * 2)
	if r.Finish() != nil || (sign != 0 && sign != pgNumericNegSign) || dscale < 0 {
		return "", false
	}

	// digit returns the i'th base 10,000 digit, most significant first. Digits that are not sent are zero.
	digit := func(i int) uint16 {
		if i < 0 || i >= ndigits {
			return 0
		}
		d, _ := pgio.Uint16Exact(digits[i*2 : i*2+2])
		return d
	}

	if ndigits == 0 {
		weight = -1 // zero has no integer digits, whatever its weight says
	} else if digit(0) == 0 {
		return "", false // PostgreSQL never sends leading zero digits
	}
	if dscale == 0 && ndigits > weight+1 {
		return "", false // fractional digits with no display scale
	}
	for i := range ndigits {
		if digit(i) >= nbase {
			return "", false
		}
	}
	appendPadded := func(buf []byte, d uint16) []byte {
		return append(buf, byte('0'+d/1000), byte('0'+d/100%10), byte('0'+d/10%10), byte('0'+d%10))
	}

	var stack [64]byte
	buf := append(stack[:0], '-')

	if weight < 0 {
		buf = append(buf, '0')
	} else {
		buf = strconv.AppendUint(buf, uint64(digit(0)), 10)
		for i := 1; i <= weight; i++ {
			buf = appendPadded(buf, digit(i))
		}
	}

	if dscale > 0 {
		buf = append(buf, '.')
		end := len(buf) + dscale
		for i := weight + 1; len(buf) < end; i++ {
			buf = appendPadded(buf, digit(i))
		}
		buf = buf[:end]
	}

	// Never return a negative zero.
	if sign == pgNumericNegSign && bytes.ContainsAny(buf, "123456789") {
		return string(buf), true
	}
	return string(buf[1:]), true
}

func (c NumericCodec) DecodeDatabaseSQLValue(m *Map, oid uint32, format int16, src []byte) (driver.Value, error) {
	if src == nil {
		return nil, nil
	}

	if format == TextFormatCode {
		return string(src), nil
	}

	if format == BinaryFormatCode {
		if s, ok := numericBinaryToText(src); ok {
			return s, nil
		}
	}

	var n Numeric
	err := codecScan(c, m, oid, format, src, &n)
	if err != nil {
		return nil, err
	}

	buf, err := m.Encode(oid, TextFormatCode, n, nil)
	if err != nil {
		return nil, err
	}
	return string(buf), nil
}

func (c NumericCodec) DecodeValue(m *Map, oid uint32, format int16, src []byte) (any, error) {
	if src == nil {
		return nil, nil
	}

	var n Numeric
	err := codecScan(c, m, oid, format, src, &n)
	if err != nil {
		return nil, err
	}
	return n, nil
}
