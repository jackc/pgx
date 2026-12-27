package pgtype

import (
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"slices"
)

type UUIDScanner interface {
	ScanUUID(v UUID) error
}

type UUIDValuer interface {
	UUIDValue() (UUID, error)
}

type UUID struct {
	Bytes [16]byte
	Valid bool
}

// ScanUUID implements the [UUIDScanner] interface.
func (b *UUID) ScanUUID(v UUID) error {
	*b = v
	return nil
}

// UUIDValue implements the [UUIDValuer] interface.
func (b UUID) UUIDValue() (UUID, error) {
	return b, nil
}

const uuidHexDigits = "0123456789abcdef"

var (
	uuidHexDecodeTable = makeUUIDHexDecodeTable()
	uuid36Offsets      = [16]uint8{0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34}
)

func makeUUIDHexDecodeTable() [256]byte {
	var t [256]byte
	for i := range t {
		t[i] = 0xff
	}
	for c := byte('0'); c <= '9'; c++ {
		t[c] = c - '0'
	}
	for c := byte('a'); c <= 'f'; c++ {
		t[c] = c - 'a' + 10
	}
	for c := byte('A'); c <= 'F'; c++ {
		t[c] = c - 'A' + 10
	}
	return t
}

func decodeUUID36[T ~string | ~[]byte](src T) (dst [16]byte, err error) {
	_ = src[35]
	var bad byte
	for i, off := range uuid36Offsets {
		hi := uuidHexDecodeTable[src[off]]
		lo := uuidHexDecodeTable[src[off+1]]
		bad |= hi | lo
		dst[i] = (hi << 4) | lo
	}
	if bad&0xf0 != 0 {
		for _, off := range uuid36Offsets {
			if uuidHexDecodeTable[src[off]] == 0xff {
				return [16]byte{}, hex.InvalidByteError(src[off])
			}
			if uuidHexDecodeTable[src[off+1]] == 0xff {
				return [16]byte{}, hex.InvalidByteError(src[off+1])
			}
		}
	}
	return dst, nil
}

func decodeUUID32[T ~string | ~[]byte](src T) (dst [16]byte, err error) {
	_ = src[31]
	var bad byte
	for i := range 16 {
		hi := uuidHexDecodeTable[src[2*i]]
		lo := uuidHexDecodeTable[src[2*i+1]]
		bad |= hi | lo
		dst[i] = (hi << 4) | lo
	}
	if bad&0xf0 != 0 {
		for i := range 32 {
			if uuidHexDecodeTable[src[i]] == 0xff {
				return [16]byte{}, hex.InvalidByteError(src[i])
			}
		}
	}
	return dst, nil
}

// parseUUID converts a UUID in standard 36-byte hyphenated form or 32-byte
// compact hex form to a byte array without allocating.
func parseUUID[T ~string | ~[]byte](src T) (dst [16]byte, err error) {
	switch len(src) {
	case 36:
		if src[8] != '-' || src[13] != '-' || src[18] != '-' || src[23] != '-' {
			return dst, fmt.Errorf("cannot parse UUID %v", string(src))
		}
		return decodeUUID36(src)
	case 32:
		return decodeUUID32(src)
	default:
		return dst, fmt.Errorf("cannot parse UUID %v", string(src))
	}
}

func formatUUID(dst, src []byte) {
	_ = dst[35]
	_ = src[15]
	dst[0] = uuidHexDigits[src[0]>>4]
	dst[1] = uuidHexDigits[src[0]&0x0f]
	dst[2] = uuidHexDigits[src[1]>>4]
	dst[3] = uuidHexDigits[src[1]&0x0f]
	dst[4] = uuidHexDigits[src[2]>>4]
	dst[5] = uuidHexDigits[src[2]&0x0f]
	dst[6] = uuidHexDigits[src[3]>>4]
	dst[7] = uuidHexDigits[src[3]&0x0f]
	dst[8] = '-'
	dst[9] = uuidHexDigits[src[4]>>4]
	dst[10] = uuidHexDigits[src[4]&0x0f]
	dst[11] = uuidHexDigits[src[5]>>4]
	dst[12] = uuidHexDigits[src[5]&0x0f]
	dst[13] = '-'
	dst[14] = uuidHexDigits[src[6]>>4]
	dst[15] = uuidHexDigits[src[6]&0x0f]
	dst[16] = uuidHexDigits[src[7]>>4]
	dst[17] = uuidHexDigits[src[7]&0x0f]
	dst[18] = '-'
	dst[19] = uuidHexDigits[src[8]>>4]
	dst[20] = uuidHexDigits[src[8]&0x0f]
	dst[21] = uuidHexDigits[src[9]>>4]
	dst[22] = uuidHexDigits[src[9]&0x0f]
	dst[23] = '-'
	dst[24] = uuidHexDigits[src[10]>>4]
	dst[25] = uuidHexDigits[src[10]&0x0f]
	dst[26] = uuidHexDigits[src[11]>>4]
	dst[27] = uuidHexDigits[src[11]&0x0f]
	dst[28] = uuidHexDigits[src[12]>>4]
	dst[29] = uuidHexDigits[src[12]&0x0f]
	dst[30] = uuidHexDigits[src[13]>>4]
	dst[31] = uuidHexDigits[src[13]&0x0f]
	dst[32] = uuidHexDigits[src[14]>>4]
	dst[33] = uuidHexDigits[src[14]&0x0f]
	dst[34] = uuidHexDigits[src[15]>>4]
	dst[35] = uuidHexDigits[src[15]&0x0f]
}

// encodeUUID converts a uuid byte array to UUID standard string form.
func encodeUUID(src [16]byte) string {
	var buf [36]byte
	formatUUID(buf[:], src[:])
	return string(buf[:])
}

func appendUUID(buf []byte, src [16]byte) []byte {
	pos := len(buf)
	buf = slices.Grow(buf, 36)[:pos+36]
	formatUUID(buf[pos:], src[:])
	return buf
}

// Scan implements the [database/sql.Scanner] interface.
func (dst *UUID) Scan(src any) error {
	if src == nil {
		*dst = UUID{}
		return nil
	}

	if src, ok := src.(string); ok {
		buf, err := parseUUID(src)
		if err != nil {
			return err
		}
		*dst = UUID{Bytes: buf, Valid: true}
		return nil
	}

	return fmt.Errorf("cannot scan %T", src)
}

// Value implements the [database/sql/driver.Valuer] interface.
func (src UUID) Value() (driver.Value, error) {
	if !src.Valid {
		return nil, nil
	}

	return encodeUUID(src.Bytes), nil
}

func (src UUID) String() string {
	if !src.Valid {
		return ""
	}

	return encodeUUID(src.Bytes)
}

// MarshalJSON implements the [encoding/json.Marshaler] interface.
func (src UUID) MarshalJSON() ([]byte, error) {
	if !src.Valid {
		return []byte("null"), nil
	}

	out := make([]byte, 38)
	out[0] = '"'
	formatUUID(out[1:37], src.Bytes[:])
	out[37] = '"'
	return out, nil
}

// UnmarshalJSON implements the [encoding/json.Unmarshaler] interface.
func (dst *UUID) UnmarshalJSON(src []byte) error {
	if len(src) == 4 && string(src) == "null" {
		*dst = UUID{}
		return nil
	}
	if len(src) != 38 {
		return fmt.Errorf("invalid length for UUID: %v", len(src))
	}
	buf, err := parseUUID(src[1 : len(src)-1])
	if err != nil {
		return err
	}
	*dst = UUID{Bytes: buf, Valid: true}
	return nil
}

type UUIDCodec struct{}

func (UUIDCodec) FormatSupported(format int16) bool {
	return format == TextFormatCode || format == BinaryFormatCode
}

func (UUIDCodec) PreferredFormat() int16 {
	return BinaryFormatCode
}

func (UUIDCodec) PlanEncode(m *Map, oid uint32, format int16, value any) EncodePlan {
	if _, ok := value.(UUIDValuer); !ok {
		return nil
	}

	switch format {
	case BinaryFormatCode:
		return encodePlanUUIDCodecBinaryUUIDValuer{}
	case TextFormatCode:
		return encodePlanUUIDCodecTextUUIDValuer{}
	}

	return nil
}

type encodePlanUUIDCodecBinaryUUIDValuer struct{}

func (encodePlanUUIDCodecBinaryUUIDValuer) Encode(value any, buf []byte) (newBuf []byte, err error) {
	uuid, err := value.(UUIDValuer).UUIDValue()
	if err != nil {
		return nil, err
	}

	if !uuid.Valid {
		return nil, nil
	}

	return append(buf, uuid.Bytes[:]...), nil
}

type encodePlanUUIDCodecTextUUIDValuer struct{}

func (encodePlanUUIDCodecTextUUIDValuer) Encode(value any, buf []byte) (newBuf []byte, err error) {
	uuid, err := value.(UUIDValuer).UUIDValue()
	if err != nil {
		return nil, err
	}

	if !uuid.Valid {
		return nil, nil
	}

	return appendUUID(buf, uuid.Bytes), nil
}

func (UUIDCodec) PlanScan(m *Map, oid uint32, format int16, target any) ScanPlan {
	switch format {
	case BinaryFormatCode:
		switch target.(type) {
		case UUIDScanner:
			return scanPlanBinaryUUIDToUUIDScanner{}
		case TextScanner:
			return scanPlanBinaryUUIDToTextScanner{}
		}
	case TextFormatCode:
		if _, ok := target.(UUIDScanner); ok {
			return scanPlanTextAnyToUUIDScanner{}
		}
	}

	return nil
}

type scanPlanBinaryUUIDToUUIDScanner struct{}

func (scanPlanBinaryUUIDToUUIDScanner) Scan(src []byte, dst any) error {
	scanner := dst.(UUIDScanner)

	if src == nil {
		return scanner.ScanUUID(UUID{})
	}

	if len(src) != 16 {
		return fmt.Errorf("invalid length for UUID: %v", len(src))
	}

	uuid := UUID{Valid: true}
	copy(uuid.Bytes[:], src)

	return scanner.ScanUUID(uuid)
}

type scanPlanBinaryUUIDToTextScanner struct{}

func (scanPlanBinaryUUIDToTextScanner) Scan(src []byte, dst any) error {
	scanner := dst.(TextScanner)

	if src == nil {
		return scanner.ScanText(Text{})
	}

	if len(src) != 16 {
		return fmt.Errorf("invalid length for UUID: %v", len(src))
	}

	var buf [36]byte
	formatUUID(buf[:], src)

	return scanner.ScanText(Text{String: string(buf[:]), Valid: true})
}

type scanPlanTextAnyToUUIDScanner struct{}

func (scanPlanTextAnyToUUIDScanner) Scan(src []byte, dst any) error {
	scanner := dst.(UUIDScanner)

	if src == nil {
		return scanner.ScanUUID(UUID{})
	}

	buf, err := parseUUID(src)
	if err != nil {
		return err
	}

	return scanner.ScanUUID(UUID{Bytes: buf, Valid: true})
}

func (c UUIDCodec) DecodeDatabaseSQLValue(m *Map, oid uint32, format int16, src []byte) (driver.Value, error) {
	if src == nil {
		return nil, nil
	}

	var uuid UUID
	err := codecScan(c, m, oid, format, src, &uuid)
	if err != nil {
		return nil, err
	}

	return encodeUUID(uuid.Bytes), nil
}

func (c UUIDCodec) DecodeValue(m *Map, oid uint32, format int16, src []byte) (any, error) {
	if src == nil {
		return nil, nil
	}

	var uuid UUID
	err := codecScan(c, m, oid, format, src, &uuid)
	if err != nil {
		return nil, err
	}
	return uuid.Bytes, nil
}
