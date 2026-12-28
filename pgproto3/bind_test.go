package pgproto3_test

import (
	"encoding/json"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

// https://github.com/jackc/pgx/issues/2519
func TestBindDecodeNegativeParameterLength(t *testing.T) {
	t.Parallel()

	// Craft a Bind message with a negative parameter length that is not -1.
	// This should return an error, not panic.
	//
	// Message layout:
	//   - destination portal: "" (1 byte null terminator)
	//   - prepared statement: "" (1 byte null terminator)
	//   - parameter format code count: 0 (2 bytes)
	//   - parameter count: 1 (2 bytes)
	//   - parameter 0 length: -2 (4 bytes, 0xFFFFFFFE)
	src := []byte{
		0,    // destination portal null terminator
		0,    // prepared statement null terminator
		0, 0, // parameter format code count = 0
		0, 1, // parameter count = 1
		0xFF, 0xFF, 0xFF, 0xFE, // parameter length = -2
	}

	var bind pgproto3.Bind
	err := bind.Decode(src)
	require.Error(t, err, "Bind.Decode should reject negative parameter length other than -1")
}

func TestBindBiggerThanMaxMessageBodyLen(t *testing.T) {
	t.Parallel()
	skipIfRaceEnabled(t)

	// Maximum allowed size.
	_, err := (&pgproto3.Bind{Parameters: [][]byte{make([]byte, pgproto3.MaxMessageBodyLen-16)}}).Encode(nil)
	require.NoError(t, err)

	// 1 byte too big
	_, err = (&pgproto3.Bind{Parameters: [][]byte{make([]byte, pgproto3.MaxMessageBodyLen-15)}}).Encode(nil)
	require.Error(t, err)
}

func TestBindDecodeRejectsMismatchedParameterFormatCodes(t *testing.T) {
	t.Parallel()

	// Bind message with 2 parameter format codes and 3 parameters.
	// The protocol only allows 0, 1, or parameterCount format codes.
	src := []byte{
		0,    // destination portal null terminator
		0,    // prepared statement null terminator
		0, 2, // parameter format code count = 2
		0, 0, // format code 0 = text
		0, 0, // format code 1 = text
		0, 3, // parameter count = 3
		0, 0, 0, 1, 'a', // parameter 0
		0, 0, 0, 1, 'b', // parameter 1
		0, 0, 0, 1, 'c', // parameter 2
		0, 0, // result format code count = 0
	}

	var bind pgproto3.Bind
	err := bind.Decode(src)
	require.Error(t, err, "Bind.Decode should reject a format code count that is not 0, 1, or parameter count")
}

func TestBindMarshalJSONOutOfRangeFormatCodes(t *testing.T) {
	t.Parallel()

	bind := pgproto3.Bind{
		ParameterFormatCodes: []int16{0, 0},
		Parameters:           [][]byte{[]byte("a"), []byte("b"), []byte("c")},
	}
	_, err := json.Marshal(bind)
	require.Error(t, err, "Bind.MarshalJSON should return an error instead of panicking")
}
