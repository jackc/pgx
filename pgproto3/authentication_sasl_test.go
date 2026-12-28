package pgproto3_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

func TestAuthenticationSASLDecodeInvalidWire(t *testing.T) {
	t.Parallel()

	t.Run("unterminated trailing byte", func(t *testing.T) {
		// AuthTypeSASL, "PLAIN\0", then an unterminated byte 'X'.
		src := []byte{0, 0, 0, 10, 'P', 'L', 'A', 'I', 'N', 0, 'X'}
		var msg pgproto3.AuthenticationSASL
		require.Error(t, msg.Decode(src))
	})

	t.Run("missing list terminator", func(t *testing.T) {
		// AuthTypeSASL, "PLAIN\0" without the final empty-string terminator.
		src := []byte{0, 0, 0, 10, 'P', 'L', 'A', 'I', 'N', 0}
		var msg pgproto3.AuthenticationSASL
		require.Error(t, msg.Decode(src))
	})

	t.Run("trailing data after terminator", func(t *testing.T) {
		// AuthTypeSASL, "A\0", terminator "\0", then trailing "B\0\0".
		src := []byte{0, 0, 0, 10, 'A', 0, 0, 'B', 0, 0}
		var msg pgproto3.AuthenticationSASL
		require.Error(t, msg.Decode(src))
	})

	t.Run("valid list", func(t *testing.T) {
		src := []byte{0, 0, 0, 10, 'P', 'L', 'A', 'I', 'N', 0, 0}
		var msg pgproto3.AuthenticationSASL
		require.NoError(t, msg.Decode(src))
		require.Equal(t, []string{"PLAIN"}, msg.AuthMechanisms)
	})
}
