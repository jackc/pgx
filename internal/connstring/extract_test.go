package connstring

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExtract(t *testing.T) {
	for _, tt := range []struct {
		input, remaining string
		values           map[string]string
	}{
		{"", "", nil},
		{"user=test password='a size=4' options=-c\\ size=7", "user=test password='a size=4' options=-c\\ size=7", nil},
		{"host=x size = '4'\tuser=test size=12", "host=x user=test ", map[string]string{"size": "12"}},
		{"size=42", "", map[string]string{"size": "42"}},
		{"size=''name='test val' user=x", "user=x", map[string]string{"size": "", "name": "test val"}},
		{"postgres://h1,h2/db?size=12", "postgres://h1,h2/db", map[string]string{"size": "12"}},
		{"postgres://h/db?size=7&name=a&", "postgres://h/db", map[string]string{"size": "7", "name": "a"}},
		{"postgres://me:secret?size=4@host/db?host=x", "postgres://me:secret?size=4@host/db?host=x", nil},
		{"postgres://[a?size=4]/db?size=2&password=size%3D3", "postgres://[a?size=4]/db?password=size%3D3", map[string]string{"size": "2"}},
		{"postgres://h?ssl=true&s%69ze=42&sslmode=prefer&name=abc", "postgres://h?ssl=true&sslmode=prefer", map[string]string{"size": "42", "name": "abc"}},
		{"postgresql:///db?size=3&user=%2B&s%69ze=%34&port=", "postgresql:///db?user=%2B&port=", map[string]string{"size": "4"}},
	} {
		t.Run(tt.input, func(t *testing.T) {
			got, rest, err := Extract(tt.input, []string{"size", "name"}, nil)
			require.NoError(t, err)
			require.Equal(t, tt.values, got)
			require.Equal(t, tt.remaining, rest)
		})
	}
}

func TestExtractErrors(t *testing.T) {
	keys := []string{"size"}
	for _, s := range []string{"size=1 size=secret", "postgres://h?s%69ze=secret"} {
		_, _, err := Extract(s, keys, []string{})
		require.ErrorContains(t, err, "ConnStringAllowedKeys")
		require.NotContains(t, err.Error(), "secret")
	}
	for _, s := range []string{
		"size=1 password='secret", "size=secret\x00 size=2", "postgres://h?size=secret%00&size=2",
		"postgres://h?secret%zz=1&size=2", "size=1 postgres://secret/x", "postgres://h?size=/&size=1&user=secret@h",
	} {
		_, _, err := Extract(s, keys, nil)
		require.EqualError(t, err, "invalid connection string syntax")
	}
}
