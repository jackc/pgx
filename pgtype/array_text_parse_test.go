package pgtype

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseUntypedTextArrayElements(t *testing.T) {
	for _, tt := range []struct {
		src      string
		elements []string
		quoted   []bool
	}{
		{`{a,"",NULL,"NULL"}`, []string{"a", "", "NULL", "NULL"}, []bool{false, true, false, true}},
		{`{"a \"b\" \\ c","\x\\","é,}\"ü",日本}`, []string{`a "b" \ c`, `x\`, `é,}"ü`, "日本"}, []bool{true, true, true, false}},
	} {
		got, err := parseUntypedTextArray(tt.src, ',')
		require.NoError(t, err, tt.src)
		require.Equal(t, tt.elements, got.Elements, tt.src)
		require.Equal(t, tt.quoted, got.Quoted, tt.src)
	}
}

func TestParseUntypedTextArrayTruncated(t *testing.T) {
	for _, src := range []string{``, `{`, `{a`, `{a,`, `{"`, `{"a`, `{"a"`, `{"a\`, `{"a\"}`} {
		_, err := parseUntypedTextArray(src, ',')
		require.Error(t, err, "%q", src)
	}
}

// Elements of varying length exercise the reuse of the encoder's scratch buffer.
func TestArrayCodecTextRoundTripReusesScratchBuffer(t *testing.T) {
	long := strings.Repeat(`x"\`, 50)
	in := []string{"a", long, "", "b c", strings.Repeat("y", 200), "null", "z"}

	m := NewMap()
	buf, err := m.Encode(TextArrayOID, TextFormatCode, in, nil)
	require.NoError(t, err)

	var out []string
	require.NoError(t, m.Scan(TextArrayOID, TextFormatCode, buf, &out))
	require.Equal(t, in, out)
}
