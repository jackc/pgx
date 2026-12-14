package connstring

import (
	"fmt"
	"strings"
)

// QueryStart returns the index of the '?' that begins the query component
// of p (the post-scheme, post-userinfo part of a connection URI), or -1 if
// there is none. It follows the PostgreSQL URI parser's structure: '[' at the start of
// a netloc element opens an IPv6 bracket whose contents -- deliberately
// unvalidated -- may contain a literal '?' that is host data, not the query
// delimiter. On an unterminated bracket (the parser errors there) it falls
// back to the first '?' anywhere. With no valid structure to follow,
// over-including text gives the best-effort redactor more candidate pairs to
// inspect.
func QueryStart(p string) int {
	i := 0
	for {
		if i < len(p) && p[i] == '[' {
			end := strings.IndexByte(p[i:], ']')
			if end < 0 {
				return strings.IndexByte(p, '?')
			}
			i += end + 1
		}
		// Host and port data: everything up to a '/', '?', or ','.
		for i < len(p) && p[i] != '/' && p[i] != '?' && p[i] != ',' {
			i++
		}
		if i < len(p) && p[i] == ',' {
			i++
			continue
		}
		break
	}
	if i == len(p) {
		return -1
	}
	if p[i] == '?' {
		return i
	}
	// p[i] == '/': a path follows; the first '?' after it starts the query.
	if j := strings.IndexByte(p[i:], '?'); j >= 0 {
		return i + j
	}
	return -1
}

// ScanQuery visits each URI query pair in order. The byte range includes
// the following ampersand, if present.
func ScanQuery(params string, visit func(key, value string, start, end int) error) error {
	n := len(params)
	for params != "" {
		start := n - len(params)
		pair := params
		if i := strings.IndexByte(params, '&'); i >= 0 {
			pair = params[:i]
			params = params[i+1:]
		} else {
			params = ""
		}

		rawKey, rawValue, found := strings.Cut(pair, "=")
		if !found {
			return fmt.Errorf(`missing key/value separator "=" in URI query parameter: "%s"`, rawKey)
		}
		if strings.IndexByte(rawValue, '=') >= 0 {
			return fmt.Errorf(`extra key/value separator "=" in URI query parameter: "%s"`, rawKey)
		}

		key, err := DecodeURI(rawKey, "")
		if err != nil {
			return err
		}

		secretName := ""
		if key == "password" || key == "sslpassword" {
			secretName = key
		}
		value, err := DecodeURI(rawValue, secretName)
		if err != nil {
			return err
		}

		if err := visit(key, value, start, n-len(params)); err != nil {
			return err
		}
	}
	return nil
}

// DecodeURI percent-decodes a URI component with the same rules as libpq's
// conninfo_uri_decode: '%' followed by exactly two case-insensitive hex
// digits, %00 forbidden, leading and trailing ASCII spaces skipped, interior
// spaces rejected. Decoded bytes are emitted raw with no character set
// validation.
//
// If secretName is non-empty, error messages identify that component by name
// instead of quoting its raw value. This prevents the known component's raw
// contents from being copied into the decode error; it does not make the
// separate, best-effort redaction of an invalid connection string complete.
func DecodeURI(raw, secretName string) (string, error) {
	// The component may be a secret; every error must be built by fail so the
	// quote-the-raw-value-or-not redaction decision lives in exactly one place.
	fail := func(secretFormat, publicFormat string) (string, error) {
		if secretName != "" {
			return "", fmt.Errorf(secretFormat, secretName)
		}
		return "", fmt.Errorf(publicFormat, raw)
	}

	var b strings.Builder
	b.Grow(len(raw))

	i := 0
	for i < len(raw) && raw[i] == ' ' {
		i++
	}
	for i < len(raw) && raw[i] != ' ' {
		if raw[i] != '%' {
			b.WriteByte(raw[i])
			i++
			continue
		}

		var hi, lo byte
		var ok1, ok2 bool
		if i+1 < len(raw) {
			hi, ok1 = hexDigit(raw[i+1])
		}
		if i+2 < len(raw) {
			lo, ok2 = hexDigit(raw[i+2])
		}
		if !ok1 || !ok2 {
			return fail("invalid percent-encoded token in %s", `invalid percent-encoded token: "%s"`)
		}

		c := hi<<4 | lo
		if c == 0 {
			return fail("forbidden value %%00 in percent-encoded value in %s", `forbidden value %%00 in percent-encoded value: "%s"`)
		}
		b.WriteByte(c)
		i += 3
	}
	for i < len(raw) && raw[i] == ' ' {
		i++
	}
	if i < len(raw) {
		return fail("unexpected spaces found in %s, use percent-encoded spaces (%%20) instead", `unexpected spaces found in "%s", use percent-encoded spaces (%%20) instead`)
	}

	return b.String(), nil
}

// DecodeURILenient is a non-failing variant of DecodeURI used for best-effort
// redaction: valid percent-encodings are decoded, anything DecodeURI would
// reject passes through unchanged. Redaction processing itself must not fail,
// and it must see the same key spelling the parser would (pass%77ord decodes
// to password), so encoded password keys are recognized even in connection
// strings that do not parse. This helps recognize keys but cannot make
// redaction complete when malformed input has ambiguous component boundaries.
func DecodeURILenient(raw string) string {
	raw = strings.Trim(raw, " ")

	var b strings.Builder
	b.Grow(len(raw))

	for i := 0; i < len(raw); {
		if raw[i] == '%' && i+2 < len(raw) {
			hi, ok1 := hexDigit(raw[i+1])
			lo, ok2 := hexDigit(raw[i+2])
			if ok1 && ok2 {
				b.WriteByte(hi<<4 | lo)
				i += 3
				continue
			}
		}
		b.WriteByte(raw[i])
		i++
	}

	return b.String()
}

func hexDigit(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	}
	return 0, false
}
