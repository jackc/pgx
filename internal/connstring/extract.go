// Package connstring shares connection string syntax between the driver layers.
// It does not resolve external inputs such as service files.
package connstring

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Extract removes all occurrences of keys owned by the caller, returning their
// last values and the remaining connection string. The original spelling of
// other parameters matters for quoting, aliases, and allow-list checks.
func Extract(input string, keys, allowed []string) (map[string]string, string, error) {
	offset, uri := parameterOffset(input)
	params := input[offset:]
	// Avoid tokenizing an ordinary connection string at every layer. URI
	// parameter names can also be percent-encoded.
	if !(uri && strings.Contains(params, "%")) && !slices.ContainsFunc(keys, func(k string) bool {
		return strings.Contains(params, k)
	}) {
		return nil, input, nil
	}

	var values map[string]string
	var rest strings.Builder
	var keyError error
	last := 0
	scan := ScanKeywords
	if uri {
		scan = ScanQuery
	}
	err := scan(params, func(key, value string, start, end int) error {
		if !slices.Contains(keys, key) {
			return nil
		}
		if allowed != nil && !slices.Contains(allowed, key) {
			keyError = fmt.Errorf("connection string key %q is not in ConnStringAllowedKeys", key)
			return keyError
		}
		if values == nil {
			values = make(map[string]string)
			rest.WriteString(input[:offset])
		}
		values[key] = value
		rest.WriteString(params[last:start])
		last = end
		return nil
	})
	if keyError != nil {
		return nil, "", keyError
	}
	// Parser errors may contain input values. Keep them out of exported errors.
	if err != nil || strings.IndexByte(input, 0) >= 0 {
		return nil, "", errors.New("invalid connection string syntax")
	}
	if values == nil {
		return nil, input, nil
	}

	rest.WriteString(params[last:])
	remaining := rest.String()
	if uri && last == len(params) {
		// Removing the final pair also removes its preceding '&' or '?'.
		remaining = remaining[:len(remaining)-1]
	}
	// Removing a parameter must never reinterpret a keyword as a URI or a
	// query value as userinfo (the URI parser looks ahead for an '@').
	if start, isURI := parameterOffset(remaining); isURI != uri || start != min(offset, len(remaining)) {
		return nil, "", errors.New("invalid connection string syntax")
	}
	return values, remaining, nil
}

func parameterOffset(input string) (int, bool) {
	rest, ok := strings.CutPrefix(input, "postgresql://")
	if !ok {
		rest, ok = strings.CutPrefix(input, "postgres://")
		if !ok {
			return 0, false
		}
	}
	if i := strings.IndexAny(rest, "@/"); i >= 0 && rest[i] == '@' {
		rest = rest[i+1:]
	}
	if i := QueryStart(rest); i >= 0 {
		return len(input) - len(rest) + i + 1, true
	}
	return len(input), true
}
