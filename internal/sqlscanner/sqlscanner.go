// Package sqlscanner lets the stdlib package see through the sql.Scanner returned by pgtype.Map.SQLScanner.
package sqlscanner

// Unwrap returns the *pgtype.Map and the destination of s if s was returned by pgtype.Map.SQLScanner. The pgtype
// package sets it. It is a variable here rather than a method of the scanner so it adds nothing to pgtype's public API.
var Unwrap = func(s any) (m, dst any, ok bool) {
	return nil, nil, false
}
