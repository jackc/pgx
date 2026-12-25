package sanitize_test

import (
	"encoding/hex"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/internal/sanitize"
)

func TestNewQuery(t *testing.T) {
	successTests := []struct {
		sql      string
		expected sanitize.Query
	}{
		{
			sql:      "select 42",
			expected: sanitize.Query{Parts: []sanitize.Part{"select 42"}},
		},
		{
			sql:      "select $1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select ", 1}},
		},
		{
			sql:      "select 'quoted $42', $1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select 'quoted $42', ", 1}},
		},
		{
			sql:      `select "doubled quoted $42", $1`,
			expected: sanitize.Query{Parts: []sanitize.Part{`select "doubled quoted $42", `, 1}},
		},
		{
			sql:      "select 'foo''bar', $1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select 'foo''bar', ", 1}},
		},
		{
			sql:      `select "foo""bar", $1`,
			expected: sanitize.Query{Parts: []sanitize.Part{`select "foo""bar", `, 1}},
		},
		{
			sql:      "select '''', $1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select '''', ", 1}},
		},
		{
			sql:      `select """", $1`,
			expected: sanitize.Query{Parts: []sanitize.Part{`select """", `, 1}},
		},
		{
			sql:      "select $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11",
			expected: sanitize.Query{Parts: []sanitize.Part{"select ", 1, ", ", 2, ", ", 3, ", ", 4, ", ", 5, ", ", 6, ", ", 7, ", ", 8, ", ", 9, ", ", 10, ", ", 11}},
		},
		{
			sql:      `select "adsf""$1""adsf", $1, 'foo''$$12bar', $2, '$3'`,
			expected: sanitize.Query{Parts: []sanitize.Part{`select "adsf""$1""adsf", `, 1, `, 'foo''$$12bar', `, 2, `, '$3'`}},
		},
		{
			sql:      `select E'escape string\' $42', $1`,
			expected: sanitize.Query{Parts: []sanitize.Part{`select E'escape string\' $42', `, 1}},
		},
		{
			sql:      `select e'escape string\' $42', $1`,
			expected: sanitize.Query{Parts: []sanitize.Part{`select e'escape string\' $42', `, 1}},
		},
		{
			sql:      `select /* a baby's toy */ 'barbie', $1`,
			expected: sanitize.Query{Parts: []sanitize.Part{`select /* a baby's toy */ 'barbie', `, 1}},
		},
		{
			sql:      `select /* *_* */ $1`,
			expected: sanitize.Query{Parts: []sanitize.Part{`select /* *_* */ `, 1}},
		},
		{
			sql:      `select 42 /* /* /* 42 */ */ */, $1`,
			expected: sanitize.Query{Parts: []sanitize.Part{`select 42 /* /* /* 42 */ */ */, `, 1}},
		},
		{
			sql:      "select -- a baby's toy\n'barbie', $1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select -- a baby's toy\n'barbie', ", 1}},
		},
		{
			sql:      "select 42 -- is a Deep Thought's favorite number",
			expected: sanitize.Query{Parts: []sanitize.Part{"select 42 -- is a Deep Thought's favorite number"}},
		},
		{
			sql:      "select 42, -- \\nis a Deep Thought's favorite number\n$1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select 42, -- \\nis a Deep Thought's favorite number\n", 1}},
		},
		{
			sql:      "select 42, -- \\nis a Deep Thought's favorite number\r$1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select 42, -- \\nis a Deep Thought's favorite number\r", 1}},
		},
		{
			// A backslash has no meaning in a -- comment; the comment still ends at the newline.
			sql:      "select 42, -- C:\\path\\\n$1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select 42, -- C:\\path\\\n", 1}},
		},
		{
			sql:      "select 42, -- C:\\path\\\r$1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select 42, -- C:\\path\\\r", 1}},
		},
		{
			// https://github.com/jackc/pgx/issues/1380
			sql:      "select 'hello w�rld'",
			expected: sanitize.Query{Parts: []sanitize.Part{"select 'hello w�rld'"}},
		},
		{
			// Unterminated quoted string
			sql:      "select 'hello world",
			expected: sanitize.Query{Parts: []sanitize.Part{"select 'hello world"}},
		},
		{
			// Dollar-quoted string (anonymous) must not be treated as placeholders.
			sql:      "select $$hello $1 world$$, $1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select $$hello $1 world$$, ", 1}},
		},
		{
			// Dollar-quoted string with tag.
			sql:      "select $tag$hello $1 world$tag$, $2",
			expected: sanitize.Query{Parts: []sanitize.Part{"select $tag$hello $1 world$tag$, ", 2}},
		},
		{
			// Dollar-quoted string with tag containing digits.
			sql:      "select $t1$body$2$t1$, $3",
			expected: sanitize.Query{Parts: []sanitize.Part{"select $t1$body$2$t1$, ", 3}},
		},
		{
			sql:      "select $�$$it's$$�$, $1::text",
			expected: sanitize.Query{Parts: []sanitize.Part{"select $�$$it's$$�$, ", 1, "::text"}},
		},
		{
			sql:      "select $tag�$$it's$$tag�$, $1::text",
			expected: sanitize.Query{Parts: []sanitize.Part{"select $tag�$$it's$$tag�$, ", 1, "::text"}},
		},
		{
			// Dollar-quoted string may contain nested $$ sequences that don't match the outer tag.
			sql:      "select $outer$ $$ still inside $1 $$ $outer$, $1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select $outer$ $$ still inside $1 $$ $outer$, ", 1}},
		},
		{
			// Unterminated dollar-quoted string: consume the rest of input.
			sql:      "select $$hello $1 world",
			expected: sanitize.Query{Parts: []sanitize.Part{"select $$hello $1 world"}},
		},
		{
			// $digit is still a placeholder, not a dollar-quote open.
			sql:      "select $1 $2",
			expected: sanitize.Query{Parts: []sanitize.Part{"select ", 1, " ", 2}},
		},
		{
			// Dollar sign not followed by identifier/$/digit is literal.
			sql:      "select $ + $1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select $ + ", 1}},
		},
		{
			// Dollar followed by a non-tag identifier that never meets a closing $ is not a dollar-quoted string.
			sql:      "select $abc + $1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select $abc + ", 1}},
		},
		{
			// $$ at the end of an unquoted identifier is part of the name. It must not open a dollar-quoted string,
			// or the real dollar-quoted string that follows would be scanned as raw SQL and its $1 substituted.
			// https://github.com/jackc/pgx/security/advisories/GHSA-xj8m-whmx-jxhc
			sql:      "select 1 as column$$, $$x $1 x$$, $1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select 1 as column$$, $$x $1 x$$, ", 1}},
		},
		{
			// Same with a tagged dollar quote.
			sql:      "select 1 as column$tag$, $tag$x $1 x$tag$, $1",
			expected: sanitize.Query{Parts: []sanitize.Part{"select 1 as column$tag$, $tag$x $1 x$tag$, ", 1}},
		},
		{
			// An identifier ending in e directly before a quote is a type name followed by a standard string, not
			// the start of an E'' escape string. The backslash does not escape the closing quote, so the next
			// string is still a string and its $1 is not a placeholder. Same root cause as the dollar-quote cases
			// above: https://github.com/jackc/pgx/security/advisories/GHSA-xj8m-whmx-jxhc
			sql:      `select name'a\', ' $1 ', $1`,
			expected: sanitize.Query{Parts: []sanitize.Part{`select name'a\', ' $1 ', `, 1}},
		},
		{
			sql:      `select NAME'a\', ' $1 ', $1`,
			expected: sanitize.Query{Parts: []sanitize.Part{`select NAME'a\', ' $1 ', `, 1}},
		},
		{
			// A real escape string still treats the backslash as an escape.
			sql:      `select name e'a\', $1 ', $1`,
			expected: sanitize.Query{Parts: []sanitize.Part{`select name e'a\', $1 ', `, 1}},
		},
		{
			// Overflow-sized placeholder number must not wrap: it should be
			// preserved as some value that Sanitize will reject with
			// "insufficient arguments" rather than silently wrapping to a
			// small/negative index that aliases a real argument.
			sql:      "select $92233720368547758070",
			expected: sanitize.Query{Parts: []sanitize.Part{"select ", math.MaxInt32}},
		},
	}

	for i, tt := range successTests {
		query, err := sanitize.NewQuery(tt.sql)
		if err != nil {
			t.Errorf("%d. %v", i, err)
		}

		if len(query.Parts) == len(tt.expected.Parts) {
			for j := range query.Parts {
				if query.Parts[j] != tt.expected.Parts[j] {
					t.Errorf("%d. expected part %d to be %v but it was %v", i, j, tt.expected.Parts[j], query.Parts[j])
				}
			}
		} else {
			t.Errorf("%d. expected query parts to be %v but it was %v", i, tt.expected.Parts, query.Parts)
		}
	}
}

func TestQuerySanitize(t *testing.T) {
	successfulTests := []struct {
		query    sanitize.Query
		args     []any
		expected string
	}{
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select 42"}},
			args:     []any{},
			expected: `select 42`,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select ", 1}},
			args:     []any{int64(42)},
			expected: `select  42 `,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select ", 1}},
			args:     []any{float64(1.23)},
			expected: `select  1.23 `,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select ", 1}},
			args:     []any{true},
			expected: `select  true `,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select ", 1}},
			args:     []any{[]byte{0, 1, 2, 3, 255}},
			expected: `select  '\x00010203ff' `,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select ", 1}},
			args:     []any{nil},
			expected: `select  null `,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select ", 1}},
			args:     []any{"foobar"},
			expected: `select  'foobar' `,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select ", 1}},
			args:     []any{"foo'bar"},
			expected: `select  'foo''bar' `,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select ", 1}},
			args:     []any{`foo\'bar`},
			expected: `select  'foo\''bar' `,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"insert ", 1}},
			args:     []any{time.Date(2020, time.March, 1, 23, 59, 59, 999999999, time.UTC)},
			expected: `insert  '2020-03-01 23:59:59.999999Z' `,
		},
		{
			// A BC year gets PostgreSQL's era suffix, which comes after the zone.
			// time.Format writes a leading minus instead, which PostgreSQL rejects
			// outright.
			query:    sanitize.Query{Parts: []sanitize.Part{"insert ", 1}},
			args:     []any{time.Date(-4712, time.February, 29, 0, 0, 0, 0, time.UTC)},
			expected: `insert  '4713-02-29 00:00:00Z BC' `,
		},
		{
			// A year past four digits is written out in full rather than truncated.
			query:    sanitize.Query{Parts: []sanitize.Part{"insert ", 1}},
			args:     []any{time.Date(10000, time.January, 2, 3, 4, 5, 0, time.UTC)},
			expected: `insert  '10000-01-02 03:04:05Z' `,
		},
		{
			// A value in another zone is converted to UTC, matching what pgtype's
			// timestamptz text encoder sends.
			query:    sanitize.Query{Parts: []sanitize.Part{"insert ", 1}},
			args:     []any{time.Date(2020, time.March, 1, 23, 59, 59, 999999999, time.FixedZone("", 5*60*60))},
			expected: `insert  '2020-03-01 18:59:59.999999Z' `,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select 1-", 1}},
			args:     []any{int64(-1)},
			expected: `select 1- -1 `,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select 1-", 1}},
			args:     []any{float64(-1)},
			expected: `select 1- -1 `,
		},
	}

	for i, tt := range successfulTests {
		actual, err := tt.query.Sanitize(tt.args...)
		if err != nil {
			t.Errorf("%d. %v", i, err)
			continue
		}

		if tt.expected != actual {
			t.Errorf("%d. expected %s, but got %s", i, tt.expected, actual)
		}
	}

	errorTests := []struct {
		query    sanitize.Query
		args     []any
		expected string
	}{
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select ", 1, ", ", 2}},
			args:     []any{int64(42)},
			expected: `insufficient arguments`,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select 'foo'"}},
			args:     []any{int64(42)},
			expected: `unused argument: 0`,
		},
		{
			query:    sanitize.Query{Parts: []sanitize.Part{"select ", 1}},
			args:     []any{42},
			expected: `invalid arg type: int`,
		},
		{
			// An overflow-clamped placeholder must not silently map onto a
			// real argument; it must produce an error.
			query:    sanitize.Query{Parts: []sanitize.Part{"select ", math.MaxInt32}},
			args:     []any{int64(42)},
			expected: `insufficient arguments`,
		},
	}

	for i, tt := range errorTests {
		_, err := tt.query.Sanitize(tt.args...)
		if err == nil || err.Error() != tt.expected {
			t.Errorf("%d. expected error %v, got %v", i, tt.expected, err)
		}
	}
}

func TestQuoteString(t *testing.T) {
	tc := func(name, input string) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := string(sanitize.QuoteString(nil, input))
			want := oldQuoteString(input)

			if got != want {
				t.Errorf("got:  %s", got)
				t.Fatalf("want: %s", want)
			}
		})
	}

	tc("empty", "")
	tc("text", "abcd")
	tc("with quotes", `one's hat is always a cat`)
}

// This function was used before optimizations.
// You should keep for testing purposes - we want to ensure there are no breaking changes.
func oldQuoteString(str string) string {
	return "'" + strings.ReplaceAll(str, "'", "''") + "'"
}

func TestQuoteBytes(t *testing.T) {
	tc := func(name string, input []byte) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := string(sanitize.QuoteBytes(nil, input))
			want := oldQuoteBytes(input)

			if got != want {
				t.Errorf("got:  %s", got)
				t.Fatalf("want: %s", want)
			}
		})
	}

	tc("nil", nil)
	tc("empty", []byte{})
	tc("text", []byte("abcd"))
}

// This function was used before optimizations.
// You should keep for testing purposes - we want to ensure there are no breaking changes.
func oldQuoteBytes(buf []byte) string {
	return `'\x` + hex.EncodeToString(buf) + "'"
}
