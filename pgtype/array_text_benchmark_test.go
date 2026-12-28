package pgtype_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

var arrayTextBenchCases = []struct {
	name string
	oid  uint32
	in   any
	out  func() any
}{
	{"int4/10", pgtype.Int4ArrayOID, benchInts(10), func() any { return new([]int32) }},
	{"int4/1000", pgtype.Int4ArrayOID, benchInts(1000), func() any { return new([]int32) }},
	{"int4/100000", pgtype.Int4ArrayOID, benchInts(100000), func() any { return new([]int32) }},
	{"text_short/100", pgtype.TextArrayOID, benchStrings(100, "value"), func() any { return new([]string) }},
	{"text_uuid/100", pgtype.TextArrayOID, benchStrings(100, "550e8400-e29b-41d4-a716-446655440000"), func() any { return new([]string) }},
	{"text_quoted/100", pgtype.TextArrayOID, benchStrings(100, "hello world, this is quoted"), func() any { return new([]string) }},
	{"text_escaped/100", pgtype.TextArrayOID, benchStrings(100, `a "quoted" \ value`), func() any { return new([]string) }},
	{"text_1k/100", pgtype.TextArrayOID, benchStrings(100, strings.Repeat("x", 1024)), func() any { return new([]string) }},
}

func benchInts(n int) []int32 {
	s := make([]int32, n)
	for i := range s {
		s[i] = int32(i * 1000)
	}
	return s
}

func benchStrings(n int, v string) []string {
	s := make([]string, n)
	for i := range s {
		s[i] = v
	}
	return s
}

func BenchmarkArrayTextScan(b *testing.B) {
	m := pgtype.NewMap()
	for _, c := range arrayTextBenchCases {
		src, err := m.Encode(c.oid, pgtype.TextFormatCode, c.in, nil)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(c.name, func(b *testing.B) {
			dst := c.out()
			b.ReportAllocs()
			for b.Loop() {
				if err := m.Scan(c.oid, pgtype.TextFormatCode, src, dst); err != nil {
					b.Fatal(err)
				}
			}
			if got := fmt.Sprint(dst); len(got) < 3 {
				b.Fatal(got)
			}
		})
	}
}

func BenchmarkArrayTextEncode(b *testing.B) {
	m := pgtype.NewMap()
	for _, c := range arrayTextBenchCases {
		b.Run(c.name, func(b *testing.B) {
			var buf []byte
			b.ReportAllocs()
			for b.Loop() {
				var err error
				buf, err = m.Encode(c.oid, pgtype.TextFormatCode, c.in, buf[:0])
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
