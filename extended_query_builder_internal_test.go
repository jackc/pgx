package pgx

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

// TestExtendedQueryBuilderResetReleasesParams ensures that reset does not leave the parameter
// slices of the previous query reachable through the backing array of ParamValues. Those entries
// outlive the query they belong to: they keep a caller-provided byte slice pinned, and once
// paramValueBytes has been reallocated they keep the old buffer alive as well, for as long as the
// builder (and therefore the connection reusing it) lives.
func TestExtendedQueryBuilderResetReleasesParams(t *testing.T) {
	m := pgtype.NewMap()

	var eqb ExtendedQueryBuilder

	// A query with a large parameter at index 2.
	if err := eqb.Build(m, nil, []any{"a", "b", []byte(strings.Repeat("x", 1<<20))}); err != nil {
		t.Fatalf("first Build: %v", err)
	}

	// The next query on the same builder uses a single small parameter.
	if err := eqb.Build(m, nil, []any{"small"}); err != nil {
		t.Fatalf("second Build: %v", err)
	}

	if got, want := len(eqb.ParamValues), 1; got != want {
		t.Fatalf("len(ParamValues) = %d, want %d", got, want)
	}

	if cap(eqb.ParamValues) == len(eqb.ParamValues) {
		t.Fatal("no spare capacity, the check below would pass vacuously")
	}

	// Entries past len are no longer part of the current query, so they must not keep the
	// previous query's buffers alive.
	tail := eqb.ParamValues[len(eqb.ParamValues):cap(eqb.ParamValues)]
	for i, v := range tail {
		if v != nil {
			t.Errorf("ParamValues[%d] past len still holds %d bytes, want nil", len(eqb.ParamValues)+i, len(v))
		}
	}
}
