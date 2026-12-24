package pgx

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
)

// TestExtendedQueryBuilderResetReleasesParams ensures that reset does not leave the parameter
// slices of the previous query reachable through the backing array of ParamValues. Those entries
// outlive the query they belong to: once paramValueBytes has been reallocated they keep the old
// buffer alive until they are overwritten or the builder (and therefore the connection reusing it)
// is released.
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

// requireParamsReleased checks that eqb holds no parameters, including in the unused capacity of ParamValues, and that
// its buffer is too small to be the one that held a parameter of paramSize bytes.
func requireParamsReleased(t testing.TB, eqb *ExtendedQueryBuilder, paramSize int) {
	t.Helper()

	require.Empty(t, eqb.ParamValues)
	for i, v := range eqb.ParamValues[:cap(eqb.ParamValues)] {
		require.Truef(t, v == nil, "ParamValues[%d] still references %d bytes", i, len(v))
	}
	require.Less(t, cap(eqb.paramValueBytes), paramSize)
}

// Ensures that a failed Build does not keep the parameters encoded before the failure in memory.
func TestExtendedQueryBuilderBuildErrorReleasesParams(t *testing.T) {
	const paramSize = 1 << 20

	for _, tt := range []struct {
		name string
		sd   *pgconn.StatementDescription
	}{
		{name: "without statement description"},
		{name: "with statement description", sd: &pgconn.StatementDescription{ParamOIDs: []uint32{pgtype.TextOID, pgtype.Int4OID}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var eqb ExtendedQueryBuilder
			err := eqb.Build(pgtype.NewMap(), tt.sd, []any{strings.Repeat("x", paramSize), make(chan int)})
			require.ErrorContains(t, err, "failed to encode args[1]")

			requireParamsReleased(t, &eqb, paramSize)
		})
	}
}
