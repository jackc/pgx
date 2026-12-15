package pgx_test

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
)

func TestExtendedQueryBuilderBuildClearsPreviousParamValues(t *testing.T) {
	t.Parallel()

	m := pgtype.NewMap()
	var eqb pgx.ExtendedQueryBuilder

	require.NoError(t, eqb.Build(m, nil, []any{"a", strings.Repeat("x", 1<<20)}))
	require.NoError(t, eqb.Build(m, nil, []any{"c"}))

	require.Len(t, eqb.ParamValues, 1)
	allParamValues := eqb.ParamValues[:cap(eqb.ParamValues)]
	for i := len(eqb.ParamValues); i < len(allParamValues); i++ {
		require.Nilf(t, allParamValues[i], "ParamValues[%d] still references %d bytes from the previous build", i, len(allParamValues[i]))
	}
}
