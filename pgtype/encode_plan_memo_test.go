package pgtype_test

import (
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
)

func TestEncodeMultiDimSliceAfterPointerOrAnySlice(t *testing.T) {
	formats := []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode}

	floatVal := 3.0
	intVal := int32(3)
	stringVal := "x"

	cases := []struct {
		name   string
		oid    uint32
		poison []any
		value  any
	}{
		{
			name:   "float8",
			oid:    pgtype.Float8ArrayOID,
			poison: []any{[]*float64{&floatVal}, []any{floatVal}},
			value:  [][]float64{{3}},
		},
		{
			name:   "int4",
			oid:    pgtype.Int4ArrayOID,
			poison: []any{[]*int32{&intVal}, []any{intVal}},
			value:  [][]int32{{3}},
		},
		{
			name:   "text",
			oid:    pgtype.TextArrayOID,
			poison: []any{[]*string{&stringVal}, []any{stringVal}},
			value:  [][]string{{"x"}},
		},
	}

	for _, tc := range cases {
		for _, format := range formats {
			for _, poison := range tc.poison {
				t.Run(tc.name+"/"+formatName(format)+"/"+typeName(poison), func(t *testing.T) {
					fresh := pgtype.NewMap()
					want, err := fresh.Encode(tc.oid, format, tc.value, nil)
					require.NoError(t, err)

					m := pgtype.NewMap()
					_, err = m.Encode(tc.oid, format, poison, nil)
					require.NoError(t, err)

					got, err := m.Encode(tc.oid, format, tc.value, nil)
					require.NoError(t, err)
					require.Equal(t, want, got)
				})
			}

			t.Run(tc.name+"/"+formatName(format)+"/reverse", func(t *testing.T) {
				fresh := pgtype.NewMap()
				wantMulti, err := fresh.Encode(tc.oid, format, tc.value, nil)
				require.NoError(t, err)

				m := pgtype.NewMap()
				gotMulti, err := m.Encode(tc.oid, format, tc.value, nil)
				require.NoError(t, err)
				require.Equal(t, wantMulti, gotMulti)

				for _, poison := range tc.poison {
					wantPoison, err := fresh.Encode(tc.oid, format, poison, nil)
					require.NoError(t, err)

					gotPoison, err := m.Encode(tc.oid, format, poison, nil)
					require.NoError(t, err)
					require.Equal(t, wantPoison, gotPoison)
				}

				gotMulti, err = m.Encode(tc.oid, format, tc.value, nil)
				require.NoError(t, err)
				require.Equal(t, wantMulti, gotMulti)
			})
		}
	}
}

func TestEncodeByteaSliceAfterPointerSlice(t *testing.T) {
	formats := []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode}
	value := [][]byte{[]byte("ab"), []byte("cd")}
	elem := []byte("ab")
	poison := []*[]byte{&elem}

	for _, format := range formats {
		t.Run(formatName(format), func(t *testing.T) {
			fresh := pgtype.NewMap()
			want, err := fresh.Encode(pgtype.ByteaArrayOID, format, value, nil)
			require.NoError(t, err)

			m := pgtype.NewMap()
			_, err = m.Encode(pgtype.ByteaArrayOID, format, poison, nil)
			require.NoError(t, err)

			got, err := m.Encode(pgtype.ByteaArrayOID, format, value, nil)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestEncodeArrayPlanConcurrent(t *testing.T) {
	m := pgtype.NewMap()
	f := 3.0
	values := []any{
		[]*float64{&f},
		[]any{f},
		[][]float64{{3}},
		[]float64{3},
		[][][]float64{{{3}}},
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				for _, format := range []int16{pgtype.BinaryFormatCode, pgtype.TextFormatCode} {
					for _, value := range values {
						_, err := m.Encode(pgtype.Float8ArrayOID, format, value, nil)
						if err != nil {
							t.Errorf("encode %T: %v", value, err)
							return
						}
					}
				}
			}
		}()
	}
	wg.Wait()
}

func formatName(format int16) string {
	if format == pgtype.BinaryFormatCode {
		return "binary"
	}
	return "text"
}

func typeName(v any) string {
	switch v.(type) {
	case []*float64, []*int32, []*string:
		return "pointer-slice"
	case []any:
		return "any-slice"
	default:
		return "other"
	}
}
