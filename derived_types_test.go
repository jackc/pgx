package pgx_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxtest"
	"github.com/stretchr/testify/require"
)

func TestLoadTypesSharedDependencies(t *testing.T) {
	skipCockroachDB(t, "Server does not support composite types")

	pgxtest.RunWithQueryExecModes(context.Background(), t, defaultConnTestRunner, nil, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		tx, err := conn.Begin(ctx)
		require.NoError(t, err)
		defer tx.Rollback(ctx)

		_, err = conn.Exec(ctx, `
create domain loadtypes_shared_amount as int4;
create type loadtypes_shared_status as enum ('pending', 'paid');
create type loadtypes_shared_line as (amount loadtypes_shared_amount, status loadtypes_shared_status);
create type loadtypes_shared_bundle as (
    first loadtypes_shared_line,
    second loadtypes_shared_line,
    lines loadtypes_shared_line[]
);
create type loadtypes_shared_order as (
    direct loadtypes_shared_line,
    bundle loadtypes_shared_bundle,
    bundles loadtypes_shared_bundle[]
);`)
		require.NoError(t, err)

		// The line type is reachable through several paths of different lengths.
		// Its dependencies must be registered before every type that uses it.
		types, err := conn.LoadTypes(ctx, []string{"loadtypes_shared_order", "public.loadtypes_shared_order"})
		require.NoError(t, err)
		var names []string
		for _, typ := range types {
			names = append(names, typ.Name)
		}
		var expectedNames []string
		for _, name := range []string{"amount", "status", "line", "bundle", "order"} {
			expectedNames = append(expectedNames, "loadtypes_shared_"+name, "public.loadtypes_shared_"+name)
		}
		for _, name := range []string{"line", "bundle"} {
			expectedNames = append(expectedNames, "_loadtypes_shared_"+name, "public._loadtypes_shared_"+name)
		}
		require.ElementsMatch(t, expectedNames, names)

		type line struct {
			Amount int32
			Status string
		}
		type bundle struct {
			First  line
			Second line
			Lines  []line
		}
		type order struct {
			Direct  line
			Bundle  bundle
			Bundles []bundle
		}
		conn.TypeMap().RegisterDefaultPgType(order{}, "loadtypes_shared_order")
		want := order{
			Direct:  line{10, "pending"},
			Bundle:  bundle{line{20, "paid"}, line{30, "pending"}, []line{{40, "paid"}, {50, "pending"}}},
			Bundles: []bundle{{line{60, "paid"}, line{70, "pending"}, []line{{80, "paid"}}}},
		}
		for _, format := range []int16{pgx.TextFormatCode, pgx.BinaryFormatCode} {
			var got order
			err = conn.QueryRow(ctx, "select $1::loadtypes_shared_order", pgx.QueryResultFormats{format}, want).Scan(&got)
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
	})
}

func BenchmarkLoadTypes(b *testing.B) {
	skipCockroachDB(b, "Server does not support composite types")

	for _, tc := range []struct {
		name  string
		count int
		width int
	}{
		{"Enums53", 53, 0},
		{"Nested4", 4, 4},
		{"Nested8", 8, 4},
	} {
		b.Run(tc.name, func(b *testing.B) {
			defaultConnTestRunner.RunTest(context.Background(), b, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
				tx, err := conn.Begin(ctx)
				require.NoError(t, err)
				defer tx.Rollback(ctx)

				var names []string
				child := "text"
				for i := 0; i < tc.count; i++ {
					name := fmt.Sprintf("loadtypes_bench_%d", i)
					definition := "enum ('a', 'b')"
					if tc.width > 0 {
						var fields []string
						for j := 0; j < tc.width; j++ {
							fields = append(fields, fmt.Sprintf("field_%d %s", j, child))
						}
						definition = "(" + strings.Join(fields, ", ") + ")"
					}
					_, err = conn.Exec(ctx, "create type "+name+" as "+definition)
					require.NoError(t, err)
					names = append(names, name)
					child = name
				}

				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := conn.LoadTypes(ctx, names); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
			})
		})
	}
}

func TestCompositeCodecTranscodeWithLoadTypes(t *testing.T) {
	skipCockroachDB(t, "Server does not support composite types (see https://github.com/cockroachdb/cockroach/issues/27792)")

	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		_, err := conn.Exec(ctx, `
drop type if exists dtype_test;
drop domain if exists anotheruint64;

create domain anotheruint64 as numeric(20,0);
create type dtype_test as (
  a text,
  b int4,
  c anotheruint64,
  d anotheruint64[]
);`)
		require.NoError(t, err)
		defer conn.Exec(ctx, "drop type dtype_test")
		defer conn.Exec(ctx, "drop domain anotheruint64")

		types, err := conn.LoadTypes(ctx, []string{"dtype_test"})
		require.NoError(t, err)
		require.Len(t, types, 6)
		require.Equal(t, types[0].Name, "public.anotheruint64")
		require.Equal(t, types[1].Name, "anotheruint64")
		require.Equal(t, types[2].Name, "public._anotheruint64")
		require.Equal(t, types[3].Name, "_anotheruint64")
		require.Equal(t, types[4].Name, "public.dtype_test")
		require.Equal(t, types[5].Name, "dtype_test")
	})
}

// https://github.com/jackc/pgx/issues/2608
func TestLoadTypesDoesNotOverwriteBuiltinCodecsForGeometricFields(t *testing.T) {
	skipCockroachDB(t, "Server does not support composite types (see https://github.com/cockroachdb/cockroach/issues/27792)")

	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		_, err := conn.Exec(ctx, `
drop type if exists dtype_geometric_test;

create type dtype_geometric_test as (
  m_id int4,
  m_area box
);`)
		require.NoError(t, err)
		defer conn.Exec(ctx, "drop type dtype_geometric_test")

		types, err := conn.LoadTypes(ctx, []string{"dtype_geometric_test"})
		require.NoError(t, err)

		// box and point are base types that set typelem to describe their internal
		// representation, not to mark themselves as arrays. LoadTypes must not treat
		// them as arrays and must not re-register them, or it clobbers their existing
		// built-in codec with a bogus ArrayCodec (see issue #2608).
		for _, typ := range types {
			require.NotContains(t, []string{"box", "pg_catalog.box", "point", "pg_catalog.point"}, typ.Name)
		}

		conn.TypeMap().RegisterTypes(types)

		var id int32
		area := pgtype.Box{P: [2]pgtype.Vec2{{X: 1, Y: 2}, {X: 3, Y: 4}}, Valid: true}

		err = conn.QueryRow(ctx, "select $1::dtype_geometric_test",
			pgtype.CompositeFields{int32(1), area},
		).Scan(
			pgtype.CompositeFields{&id, &area},
		)
		require.NoError(t, err)
		require.EqualValues(t, 1, id)
		require.True(t, area.Valid)
	})
}

func TestLoadTypesLoadsArrayDelimiter(t *testing.T) {
	skipCockroachDB(t, "Server does not support box type")

	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		types, err := conn.LoadTypes(ctx, []string{"_box"})
		require.NoError(t, err)

		var found bool
		for _, dt := range types {
			if dt.Name != "_box" && dt.Name != "pg_catalog._box" {
				continue
			}

			codec, ok := dt.Codec.(*pgtype.ArrayCodec)
			require.True(t, ok)
			require.Equal(t, byte(';'), codec.Delimiter)
			found = true
		}

		require.True(t, found)
	})
}

func TestLoadTypesExactAndFoldedNames(t *testing.T) {
	skipCockroachDB(t, "Server does not support enum types")

	defaultConnTestRunner.RunTest(context.Background(), t, func(ctx context.Context, t testing.TB, conn *pgx.Conn) {
		_, err := conn.Exec(ctx, `
drop schema if exists loadtypes_main cascade;
drop schema if exists loadtypes_other cascade;
drop schema if exists loadtypes_hidden cascade;
drop schema if exists "x-y" cascade;`)
		require.NoError(t, err)
		defer conn.Exec(ctx, `
drop schema if exists loadtypes_main cascade;
drop schema if exists loadtypes_other cascade;
drop schema if exists loadtypes_hidden cascade;
drop schema if exists "x-y" cascade;`)

		_, err = conn.Exec(ctx, `
create schema loadtypes_main;
create schema loadtypes_other;
create schema loadtypes_hidden;
create schema "x-y";`)
		require.NoError(t, err)

		_, err = conn.Exec(ctx, `set search_path to loadtypes_main`)
		require.NoError(t, err)

		var encoding string
		err = conn.QueryRow(ctx, "select pg_encoding_to_char(encoding) from pg_database where datname = current_database()").Scan(&encoding)
		require.NoError(t, err)
		utf8Database := encoding == "UTF8"

		_, err = conn.Exec(ctx, `
create type COLOR as enum ('lower');
create type "Color" as enum ('exact');
create type loadtypes_other."Color" as enum ('other');
create type loadtypes_hidden.color as enum ('hidden');
create type "x-y"."Color" as enum ('hyphen');
create type "a.b" as enum ('dot');
create type "a""b" as enum ('quote');
create type "with space" as enum ('space');
create table loadtypes_color_source(id int);
create index "COLOR" on loadtypes_color_source(id);
create table visibility_row(id int);
create table loadtypes_hidden.visibility_row(id int);`)
		require.NoError(t, err)

		if utf8Database {
			_, err = conn.Exec(ctx, `create type ÄBC as enum ('utf8')`)
			require.NoError(t, err)
		}

		oidForName := func(schema, name string) uint32 {
			t.Helper()
			var oid uint32
			err = conn.QueryRow(ctx, `
select pg_type.oid
from pg_type
join pg_namespace on pg_namespace.oid = pg_type.typnamespace
where pg_type.typname = $2 and pg_namespace.nspname = $1`, schema, name).Scan(&oid)
			require.NoError(t, err)
			return oid
		}

		rowTypeOIDForName := func(schema, name string) uint32 {
			t.Helper()
			var oid uint32
			err = conn.QueryRow(ctx, `
select pg_class.reltype
from pg_class
join pg_namespace on pg_namespace.oid = pg_class.relnamespace
where pg_class.relname = $2 and pg_namespace.nspname = $1`, schema, name).Scan(&oid)
			require.NoError(t, err)
			return oid
		}

		colorOID := oidForName("loadtypes_main", "color")
		exactColorOID := oidForName("loadtypes_main", "Color")
		otherExactColorOID := oidForName("loadtypes_other", "Color")
		hiddenColorOID := oidForName("loadtypes_hidden", "color")
		hyphenExactColorOID := oidForName("x-y", "Color")
		colorArrayOID := oidForName("loadtypes_main", "_color")
		dotOID := oidForName("loadtypes_main", "a.b")
		quoteOID := oidForName("loadtypes_main", `a"b`)
		spaceOID := oidForName("loadtypes_main", "with space")
		visibilityRowOID := rowTypeOIDForName("loadtypes_main", "visibility_row")
		hiddenVisibilityRowOID := rowTypeOIDForName("loadtypes_hidden", "visibility_row")

		containsOID := func(types []*pgtype.Type, oid uint32) bool {
			for _, typ := range types {
				if typ.OID == oid {
					return true
				}
			}
			return false
		}

		loadMany := func(typeNames ...string) []*pgtype.Type {
			t.Helper()
			types, err := conn.LoadTypes(ctx, typeNames)
			require.NoError(t, err)
			return types
		}

		load := func(typeName string) []*pgtype.Type {
			t.Helper()
			return loadMany(typeName)
		}

		types := load("Color")
		require.True(t, containsOID(types, exactColorOID), "exact Color lookup must return the exact catalog OID")
		require.False(t, containsOID(types, colorOID), "exact Color lookup must not fall back to color")

		types = load("COLOR")
		require.True(t, containsOID(types, colorOID), "unquoted COLOR lookup must fold to the visible color OID even when an index named COLOR exists")
		require.False(t, containsOID(types, exactColorOID), "unquoted COLOR lookup must not return exact Color")
		require.False(t, containsOID(types, hiddenColorOID), "unquoted COLOR lookup must not return the color type outside search_path")

		types = load(`LOADTYPES_HIDDEN.COLOR`)
		require.True(t, containsOID(types, hiddenColorOID), "an explicitly schema-qualified lookup must fold and load the hidden color OID")

		types = load("loadtypes_main.COLOR")
		require.True(t, containsOID(types, colorOID), "schema-qualified loadtypes_main.COLOR lookup must fold to the color OID even when an index named COLOR exists")
		require.False(t, containsOID(types, exactColorOID), "schema-qualified loadtypes_main.COLOR lookup must not return exact Color")

		for _, typeName := range []string{`"Color`, `loadtypes_main."Color`, `c"olor"`, `.COLOR`, `x-y."Color"`} {
			types = load(typeName)
			require.Empty(t, types, "an invalid type name must not resolve to a type the caller did not name")
		}

		types = load(`"x-y"."Color"`)
		require.True(t, containsOID(types, hyphenExactColorOID), "a quoted schema with characters invalid in an unquoted identifier must still load")

		types = load("with space")
		require.True(t, containsOID(types, spaceOID), "raw exact lookup must still load a type whose name contains a space")

		types = load("WITH SPACE")
		require.Empty(t, types, "an unquoted name with a space must not be folded to a type that requires quoting")

		types = loadMany("Color", "COLOR")
		require.True(t, containsOID(types, exactColorOID), "a mixed lookup must keep exact Color")
		require.True(t, containsOID(types, colorOID), "a mixed lookup must still fold COLOR to color")

		types = load("_COLOR")
		require.True(t, containsOID(types, colorArrayOID), "unquoted _COLOR lookup must fold to the visible color array")
		require.True(t, containsOID(types, colorOID), "loading the color array must also load its enum element type")
		require.False(t, containsOID(types, hiddenColorOID), "unquoted _COLOR lookup must not load the hidden color type")

		types = load("LOADTYPES_MAIN.COLOR")
		require.True(t, containsOID(types, colorOID), "schema-qualified LOADTYPES_MAIN.COLOR lookup must fold to loadtypes_main.color")
		require.False(t, containsOID(types, exactColorOID), "schema-qualified LOADTYPES_MAIN.COLOR lookup must not return exact Color")

		types = load("VISIBILITY_ROW")
		require.True(t, containsOID(types, visibilityRowOID), "unquoted VISIBILITY_ROW lookup must fold to the visible relation row type")
		require.False(t, containsOID(types, hiddenVisibilityRowOID), "unquoted VISIBILITY_ROW lookup must not return the hidden relation row type")

		types = load("LOADTYPES_HIDDEN.VISIBILITY_ROW")
		require.True(t, containsOID(types, hiddenVisibilityRowOID), "an explicitly schema-qualified lookup must load the hidden relation row type")

		types = load(`"Color"`)
		require.True(t, containsOID(types, exactColorOID), "quoted Color lookup must return the exact catalog OID")
		require.False(t, containsOID(types, colorOID), "quoted Color lookup must not fall back to color")

		types = load(`loadtypes_main."Color"`)
		require.True(t, containsOID(types, exactColorOID), "schema-qualified quoted Color lookup must return the loadtypes_main catalog OID")
		require.False(t, containsOID(types, colorOID), "schema-qualified quoted Color lookup must not fall back to color")
		require.False(t, containsOID(types, otherExactColorOID), "schema-qualified quoted Color lookup must not return the same-named type in another schema")

		types = load(`loadtypes_other."Color"`)
		require.True(t, containsOID(types, otherExactColorOID), "the second schema lookup must return its own quoted Color OID")
		require.False(t, containsOID(types, exactColorOID), "the second schema lookup must not return the loadtypes_main quoted Color OID")

		types = load("a.b")
		require.True(t, containsOID(types, dotOID), "raw dotted lookup must return the literal a.b catalog OID")

		types = load("loadtypes_main.a.b")
		require.True(t, containsOID(types, dotOID), "raw schema-qualified dotted lookup must return the literal a.b catalog OID")

		types = load(`"a.b"`)
		require.True(t, containsOID(types, dotOID), "SQL-quoted dotted lookup must return the literal a.b catalog OID")

		types = load(`loadtypes_main."a.b"`)
		require.True(t, containsOID(types, dotOID), "schema-qualified SQL-quoted dotted lookup must return the literal a.b catalog OID")

		types = load("a\"b")
		require.True(t, containsOID(types, quoteOID), "raw quote-containing lookup must return the literal quote catalog OID")

		types = load("loadtypes_main.a\"b")
		require.True(t, containsOID(types, quoteOID), "raw schema-qualified quote-containing lookup must return the literal quote catalog OID")

		types = load(`"a""b"`)
		require.True(t, containsOID(types, quoteOID), "SQL-quoted quote-containing lookup must return the literal quote catalog OID")

		types = load(`loadtypes_main."a""b"`)
		require.True(t, containsOID(types, quoteOID), "schema-qualified SQL-quoted quote-containing lookup must return the literal quote catalog OID")

		if utf8Database {
			utf8OID := oidForName("loadtypes_main", "Äbc")

			types = load("Äbc")
			require.True(t, containsOID(types, utf8OID), "exact UTF-8 catalog name must match")

			types = load("ÄBC")
			require.True(t, containsOID(types, utf8OID), "ASCII letters in an unquoted UTF-8 name must fold without changing non-ASCII characters")
		}
	})
}
