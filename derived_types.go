package pgx

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgtype"
)

/*
buildLoadDerivedTypesSQL generates the correct query for retrieving type information.

	pgVersion: the major version of the PostgreSQL server
*/
func buildLoadDerivedTypesSQL(pgVersion int64) string {
	supportsMultirange := (pgVersion >= 14)
	parts := make([]string, 0, 10)

	// Each of the type names provided might be found in pg_class or pg_type.
	// Raw exact names are matched before parsed names and folded fallback names for the same input.
	parts = append(parts, `
WITH RECURSIVE
input_names(raw_name, exact_schema, exact_type, folded_schema, folded_type) AS (
    SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[])
),
resolved_input_names(input_name, schema_name, type_name, use_raw) AS (
    SELECT i.raw_name,
           CASE WHEN name_match.has_exact THEN i.exact_schema ELSE i.folded_schema END,
           CASE WHEN name_match.has_exact THEN i.exact_type ELSE i.folded_type END,
           name_match.has_raw
    FROM input_names i
    CROSS JOIN LATERAL (
        SELECT (
            EXISTS (
                SELECT 1
                FROM pg_catalog.pg_class
                WHERE pg_catalog.pg_table_is_visible(pg_class.oid)
                  AND pg_class.reltype <> 0
                  AND pg_class.relname = i.raw_name
            )
            OR EXISTS (
                SELECT 1
                FROM pg_catalog.pg_class
                JOIN pg_catalog.pg_namespace n ON n.oid = pg_class.relnamespace
                WHERE pg_class.reltype <> 0
                  AND n.nspname || '.' || pg_class.relname = i.raw_name
            )
            OR EXISTS (
                SELECT 1
                FROM pg_catalog.pg_type
                WHERE pg_type.typname = i.raw_name
            )
            OR EXISTS (
                SELECT 1
                FROM pg_catalog.pg_type
                JOIN pg_catalog.pg_namespace n ON n.oid = pg_type.typnamespace
                WHERE n.nspname || '.' || pg_type.typname = i.raw_name
            )
        ) AS has_raw,
        (
            EXISTS (
                SELECT 1
                FROM pg_catalog.pg_class
                WHERE i.exact_schema = ''
                  AND pg_catalog.pg_type_is_visible(pg_class.reltype)
                  AND pg_class.reltype <> 0
                  AND pg_class.relname = i.exact_type
            )
            OR EXISTS (
                SELECT 1
                FROM pg_catalog.pg_class
                JOIN pg_catalog.pg_namespace n ON n.oid = pg_class.relnamespace
                WHERE i.exact_schema <> ''
                  AND pg_class.reltype <> 0
                  AND n.nspname = i.exact_schema
                  AND pg_class.relname = i.exact_type
            )
            OR EXISTS (
                SELECT 1
                FROM pg_catalog.pg_type
                WHERE i.exact_schema = ''
                  AND pg_catalog.pg_type_is_visible(pg_type.oid)
                  AND pg_type.typname = i.exact_type
            )
            OR EXISTS (
                SELECT 1
                FROM pg_catalog.pg_type
                JOIN pg_catalog.pg_namespace n ON n.oid = pg_type.typnamespace
                WHERE i.exact_schema <> ''
                  AND n.nspname = i.exact_schema
                  AND pg_type.typname = i.exact_type
            )
        ) AS has_exact
    ) name_match
),
-- find the OIDs in pg_class which match one of the provided type names
selected_classes(oid,reltype) AS (
    -- this query uses the namespace search path, so will match type names without a schema prefix
    SELECT pg_class.oid, pg_class.reltype
    FROM resolved_input_names i
    JOIN pg_catalog.pg_class ON (
        (i.use_raw AND pg_catalog.pg_table_is_visible(pg_class.oid) AND pg_class.relname = i.input_name)
        OR (NOT i.use_raw AND i.schema_name = '' AND pg_catalog.pg_type_is_visible(pg_class.reltype) AND pg_class.relname = i.type_name)
      )
UNION ALL
    -- this query matches schema-qualified raw input exactly, or the parsed schema prefix when raw did not match
    SELECT pg_class.oid, pg_class.reltype
    FROM pg_catalog.pg_class
    JOIN pg_catalog.pg_namespace n ON n.oid = pg_class.relnamespace
    JOIN resolved_input_names i ON (
        (i.use_raw AND n.nspname || '.' || pg_class.relname = i.input_name)
        OR (NOT i.use_raw AND i.schema_name <> '' AND n.nspname = i.schema_name AND pg_class.relname = i.type_name)
    )
),
selected_types(oid) AS (
    -- collect the OIDs from pg_types which correspond to the selected classes
    SELECT reltype AS oid
    FROM selected_classes
UNION ALL
    -- as well as any other type names which match our criteria
    SELECT pg_type.oid
    FROM resolved_input_names i
    JOIN pg_catalog.pg_type ON (
        (i.use_raw AND pg_type.typname = i.input_name)
        OR (NOT i.use_raw AND i.schema_name = '' AND pg_catalog.pg_type_is_visible(pg_type.oid) AND pg_type.typname = i.type_name)
    )
UNION ALL
    SELECT pg_type.oid
    FROM pg_catalog.pg_type
    JOIN pg_catalog.pg_namespace n ON n.oid = pg_type.typnamespace
    JOIN resolved_input_names i ON (
        (i.use_raw AND n.nspname || '.' || pg_type.typname = i.input_name)
        OR (NOT i.use_raw AND i.schema_name <> '' AND n.nspname = i.schema_name AND pg_type.typname = i.type_name)
    )
),
-- this builds a parent/child mapping of objects, allowing us to know
-- all the child (ie: dependent) types that a parent (type) requires
-- As can be seen, there are 3 ways this can occur (the last of which
-- is due to being a composite class, where the composite fields are children)
pc(parent, child) AS (
    -- typtype = 'b' AND typelem != 0 is not sufficient to identify an array type: some
    -- scalar types (box, point, line, lseg, name, ...) also set typelem to describe their
    -- internal C representation. typcategory = 'A' is the reliable "is an array" signal.
    SELECT parent.oid, parent.typelem
    FROM pg_type parent
    WHERE parent.typtype = 'b' AND parent.typelem != 0 AND parent.typcategory = 'A'
UNION ALL
    SELECT parent.oid, parent.typbasetype
    FROM pg_type parent
    WHERE parent.typtypmod = -1 AND parent.typbasetype != 0
UNION ALL
    SELECT pg_type.oid, atttypid
    FROM pg_attribute
    INNER JOIN pg_class ON (pg_class.oid = pg_attribute.attrelid)
    INNER JOIN pg_type ON (pg_type.oid = pg_class.reltype)
    WHERE NOT attisdropped
      AND attnum > 0
),
-- Now construct a recursive query which includes a 'depth' element.
-- This is used to ensure that the "youngest" children are registered before
-- their parents.
-- Deduplicate relationships at each depth so shared dependencies do not
-- multiply the work at every level of a nested composite type.
relationships(parent, child, depth) AS (
    SELECT DISTINCT 0::OID, selected_types.oid, 0
    FROM selected_types
UNION ALL
    SELECT pg_type.oid AS parent, pg_attribute.atttypid AS child, 1
    FROM selected_classes c
    inner join pg_type ON (c.reltype = pg_type.oid)
    inner join pg_attribute on (c.oid = pg_attribute.attrelid)
UNION
    SELECT pc.parent, pc.child, relationships.depth + 1
    FROM pc
    INNER JOIN relationships ON (pc.parent = relationships.child)
),
-- composite fields need to be encapsulated as a couple of arrays to provide the required information for registration
composite AS (
    SELECT pg_type.oid, ARRAY_AGG(attname ORDER BY attnum) AS attnames, ARRAY_AGG(atttypid ORDER BY ATTNUM) AS atttypids
    FROM pg_attribute
    INNER JOIN pg_class ON (pg_class.oid = pg_attribute.attrelid)
    INNER JOIN pg_type ON (pg_type.oid = pg_class.reltype)
    WHERE NOT attisdropped
      AND attnum > 0
    GROUP BY pg_type.oid
)
-- Bring together this information, showing all the information which might possibly be required
-- to complete the registration, applying filters to only show the items which relate to the selected
-- types/classes.
SELECT typname,
       pg_namespace.nspname,
       typtype,
       typbasetype,
       typelem,
       typdelim,
       pg_type.oid,`)
	if supportsMultirange {
		parts = append(parts, `
       COALESCE(multirange.rngtypid, 0) AS rngtypid,`)
	} else {
		parts = append(parts, `
       0 AS rngtypid,`)
	}
	parts = append(parts, `
       COALESCE(pg_range.rngsubtype, 0) AS rngsubtype,
       attnames, atttypids
    FROM relationships
    INNER JOIN pg_type ON (pg_type.oid = relationships.child)
    LEFT OUTER JOIN pg_range ON (pg_type.oid = pg_range.rngtypid)`)
	if supportsMultirange {
		parts = append(parts, `
    LEFT OUTER JOIN pg_range multirange ON (pg_type.oid = multirange.rngmultitypid)`)
	}

	parts = append(parts, `
    LEFT OUTER JOIN composite USING (oid)
    LEFT OUTER JOIN pg_namespace ON (pg_type.typnamespace = pg_namespace.oid)
    -- Only emit typtype = 'b' rows that are true arrays (typcategory = 'A'). Other base
    -- types, including ones with a non-zero typelem for non-array reasons (box, point,
    -- line, lseg, name, ...), already have a codec registered and must not be re-emitted,
    -- or LoadTypes will overwrite their correct codec with a bogus ArrayCodec.
    WHERE NOT (typtype = 'b' AND NOT (typelem != 0 AND typcategory = 'A'))`)
	parts = append(parts, `
    GROUP BY typname, pg_namespace.nspname, typtype, typbasetype, typelem, typdelim, pg_type.oid, pg_range.rngsubtype,`)
	if supportsMultirange {
		parts = append(parts, `
        multirange.rngtypid,`)
	}
	parts = append(parts, `
        attnames, atttypids
    ORDER BY MAX(depth) desc, typname;`)
	return strings.Join(parts, "")
}

type loadTypeNameParts struct {
	exactSchema  string
	exactType    string
	foldedSchema string
	foldedType   string
}

func foldASCIIUpper(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

func isUnquotedIdentifierStart(b byte) bool {
	return b == '_' || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || b >= 0x80
}

func isUnquotedIdentifierContinue(b byte) bool {
	return isUnquotedIdentifierStart(b) || (b >= '0' && b <= '9') || b == '$'
}

// parseLoadTypeName splits a possibly schema-qualified type name and removes
// SQL identifier quotes. Unquoted portions fold ASCII A-Z only, matching
// PostgreSQL's identifier folding. Quoted portions are case-sensitive.
func parseLoadTypeName(typeName string) (loadTypeNameParts, bool) {
	var exactParts []string
	var foldedParts []string
	pos := 0

	for {
		if pos >= len(typeName) {
			return loadTypeNameParts{}, false
		}

		var exact strings.Builder
		var folded strings.Builder
		if typeName[pos] == '"' {
			pos++
			closed := false
			for pos < len(typeName) {
				c := typeName[pos]
				if c == '"' {
					if pos+1 < len(typeName) && typeName[pos+1] == '"' {
						exact.WriteByte('"')
						folded.WriteByte('"')
						pos += 2
						continue
					}
					closed = true
					pos++
					break
				}
				exact.WriteByte(c)
				folded.WriteByte(c)
				pos++
			}
			if !closed || exact.Len() == 0 {
				return loadTypeNameParts{}, false
			}
			if pos < len(typeName) && typeName[pos] != '.' {
				return loadTypeNameParts{}, false
			}
		} else {
			partStart := pos
			for pos < len(typeName) && typeName[pos] != '.' {
				c := typeName[pos]
				if c == '"' {
					return loadTypeNameParts{}, false
				}
				if pos == partStart {
					if !isUnquotedIdentifierStart(c) {
						return loadTypeNameParts{}, false
					}
				} else if !isUnquotedIdentifierContinue(c) {
					return loadTypeNameParts{}, false
				}
				exact.WriteByte(c)
				folded.WriteByte(foldASCIIUpper(c))
				pos++
			}
			if exact.Len() == 0 {
				return loadTypeNameParts{}, false
			}
		}

		exactParts = append(exactParts, exact.String())
		foldedParts = append(foldedParts, folded.String())
		if pos == len(typeName) {
			break
		}
		pos++
	}

	if len(exactParts) > 2 {
		return loadTypeNameParts{}, false
	}

	if len(exactParts) == 2 {
		return loadTypeNameParts{
			exactSchema:  exactParts[0],
			exactType:    exactParts[1],
			foldedSchema: foldedParts[0],
			foldedType:   foldedParts[1],
		}, true
	}

	return loadTypeNameParts{
		exactType:  exactParts[0],
		foldedType: foldedParts[0],
	}, true
}

type derivedTypeInfo struct {
	Oid, Typbasetype, Typelem, Rngsubtype, Rngtypid uint32
	TypeName, Typtype, NspName, Typdelim            string
	Attnames                                        []string
	Atttypids                                       []uint32
}

func parseTypeDelimiter(typdelim string) byte {
	if typdelim == "" {
		return 0
	}
	return typdelim[0]
}

// LoadTypes performs a single (complex) query, returning all the required
// information to register the named types, as well as any other types directly
// or indirectly required to complete the registration.
// The result of this call can be passed into RegisterTypes to complete the process.
func (c *Conn) LoadTypes(ctx context.Context, typeNames []string) ([]*pgtype.Type, error) {
	m := c.TypeMap()
	if len(typeNames) == 0 {
		return nil, fmt.Errorf("No type names were supplied.")
	}

	exactSchemas := make([]string, len(typeNames))
	exactTypes := make([]string, len(typeNames))
	foldedSchemas := make([]string, len(typeNames))
	foldedTypes := make([]string, len(typeNames))
	for i, typeName := range typeNames {
		parts, valid := parseLoadTypeName(typeName)
		if valid {
			exactSchemas[i] = parts.exactSchema
			exactTypes[i] = parts.exactType
			foldedSchemas[i] = parts.foldedSchema
			foldedTypes[i] = parts.foldedType
		}
	}

	// Disregard server version errors. This will result in
	// the SQL not support recent structures such as multirange
	serverVersion, _ := serverVersion(c)
	sql := buildLoadDerivedTypesSQL(serverVersion)
	rows, err := c.Query(ctx, sql, QueryResultFormats{TextFormatCode}, typeNames, exactSchemas, exactTypes, foldedSchemas, foldedTypes)
	if err != nil {
		return nil, fmt.Errorf("While generating load types query: %w", err)
	}
	defer rows.Close()
	result := make([]*pgtype.Type, 0, 100)
	for rows.Next() {
		ti := derivedTypeInfo{}
		err = rows.Scan(&ti.TypeName, &ti.NspName, &ti.Typtype, &ti.Typbasetype, &ti.Typelem, &ti.Typdelim, &ti.Oid, &ti.Rngtypid, &ti.Rngsubtype, &ti.Attnames, &ti.Atttypids)
		if err != nil {
			return nil, fmt.Errorf("While scanning type information: %w", err)
		}
		var type_ *pgtype.Type
		switch ti.Typtype {
		case "b": // array
			dt, ok := m.TypeForOID(ti.Typelem)
			if !ok {
				return nil, fmt.Errorf("Array element OID %v not registered while loading pgtype %q", ti.Typelem, ti.TypeName)
			}
			type_ = &pgtype.Type{Name: ti.TypeName, OID: ti.Oid, Codec: &pgtype.ArrayCodec{ElementType: dt, Delimiter: parseTypeDelimiter(ti.Typdelim)}}
		case "c": // composite
			var fields []pgtype.CompositeCodecField
			for i, fieldName := range ti.Attnames {
				dt, ok := m.TypeForOID(ti.Atttypids[i])
				if !ok {
					return nil, fmt.Errorf("Unknown field for composite type %q:  field %q (OID %v) is not already registered.", ti.TypeName, fieldName, ti.Atttypids[i])
				}
				fields = append(fields, pgtype.CompositeCodecField{Name: fieldName, Type: dt})
			}

			type_ = &pgtype.Type{Name: ti.TypeName, OID: ti.Oid, Codec: &pgtype.CompositeCodec{Fields: fields}}
		case "d": // domain
			dt, ok := m.TypeForOID(ti.Typbasetype)
			if !ok {
				return nil, fmt.Errorf("Domain base type OID %v was not already registered, needed for %q", ti.Typbasetype, ti.TypeName)
			}

			type_ = &pgtype.Type{Name: ti.TypeName, OID: ti.Oid, Codec: dt.Codec}
		case "e": // enum
			type_ = &pgtype.Type{Name: ti.TypeName, OID: ti.Oid, Codec: &pgtype.EnumCodec{}}
		case "r": // range
			dt, ok := m.TypeForOID(ti.Rngsubtype)
			if !ok {
				return nil, fmt.Errorf("Range element OID %v was not already registered, needed for %q", ti.Rngsubtype, ti.TypeName)
			}

			type_ = &pgtype.Type{Name: ti.TypeName, OID: ti.Oid, Codec: &pgtype.RangeCodec{ElementType: dt}}
		case "m": // multirange
			dt, ok := m.TypeForOID(ti.Rngtypid)
			if !ok {
				return nil, fmt.Errorf("Multirange element OID %v was not already registered, needed for %q", ti.Rngtypid, ti.TypeName)
			}

			type_ = &pgtype.Type{Name: ti.TypeName, OID: ti.Oid, Codec: &pgtype.MultirangeCodec{ElementType: dt}}
		default:
			return nil, fmt.Errorf("Unknown typtype %q was found while registering %q", ti.Typtype, ti.TypeName)
		}

		// the type_ is impossible to be null
		m.RegisterType(type_)
		if ti.NspName != "" {
			nspType := &pgtype.Type{Name: ti.NspName + "." + type_.Name, OID: type_.OID, Codec: type_.Codec}
			m.RegisterType(nspType)
			result = append(result, nspType)
		}
		result = append(result, type_)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("While processing rows: %w", err)
	}

	return result, nil
}

// serverVersion returns the postgresql server version.
func serverVersion(c *Conn) (int64, error) {
	serverVersionStr := c.PgConn().ParameterStatus("server_version")
	serverVersionStr = regexp.MustCompile(`^[0-9]+`).FindString(serverVersionStr)
	// if not PostgreSQL do nothing
	if serverVersionStr == "" {
		return 0, fmt.Errorf("Cannot identify server version in %q", serverVersionStr)
	}

	version, err := strconv.ParseInt(serverVersionStr, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("postgres version parsing failed: %w", err)
	}
	return version, nil
}
