package pgxpool

import (
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type errRows struct {
	err error
}

func (errRows) Close()                                       {}
func (e errRows) Err() error                                 { return e.err }
func (errRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (errRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (errRows) Next() bool                                   { return false }
func (e errRows) Scan(dest ...any) error                     { return e.err }
func (e errRows) Values() ([]any, error)                     { return nil, e.err }
func (e errRows) RawValues() [][]byte                        { return nil }
func (e errRows) Conn() *pgx.Conn                            { return nil }
func (e errRows) TypeMap() *pgtype.Map                       { return nil }

type errRow struct {
	err error
}

func (e errRow) Scan(dest ...any) error { return e.err }

type poolRows struct {
	r          pgx.Rows
	c          *Conn
	err        error
	panicClose func() // closes the owning batch results after a panic
}

func (rows *poolRows) Close() {
	defer func() {
		if rows.c != nil {
			rows.c.Release()
			rows.c = nil
		}
	}()
	rows.r.Close()
}

func (rows *poolRows) Err() error {
	if rows.err != nil {
		return rows.err
	}
	return rows.r.Err()
}

func (rows *poolRows) CommandTag() pgconn.CommandTag {
	return rows.r.CommandTag()
}

func (rows *poolRows) FieldDescriptions() []pgconn.FieldDescription {
	return rows.r.FieldDescriptions()
}

func (rows *poolRows) Next() bool {
	if rows.err != nil {
		return false
	}

	panicked := true
	defer func() {
		if panicked {
			rows.Close()
			if rows.panicClose != nil {
				rows.panicClose()
			}
		}
	}()
	n := rows.r.Next()
	if !n {
		rows.Close()
	}
	panicked = false
	return n
}

func (rows *poolRows) Scan(dest ...any) error {
	panicked := true
	defer func() {
		if panicked {
			rows.Close()
			if rows.panicClose != nil {
				rows.panicClose()
			}
		}
	}()
	err := rows.r.Scan(dest...)
	if err != nil {
		rows.Close()
	}
	panicked = false
	return err
}

func (rows *poolRows) Values() ([]any, error) {
	panicked := true
	defer func() {
		if panicked {
			rows.Close()
			if rows.panicClose != nil {
				rows.panicClose()
			}
		}
	}()
	values, err := rows.r.Values()
	if err != nil {
		rows.Close()
	}
	panicked = false
	return values, err
}

func (rows *poolRows) RawValues() [][]byte {
	return rows.r.RawValues()
}

func (rows *poolRows) Conn() *pgx.Conn {
	return rows.r.Conn()
}

func (rows *poolRows) TypeMap() *pgtype.Map {
	return rows.r.TypeMap()
}

type poolRow struct {
	r          pgx.Row
	c          *Conn
	err        error
	panicClose func() // closes the owning batch results after a panic
}

func (row *poolRow) Scan(dest ...any) error {
	if row.err != nil {
		return row.err
	}

	panicked := true
	defer func() {
		if panicked {
			if row.c != nil {
				row.c.Release()
			}
			if row.panicClose != nil {
				row.panicClose()
			}
		}
	}()
	err := row.r.Scan(dest...)
	panicked = false
	if row.c != nil {
		row.c.Release()
	}
	return err
}
