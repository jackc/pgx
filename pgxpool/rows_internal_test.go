package pgxpool

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type panicRows struct{ closed bool }

func (r *panicRows) Close()                                       { r.closed = true }
func (r *panicRows) Err() error                                   { return nil }
func (r *panicRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (r *panicRows) FieldDescriptions() []pgconn.FieldDescription { return nil }
func (r *panicRows) Next() bool                                   { return true }
func (r *panicRows) Scan(dest ...any) error                       { panic("scan panic") }
func (r *panicRows) Values() ([]any, error)                       { panic("values panic") }
func (r *panicRows) RawValues() [][]byte                          { return nil }
func (r *panicRows) Conn() *pgx.Conn                              { return nil }
func (r *panicRows) TypeMap() *pgtype.Map                         { return nil }

func TestPoolRowsScanPanicClosesRows(t *testing.T) {
	fake := &panicRows{}
	rows := &poolRows{r: fake}
	defer func() {
		if recover() == nil {
			t.Fatal("expected Scan to panic")
		}
		if !fake.closed {
			t.Fatal("rows were not closed after Scan panic; pool connection would leak")
		}
	}()
	_ = rows.Scan()
}

func TestPoolRowsValuesPanicClosesRows(t *testing.T) {
	fake := &panicRows{}
	rows := &poolRows{r: fake}
	defer func() {
		if recover() == nil {
			t.Fatal("expected Values to panic")
		}
		if !fake.closed {
			t.Fatal("rows were not closed after Values panic; pool connection would leak")
		}
	}()
	_, _ = rows.Values()
}
