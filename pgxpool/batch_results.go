package pgxpool

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type poolBatchResults struct {
	br       pgx.BatchResults
	b        *pgx.Batch
	c        *Conn
	tx       *Tx // owns c instead when the batch began a transaction
	aborting bool
}

func (br *poolBatchResults) Exec() (pgconn.CommandTag, error) {
	panicked := true
	defer func() {
		if panicked {
			br.closeOnPanic()
		}
	}()
	tag, err := br.br.Exec()
	panicked = false
	return tag, err
}

func (br *poolBatchResults) Query() (pgx.Rows, error) {
	panicked := true
	defer func() {
		if panicked {
			br.closeOnPanic()
		}
	}()
	rows, err := br.br.Query()
	panicked = false
	if err != nil {
		return rows, err
	}
	return &poolRows{r: rows, panicClose: br.closeOnPanic}, nil
}

func (br *poolBatchResults) QueryRow() pgx.Row {
	panicked := true
	defer func() {
		if panicked {
			br.closeOnPanic()
		}
	}()
	row := br.br.QueryRow()
	panicked = false
	return &poolRow{r: row, panicClose: br.closeOnPanic}
}

func (br *poolBatchResults) Close() error {
	panicked := true
	defer func() {
		if panicked && !br.aborting {
			br.closeOnPanic()
		}
		if br.c != nil {
			br.c.Release()
			br.c = nil
		}
	}()
	err := br.br.Close()
	panicked = false
	return err
}

// closeOnPanic drains the batch without running any remaining callbacks and, when the batch began a transaction,
// rolls it back so the connection is released. Secondary panics during cleanup are swallowed so the original panic
// propagates unchanged.
func (br *poolBatchResults) closeOnPanic() {
	if br.aborting {
		return
	}
	br.aborting = true

	if br.b != nil {
		for _, qq := range br.b.QueuedQueries {
			qq.Fn = nil
		}
	}

	func() {
		defer func() { _ = recover() }()
		_ = br.Close()
	}()

	if br.tx != nil {
		func() {
			defer func() { _ = recover() }()
			_ = br.tx.Rollback(context.Background())
		}()
	}
}

func (br *poolBatchResults) Tx() pgx.Tx {
	if br.tx == nil {
		return nil
	}
	return br.tx
}
