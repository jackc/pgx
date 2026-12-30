package pgxpool

import (
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type poolBatchResults struct {
	br pgx.BatchResults
	c  *Conn
	tx *Tx // owns c instead when the batch began a transaction
}

func (br *poolBatchResults) Exec() (pgconn.CommandTag, error) {
	panicked := true
	defer func() {
		if panicked {
			br.Close()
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
			br.Close()
		}
	}()
	rows, err := br.br.Query()
	panicked = false
	if err != nil {
		return rows, err
	}
	return &poolRows{r: rows, panicClose: func() { br.Close() }}, nil
}

func (br *poolBatchResults) QueryRow() pgx.Row {
	panicked := true
	defer func() {
		if panicked {
			br.Close()
		}
	}()
	row := br.br.QueryRow()
	panicked = false
	return &poolRow{r: row, panicClose: func() { br.Close() }}
}

func (br *poolBatchResults) Close() error {
	defer func() {
		if br.c != nil {
			br.c.Release()
			br.c = nil
		}
	}()
	return br.br.Close()
}

func (br *poolBatchResults) Tx() pgx.Tx {
	if br.tx == nil {
		return nil
	}
	return br.tx
}
