package pgxpool

import (
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var errBatchAborted = errors.New("batch aborted after panic")

type poolBatchResults struct {
	br      pgx.BatchResults
	c       *Conn
	tx      *Tx // owns c instead when the batch began a transaction
	aborted bool
}

func (br *poolBatchResults) Exec() (pgconn.CommandTag, error) {
	if br.aborted {
		return pgconn.CommandTag{}, errBatchAborted
	}
	return br.br.Exec()
}

func (br *poolBatchResults) Query() (pgx.Rows, error) {
	if br.aborted {
		return errRows{err: errBatchAborted}, errBatchAborted
	}
	return br.br.Query()
}

func (br *poolBatchResults) QueryRow() pgx.Row {
	if br.aborted {
		return errRow{err: errBatchAborted}
	}
	return br.br.QueryRow()
}

func (br *poolBatchResults) Close() error {
	// A deferred Close runs again while the panic unwinds. It must not run the queued callbacks a second time.
	if br.aborted {
		return errBatchAborted
	}

	panicked := true
	defer func() {
		if panicked {
			br.aborted = true
			br.releaseConn()
		} else if br.c != nil {
			br.c.Release()
			br.c = nil
		}
	}()

	err := br.br.Close()
	panicked = false
	return err
}

// releaseConn returns the connection to the pool after a callback panic. Release destroys a connection that is
// busy, in a transaction, or closed, which is the state an undrained batch or an open batch transaction leaves
// behind, so the server rolls it back on disconnection. The batch transaction is marked closed first so a
// deferred Rollback cannot touch a connection that may already have been destroyed or reused.
func (br *poolBatchResults) releaseConn() {
	c := br.c
	if br.tx != nil {
		c = br.tx.c
		br.tx.c = nil
		br.tx.closed = true
	}
	br.c = nil
	if c != nil {
		c.Release()
	}
}

func (br *poolBatchResults) Tx() pgx.Tx {
	if br.tx == nil {
		return nil
	}
	return br.tx
}
