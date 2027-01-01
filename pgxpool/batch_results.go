package pgxpool

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var errBatchAborted = errors.New("batch aborted: connection closed after panic")

type poolBatchResults struct {
	br      pgx.BatchResults
	c       *Conn
	tx      *Tx // owns c instead when the batch began a transaction
	aborted bool
}

func (br *poolBatchResults) Exec() (pgconn.CommandTag, error) {
	return br.br.Exec()
}

func (br *poolBatchResults) Query() (pgx.Rows, error) {
	return br.br.Query()
}

func (br *poolBatchResults) QueryRow() pgx.Row {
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
			br.destroyConn()
		} else if br.c != nil {
			br.c.Release()
			br.c = nil
		}
	}()

	err := br.br.Close()
	panicked = false
	return err
}

// destroyConn closes the connection and returns it to the pool, which destroys it. The batch is not drained and any
// open transaction is rolled back by the server when it sees the disconnection.
func (br *poolBatchResults) destroyConn() {
	c := br.c
	if br.tx != nil {
		c = br.tx.c
		br.tx.c = nil
		br.tx.closed = true
	}
	br.c = nil
	if c == nil {
		return
	}
	defer c.Release()

	// The context must not be context.Background: only then does Close stop a context watch still in progress.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = c.Conn().Close(ctx)
}

func (br *poolBatchResults) Tx() pgx.Tx {
	if br.tx == nil {
		return nil
	}
	return br.tx
}
