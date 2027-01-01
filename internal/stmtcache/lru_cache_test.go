package stmtcache

import (
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestRemoveInvalidatedReleasesOversizedBuffers(t *testing.T) {
	cache := NewLRUCache(1)
	for i := range 100 {
		cache.Put(&pgconn.StatementDescription{SQL: fmt.Sprintf("select %d", i)})
	}
	if len(cache.invalidStmts) == 0 {
		t.Fatal("expected invalidated statements")
	}

	cache.RemoveInvalidated()

	if cache.invalidStmts != nil {
		t.Fatalf("invalidStmts retained capacity %d after RemoveInvalidated", cap(cache.invalidStmts))
	}
	if len(cache.invalidSet) != 0 {
		t.Fatalf("invalidSet has %d entries after RemoveInvalidated", len(cache.invalidSet))
	}
}
