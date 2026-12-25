// Package evidence implements the immutable content-addressed evidence store
// and the transactional fact batches of V2.2.1 contract 02: exclusive temp
// file, length+SHA-256 verification, fsync, atomic no-overwrite digest
// publication, parent-directory fsync, then the DB reference. Any step
// failure never advances a cursor. Recovery only removes unreferenced,
// unheld orphans beyond the grace period and completes interrupted purges.
// Deprecated: evidence journal authority moves to fusion-evidence
// (dahai80/fusion-evidence#1). Delete at P1 cutover.
package evidence

import (
	"database/sql"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

// GracePeriod is how long an unreferenced orphan file is kept before
// recovery removes it. Crashes between publication and DB reference land
// inside this window and self-heal instead of losing evidence.
const GracePeriod = 24 * time.Hour

// Store is the evidence store rooted at dir, persisting references in st.
type Store struct {
	st   *store.Store
	root string
}

// New returns an evidence store rooted at dir (the evidence root, e.g.
// <data-root>/evidence) over the SQLite authority st.
func New(dir string, st *store.Store) *Store {
	return &Store{st: st, root: dir}
}

// DB exposes the underlying store for read-side queries in other packages.
func (s *Store) DB() *sql.DB { return s.st.DB() }
