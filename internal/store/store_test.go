package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
)

func TestOpenMigrateTwice(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(filepath.Join(dir, "factory-ai.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	}()

	if err := s.Migrate(); err != nil {
		t.Fatalf("first migrate: %v", err)
	}

	assertTables(t, s)
	assertIndexes(t, s)
	assertPragmas(t, s)

	migrations, err := loadMigrations()
	if err != nil {
		t.Fatalf("load embedded migrations: %v", err)
	}
	latestVersion := migrations[len(migrations)-1].version

	var version int
	if err := s.db.QueryRow("SELECT COALESCE(MAX(version), 0) FROM schema_migrations").Scan(&version); err != nil {
		t.Fatalf("read schema_migrations version: %v", err)
	}
	if version != latestVersion {
		t.Errorf("applied schema version = %d, want %d", version, latestVersion)
	}

	// Seed one row after the first migrate; the second migrate must be a
	// no-op that preserves existing data (no destructive re-apply).
	_, err = s.db.Exec(
		"INSERT INTO leads (id, source, external_ref, title, status, created_at, updated_at) " +
			"VALUES ('l-1', 'email', 'ref-1', 'seed lead', 'new', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
	)
	if err != nil {
		t.Fatalf("seed lead row: %v", err)
	}

	if err := s.Migrate(); err != nil {
		t.Fatalf("second migrate: %v", err)
	}

	var migrationRows int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM schema_migrations").Scan(&migrationRows); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	// Version numbers may have gaps (reserved migrations); the no-op
	// contract is one row per applied migration file.
	if migrationRows != len(migrations) {
		t.Errorf("schema_migrations rows after second migrate = %d, want %d", migrationRows, len(migrations))
	}

	var leadRows int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM leads").Scan(&leadRows); err != nil {
		t.Fatalf("count leads: %v", err)
	}
	if leadRows != 1 {
		t.Errorf("leads rows after second migrate = %d, want 1 (data must survive no-op migrate)", leadRows)
	}

	// Unique index leads(source, external_ref) must reject duplicates.
	_, err = s.db.Exec(
		"INSERT INTO leads (id, source, external_ref, status, created_at, updated_at) " +
			"VALUES ('l-2', 'email', 'ref-1', 'new', '2026-01-02T00:00:00Z', '2026-01-02T00:00:00Z')",
	)
	if err == nil {
		t.Error("duplicate leads(source, external_ref) insert succeeded, want UNIQUE constraint violation")
	}
}

// assertTables verifies every schema v1 table (ten spec tables plus
// schema_migrations) is SELECT-able from sqlite_master.
func assertTables(t *testing.T, s *Store) {
	t.Helper()
	want := map[string]bool{
		"leads":               false,
		"projects":            false,
		"stage_runs":          false,
		"artifacts":           false,
		"approvals":           false,
		"review_results":      false,
		"events":              false,
		"costs":               false,
		"adapters_state":      false,
		"delivery":            false,
		"transmit_receipts":   false,
		"reports":             false,
		"source_feedback":     false,
		"access_policy":       false,
		"retention_reference": false,
		"retention_hold":      false,
		"pending_purge":       false,
		"purge_tombstone":     false,
		"schema_migrations":   false,
	}
	rows, err := s.db.Query("SELECT name FROM sqlite_master WHERE type = 'table'")
	if err != nil {
		t.Fatalf("query sqlite_master tables: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan table name: %v", err)
		}
		if _, ok := want[name]; ok {
			want[name] = true
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate tables: %v", err)
	}
	for name, found := range want {
		if !found {
			t.Errorf("table %q not SELECT-able from sqlite_master", name)
		}
	}
}

// assertIndexes verifies the two required indexes exist in sqlite_master.
func assertIndexes(t *testing.T, s *Store) {
	t.Helper()
	want := map[string]bool{
		"idx_leads_source_external_ref":  false,
		"idx_events_entity_entity_id":    false,
		"idx_runs_project_stage":         false,
		"idx_runs_open_per_stage":        false,
		"idx_transmit_receipts_delivery": false,
		"one_active_policy":              false,
		"retention_hold_reference":       false,
		"pending_purge_incomplete":       false,
	}
	rows, err := s.db.Query("SELECT name FROM sqlite_master WHERE type = 'index'")
	if err != nil {
		t.Fatalf("query sqlite_master indexes: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan index name: %v", err)
		}
		if _, ok := want[name]; ok {
			want[name] = true
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate indexes: %v", err)
	}
	for name, found := range want {
		if !found {
			t.Errorf("index %q not found in sqlite_master", name)
		}
	}
}

// assertPragmas verifies the connection-level pragmas Open must enforce:
// WAL journal mode, foreign keys ON, busy timeout 5000 ms.
func assertPragmas(t *testing.T, s *Store) {
	t.Helper()
	var mode string
	if err := s.db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
		t.Fatalf("read journal_mode: %v", err)
	}
	if mode != "wal" {
		t.Errorf("journal_mode = %q, want \"wal\"", mode)
	}

	var fk int
	if err := s.db.QueryRow("PRAGMA foreign_keys").Scan(&fk); err != nil {
		t.Fatalf("read foreign_keys: %v", err)
	}
	if fk != 1 {
		t.Errorf("foreign_keys = %d, want 1", fk)
	}

	var busy int
	if err := s.db.QueryRow("PRAGMA busy_timeout").Scan(&busy); err != nil {
		t.Fatalf("read busy_timeout: %v", err)
	}
	if busy != 5000 {
		t.Errorf("busy_timeout = %d, want 5000", busy)
	}

	var synchronous, secureDelete int
	if err := s.WriteDB().QueryRow("PRAGMA synchronous").Scan(&synchronous); err != nil {
		t.Fatalf("read synchronous: %v", err)
	}
	if synchronous != 2 {
		t.Errorf("synchronous = %d, want FULL (2)", synchronous)
	}
	if err := s.WriteDB().QueryRow("PRAGMA secure_delete").Scan(&secureDelete); err != nil {
		t.Fatalf("read secure_delete: %v", err)
	}
	if secureDelete != 1 {
		t.Errorf("secure_delete = %d, want ON (1)", secureDelete)
	}
}

func TestWritePoolIsSingleConnectionAndReadPoolSeparate(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "pools.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if st.WriteDB() == st.ReadDB() {
		t.Fatal("write and read handles must be separate pools")
	}
	if got := st.WriteDB().Stats().MaxOpenConnections; got != 1 {
		t.Fatalf("write max connections=%d, want 1", got)
	}
	if got := st.ReadDB().Stats().MaxOpenConnections; got <= 1 {
		t.Fatalf("read max connections=%d, want a separate concurrent read pool", got)
	}
	var writeSync, readFK int
	if err := st.WriteDB().QueryRow("PRAGMA synchronous").Scan(&writeSync); err != nil {
		t.Fatal(err)
	}
	if err := st.ReadDB().QueryRow("PRAGMA foreign_keys").Scan(&readFK); err != nil {
		t.Fatal(err)
	}
	if writeSync != 2 || readFK != 1 {
		t.Fatalf("write synchronous=%d read foreign_keys=%d", writeSync, readFK)
	}
}

func TestEveryWriteConnectionStartsWithSecureDeleteAndFullSync(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "connection.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for i := 0; i < 3; i++ {
		conn, err := st.WriteDB().Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		var synchronous, secureDelete int
		if err := conn.QueryRowContext(context.Background(), "PRAGMA synchronous").Scan(&synchronous); err != nil {
			t.Fatal(err)
		}
		if err := conn.QueryRowContext(context.Background(), "PRAGMA secure_delete").Scan(&secureDelete); err != nil {
			t.Fatal(err)
		}
		if synchronous != 2 || secureDelete != 1 {
			t.Fatalf("connection %d synchronous=%d secure_delete=%d", i, synchronous, secureDelete)
		}
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWriteTxUsesImmediateLockAndRollsBack(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "write.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	second, err := sql.Open("sqlite", "file:"+filepath.Join(filepath.Dir(st.path()), "write.db")+"?_pragma=busy_timeout(50)")
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- st.WriteTx(context.Background(), func(tx WriteTx) error {
			close(started)
			_, err := tx.ExecContext(context.Background(), "INSERT INTO leads (id, source, external_ref, status, created_at, updated_at) VALUES ('lock-lead', 'email', 'lock-ref', 'new', '2026-01-01', '2026-01-01')")
			if err != nil {
				return err
			}
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := second.Exec("INSERT INTO leads (id, source, external_ref, status, created_at, updated_at) VALUES ('other-lead', 'email', 'other-ref', 'new', '2026-01-01', '2026-01-01')")
				if err == nil {
					t.Error("independent writer acquired lock during immediate write transaction")
				}
			}()
			wg.Wait()
			return sql.ErrNoRows
		})
	}()
	<-started
	if err := <-done; err != sql.ErrNoRows {
		t.Fatalf("write transaction error=%v, want injected rollback", err)
	}
	var count int
	if err := st.ReadDB().QueryRow("SELECT COUNT(*) FROM leads WHERE id = 'lock-lead'").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("rolled back rows=%d", count)
	}
}
