package store

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"

	_ "modernc.org/sqlite"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

// driverName is the modernc.org/sqlite registration name (cgo-free driver).
const driverName = "sqlite"

const busyTimeoutMs = 5000

// Store wraps the control plane SQLite database handle.
type Store struct {
	db     *sql.DB
	readDB *sql.DB
	dbPath string
}

type WriteTx interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// migration is one embedded forward-only schema step.
type migration struct {
	version int
	name    string
	script  string
}

// Open opens (creating if needed) the SQLite database at path. WAL mode,
// foreign key enforcement, and a 5s busy timeout are applied per connection
// through DSN pragmas so every pooled connection gets them, not just the first.
func Open(path string) (*Store, error) {
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(%d)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_txlock=immediate&_pragma=synchronous(FULL)&_pragma=secure_delete(1)", path, busyTimeoutMs)
	db, err := sql.Open(driverName, dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite db %s: %w", path, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite db %s: %w", path, err)
	}
	readDSN := fmt.Sprintf("file:%s?_pragma=busy_timeout(%d)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=query_only(1)", path, busyTimeoutMs)
	readDB, err := sql.Open(driverName, readDSN)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("open sqlite read pool %s: %w", path, err)
	}
	readDB.SetMaxOpenConns(8)
	if err := readDB.Ping(); err != nil {
		_ = readDB.Close()
		_ = db.Close()
		return nil, fmt.Errorf("ping sqlite read pool %s: %w", path, err)
	}
	log.Printf("store: opened db=%s journal_mode=wal foreign_keys=on busy_timeout=%d write_connections=1 read_connections=8 synchronous=full secure_delete=on", path, busyTimeoutMs)
	return &Store{db: db, readDB: readDB, dbPath: path}, nil
}

// Migrate brings the database up to the latest embedded schema version.
// Migrations are forward-only: already-applied versions are skipped and
// nothing is ever rewritten. Each migration runs in its own transaction
// together with its schema_migrations row, so a failure aborts startup and
// leaves the database at the last consistent version (fail-closed).
func (s *Store) Migrate() error {
	if _, err := s.db.Exec(`
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    INTEGER PRIMARY KEY,
			applied_at TEXT NOT NULL
		)
	`); err != nil {
		return fmt.Errorf("create schema_migrations table: %w", err)
	}

	var current int
	if err := s.db.QueryRow("SELECT COALESCE(MAX(version), 0) FROM schema_migrations").Scan(&current); err != nil {
		return fmt.Errorf("read current schema version: %w", err)
	}

	migrations, err := loadMigrations()
	if err != nil {
		return err
	}

	maxVersion := migrations[len(migrations)-1].version
	if current > maxVersion {
		return fmt.Errorf("database schema version %d is ahead of embedded migrations (max version %d); refusing to run", current, maxVersion)
	}

	applied := 0
	for _, m := range migrations {
		if m.version <= current {
			continue
		}
		if err := s.applyMigration(m); err != nil {
			return err
		}
		applied++
	}

	if applied == 0 {
		log.Printf("store: schema up to date version=%d (migrate no-op)", current)
	} else {
		log.Printf("store: migrations applied count=%d schema_version=%d", applied, maxVersion)
	}
	return nil
}

// applyMigration runs one migration script plus its schema_migrations row
// inside a single transaction.
func (s *Store) applyMigration(m migration) error {
	log.Printf("store: applying migration version=%d file=%s", m.version, m.name)
	tx, err := s.db.Begin()
	if err != nil {
		return fmt.Errorf("begin transaction for migration %d: %w", m.version, err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()

	if _, err = tx.Exec(m.script); err != nil {
		return fmt.Errorf("apply migration %d (%s): %w", m.version, m.name, err)
	}
	if _, err = tx.Exec(
		"INSERT INTO schema_migrations (version, applied_at) VALUES (?, strftime('%Y-%m-%dT%H:%M:%SZ','now'))",
		m.version,
	); err != nil {
		return fmt.Errorf("record migration %d in schema_migrations: %w", m.version, err)
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("commit migration %d: %w", m.version, err)
	}
	log.Printf("store: migration applied version=%d file=%s", m.version, m.name)
	return nil
}

// loadMigrations parses the embedded migration files sorted by version.
// Version numbers must be unique; a duplicate is a build-time content error
// and fails closed.
func loadMigrations() ([]migration, error) {
	entries, err := migrationsFS.ReadDir("migrations")
	if err != nil {
		return nil, fmt.Errorf("read embedded migrations directory: %w", err)
	}

	var out []migration
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		version, err := parseMigrationVersion(e.Name())
		if err != nil {
			return nil, err
		}
		script, err := migrationsFS.ReadFile("migrations/" + e.Name())
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", e.Name(), err)
		}
		out = append(out, migration{version: version, name: e.Name(), script: string(script)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].version < out[j].version })

	for i := 1; i < len(out); i++ {
		if out[i].version == out[i-1].version {
			return nil, fmt.Errorf("duplicate migration version %d in %s and %s", out[i].version, out[i-1].name, out[i].name)
		}
	}
	return out, nil
}

// parseMigrationVersion extracts the numeric version from a file named
// NNNN_description.sql.
func parseMigrationVersion(name string) (int, error) {
	stem := strings.TrimSuffix(name, ".sql")
	digits := stem
	if i := strings.IndexByte(stem, '_'); i >= 0 {
		digits = stem[:i]
	}
	version, err := strconv.Atoi(digits)
	if err != nil {
		return 0, fmt.Errorf("migration file %s: invalid version prefix %q (want NNNN_description.sql)", name, stem)
	}
	if version <= 0 {
		return 0, fmt.Errorf("migration file %s: version must be positive, got %d", name, version)
	}
	return version, nil
}

// DB returns the underlying SQLite handle. Callers use it to coordinate
// multiple writers on one pool — e.g. building an events.Log on the same
// database or beginning a transaction that spans packages. Ownership of the
// handle stays with the Store; Close remains the Store's job.
func (s *Store) DB() *sql.DB {
	return s.db
}

func (s *Store) WriteDB() *sql.DB {
	return s.db
}

func (s *Store) ReadDB() *sql.DB {
	return s.readDB
}

func (s *Store) path() string {
	return s.dbPath
}

func (s *Store) WriteTx(ctx context.Context, fn func(WriteTx) error) (err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin immediate write transaction: %w", err)
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("commit immediate write transaction: %w", err)
	}
	return nil
}

// Close closes the underlying database handle.
func (s *Store) Close() error {
	var firstErr error
	if err := s.readDB.Close(); err != nil {
		firstErr = fmt.Errorf("close read pool: %w", err)
	}
	if err := s.db.Close(); err != nil && firstErr == nil {
		firstErr = fmt.Errorf("close write pool: %w", err)
	}
	if firstErr != nil {
		return firstErr
	}
	log.Printf("store: closed")
	return nil
}
