package events

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

// schemaEvents mirrors the committed schema v1 migration (0001) verbatim so
// these tests run against the real table shape without reaching into the
// store package's unexported db handle.
const schemaEvents = `
CREATE TABLE events (
    id           TEXT PRIMARY KEY,
    ts           TEXT NOT NULL,
    type         TEXT NOT NULL,
    entity       TEXT NOT NULL,
    entity_id    TEXT NOT NULL,
    payload_json TEXT,
    prev_hash    TEXT
);
CREATE INDEX idx_events_entity_entity_id ON events(entity, entity_id);
`

func newTestLog(t *testing.T) (*Log, *sql.DB) {
	t.Helper()
	dsn := "file:" + filepath.Join(t.TempDir(), "events.db") + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close sqlite: %v", err)
		}
	})
	if _, err := db.Exec(schemaEvents); err != nil {
		t.Fatalf("create events schema: %v", err)
	}
	return New(db), db
}

func TestAppendVerifyChain(t *testing.T) {
	l, db := newTestLog(t)

	if err := l.Verify(); err != nil {
		t.Fatalf("verify empty log: %v", err)
	}

	seq1, err := l.Append(nil, "2026-01-01T00:00:00Z", "lead.created", "lead", "l-1", map[string]any{"source": "email"})
	if err != nil {
		t.Fatalf("append 1: %v", err)
	}
	seq2, err := l.Append(nil, "2026-01-01T00:01:00Z", "lead.status_changed", "lead", "l-1", map[string]any{"b": 2, "a": 1})
	if err != nil {
		t.Fatalf("append 2: %v", err)
	}
	seq3, err := l.Append(nil, "2026-01-01T00:02:00Z", "project.created", "project", "p-1", nil)
	if err != nil {
		t.Fatalf("append 3: %v", err)
	}
	if seq1 != 1 || seq2 != 2 || seq3 != 3 {
		t.Fatalf("appended seqs = %d,%d,%d, want 1,2,3", seq1, seq2, seq3)
	}

	if err := l.Verify(); err != nil {
		t.Fatalf("verify after 3 appends: %v", err)
	}

	var genesis string
	if err := db.QueryRow("SELECT prev_hash FROM events WHERE rowid = 1").Scan(&genesis); err != nil {
		t.Fatalf("read genesis prev_hash: %v", err)
	}
	if genesis != strings.Repeat("0", 64) {
		t.Errorf("seq 1 prev_hash = %q, want 64 zero chars", genesis)
	}

	var payload2, payload3 string
	if err := db.QueryRow("SELECT payload_json FROM events WHERE rowid = 2").Scan(&payload2); err != nil {
		t.Fatalf("read payload_json seq 2: %v", err)
	}
	if payload2 != `{"a":1,"b":2}` {
		t.Errorf("seq 2 payload_json = %q, want key-sorted compact JSON", payload2)
	}
	if err := db.QueryRow("SELECT payload_json FROM events WHERE rowid = 3").Scan(&payload3); err != nil {
		t.Fatalf("read payload_json seq 3: %v", err)
	}
	if payload3 != `{}` {
		t.Errorf("seq 3 payload_json = %q, want {} for nil payload", payload3)
	}
}

func TestVerifyTamperNamesSeq(t *testing.T) {
	l, db := newTestLog(t)

	for i := 1; i <= 3; i++ {
		if _, err := l.Append(nil, "2026-01-01T00:00:00Z", "lead.created", "lead", "l-1", map[string]any{"n": i}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}

	if _, err := db.Exec("UPDATE events SET payload_json = '{\"tampered\":true}' WHERE rowid = 2"); err != nil {
		t.Fatalf("tamper row 2: %v", err)
	}

	err := l.Verify()
	if err == nil {
		t.Fatal("verify after tampering row 2: err = nil, want chain mismatch")
	}
	if !strings.Contains(err.Error(), "seq 2") {
		t.Errorf("verify error %q does not name seq 2", err.Error())
	}
}

func TestQueryFiltersOrdered(t *testing.T) {
	l, _ := newTestLog(t)

	appends := []struct {
		typ      string
		entity   string
		entityID string
	}{
		{"lead.created", "orders", "o-1"},
		{"lead.status_changed", "orders", "o-1"},
		{"lead.created", "leads", "l-9"},
		{"project.created", "orders", "o-2"},
	}
	for i, a := range appends {
		seq, err := l.Append(nil, "2026-01-01T00:00:00Z", a.typ, a.entity, a.entityID, nil)
		if err != nil {
			t.Fatalf("append %d: %v", i+1, err)
		}
		if seq != int64(i+1) {
			t.Fatalf("append %d seq = %d, want %d", i+1, seq, i+1)
		}
	}

	all, err := l.Query("", "")
	if err != nil {
		t.Fatalf("query all: %v", err)
	}
	if len(all) != 4 {
		t.Fatalf("query all len = %d, want 4", len(all))
	}
	wantSeqs := []int64{1, 2, 3, 4}
	for i, ev := range all {
		if ev.Seq != wantSeqs[i] {
			t.Errorf("query all[%d].Seq = %d, want %d (must be seq-ordered)", i, ev.Seq, wantSeqs[i])
		}
	}

	first := all[0]
	if first.TS != "2026-01-01T00:00:00Z" || first.Type != "lead.created" || first.Entity != "orders" || first.EntityID != "o-1" {
		t.Errorf("event fields = %+v, want round-trip of appended values", first)
	}
	if first.PrevHash != strings.Repeat("0", 64) {
		t.Errorf("event PrevHash = %q, want genesis zeros", first.PrevHash)
	}
	if first.ID == "" {
		t.Error("event ID is empty, want application-generated id")
	}
	if first.PayloadJSON != "{}" {
		t.Errorf("event PayloadJSON = %q, want {}", first.PayloadJSON)
	}

	orders, err := l.Query("orders", "")
	if err != nil {
		t.Fatalf("query orders: %v", err)
	}
	gotSeqs := []int64{}
	for _, ev := range orders {
		gotSeqs = append(gotSeqs, ev.Seq)
		if ev.Entity != "orders" {
			t.Errorf("query orders returned entity %q", ev.Entity)
		}
	}
	if len(gotSeqs) != 3 || gotSeqs[0] != 1 || gotSeqs[1] != 2 || gotSeqs[2] != 4 {
		t.Errorf("query orders seqs = %v, want [1 2 4]", gotSeqs)
	}

	o1, err := l.Query("orders", "o-1")
	if err != nil {
		t.Fatalf("query orders/o-1: %v", err)
	}
	if len(o1) != 2 || o1[0].Seq != 1 || o1[1].Seq != 2 {
		t.Fatalf("query orders/o-1 seqs = %d,%d..., want [1 2]", o1[0].Seq, o1[1].Seq)
	}

	none, err := l.Query("missing", "x")
	if err != nil {
		t.Fatalf("query missing: %v", err)
	}
	if len(none) != 0 {
		t.Errorf("query missing len = %d, want 0", len(none))
	}
}

func TestAppendInCallerTx(t *testing.T) {
	l, db := newTestLog(t)

	txRollback, err := db.Begin()
	if err != nil {
		t.Fatalf("begin rollback tx: %v", err)
	}
	seq, err := l.Append(txRollback, "2026-01-01T00:00:00Z", "lead.created", "lead", "l-1", nil)
	if err != nil {
		t.Fatalf("append in rollback tx: %v", err)
	}
	if seq != 1 {
		t.Errorf("append in rollback tx seq = %d, want 1", seq)
	}
	if err := txRollback.Rollback(); err != nil {
		t.Fatalf("rollback tx: %v", err)
	}
	evs, err := l.Query("", "")
	if err != nil {
		t.Fatalf("query after rollback: %v", err)
	}
	if len(evs) != 0 {
		t.Errorf("query after rollback len = %d, want 0 (rolled back event must not persist)", len(evs))
	}
	if err := l.Verify(); err != nil {
		t.Errorf("verify after rollback: %v", err)
	}

	txCommit, err := db.Begin()
	if err != nil {
		t.Fatalf("begin commit tx: %v", err)
	}
	s1, err := l.Append(txCommit, "2026-01-01T00:00:00Z", "lead.created", "lead", "l-1", nil)
	if err != nil {
		t.Fatalf("append 1 in commit tx: %v", err)
	}
	s2, err := l.Append(txCommit, "2026-01-01T00:01:00Z", "lead.status_changed", "lead", "l-1", nil)
	if err != nil {
		t.Fatalf("append 2 in commit tx: %v", err)
	}
	if s1 != 1 || s2 != 2 {
		t.Errorf("appends in commit tx seqs = %d,%d, want 1,2", s1, s2)
	}
	if err := txCommit.Commit(); err != nil {
		t.Fatalf("commit tx: %v", err)
	}

	if err := l.Verify(); err != nil {
		t.Errorf("verify after committed same-tx appends: %v", err)
	}
	evs, err = l.Query("", "")
	if err != nil {
		t.Fatalf("query after commit: %v", err)
	}
	if len(evs) != 2 {
		t.Errorf("query after commit len = %d, want 2", len(evs))
	}
}
