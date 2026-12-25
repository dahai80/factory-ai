package events

import (
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"strings"
)

// idRandomBytes is the entropy size of application-generated event ids.
const idRandomBytes = 16

// DBTX is the minimal database surface the event log needs. It is satisfied
// by both *sql.DB and *sql.Tx: Append takes nil for its own transaction on
// the Log's handle, a *sql.Tx to run inside the caller's transaction (same
// transaction as the caller's other inserts), or a plain *sql.DB (autocommit
// insert on that handle). This binding is what lets a later task record an
// event atomically with the state change it records.
type DBTX interface {
	Exec(query string, args ...any) (sql.Result, error)
	Query(query string, args ...any) (*sql.Rows, error)
	QueryRow(query string, args ...any) *sql.Row
}

// Event is one row of the append-only event log.
type Event struct {
	Seq         int64
	ID          string
	TS          string
	Type        string
	Entity      string
	EntityID    string
	PayloadJSON string
	PrevHash    string
}

// Log is the hash-chained append-only event log over the events table
// (schema v1). Each row's prev_hash is the recomputed sha256 of its
// predecessor — sha256(prev_hash bytes || ts || type || entity ||
// entity_id || payload_json canonical) — with the 32-zero-byte genesis for
// row 1. Canonical payload form is key-sorted compact JSON.
type Log struct {
	db *sql.DB
}

// New returns an event log operating on db.
func New(db *sql.DB) *Log {
	return &Log{db: db}
}

// Append inserts one event into the chain and returns its sequence number.
// Fail-closed: any chain computation, id generation, or insert error aborts
// the append and returns the error; nothing is written silently.
//
// Transaction semantics: dbt nil = Append begins its own transaction on the
// Log's handle and commits it; dbt = *sql.Tx = the insert runs inside the
// caller's transaction, committing or rolling back together with the
// caller's other inserts; dbt = plain *sql.DB = autocommit insert on that
// handle. Append never rolls back or commits a transaction it does not own.
func (l *Log) Append(dbt DBTX, ts, typ, entity, entityID string, payload map[string]any) (int64, error) {
	if dbt != nil {
		seq, err := l.appendInTx(dbt, ts, typ, entity, entityID, payload)
		if err != nil {
			log.Printf("events: append failed type=%s entity=%s/%s: %v", typ, entity, entityID, err)
			return 0, err
		}
		log.Printf("events: appended seq=%d type=%s entity=%s/%s", seq, typ, entity, entityID)
		return seq, nil
	}

	tx, err := l.db.Begin()
	if err != nil {
		log.Printf("events: append failed type=%s entity=%s/%s: %v", typ, entity, entityID, err)
		return 0, fmt.Errorf("events: begin transaction: %w", err)
	}
	seq, err := l.appendInTx(tx, ts, typ, entity, entityID, payload)
	if err != nil {
		log.Printf("events: append failed type=%s entity=%s/%s: %v", typ, entity, entityID, err)
		_ = tx.Rollback()
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		log.Printf("events: append failed type=%s entity=%s/%s: %v", typ, entity, entityID, err)
		return 0, fmt.Errorf("events: commit append transaction: %w", err)
	}
	log.Printf("events: appended seq=%d type=%s entity=%s/%s", seq, typ, entity, entityID)
	return seq, nil
}

// appendInTx writes one event row on dbt without transaction management:
// it computes the head hash, canonicalizes the payload, generates the row
// id, inserts, and returns the rowid sequence number.
func (l *Log) appendInTx(dbt DBTX, ts, typ, entity, entityID string, payload map[string]any) (int64, error) {
	payloadJSON, err := canonicalJSON(payload)
	if err != nil {
		return 0, err
	}

	prev, err := l.headPrevHash(dbt)
	if err != nil {
		return 0, err
	}

	id, err := newEventID()
	if err != nil {
		return 0, err
	}

	res, err := dbt.Exec(
		"INSERT INTO events (id, ts, type, entity, entity_id, payload_json, prev_hash) VALUES (?, ?, ?, ?, ?, ?, ?)",
		id, ts, typ, entity, entityID, payloadJSON, hex.EncodeToString(prev),
	)
	if err != nil {
		return 0, fmt.Errorf("events: insert event type=%s entity=%s/%s: %w", typ, entity, entityID, err)
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("events: read back seq for type=%s entity=%s/%s: %w", typ, entity, entityID, err)
	}
	return seq, nil
}

// headPrevHash returns the previous-hash input for the next append: the
// recomputed sha256 of the last row, or the genesis zero bytes when the log
// is empty. Recomputing from the last row's fields (rather than storing the
// row hash separately) keeps the chain algorithm identical to Verify's.
func (l *Log) headPrevHash(dbt DBTX) ([]byte, error) {
	var ts, typ, entity, entityID string
	var payloadJSON, prevHash sql.NullString
	err := dbt.QueryRow(
		"SELECT ts, type, entity, entity_id, payload_json, prev_hash FROM events ORDER BY rowid DESC LIMIT 1",
	).Scan(&ts, &typ, &entity, &entityID, &payloadJSON, &prevHash)
	if err == sql.ErrNoRows {
		return make([]byte, 32), nil
	}
	if err != nil {
		return nil, fmt.Errorf("events: read chain head: %w", err)
	}
	prev, err := hex.DecodeString(prevHash.String)
	if err != nil {
		return nil, fmt.Errorf("events: corrupt prev_hash at chain head: %w", err)
	}
	if len(prev) != 32 {
		return nil, fmt.Errorf("events: corrupt prev_hash at chain head: decoded %d bytes, want 32", len(prev))
	}
	return chainHash(prev, ts, typ, entity, entityID, payloadJSON.String), nil
}

// chainHash computes sha256(brief-specified concat) — prev_hash bytes || ts
// || type || entity || entity_id || payload_json canonical — the exact
// algorithm shared by Append and Verify.
func chainHash(prev []byte, ts, typ, entity, entityID, payloadJSON string) []byte {
	h := sha256.New()
	h.Write(prev)
	h.Write([]byte(ts))
	h.Write([]byte(typ))
	h.Write([]byte(entity))
	h.Write([]byte(entityID))
	h.Write([]byte(payloadJSON))
	return h.Sum(nil)
}

// canonicalJSON returns the deterministic payload encoding: key-sorted
// compact JSON (Go's encoding/json sorts map keys). A nil payload is
// normalized to an empty object so the hash input is stable.
func canonicalJSON(payload map[string]any) (string, error) {
	if payload == nil {
		payload = map[string]any{}
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("events: canonicalize payload: %w", err)
	}
	return string(b), nil
}

// newEventID generates a fresh random event id (schema comment: "ids are
// set by application code"). Random rather than hash-derived so identical
// events in the chain never collide on the TEXT primary key.
func newEventID() (string, error) {
	buf := make([]byte, idRandomBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("events: generate event id: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

// Verify recomputes the chain from seq 1 (genesis prev_hash, then each
// row's recomputed hash must equal the next row's stored prev_hash) and
// returns nil only when every link holds. The error names the sequence
// number the recomputation disagrees with: the genesis row, the tampered
// row whose content no longer matches its successor's prev_hash, or a
// seq-number gap (deletion tampering).
func (l *Log) Verify() error {
	rows, err := l.db.Query(
		"SELECT rowid, ts, type, entity, entity_id, payload_json, prev_hash FROM events ORDER BY rowid ASC",
	)
	if err != nil {
		wrapped := fmt.Errorf("events: verify query: %w", err)
		log.Printf("events: verify failed: %v", wrapped)
		return wrapped
	}
	defer rows.Close()

	prev := make([]byte, 32)
	expectedSeq := int64(1)
	for rows.Next() {
		var seq int64
		var ts, typ, entity, entityID string
		var payloadJSON, prevHash sql.NullString
		if err := rows.Scan(&seq, &ts, &typ, &entity, &entityID, &payloadJSON, &prevHash); err != nil {
			wrapped := fmt.Errorf("events: verify scan row: %w", err)
			log.Printf("events: verify failed: %v", wrapped)
			return wrapped
		}
		if seq != expectedSeq {
			wrapped := fmt.Errorf("events: seq gap: expected %d, found %d (log is append-only)", expectedSeq, seq)
			log.Printf("events: verify failed: %v", wrapped)
			return wrapped
		}
		if prevHash.String != hex.EncodeToString(prev) {
			var wrapped error
			if expectedSeq == 1 {
				wrapped = fmt.Errorf("events: seq 1 prev_hash is not the 32-zero-byte genesis")
			} else {
				wrapped = fmt.Errorf("events: chain mismatch at seq %d: computed hash of seq %d does not match stored prev_hash of seq %d", expectedSeq-1, expectedSeq-1, expectedSeq)
			}
			log.Printf("events: verify failed: %v", wrapped)
			return wrapped
		}
		prev = chainHash(prev, ts, typ, entity, entityID, payloadJSON.String)
		expectedSeq++
	}
	if err := rows.Err(); err != nil {
		wrapped := fmt.Errorf("events: verify iterate: %w", err)
		log.Printf("events: verify failed: %v", wrapped)
		return wrapped
	}
	log.Printf("events: verify ok rows=%d", expectedSeq-1)
	return nil
}

// Query returns events filtered by optional entity/entityID (empty string
// = no filter on that dimension), ordered by seq (rowid) ascending.
func (l *Log) Query(entity, entityID string) ([]Event, error) {
	q := "SELECT rowid, id, ts, type, entity, entity_id, payload_json, prev_hash FROM events"
	var conds []string
	var args []any
	if entity != "" {
		conds = append(conds, "entity = ?")
		args = append(args, entity)
	}
	if entityID != "" {
		conds = append(conds, "entity_id = ?")
		args = append(args, entityID)
	}
	if len(conds) > 0 {
		q += " WHERE " + strings.Join(conds, " AND ")
	}
	q += " ORDER BY rowid ASC"
	rows, err := l.db.Query(q, args...)
	if err != nil {
		wrapped := fmt.Errorf("events: query events entity=%q entity_id=%q: %w", entity, entityID, err)
		log.Printf("events: query failed: %v", wrapped)
		return nil, wrapped
	}
	defer rows.Close()

	out := []Event{}
	for rows.Next() {
		var ev Event
		var payloadJSON, prevHash sql.NullString
		if err := rows.Scan(&ev.Seq, &ev.ID, &ev.TS, &ev.Type, &ev.Entity, &ev.EntityID, &payloadJSON, &prevHash); err != nil {
			wrapped := fmt.Errorf("events: query scan: %w", err)
			log.Printf("events: query failed: %v", wrapped)
			return nil, wrapped
		}
		ev.PayloadJSON = payloadJSON.String
		ev.PrevHash = prevHash.String
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		wrapped := fmt.Errorf("events: query iterate: %w", err)
		log.Printf("events: query failed: %v", wrapped)
		return nil, wrapped
	}
	return out, nil
}
