// Package approvals records human decision requests and their outcomes on
// the approvals table (schema v1). Every request and decision is journaled in
// the hash-chained event log inside the same SQLite transaction as the row
// mutation, so the approval ledger and the event chain never diverge.
//
// Controller rulings baked into this package:
//   - Request does not invent a subject hash: the caller supplies it (the T8
//     hard constraint - gate subjects are hash-bound by the caller). For the
//     gate-bound actions screen-accept and award, Request and Decide both
//     fail closed on an empty subject_hash: an unbound approval would make
//     the hash-bound gate fail later anyway, so it is rejected early with a
//     clear error.
//   - The Request/Decide id handle is the SQLite rowid (int64). The TEXT
//     primary key is an application-generated ref (schema comment: "ids are
//     set by application code"); it rides in event payloads and list output,
//     while the rowid is the stable integer handle.
//
// Deprecated: approval authority moves to fusion-harness gates CAS
// (dahai80/fusion-harness#474). Shrink to an adapter at P3 cutover.
package approvals

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/store"
)

// Application-enforced approval status vocabulary (schema v1 has no CHECK
// constraints; statuses are validated here, fail-closed).
const (
	StatusPending  = "pending"
	StatusApproved = "approved"
	StatusRejected = "rejected"
)

// Decision values accepted by Decide; they map onto the status vocabulary.
const (
	DecisionApprove = "approve"
	DecisionReject  = "reject"
)

// Event and entity vocabulary.
const (
	EntityApproval = "approval"
	EventRequested = "approval.requested"
	EventDecided   = "approval.decided"
)

// hashRequiredActions are the gate-bound actions whose approvals must carry a
// non-empty subject_hash. Controller ruling: screen-accept and award fail
// closed on an empty subject_hash - the gate would reject it later anyway, so
// it is rejected early with a clear error. quote-approve and delivery-approve
// are also gate subjects (G1/G5a), but the ruling binds only screen-accept and
// award; those stay caller-responsibility without an extra check here.
var hashRequiredActions = map[string]bool{
	"screen-accept": true,
	"award":         true,
}

// idRandomBytes is the entropy of application-generated approval refs.
const idRandomBytes = 6

// Service records approval requests and decisions atomically with their
// hash-chained event log entries.
type Service struct {
	st  *store.Store
	log *events.Log
}

// New returns an approvals Service over st, journaling to evlog.
func New(st *store.Store, evlog *events.Log) *Service {
	return &Service{st: st, log: evlog}
}

// Request records one approval request: pending row + approval.requested
// event, committed together. subjectType names what is being approved (e.g.
// "artifact"), subjectHash binds the approval to that subject's content, and
// action is the decision being requested (screen-accept, quote-approve, award,
// delivery-approve, ...). The optional variadic projectID (M3a: at most one
// value) binds the approval to a factory-ai project; an empty or absent value
// keeps the legacy unbound behavior. Existence of the project is the caller's
// responsibility (validated at the RPC layer). Returns the rowid handle
// consumed by Decide. Fail-closed: empty subjectType or action, or an empty
// subjectHash on a hash-required action, is an error before any write.
func (s *Service) Request(subjectType, subjectHash, action string, projectID ...string) (int64, error) {
	if subjectType == "" {
		return 0, fmt.Errorf("approvals: subject_type must not be empty")
	}
	if action == "" {
		return 0, fmt.Errorf("approvals: action must not be empty")
	}
	if len(projectID) > 1 {
		return 0, fmt.Errorf("approvals: at most one project_id, got %d", len(projectID))
	}
	boundProject := ""
	if len(projectID) == 1 {
		boundProject = projectID[0]
	}
	if hashRequiredActions[action] && subjectHash == "" {
		return 0, fmt.Errorf("approvals: action %s requires a non-empty subject_hash (gate-bound approval)", action)
	}
	ref, err := newRef()
	if err != nil {
		log.Printf("approvals: request rejected action=%s: %v", action, err)
		return 0, err
	}
	ts := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.st.DB().Begin()
	if err != nil {
		wrapped := fmt.Errorf("approvals: begin transaction: %w", err)
		log.Printf("approvals: request failed action=%s: %v", action, wrapped)
		return 0, wrapped
	}
	var storedProject any
	if boundProject != "" {
		storedProject = boundProject
	}
	res, err := tx.Exec(
		"INSERT INTO approvals (id, subject_type, subject_hash, action, status, requested_at, project_id) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?)",
		ref, subjectType, subjectHash, action, StatusPending, ts, storedProject,
	)
	if err != nil {
		_ = tx.Rollback()
		wrapped := fmt.Errorf("approvals: insert approval action=%s: %w", action, err)
		log.Printf("approvals: request failed action=%s: %v", action, wrapped)
		return 0, wrapped
	}
	rowid, err := res.LastInsertId()
	if err != nil {
		_ = tx.Rollback()
		wrapped := fmt.Errorf("approvals: read back rowid action=%s: %w", action, err)
		log.Printf("approvals: request failed action=%s: %v", action, wrapped)
		return 0, wrapped
	}
	payload := map[string]any{
		"subject_type": subjectType,
		"subject_hash": subjectHash,
		"action":       action,
	}
	if boundProject != "" {
		payload["project_id"] = boundProject
	}
	if _, err := s.log.Append(tx, ts, EventRequested, EntityApproval, ref, payload); err != nil {
		_ = tx.Rollback()
		wrapped := fmt.Errorf("approvals: append %s event: %w", EventRequested, err)
		log.Printf("approvals: request failed action=%s: %v", action, wrapped)
		return 0, wrapped
	}
	if err := tx.Commit(); err != nil {
		wrapped := fmt.Errorf("approvals: commit: %w", err)
		log.Printf("approvals: request failed action=%s: %v", action, wrapped)
		return 0, wrapped
	}
	log.Printf("approvals: requested id=%d ref=%s action=%s subject_type=%s project_id=%s", rowid, ref, action, subjectType, boundProject)
	return rowid, nil
}

// LatestApprovedPrice returns the price_override of the newest approved
// approval row bound to projectID with the given action (M3a quote price
// capture at G1: latest approval wins). Rows are scanned newest-first; the
// first approved row whose channel_snapshot_json carries a non-empty
// price_override wins — rejected rows and rows without a price are skipped.
// Returns ok=false when no such row exists.
func (s *Service) LatestApprovedPrice(projectID, action string) (string, bool, error) {
	return s.LatestApprovedPriceWith(s.st.DB(), projectID, action)
}

// LatestApprovedPriceWith reads the same newest approved price through q.
// Callers holding the store's serialized write transaction must pass that
// transaction rather than acquiring another connection from the write pool.
func (s *Service) LatestApprovedPriceWith(q interface {
	Query(query string, args ...any) (*sql.Rows, error)
}, projectID, action string) (string, bool, error) {
	if projectID == "" || action == "" {
		return "", false, fmt.Errorf("approvals: LatestApprovedPrice requires a non-empty project_id and action")
	}
	rows, err := q.Query(
		"SELECT channel_snapshot_json FROM approvals "+
			"WHERE project_id = ? AND action = ? AND status = ? "+
			"ORDER BY rowid DESC",
		projectID, action, StatusApproved,
	)
	if err != nil {
		wrapped := fmt.Errorf("approvals: latest approved price project=%s action=%s: %w", projectID, action, err)
		log.Printf("approvals: latest approved price failed: %v", wrapped)
		return "", false, wrapped
	}
	defer rows.Close()
	for rows.Next() {
		var snapshot sql.NullString
		if err := rows.Scan(&snapshot); err != nil {
			wrapped := fmt.Errorf("approvals: latest approved price scan project=%s action=%s: %w", projectID, action, err)
			log.Printf("approvals: latest approved price failed: %v", wrapped)
			return "", false, wrapped
		}
		if !snapshot.Valid || snapshot.String == "" {
			continue
		}
		var parsed struct {
			PriceOverride string `json:"price_override"`
		}
		if err := json.Unmarshal([]byte(snapshot.String), &parsed); err != nil {
			log.Printf("approvals: latest approved price skipping unparseable snapshot project=%s action=%s: %v", projectID, action, err)
			continue
		}
		if parsed.PriceOverride != "" {
			return parsed.PriceOverride, true, nil
		}
	}
	if err := rows.Err(); err != nil {
		wrapped := fmt.Errorf("approvals: latest approved price iterate project=%s action=%s: %w", projectID, action, err)
		log.Printf("approvals: latest approved price failed: %v", wrapped)
		return "", false, wrapped
	}
	return "", false, nil
}

// Decide applies the human decision on one pending approval: status flip +
// decided_at + optional price override snapshot + approval.decided event, all
// in one transaction. decision is approve or reject (fail-closed otherwise).
// Fail-closed: an unknown or already-decided approval, and a hash-required
// action with an empty subject_hash, are errors - no partial state.
func (s *Service) Decide(id int64, decision string, priceOverride *string) error {
	if decision != DecisionApprove && decision != DecisionReject {
		err := fmt.Errorf("approvals: decision must be %q or %q, got %q", DecisionApprove, DecisionReject, decision)
		log.Printf("approvals: decide rejected id=%d: %v", id, err)
		return err
	}
	ts := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.st.DB().Begin()
	if err != nil {
		wrapped := fmt.Errorf("approvals: begin transaction: %w", err)
		log.Printf("approvals: decide failed id=%d: %v", id, wrapped)
		return wrapped
	}
	var status, action, subjectHash, ref string
	err = tx.QueryRow(
		"SELECT status, action, subject_hash, id FROM approvals WHERE rowid = ?", id,
	).Scan(&status, &action, &subjectHash, &ref)
	if err == sql.ErrNoRows {
		_ = tx.Rollback()
		err := fmt.Errorf("approvals: approval id=%d not found", id)
		log.Printf("approvals: decide failed id=%d: %v", id, err)
		return err
	}
	if err != nil {
		_ = tx.Rollback()
		wrapped := fmt.Errorf("approvals: read approval id=%d: %w", id, err)
		log.Printf("approvals: decide failed id=%d: %v", id, wrapped)
		return wrapped
	}
	if status != StatusPending {
		_ = tx.Rollback()
		err := fmt.Errorf("decide-after-decide fails closed: approval id=%d is %q, want %q", id, status, StatusPending)
		log.Printf("approvals: decide failed id=%d: %v", id, err)
		return err
	}
	if hashRequiredActions[action] && subjectHash == "" {
		_ = tx.Rollback()
		err := fmt.Errorf("approvals: approval id=%d action=%s has empty subject_hash (gate-bound approval, fail-closed)", id, action)
		log.Printf("approvals: decide rejected id=%d: %v", id, err)
		return err
	}
	newStatus := StatusRejected
	if decision == DecisionApprove {
		newStatus = StatusApproved
	}
	if _, err := tx.Exec(
		"UPDATE approvals SET status = ?, decided_at = ? WHERE rowid = ?",
		newStatus, ts, id,
	); err != nil {
		_ = tx.Rollback()
		wrapped := fmt.Errorf("approvals: update approval id=%d: %w", id, err)
		log.Printf("approvals: decide failed id=%d: %v", id, wrapped)
		return wrapped
	}
	payload := map[string]any{
		"decision": decision,
		"status":   newStatus,
	}
	if priceOverride != nil {
		payload["price_override"] = *priceOverride
		snapshotJSON, merr := json.Marshal(map[string]string{"price_override": *priceOverride})
		if merr != nil {
			_ = tx.Rollback()
			wrapped := fmt.Errorf("approvals: marshal price override: %w", merr)
			log.Printf("approvals: decide failed id=%d: %v", id, wrapped)
			return wrapped
		}
		if _, err := tx.Exec(
			"UPDATE approvals SET channel_snapshot_json = ? WHERE rowid = ?",
			string(snapshotJSON), id,
		); err != nil {
			_ = tx.Rollback()
			wrapped := fmt.Errorf("approvals: store price override id=%d: %w", id, err)
			log.Printf("approvals: decide failed id=%d: %v", id, wrapped)
			return wrapped
		}
	}
	if _, err := s.log.Append(tx, ts, EventDecided, EntityApproval, ref, payload); err != nil {
		_ = tx.Rollback()
		wrapped := fmt.Errorf("approvals: append %s event: %w", EventDecided, err)
		log.Printf("approvals: decide failed id=%d: %v", id, wrapped)
		return wrapped
	}
	if err := tx.Commit(); err != nil {
		wrapped := fmt.Errorf("approvals: commit: %w", err)
		log.Printf("approvals: decide failed id=%d: %v", id, wrapped)
		return wrapped
	}
	log.Printf("approvals: decided id=%d decision=%s status=%s price_override=%t", id, decision, newStatus, priceOverride != nil)
	return nil
}

// List returns every approval row, oldest first, with the rowid handle the
// Decide method consumes. Decided approvals carry their decided_at stamp.
func (s *Service) List() ([]Row, error) {
	rows, err := s.st.DB().Query(
		"SELECT rowid, id, subject_type, subject_hash, action, status, requested_at, decided_at " +
			"FROM approvals ORDER BY rowid ASC",
	)
	if err != nil {
		wrapped := fmt.Errorf("approvals: list: %w", err)
		log.Printf("approvals: list failed: %v", wrapped)
		return nil, wrapped
	}
	defer rows.Close()
	out := []Row{}
	for rows.Next() {
		var r Row
		var decidedAt sql.NullString
		if err := rows.Scan(&r.ID, &r.Ref, &r.SubjectType, &r.SubjectHash, &r.Action, &r.Status, &r.RequestedAt, &decidedAt); err != nil {
			wrapped := fmt.Errorf("approvals: list scan: %w", err)
			log.Printf("approvals: list failed: %v", wrapped)
			return nil, wrapped
		}
		r.DecidedAt = decidedAt.String
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		wrapped := fmt.Errorf("approvals: list iterate: %w", err)
		log.Printf("approvals: list failed: %v", wrapped)
		return nil, wrapped
	}
	return out, nil
}

// Row is one approvals table row as surfaced by List. ID is the rowid handle
// consumed by Decide; Ref is the application-generated TEXT primary key.
type Row struct {
	ID          int64  `json:"id"`
	Ref         string `json:"ref"`
	SubjectType string `json:"subject_type"`
	SubjectHash string `json:"subject_hash"`
	Action      string `json:"action"`
	Status      string `json:"status"`
	RequestedAt string `json:"requested_at"`
	DecidedAt   string `json:"decided_at,omitempty"`
}

// newRef generates the application-side approval ref: apr- plus hex entropy.
func newRef() (string, error) {
	buf := make([]byte, idRandomBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("approvals: generate approval ref: %w", err)
	}
	return "apr-" + hex.EncodeToString(buf), nil
}
