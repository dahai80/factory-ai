package lead

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"log"
	"sort"
	"time"

	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/store"
	"github.com/dahai80/factory-ai/internal/tree"
)

const (
	// statusIntake is the state-machine entry status (design spec section 7.1:
	// intake -> screening(S0) -> ...). The schema declares no column default
	// and carries no CHECK constraints — status values are application-
	// validated, so Create writes this value explicitly.
	statusIntake = "intake"

	// eventTypeCreated is the event log type recorded atomically with the
	// insert; entityLead is its entity dimension.
	eventTypeCreated = "lead.created"
	entityLead       = "lead"

	// idPrefix plus the first idHashHexChars of sha256(source + "\n" +
	// external_ref + "\n" + unix-nanos) forms the lead id. (source,
	// external_ref) dedup selects on the UNIQUE index, so a same-nanos
	// same-args collision is theoretical; INSERT OR IGNORE stays the
	// authority.
	idPrefix       = "lead-"
	idHashHexChars = 12

	rawFilenamePrefix   = "raw-"
	rawFilenameFallback = "input"
)

// LeadRow is one row of the leads table (schema v1). Nullable columns are
// surfaced as empty strings.
type LeadRow struct {
	ID             string
	Source         string
	ExternalRef    string
	Title          string
	Status         string
	RawHash        string
	PolicySnapshot string
	CreatedAt      string
	UpdatedAt      string
}

// Service is the lead intake front door: dedup on (source, external_ref),
// policy snapshot capture, raw payload + attachment writes into the artifact
// tree, and a lead.created event recorded in the same transaction as the
// insert.
type Service struct {
	st         *store.Store
	log        *events.Log
	tr         *tree.Tree
	policyHash string
}

// New returns a lead intake Service. policyData is the req-policy.md content
// the caller reads at construction (config.Load reads it from the config
// dir); its sha256 is captured once here and stamped on every lead created
// by this Service. A nil or empty policyData hashes as the empty input — the
// caller is responsible for refusing to construct a Service without a policy.
func New(st *store.Store, log *events.Log, tr *tree.Tree, policyData []byte) *Service {
	sum := sha256.Sum256(policyData)
	return &Service{st: st, log: log, tr: tr, policyHash: hex.EncodeToString(sum[:])}
}

// Create ingests one lead. Idempotent on (source, external_ref): a duplicate
// returns the existing row with created=false and performs no event, tree,
// or row mutation. A first create inserts the row, writes the raw payload
// once to leads/<id>/raw/<filename> and each attachment to
// leads/<id>/attachments/<filename> via the tree, and appends one
// lead.created event inside the insert transaction. Any input containing
// path separators or traversal sequences fails closed before any write or
// insert.
func (s *Service) Create(source, externalRef, title string, raw []byte, attachments map[string][]byte) (row *LeadRow, created bool, err error) {
	if source == "" {
		err = fmt.Errorf("lead: source must not be empty")
		log.Printf("lead: create rejected source empty")
		return nil, false, err
	}

	// Fail-closed validation before any write: the raw filename carries the
	// external_ref, so a traversal external_ref is rejected here, and every
	// attachment filename is checked before the transaction begins.
	rawFilename, err := rawFilenameFor(externalRef)
	if err != nil {
		log.Printf("lead: create rejected source=%s: %v", source, err)
		return nil, false, err
	}
	attNames := make([]string, 0, len(attachments))
	for name := range attachments {
		if _, err := tree.SafeName(name); err != nil {
			log.Printf("lead: create rejected source=%s external_ref=%s: %v", source, externalRef, err)
			return nil, false, err
		}
		attNames = append(attNames, name)
	}
	sort.Strings(attNames)

	now := time.Now().UTC()
	ts := now.Format(time.RFC3339)
	leadID, err := newLeadID(source, externalRef, now)
	if err != nil {
		log.Printf("lead: create rejected source=%s: %v", source, err)
		return nil, false, err
	}
	rawSum := sha256.Sum256(raw)
	rawHash := hex.EncodeToString(rawSum[:])

	tx, err := s.st.DB().Begin()
	if err != nil {
		err = fmt.Errorf("lead: begin transaction: %w", err)
		log.Printf("lead: create failed lead_id=%s source=%s: %v", leadID, source, err)
		return nil, false, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	res, err := tx.Exec(
		"INSERT OR IGNORE INTO leads (id, source, external_ref, title, status, raw_hash, policy_snapshot_json, created_at, updated_at) "+
			"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
		leadID, source, externalRef, nullIfEmpty(title), statusIntake, rawHash, s.policyHash, ts, ts,
	)
	if err != nil {
		err = fmt.Errorf("lead: insert lead_id=%s source=%s: %w", leadID, source, err)
		log.Printf("lead: create failed lead_id=%s source=%s: %v", leadID, source, err)
		return nil, false, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		err = fmt.Errorf("lead: read insert result lead_id=%s source=%s: %w", leadID, source, err)
		log.Printf("lead: create failed lead_id=%s source=%s: %v", leadID, source, err)
		return nil, false, err
	}

	if affected == 0 {
		// Duplicate (source, external_ref): return the existing row unchanged.
		// No ignore reason is carried, so a zero-affected insert whose key is
		// absent means an id collision on the TEXT primary key — fail closed.
		row, err = selectBySourceRef(tx, source, externalRef)
		if err != nil {
			log.Printf("lead: duplicate lookup failed source=%s external_ref=%s: %v", source, externalRef, err)
			return nil, false, err
		}
		log.Printf("lead: duplicate intake lead_id=%s source=%s external_ref=%s (no event, no tree write)", row.ID, source, externalRef)
		return row, false, nil
	}

	// First create: write raw payload and attachments outside the DB but
	// inside the failure window — any tree error rolls the insert back, so a
	// failed intake leaves no row behind.
	rawRelPath, treeRawHash, _, err := s.tr.WriteLeadRaw(leadID, rawFilename, raw)
	if err != nil {
		log.Printf("lead: create failed lead_id=%s source=%s: %v", leadID, source, err)
		return nil, false, err
	}
	if treeRawHash != rawHash {
		err = fmt.Errorf("lead: raw hash mismatch lead_id=%s db=%s disk=%s", leadID, rawHash, treeRawHash)
		log.Printf("lead: create failed lead_id=%s source=%s: %v", leadID, source, err)
		return nil, false, err
	}

	payloadAtts := make([]map[string]string, 0, len(attNames))
	for _, name := range attNames {
		relPath, sha, _, err := s.tr.WriteLeadAttachment(leadID, name, attachments[name])
		if err != nil {
			log.Printf("lead: create failed lead_id=%s source=%s attachment=%s: %v", leadID, source, name, err)
			return nil, false, err
		}
		payloadAtts = append(payloadAtts, map[string]string{"filename": name, "path": relPath, "sha256": sha})
	}

	payload := map[string]any{
		"source":          source,
		"external_ref":    externalRef,
		"title":           title,
		"raw_path":        rawRelPath,
		"raw_sha256":      rawHash,
		"policy_snapshot": s.policyHash,
		"attachments":     payloadAtts,
	}
	if _, err := s.log.Append(tx, ts, eventTypeCreated, entityLead, leadID, payload); err != nil {
		err = fmt.Errorf("lead: append %s event lead_id=%s: %w", eventTypeCreated, leadID, err)
		log.Printf("lead: create failed lead_id=%s source=%s: %v", leadID, source, err)
		return nil, false, err
	}

	if err := tx.Commit(); err != nil {
		err = fmt.Errorf("lead: commit lead_id=%s source=%s: %w", leadID, source, err)
		log.Printf("lead: create failed lead_id=%s source=%s: %v", leadID, source, err)
		return nil, false, err
	}
	committed = true

	log.Printf("lead: created lead_id=%s source=%s external_ref=%s attachments=%d raw_path=%s raw_sha256=%s policy_snapshot=%s",
		leadID, source, externalRef, len(attNames), rawRelPath, rawHash, s.policyHash)
	return &LeadRow{
		ID:             leadID,
		Source:         source,
		ExternalRef:    externalRef,
		Title:          title,
		Status:         statusIntake,
		RawHash:        rawHash,
		PolicySnapshot: s.policyHash,
		CreatedAt:      ts,
		UpdatedAt:      ts,
	}, true, nil
}

// selectBySourceRef reads the existing lead row for a dedup key. sql.ErrNoRows
// maps to a fail-closed error: INSERT OR IGNORE reported zero rows affected,
// so a missing row means the ignore came from an id collision, not a dup.
func selectBySourceRef(q events.DBTX, source, externalRef string) (*LeadRow, error) {
	row := q.QueryRow(
		"SELECT id, source, external_ref, title, status, raw_hash, policy_snapshot_json, created_at, updated_at "+
			"FROM leads WHERE source = ? AND external_ref = ?",
		source, externalRef,
	)
	var r LeadRow
	var title, rawHash, policy sql.NullString
	if err := row.Scan(&r.ID, &r.Source, &r.ExternalRef, &title, &r.Status, &rawHash, &policy, &r.CreatedAt, &r.UpdatedAt); err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("lead: insert ignored but no existing row for source=%s external_ref=%s (possible id collision)", source, externalRef)
		}
		return nil, fmt.Errorf("lead: select existing lead source=%s external_ref=%s: %w", source, externalRef, err)
	}
	r.Title = title.String
	r.RawHash = rawHash.String
	r.PolicySnapshot = policy.String
	return &r, nil
}

// LookupByRefs resolves external_ref -> lead_id for one source (read-only,
// source.browse dedup annotation). Refs with no row for this source are
// simply absent from the map; an empty refs list returns an empty map
// without touching the DB.
func (s *Service) LookupByRefs(source string, refs []string) (map[string]string, error) {
	out := map[string]string{}
	if len(refs) == 0 {
		return out, nil
	}
	q := "SELECT external_ref, id FROM leads WHERE source = ? AND external_ref IN ("
	args := make([]any, 0, len(refs)+1)
	args = append(args, source)
	for i, ref := range refs {
		if i > 0 {
			q += ","
		}
		q += "?"
		args = append(args, ref)
	}
	q += ")"
	rows, err := s.st.DB().Query(q, args...)
	if err != nil {
		return nil, fmt.Errorf("lead: lookup refs source=%s: %w", source, err)
	}
	defer rows.Close()
	for rows.Next() {
		var ref, id string
		if err := rows.Scan(&ref, &id); err != nil {
			return nil, fmt.Errorf("lead: scan lookup row source=%s: %w", source, err)
		}
		out[ref] = id
	}
	return out, rows.Err()
}

// ListBySource returns up to limit lead rows for one source, newest first
// (read-only, non-email source.browse tabs). limit <= 0 defaults to 20.
func (s *Service) ListBySource(source string, limit int) ([]LeadRow, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.st.DB().Query(
		"SELECT id, source, external_ref, COALESCE(title, ''), status, COALESCE(raw_hash, ''), "+
			"COALESCE(policy_snapshot_json, ''), created_at, updated_at "+
			"FROM leads WHERE source = ? ORDER BY rowid DESC LIMIT ?",
		source, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("lead: list by source=%s: %w", source, err)
	}
	defer rows.Close()
	out := []LeadRow{}
	for rows.Next() {
		var r LeadRow
		var title, rawHash, policy sql.NullString
		if err := rows.Scan(&r.ID, &r.Source, &r.ExternalRef, &title, &r.Status, &rawHash, &policy, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, fmt.Errorf("lead: scan list row source=%s: %w", source, err)
		}
		r.Title = title.String
		r.RawHash = rawHash.String
		r.PolicySnapshot = policy.String
		out = append(out, r)
	}
	return out, rows.Err()
}

// rawFilenameFor builds the raw payload filename: raw-<external_ref>, or
// raw-input when the ref is empty. SafeName fail-closes on any ref carrying
// path separators, traversal sequences, or a leading dot.
func rawFilenameFor(externalRef string) (string, error) {
	base := externalRef
	if base == "" {
		base = rawFilenameFallback
	}
	name := rawFilenamePrefix + base
	checked, err := tree.SafeName(name)
	if err != nil {
		return "", fmt.Errorf("lead: external_ref %q unusable as raw filename: %w", externalRef, err)
	}
	return checked, nil
}

// newLeadID derives the lead id from the dedup key plus creation nanos.
func newLeadID(source, externalRef string, now time.Time) (string, error) {
	h := sha256.New()
	if _, err := fmt.Fprintf(h, "%s\n%s\n%d", source, externalRef, now.UnixNano()); err != nil {
		return "", fmt.Errorf("lead: hash lead id inputs: %w", err)
	}
	id := hex.EncodeToString(h.Sum(nil))[:idHashHexChars]
	return idPrefix + id, nil
}

// nullIfEmpty maps an empty optional string to SQL NULL.
func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
