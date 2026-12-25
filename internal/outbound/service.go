// Package outbound renders local email drafts and records the delivery
// lifecycle behind outbound.send / outbound.accept. M1 boundary (Ruling 3):
// render only — nothing dials SMTP and no keychain lookup happens; sent_at
// stays NULL on every delivery row until a later milestone wires a real
// transport. The rendered .eml files are RFC-5322 plain-text drafts built
// from stdlib mime encoding only (the tests prove validity by parsing them
// back with net/mail), written exclusively (an existing draft is never
// overwritten).
package outbound

import (
	"bytes"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net/mail"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/readiness"
	"github.com/dahai80/factory-ai/internal/sidecar"
	"github.com/dahai80/factory-ai/internal/store"
	"github.com/dahai80/factory-ai/internal/tree"
)

// Lifecycle constants: event types, entity, filesystem vocabulary, and the
// draft recipient placeholder (the M1 draft is never addressed to a real
// customer — a human moves the draft).
const (
	entityProject    = "project"
	eventDrafted     = "outbound.drafted"
	eventAccepted    = "outbound.accepted"
	eventTransmitted = "outbound.transmitted"

	draftsDirName = "drafts"
	draftSuffix   = ".eml"
	toPlaceholder = "operator@local"
	outboundFile  = "outbound.yaml"

	// deliveryArtifact is the G5a gate pattern (internal/gates eval.go): the
	// delivery package every transmit re-checks the approval binding against.
	deliveryArtifact = "delivery-package.md"

	// actionDeliveryApprove is the G5a approval action; approvalApproved is
	// the approved status vocabulary (schema v1 has no CHECK constraints).
	actionDeliveryApprove = "delivery-approve"
	approvalApproved      = "approved"

	projectStatusActive = "active"

	dirPerm  = 0o755
	filePerm = 0o644
)

// Service renders email drafts into <dataRoot>/drafts and records the
// delivery rows + events. The artifact source tree is the config root (the
// directory holding req-policy.md and the ai-XXXX project trees, same root
// the rpc layer uses as projectsRoot).
type Service struct {
	cfg      *config.Config
	st       *store.Store
	evlog    *events.Log
	tr       *tree.Tree
	dataRoot string
	sc       sidecar.Transport
}

// New wires the outbound service. dataRoot is the factory-ai data dir — drafts
// land under <dataRoot>/drafts and the store db lives there too. The sidecar
// transport starts unregistered: Transmit falls back to draft mode until
// SetSidecar hands in a real client (task 8).
func New(cfg *config.Config, st *store.Store, evlog *events.Log, dataRoot string) *Service {
	log.Printf("outbound: service ready data_root=%s", dataRoot)
	return &Service{cfg: cfg, st: st, evlog: evlog, dataRoot: dataRoot, tr: tree.New(dataRoot)}
}

// SetSidecar registers the outbound transport. Safe to call before Serve;
// without it (or when the transport reports ErrSidecarUnavailable) transmit
// falls back to draft mode — nothing is sent, no receipt is recorded.
func (s *Service) SetSidecar(c sidecar.Transport) {
	s.sc = c
	log.Printf("outbound: sidecar transport registered")
}

// Send resolves one project artifact (payloadRef = artifact name under
// <configRoot>/<code>/docs), renders an RFC-5322 email draft, writes it to
// <dataRoot>/drafts/<projectID>-<artifact>.eml exclusively, and records the
// delivery row (package_hash = on-disk artifact sha256, sent_at NULL) plus
// the outbound.drafted event in one transaction. Business-rule failures
// (unknown/inactive project, unreadable artifact, existing draft) return
// errors the rpc layer maps to -32000. Nothing is ever sent.
func (s *Service) Send(projectID, channel, payloadRef string) (map[string]any, error) {
	if projectID == "" {
		return nil, fmt.Errorf("outbound.send: project_id must not be empty")
	}
	if channel == "" {
		return nil, fmt.Errorf("outbound.send: channel must not be empty")
	}
	if payloadRef == "" {
		return nil, fmt.Errorf("outbound.send: payload_ref must not be empty")
	}
	var code, status string
	err := s.st.DB().QueryRow("SELECT code, status FROM projects WHERE id = ?", projectID).Scan(&code, &status)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("outbound.send: project %s not found", projectID)
	}
	if err != nil {
		return nil, fmt.Errorf("outbound.send: read project %s: %w", projectID, err)
	}
	if status != projectStatusActive {
		return nil, fmt.Errorf("outbound.send: project %s is %s, only active projects accept sends", projectID, status)
	}
	artifactPath, err := s.artifactPath(code, payloadRef)
	if err != nil {
		return nil, err
	}
	body, err := os.ReadFile(artifactPath)
	if err != nil {
		return nil, fmt.Errorf("outbound.send: read artifact %s for project %s: %w", artifactPath, projectID, err)
	}
	sha, _, err := s.tr.HashFile(artifactPath)
	if err != nil {
		return nil, fmt.Errorf("outbound.send: hash artifact %s: %w", artifactPath, err)
	}
	ob, err := s.outboundConfig()
	if err != nil {
		return nil, err
	}
	artifact := filepath.Base(artifactPath)
	if err := os.MkdirAll(filepath.Join(s.dataRoot, draftsDirName), dirPerm); err != nil {
		return nil, fmt.Errorf("outbound.send: create drafts dir %s: %w", filepath.Join(s.dataRoot, draftsDirName), err)
	}
	draftPath := filepath.Join(s.dataRoot, draftsDirName, projectID+"-"+artifact+draftSuffix)
	if err := s.renderDraft(draftPath, ob.From, code, artifact, string(body), projectID, channel, sha); err != nil {
		return nil, err
	}
	if err := s.recordDelivery(projectID, channel, sha); err != nil {
		_ = os.Remove(draftPath)
		return nil, err
	}
	log.Printf("outbound: drafted project=%s channel=%s artifact=%s sha256=%s draft=%s (nothing sent)",
		projectID, channel, artifact, sha, draftPath)
	return map[string]any{"draft_path": draftPath, "package_hash": sha, "sent": false}, nil
}

// Accept records customer acceptance on the project's latest delivery row.
// Thin wrapper over accept (latest-row resolution).
func (s *Service) Accept(projectID string) (map[string]any, error) {
	return s.accept(projectID, "")
}

// AcceptByID records customer acceptance on one explicit delivery row id
// (outbound.accept takes the optional {id} handle; absent id falls back to
// the project's latest delivery).
func (s *Service) AcceptByID(deliveryID string) (map[string]any, error) {
	return s.accept("", deliveryID)
}

// accept is the shared acceptance core: accepted_at is set only when still
// NULL; a missing delivery row or an already-accepted delivery is a business
// error (the caller sees -32000). The update and the outbound.accepted event
// share one transaction, and the WHERE accepted_at IS NULL guard makes a
// concurrent double accept fail instead of overwriting the timestamp.
// Exactly one of projectID / deliveryID resolves the row.
func (s *Service) accept(projectID, deliveryID string) (map[string]any, error) {
	var id, projID, acceptedAt string
	if deliveryID != "" {
		err := s.st.DB().QueryRow(
			"SELECT id, project_id, COALESCE(accepted_at, '') FROM delivery WHERE id = ?", deliveryID,
		).Scan(&id, &projID, &acceptedAt)
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("outbound.accept: delivery %s not found", deliveryID)
		}
		if err != nil {
			return nil, fmt.Errorf("outbound.accept: read delivery %s: %w", deliveryID, err)
		}
	} else {
		if projectID == "" {
			return nil, fmt.Errorf("outbound.accept: project_id must not be empty")
		}
		err := s.st.DB().QueryRow(
			"SELECT id, project_id, COALESCE(accepted_at, '') FROM delivery WHERE project_id = ? ORDER BY rowid DESC LIMIT 1",
			projectID,
		).Scan(&id, &projID, &acceptedAt)
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("outbound.accept: no delivery row for project %s (record an outbound.send first)", projectID)
		}
		if err != nil {
			return nil, fmt.Errorf("outbound.accept: read delivery row for %s: %w", projectID, err)
		}
	}
	if acceptedAt != "" {
		return nil, fmt.Errorf("outbound.accept: delivery %s for project %s already accepted at %s", id, projID, acceptedAt)
	}
	ts := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.st.DB().Begin()
	if err != nil {
		return nil, fmt.Errorf("outbound.accept: begin transaction: %w", err)
	}
	res, err := tx.Exec("UPDATE delivery SET accepted_at = ? WHERE id = ? AND accepted_at IS NULL", ts, id)
	if err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("outbound.accept: update delivery %s: %w", id, err)
	}
	if n, rerr := res.RowsAffected(); rerr != nil || n == 0 {
		_ = tx.Rollback()
		return nil, fmt.Errorf("outbound.accept: delivery %s already accepted (concurrent accept lost)", id)
	}
	if _, err := s.evlog.Append(tx, ts, eventAccepted, entityProject, projID, map[string]any{
		"delivery_id": id, "accepted_at": ts,
	}); err != nil {
		_ = tx.Rollback()
		return nil, fmt.Errorf("outbound.accept: append %s event: %w", eventAccepted, err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("outbound.accept: commit acceptance %s: %w", id, err)
	}
	log.Printf("outbound: accepted project=%s delivery=%s accepted_at=%s", projID, id, ts)
	return map[string]any{"id": id, "project_id": projID, "accepted_at": ts}, nil
}

// artifactPath resolves one payload_ref under the project docs dir
// (<configRoot>/<code>/docs/<artifact>), mirroring the dispatch artifact
// layout: a name without the .md suffix gets it appended, and tree.SafeName
// rejects separators, traversal, and dotfiles fail-closed.
func (s *Service) artifactPath(code, payloadRef string) (string, error) {
	name, err := tree.SafeName(payloadRef)
	if err != nil {
		return "", fmt.Errorf("outbound.send: payload_ref %q: %w", payloadRef, err)
	}
	if !strings.HasSuffix(name, ".md") {
		name += ".md"
	}
	return filepath.Join(s.configRoot(), code, "docs", name), nil
}

// configRoot derives the configuration root from cfg.PolicyPath (same
// derivation the readiness service uses).
func (s *Service) configRoot() string {
	if s.cfg == nil || s.cfg.PolicyPath == "" {
		return ""
	}
	return filepath.Dir(s.cfg.PolicyPath)
}

// outboundConfig loads and validates outbound.yaml from the config root via
// the shared readiness loader (single source of the validation rules).
func (s *Service) outboundConfig() (readiness.OutboundConfig, error) {
	root := s.configRoot()
	if root == "" {
		return readiness.OutboundConfig{}, fmt.Errorf("outbound.send: config root not resolvable from PolicyPath")
	}
	ob, err := readiness.LoadOutboundConfig(filepath.Join(root, outboundFile))
	if err != nil {
		return readiness.OutboundConfig{}, fmt.Errorf("outbound.send: %w", err)
	}
	return ob, nil
}

// renderDraft renders the RFC-5322 message and writes it exclusively
// (O_EXCL): an existing draft is a visible error, never a silent overwrite.
// The caller removes the file when the delivery recording fails afterwards.
func (s *Service) renderDraft(path, from, code, artifact, body, projectID, channel, sha string) error {
	msg := buildMessage(from, toPlaceholder, code+" "+artifact, body, projectID, channel, sha)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, filePerm)
	if err != nil {
		if os.IsExist(err) {
			return fmt.Errorf("outbound.send: draft %s already exists (nothing overwritten)", path)
		}
		return fmt.Errorf("outbound.send: create draft %s: %w", path, err)
	}
	if _, err := f.Write(msg); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return fmt.Errorf("outbound.send: write draft %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return fmt.Errorf("outbound.send: close draft %s: %w", path, err)
	}
	return nil
}

// buildMessage renders one RFC-5322 plain-text message from stdlib net/mail
// + mime only: outbound.yaml From, the operator@local placeholder To, the
// "<code> <artifact>" subject, an RFC-5322 Date, and the artifact body with
// the generated render-only footer.
func buildMessage(from, to, subject, body, projectID, channel, sha string) []byte {
	headers := []string{
		"From: " + from,
		"To: " + to,
		"Subject: " + mime.QEncoding.Encode("utf-8", subject),
		"Date: " + time.Now().UTC().Format(time.RFC1123Z),
		"MIME-Version: 1.0",
		"Content-Type: text/plain; charset=utf-8",
	}
	return []byte(strings.Join(headers, "\n") + "\n\n" + body + draftFooter(projectID, channel, sha))
}

// draftFooter is the render-only footer appended to every rendered draft.
// Shared with the transmit-time draft-body binding check, which reconstructs
// the expected body as artifact body + this footer.
func draftFooter(projectID, channel, sha string) string {
	return "\n-- \nDrafted by factory-ai outbound: render only, nothing was sent.\n" +
		"Project: " + projectID + "\n" +
		"Channel: " + channel + "\n" +
		"Package sha256: " + sha + "\n"
}

// recordDelivery inserts the delivery row (sent_at and accepted_at NULL —
// the M1 render-only boundary) and the outbound.drafted event in one
// transaction (atomic row+event).
func (s *Service) recordDelivery(projectID, channel, sha string) error {
	id, err := newID("del-")
	if err != nil {
		return err
	}
	ts := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.st.DB().Begin()
	if err != nil {
		return fmt.Errorf("outbound.send: begin delivery transaction: %w", err)
	}
	if _, err := tx.Exec(
		"INSERT INTO delivery (id, project_id, package_hash, channel, sent_at, receipt_json, accepted_at) "+
			"VALUES (?, ?, ?, ?, NULL, NULL, NULL)",
		id, projectID, sha, channel,
	); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("outbound.send: insert delivery row %s: %w", id, err)
	}
	if _, err := s.evlog.Append(tx, ts, eventDrafted, entityProject, projectID, map[string]any{
		"delivery_id": id, "channel": channel, "package_hash": sha, "sent": false,
	}); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("outbound.send: append %s event: %w", eventDrafted, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("outbound.send: commit delivery row %s: %w", id, err)
	}
	return nil
}

// newID generates one random application-side id with the given prefix
// (schema comment: ids are set by application code).
func newID(prefix string) (string, error) {
	buf := make([]byte, 6)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("outbound: generate %s id: %w", prefix, err)
	}
	return prefix + hex.EncodeToString(buf), nil
}

// Transmit performs the real send for the project's latest delivery row
// (M2 task 4, outbound.transmit). Fail-closed order: the delivery row must
// exist with accepted_at IS NULL and no prior receipt; the G5a approval must
// exist bound to the CURRENT on-disk delivery-package.md hash (drift or a
// missing approval refuses the send); the on-disk hash must still match the
// package_hash the delivery recorded at send time; and the draft body that
// would be sent must still match the approved artifact (a hand-edited body
// cannot ride a valid approval). Transport side: transmit disabled in
// outbound.yaml, an absent transmit credential, a draft To still carrying
// the un-edited operator@local placeholder (no recipient configured — the
// operator hand-edits the draft between send and transmit), or an absent /
// unavailable sidecar all fall back to draft mode — sent=false, draft_mode=
// true, a loud log, NO error, and NO receipt row. A real send records the
// transmit_receipts row (delivery_id, message_id, param_hash, sent_at) and
// the outbound.transmitted event in one transaction.
func (s *Service) Transmit(projectID string) (map[string]any, error) {
	if projectID == "" {
		return nil, fmt.Errorf("outbound.transmit: project_id must not be empty")
	}
	var id, pkgHash, channel, acceptedAt string
	err := s.st.DB().QueryRow(
		"SELECT id, package_hash, channel, COALESCE(accepted_at, '') FROM delivery WHERE project_id = ? ORDER BY rowid DESC LIMIT 1",
		projectID,
	).Scan(&id, &pkgHash, &channel, &acceptedAt)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("outbound.transmit: no delivery row for project %s (record an outbound.send first)", projectID)
	}
	if err != nil {
		return nil, fmt.Errorf("outbound.transmit: read delivery row for %s: %w", projectID, err)
	}
	if acceptedAt != "" {
		return nil, fmt.Errorf("outbound.transmit: delivery %s for project %s already accepted at %s", id, projectID, acceptedAt)
	}
	var receipts int
	if err := s.st.DB().QueryRow(
		"SELECT COUNT(*) FROM transmit_receipts WHERE delivery_id = ?", id,
	).Scan(&receipts); err != nil {
		return nil, fmt.Errorf("outbound.transmit: count receipts for delivery %s: %w", id, err)
	}
	if receipts > 0 {
		return nil, fmt.Errorf("outbound.transmit: delivery %s already transmitted (duplicate send refused)", id)
	}
	current, code, err := s.currentPackage(projectID)
	if err != nil {
		return nil, err
	}
	if err := s.requireApprovedBinding(current); err != nil {
		return nil, err
	}
	if current != pkgHash {
		return nil, fmt.Errorf("outbound.transmit: delivery %s package drift: recorded %s, on-disk %s (fail-closed)", id, pkgHash, current)
	}
	req, err := s.emailRequest(projectID)
	if err != nil {
		return nil, err
	}
	if err := s.requireDraftBodyBinding(projectID, id, code, channel, current, req.Body); err != nil {
		return nil, err
	}
	req.InReplyTo = s.leadMessageRef(projectID)
	ob, err := s.outboundConfig()
	if err != nil {
		return nil, err
	}
	if !ob.Transmit.Enabled {
		log.Printf("outbound: TRANSMIT SKIPPED project=%s delivery=%s: transmit disabled in outbound.yaml, draft-mode fallback (nothing sent)", projectID, id)
		return map[string]any{"delivery_id": id, "sent": false, "draft_mode": true}, nil
	}
	if strings.TrimSpace(ob.Transmit.Credential) == "" {
		log.Printf("outbound: TRANSMIT SKIPPED project=%s delivery=%s: transmit credential absent, draft-mode fallback (nothing sent)", projectID, id)
		return map[string]any{"delivery_id": id, "sent": false, "draft_mode": true}, nil
	}
	if to := strings.TrimSpace(req.To); to == "" || to == toPlaceholder {
		log.Printf("outbound: TRANSMIT SKIPPED project=%s delivery=%s: draft To header is empty or still the un-edited placeholder %q (no recipient configured, operator must hand-edit the draft To first), draft-mode fallback (nothing sent)", projectID, id, req.To)
		return map[string]any{"delivery_id": id, "sent": false, "draft_mode": true}, nil
	}
	if s.sc == nil {
		log.Printf("outbound: TRANSMIT SKIPPED project=%s delivery=%s: no sidecar transport registered, draft-mode fallback (nothing sent)", projectID, id)
		return map[string]any{"delivery_id": id, "sent": false, "draft_mode": true}, nil
	}
	resp, err := s.sc.SendEmail(req)
	if err != nil {
		if errors.Is(err, sidecar.ErrSidecarUnavailable) {
			log.Printf("outbound: TRANSMIT SKIPPED project=%s delivery=%s: sidecar unavailable (%v), draft-mode fallback (nothing sent)", projectID, id, err)
			return map[string]any{"delivery_id": id, "sent": false, "draft_mode": true}, nil
		}
		return nil, fmt.Errorf("outbound.transmit: sidecar send failed for delivery %s: %w", id, err)
	}
	if err := s.recordReceipt(projectID, id, resp.MessageID, current); err != nil {
		return nil, err
	}
	log.Printf("outbound: transmitted project=%s delivery=%s message_id=%s param_hash=%s", projectID, id, resp.MessageID, current)
	return map[string]any{"delivery_id": id, "message_id": resp.MessageID, "sent": true, "draft_mode": false}, nil
}

// List returns delivery rows (optionally scoped to one project), newest
// first, with the per-row transmit/accept state the console state snapshot
// needs: approved = an approved delivery-approve approval is bound to the
// CURRENT on-disk delivery-package.md hash (the same binding Transmit
// re-checks, so approved=true means transmit will pass its gate); sent = a
// transmit receipt exists for the delivery. Unresolvable artifact hashes
// report approved=false (fail-closed), never an error.
func (s *Service) List(projectID string) ([]map[string]any, error) {
	q := "SELECT id, project_id, package_hash, channel, COALESCE(accepted_at, '') FROM delivery"
	var args []any
	if projectID != "" {
		q += " WHERE project_id = ?"
		args = append(args, projectID)
	}
	q += " ORDER BY rowid DESC"
	rows, err := s.st.DB().Query(q, args...)
	if err != nil {
		return nil, fmt.Errorf("outbound.list: read delivery rows: %w", err)
	}
	defer rows.Close()
	type deliveryRow struct {
		id, projectID, packageHash, channel, acceptedAt string
	}
	deliveries := []deliveryRow{}
	for rows.Next() {
		var row deliveryRow
		if err := rows.Scan(&row.id, &row.projectID, &row.packageHash, &row.channel, &row.acceptedAt); err != nil {
			return nil, fmt.Errorf("outbound.list: scan delivery row: %w", err)
		}
		deliveries = append(deliveries, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("outbound.list: close delivery rows: %w", err)
	}
	// Enrichment runs only after the delivery cursor is closed. The write pool
	// has one connection, so nested queries while rows is open would deadlock.
	out := make([]map[string]any, 0, len(deliveries))
	for _, row := range deliveries {
		out = append(out, map[string]any{
			"delivery_id":  row.id,
			"project_id":   row.projectID,
			"package_hash": row.packageHash,
			"channel":      row.channel,
			"accepted":     row.acceptedAt != "",
			"sent":         s.deliverySent(row.id),
			"approved":     s.deliveryApproved(row.projectID),
		})
	}
	return out, nil
}

// currentPackage resolves the project code and hashes
// <configRoot>/<code>/docs/delivery-package.md as it exists on disk right
// now (tree.HashFile, the same binding source the gates evaluator and the
// approval subject_hash use). Missing or unreadable artifact = fail-closed
// error.
func (s *Service) currentPackage(projectID string) (sha, code string, err error) {
	err = s.st.DB().QueryRow("SELECT code FROM projects WHERE id = ?", projectID).Scan(&code)
	if err == sql.ErrNoRows {
		return "", "", fmt.Errorf("outbound.transmit: project %s not found", projectID)
	}
	if err != nil {
		return "", "", fmt.Errorf("outbound.transmit: read project %s: %w", projectID, err)
	}
	path := filepath.Join(s.configRoot(), code, "docs", deliveryArtifact)
	sha, _, err = s.tr.HashFile(path)
	if err != nil {
		return "", code, fmt.Errorf("outbound.transmit: hash delivery artifact %s: %w", path, err)
	}
	return sha, code, nil
}

// requireDraftBodyBinding fails closed unless the draft body that would be
// sent is byte-identical to the approved delivery artifact plus the standard
// render footer — a hand-edited draft body cannot ride a still-valid
// artifact hash + approval binding. Mismatch is a hard refusal (loud log, no
// receipt), the same family as hash drift.
func (s *Service) requireDraftBodyBinding(projectID, deliveryID, code, channel, sha, draftBody string) error {
	path := filepath.Join(s.configRoot(), code, "docs", deliveryArtifact)
	body, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("outbound.transmit: read delivery artifact %s: %w", path, err)
	}
	if draftBody != string(body)+draftFooter(projectID, channel, sha) {
		log.Printf("outbound: TRANSMIT REFUSED project=%s delivery=%s: draft body does not match the approved delivery artifact %s (fail-closed)", projectID, deliveryID, path)
		return fmt.Errorf("outbound.transmit: draft body does not match the approved delivery-package artifact %s (fail-closed)", path)
	}
	return nil
}

// requireApprovedBinding fails closed unless an approved delivery-approve
// approval is bound (subject_hash) to the current artifact hash — the same
// G5a shape the gates evaluator enforces (countApprovedBound).
func (s *Service) requireApprovedBinding(current string) error {
	bound, err := s.countApprovedBound(actionDeliveryApprove, current)
	if err != nil {
		return fmt.Errorf("outbound.transmit: %w", err)
	}
	if bound == 0 {
		return fmt.Errorf("outbound.transmit: no approved %s approval bound to the current artifact hash %s (fail-closed)", actionDeliveryApprove, current)
	}
	return nil
}

// countApprovedBound counts approved approvals of one action bound to a
// specific subject hash (mirrors gates.countApprovedBound).
func (s *Service) countApprovedBound(action, subjectHash string) (int, error) {
	var n int
	err := s.st.DB().QueryRow(
		"SELECT COUNT(*) FROM approvals WHERE action = ? AND status = ? AND subject_hash = ?",
		action, approvalApproved, subjectHash,
	).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("count bound approvals action=%s: %w", action, err)
	}
	return n, nil
}

// emailRequest rebuilds the sidecar send request from the rendered draft on
// disk, so exactly what was drafted (To/Subject/body) is what gets sent. A
// missing or unparseable draft fails closed.
func (s *Service) emailRequest(projectID string) (sidecar.SendEmailRequest, error) {
	draftPath := filepath.Join(s.dataRoot, draftsDirName, projectID+"-"+deliveryArtifact+draftSuffix)
	data, err := os.ReadFile(draftPath)
	if err != nil {
		return sidecar.SendEmailRequest{}, fmt.Errorf("outbound.transmit: read draft %s: %w", draftPath, err)
	}
	msg, err := mail.ReadMessage(bytes.NewReader(data))
	if err != nil {
		return sidecar.SendEmailRequest{}, fmt.Errorf("outbound.transmit: draft %s is not RFC-5322 mail: %w", draftPath, err)
	}
	body, err := io.ReadAll(msg.Body)
	if err != nil {
		return sidecar.SendEmailRequest{}, fmt.Errorf("outbound.transmit: read draft body %s: %w", draftPath, err)
	}
	subject, derr := newWordDecoder().DecodeHeader(msg.Header.Get("Subject"))
	if derr != nil {
		subject = msg.Header.Get("Subject")
	}
	return sidecar.SendEmailRequest{
		To:      msg.Header.Get("To"),
		Subject: subject,
		Body:    string(body),
	}, nil
}

// leadMessageRef resolves the inbound message id of the email lead that
// spawned the project, so the transmitted reply threads via In-Reply-To
// (M2 task 8). Empty when the project has no lead, the lead is not an email
// lead, or the ref is absent — threading is best-effort, never a send
// blocker, so any lookup failure returns "" silently.
func (s *Service) leadMessageRef(projectID string) string {
	var leadID string
	if err := s.st.DB().QueryRow("SELECT lead_id FROM projects WHERE id = ?", projectID).Scan(&leadID); err != nil {
		return ""
	}
	var source, ref string
	if err := s.st.DB().QueryRow(
		"SELECT source, COALESCE(external_ref, '') FROM leads WHERE id = ?", leadID,
	).Scan(&source, &ref); err != nil {
		return ""
	}
	if source != "email" {
		return ""
	}
	return ref
}

func newWordDecoder() *mime.WordDecoder {
	return &mime.WordDecoder{}
}

// recordReceipt inserts the transmit_receipts row and the
// outbound.transmitted event in one transaction (atomic row+event).
func (s *Service) recordReceipt(projectID, deliveryID, messageID, paramHash string) error {
	id, err := newID("rcp-")
	if err != nil {
		return err
	}
	ts := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.st.DB().Begin()
	if err != nil {
		return fmt.Errorf("outbound.transmit: begin receipt transaction: %w", err)
	}
	if _, err := tx.Exec(
		"INSERT INTO transmit_receipts (id, delivery_id, message_id, param_hash, sent_at) VALUES (?, ?, ?, ?, ?)",
		id, deliveryID, messageID, paramHash, ts,
	); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("outbound.transmit: insert receipt %s for delivery %s: %w", id, deliveryID, err)
	}
	if _, err := s.evlog.Append(tx, ts, eventTransmitted, entityProject, projectID, map[string]any{
		"delivery_id": deliveryID, "message_id": messageID, "param_hash": paramHash, "sent": true,
	}); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("outbound.transmit: append %s event: %w", eventTransmitted, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("outbound.transmit: commit receipt %s: %w", id, err)
	}
	return nil
}

// deliverySent reports whether a transmit receipt exists for the delivery.
func (s *Service) deliverySent(deliveryID string) bool {
	var n int
	if err := s.st.DB().QueryRow(
		"SELECT COUNT(*) FROM transmit_receipts WHERE delivery_id = ?", deliveryID,
	).Scan(&n); err != nil {
		log.Printf("outbound: list sent lookup failed for delivery %s: %v", deliveryID, err)
		return false
	}
	return n > 0
}

// deliveryApproved reports whether the CURRENT on-disk delivery-package.md
// hash has an approved delivery-approve approval bound to it. Any
// unresolvable leg (unknown project, missing artifact, store error) reports
// false — fail-closed, never an error.
func (s *Service) deliveryApproved(projectID string) bool {
	var code string
	if err := s.st.DB().QueryRow("SELECT code FROM projects WHERE id = ?", projectID).Scan(&code); err != nil {
		log.Printf("outbound: list approved lookup failed for project %s: %v", projectID, err)
		return false
	}
	sha, _, err := s.tr.HashFile(filepath.Join(s.configRoot(), code, "docs", deliveryArtifact))
	if err != nil {
		return false
	}
	bound, err := s.countApprovedBound(actionDeliveryApprove, sha)
	if err != nil {
		log.Printf("outbound: list approved lookup failed for project %s: %v", projectID, err)
		return false
	}
	return bound > 0
}
