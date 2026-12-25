// Package pilot implements the V2.2.1 pilot import (plan Task 9): durable,
// idempotent JSONL event import with content-hash dedupe, conflict pause,
// opportunity merge, and quarantine of damaged lines. Import never dispatches
// runs or external actions.
package pilot

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

// Labor time qualities. Exactly three: exact, estimated, lower_bound.
const (
	QualityExact      = "exact"
	QualityEstimated  = "estimated"
	QualityLowerBound = "lower_bound"
)

// Event is one imported pilot event (occurrence-time facts only).
type Event struct {
	EventID        string `json:"event_id"`
	Kind           string `json:"kind"`
	OpportunityKey string `json:"opportunity_key"`
	Source         string `json:"source"`
	OccurredAt     int64  `json:"occurred_at"`
	AmountMinor    int64  `json:"amount_minor"`
	Currency       string `json:"currency"`
	Minutes        int64  `json:"minutes"`
	LaborQuality   string `json:"labor_quality"`
}

// LaborFact records labor time outside the import stream.
type LaborFact struct {
	TenantID       string `json:"tenant_id"`
	OpportunityKey string `json:"opportunity_key"`
	Minutes        int64  `json:"minutes"`
	Quality        string `json:"quality"`
	OccurredAt     int64  `json:"occurred_at"`
}

// LaborMinutes aggregates labor by quality bucket.
type LaborMinutes struct {
	ExactMinutes      int64
	EstimatedMinutes  int64
	LowerBoundMinutes int64
}

// ImportReceipt reconciles one import pass. Checkpoint is the durable byte
// offset a resume continues from.
type ImportReceipt struct {
	Imported      int
	Duplicates    int
	Opportunities int
	Quarantined   int
	Paused        bool
	Conflicts     []string
	Checkpoint    int64
	Events        int
	Minutes       int64
	CurrencyTotal map[string]int64
}

// Service owns pilot import tables.
type Service struct {
	st *store.Store
}

// New returns a pilot service over st.
func New(st *store.Store) *Service { return &Service{st: st} }

// DB exposes the underlying store for read-side queries.
func (s *Service) DB() *sql.DB { return s.st.DB() }

// ParseLaborTime parses a human labor string into (quality, minutes).
// `1h+` is a lower bound; `about N` is an estimate; plain durations are
// exact. Garbage is an error, never a silently exact value.
func ParseLaborTime(raw string) (string, int64, error) {
	v := strings.TrimSpace(strings.ToLower(raw))
	if v == "" {
		return "", 0, fmt.Errorf("pilot: empty labor time")
	}
	quality := QualityExact
	if strings.HasSuffix(v, "+") {
		quality = QualityLowerBound
		v = strings.TrimSuffix(v, "+")
	}
	if strings.HasPrefix(v, "about ") || strings.HasPrefix(v, "~") || strings.HasPrefix(v, "约") {
		quality = QualityEstimated
		v = strings.TrimPrefix(v, "about ")
		v = strings.TrimPrefix(v, "~")
		v = strings.TrimPrefix(v, "约")
	}
	var minutes int64
	for _, part := range strings.Fields(v) {
		switch {
		case strings.HasSuffix(part, "h"):
			n, err := strconv.ParseFloat(strings.TrimSuffix(part, "h"), 64)
			if err != nil {
				return "", 0, fmt.Errorf("pilot: labor time %q: %w", raw, err)
			}
			minutes += int64(n * 60)
		case strings.HasSuffix(part, "m"):
			n, err := strconv.ParseInt(strings.TrimSuffix(part, "m"), 10, 64)
			if err != nil {
				return "", 0, fmt.Errorf("pilot: labor time %q: %w", raw, err)
			}
			minutes += n
		default:
			return "", 0, fmt.Errorf("pilot: labor time %q: unsupported unit", raw)
		}
	}
	if minutes <= 0 {
		return "", 0, fmt.Errorf("pilot: labor time %q: non-positive", raw)
	}
	return quality, minutes, nil
}

// readJSONLLine reads one newline-terminated line. It returns the line
// content without the trailing newline, the byte count consumed (including
// the newline), whether a line was present, and io.EOF at a clean end of
// stream. Lines over max bytes abort the pass (replayable, like the
// scanner cap it replaces).
func readJSONLLine(br *bufio.Reader, max int64) (string, int64, bool, error) {
	var buf []byte
	var n int64
	for {
		frag, err := br.ReadSlice('\n')
		n += int64(len(frag))
		if n > max {
			return "", n, false, fmt.Errorf("pilot: line exceeds %d bytes", max)
		}
		buf = append(buf, frag...)
		switch err {
		case nil:
			line := strings.TrimSuffix(string(buf), "\n")
			line = strings.TrimSuffix(line, "\r")
			return line, n, true, nil
		case bufio.ErrBufferFull:
			continue
		case io.EOF:
			if len(buf) == 0 {
				return "", n, false, io.EOF
			}
			return strings.TrimSuffix(string(buf), "\r"), n, true, nil
		default:
			return "", n, false, err
		}
	}
}

// Import applies a JSONL event stream: dedupe by (tenant, event_id) with a
// content hash; same ID plus different content pauses the stream at the
// conflict; damaged lines (parse, missing fields, rule violations) quarantine
// and the stream continues; the checkpoint is the byte offset after the last
// durably processed line, never the reader's buffered readahead. Read-only on
// the business plane.
func (s *Service) Import(ctx context.Context, tenantID string, events io.Reader) (ImportReceipt, error) {
	var receipt ImportReceipt
	receipt.CurrencyTotal = map[string]int64{}
	if tenantID == "" {
		return receipt, fmt.Errorf("pilot: tenant required")
	}
	var lastOffset int64
	if err := s.st.DB().QueryRowContext(ctx, "SELECT last_offset FROM pilot_import_checkpoint WHERE tenant_id = ? AND stream = 'default'", tenantID).Scan(&lastOffset); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return receipt, err
	}
	receipt.Checkpoint = lastOffset
	br := bufio.NewReaderSize(events, 64*1024)
	var off int64
	lineNo := 0
	applied := 0
	touched := map[string]bool{}
	for {
		lineStart := off
		raw, n, hasLine, rerr := readJSONLLine(br, 1024*1024)
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return receipt, fmt.Errorf("pilot: scan stream: %w", rerr)
		}
		off += n
		if !hasLine {
			break
		}
		lineNo++
		line := strings.TrimSpace(raw)
		if line == "" {
			receipt.Checkpoint = off
			continue
		}
		var ev Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			if qerr := s.quarantine(ctx, tenantID, lineNo, "invalid-json", line); qerr != nil {
				return receipt, qerr
			}
			receipt.Quarantined++
			receipt.Checkpoint = off
			continue
		}
		if ev.EventID == "" || ev.Kind == "" || ev.OpportunityKey == "" {
			if qerr := s.quarantine(ctx, tenantID, lineNo, "missing-required-field", line); qerr != nil {
				return receipt, qerr
			}
			receipt.Quarantined++
			receipt.Checkpoint = off
			continue
		}
		if reason := validateEvent(ev); reason != "" {
			if qerr := s.quarantine(ctx, tenantID, lineNo, reason, line); qerr != nil {
				return receipt, qerr
			}
			receipt.Quarantined++
			receipt.Checkpoint = off
			continue
		}
		hash := sha256.Sum256([]byte(line))
		contentHash := hex.EncodeToString(hash[:])
		var existing string
		err := s.st.DB().QueryRowContext(ctx, "SELECT content_hash FROM pilot_event WHERE tenant_id = ? AND event_id = ?", tenantID, ev.EventID).Scan(&existing)
		if err == nil {
			if existing != contentHash {
				receipt.Paused = true
				receipt.Conflicts = append(receipt.Conflicts, ev.EventID)
				// Pause before the conflicting line: a resume re-delivers it.
				receipt.Checkpoint = lineStart
				log.Printf("pilot: import paused tenant=%s conflict event=%s", tenantID, ev.EventID)
				break
			}
			receipt.Duplicates++
			receipt.Checkpoint = off
			touched[ev.OpportunityKey] = true
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return receipt, err
		}
		if err := s.insertEvent(ctx, tenantID, ev, contentHash, line); err != nil {
			return receipt, err
		}
		receipt.Imported++
		receipt.Events++
		receipt.Minutes += ev.Minutes
		if ev.AmountMinor != 0 && ev.Currency != "" {
			receipt.CurrencyTotal[ev.Currency] += ev.AmountMinor
		}
		receipt.Checkpoint = off
		touched[ev.OpportunityKey] = true
		applied++
	}
	// Durable checkpoint in one write tx. The old dead reconciliation queries
	// are gone; the pass-scoped opportunity count lives on the receipt.
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO pilot_import_checkpoint (tenant_id, stream, last_offset, updated_at) VALUES (?, 'default', ?, ?)
ON CONFLICT (tenant_id, stream) DO UPDATE SET last_offset = MAX(last_offset, excluded.last_offset), updated_at = excluded.updated_at`, tenantID, receipt.Checkpoint, time.Now().Unix()); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return receipt, err
	}
	receipt.Opportunities = len(touched)
	log.Printf("pilot: imported tenant=%s applied=%d dup=%d quarantine=%d paused=%v checkpoint=%d", tenantID, applied, receipt.Duplicates, receipt.Quarantined, receipt.Paused, receipt.Checkpoint)
	return receipt, nil
}

// validateEvent enforces the business rules that must quarantine (never
// hard-error) the stream: minutes demand a labor quality, the quality enum
// is closed, and occurred_at must be a real timestamp.
func validateEvent(ev Event) string {
	if ev.Minutes > 0 && ev.LaborQuality == "" {
		return "minutes-without-labor-quality"
	}
	switch ev.LaborQuality {
	case "", QualityExact, QualityEstimated, QualityLowerBound:
	default:
		return "unknown-labor-quality"
	}
	if ev.OccurredAt <= 0 {
		return "invalid-occurred-at"
	}
	return ""
}

func (s *Service) insertEvent(ctx context.Context, tenantID string, ev Event, contentHash, raw string) error {
	quality := ev.LaborQuality
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO pilot_event (tenant_id, event_id, kind, opportunity_key, source, occurred_at, amount_minor, currency, minutes, labor_quality, content_hash, payload_json, imported_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			tenantID, ev.EventID, ev.Kind, ev.OpportunityKey, ev.Source, ev.OccurredAt, ev.AmountMinor, ev.Currency, ev.Minutes, quality, contentHash, raw, time.Now().Unix()); err != nil {
			return fmt.Errorf("pilot: event insert %s: %w", ev.EventID, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO pilot_opportunity (tenant_id, opportunity_key, source, first_seen_at, updated_at) VALUES (?, ?, ?, ?, ?)
ON CONFLICT (tenant_id, opportunity_key) DO UPDATE SET updated_at = excluded.updated_at`, tenantID, ev.OpportunityKey, ev.Source, ev.OccurredAt, time.Now().Unix()); err != nil {
			return fmt.Errorf("pilot: opportunity upsert: %w", err)
		}
		return nil
	})
}

func (s *Service) quarantine(ctx context.Context, tenantID string, lineNo int, reason, raw string) error {
	_, err := s.st.DB().ExecContext(ctx, "INSERT INTO pilot_quarantine (tenant_id, line_no, reason, raw, quarantined_at) VALUES (?, ?, ?, ?, ?)", tenantID, lineNo, reason, raw, time.Now().Unix())
	if err != nil {
		return fmt.Errorf("pilot: quarantine write: %w", err)
	}
	log.Printf("pilot: quarantined tenant=%s line=%d reason=%s", tenantID, lineNo, reason)
	return nil
}

// RecordLabor stores a labor fact with exact quality validation.
func (s *Service) RecordLabor(ctx context.Context, f LaborFact) error {
	if f.TenantID == "" || f.OpportunityKey == "" || f.Minutes <= 0 {
		return fmt.Errorf("pilot: labor fact requires tenant, opportunity and positive minutes")
	}
	switch f.Quality {
	case QualityExact, QualityEstimated, QualityLowerBound:
	default:
		return fmt.Errorf("pilot: labor quality %q must be exactly %s|%s|%s", f.Quality, QualityExact, QualityEstimated, QualityLowerBound)
	}
	occurred := f.OccurredAt
	if occurred == 0 {
		occurred = time.Now().Unix()
	}
	_, err := s.st.DB().ExecContext(ctx, `INSERT INTO pilot_event (tenant_id, event_id, kind, opportunity_key, source, occurred_at, minutes, labor_quality, content_hash, payload_json, imported_at)
VALUES (?, ?, 'labor', ?, 'direct', ?, ?, ?, 'labor-fact', '{}', ?)`,
		f.TenantID, fmt.Sprintf("labor-%s-%d-%d", f.OpportunityKey, occurred, f.Minutes), f.OpportunityKey, occurred, f.Minutes, f.Quality, time.Now().Unix())
	if err != nil {
		return fmt.Errorf("pilot: labor record: %w", err)
	}
	log.Printf("pilot: labor recorded tenant=%s opp=%s minutes=%d quality=%s", f.TenantID, f.OpportunityKey, f.Minutes, f.Quality)
	return nil
}

// LaborMinutes aggregates labor by quality for a UTC window.
func (s *Service) LaborMinutes(ctx context.Context, tenantID string, from, to int64) (LaborMinutes, error) {
	var rep LaborMinutes
	rows, err := s.st.DB().QueryContext(ctx, `SELECT labor_quality, COALESCE(SUM(minutes), 0) FROM pilot_event
WHERE tenant_id = ? AND kind = 'labor' AND occurred_at >= ? AND occurred_at <= ? GROUP BY labor_quality`, tenantID, from, to)
	if err != nil {
		return rep, err
	}
	defer rows.Close()
	for rows.Next() {
		var q string
		var m int64
		if err := rows.Scan(&q, &m); err != nil {
			return rep, err
		}
		switch q {
		case QualityExact:
			rep.ExactMinutes = m
		case QualityEstimated:
			rep.EstimatedMinutes = m
		case QualityLowerBound:
			rep.LowerBoundMinutes = m
		}
	}
	return rep, rows.Err()
}
