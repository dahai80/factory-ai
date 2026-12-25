package evidence

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/dahai80/factory-ai/internal/store"
)

// ErrInvalidInput rejects a malformed publish or fact request.
var ErrInvalidInput = fmt.Errorf("evidence input invalid")

// FactEntry is one deduplicated fact. Manual and scheduled sources share
// dedupe keys: first-seen wins, replays are no-ops.
type FactEntry struct {
	DedupeKey   string
	Type        string
	PayloadJSON string
	EvidenceRef string
}

// OutboxEntry is one machine-channel notification, deduped per tenant+key.
type OutboxEntry struct {
	DedupeKey   string
	PayloadJSON string
}

// FactBatch commits facts, the source cursor, and outbox rows atomically:
// any failure rolls back the whole batch and never advances the cursor.
type FactBatch struct {
	TenantID     string
	Entries      []FactEntry
	CursorSource string
	Cursor       string
	Outbox       []OutboxEntry
	Now          time.Time
}

// CommitFacts stores the batch in one write transaction. Fact inserts are
// INSERT OR IGNORE on (tenant_id, dedupe_key); the cursor upserts to the
// latest value; outbox inserts dedupe on (tenant_id, dedupe_key).
func (s *Store) CommitFacts(ctx context.Context, batch FactBatch) error {
	if batch.TenantID == "" {
		return fmt.Errorf("%w: tenant is required", ErrInvalidInput)
	}
	now := batch.Now
	if now.IsZero() {
		now = time.Now()
	}
	return s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		for _, e := range batch.Entries {
			if e.DedupeKey == "" || e.Type == "" {
				return fmt.Errorf("%w: fact dedupe key and type are required", ErrInvalidInput)
			}
			if !json.Valid([]byte(e.PayloadJSON)) {
				return fmt.Errorf("%w: fact %s payload is not valid JSON", ErrInvalidInput, e.DedupeKey)
			}
			if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO fact (tenant_id, dedupe_key, fact_type, payload_json, evidence_ref, first_seen_at) VALUES (?, ?, ?, ?, ?, ?)", batch.TenantID, e.DedupeKey, e.Type, e.PayloadJSON, e.EvidenceRef, now.Unix()); err != nil {
				return fmt.Errorf("evidence: fact insert %s: %w", e.DedupeKey, err)
			}
		}
		if batch.CursorSource != "" {
			if _, err := tx.ExecContext(ctx, "INSERT INTO fact_cursor (tenant_id, source, cursor, updated_at) VALUES (?, ?, ?, ?) ON CONFLICT (tenant_id, source) DO UPDATE SET cursor = excluded.cursor, updated_at = excluded.updated_at", batch.TenantID, batch.CursorSource, batch.Cursor, now.Unix()); err != nil {
				return fmt.Errorf("evidence: cursor upsert: %w", err)
			}
		}
		for _, o := range batch.Outbox {
			if o.DedupeKey == "" {
				return fmt.Errorf("%w: outbox dedupe key is required", ErrInvalidInput)
			}
			if !json.Valid([]byte(o.PayloadJSON)) {
				return fmt.Errorf("%w: outbox %s payload is not valid JSON", ErrInvalidInput, o.DedupeKey)
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO evidence_outbox (tenant_id, dedupe_key, payload_json, created_at, dispatched_at) VALUES (?, ?, ?, ?, 0) ON CONFLICT (tenant_id, dedupe_key) DO NOTHING", batch.TenantID, o.DedupeKey, o.PayloadJSON, now.Unix()); err != nil {
				return fmt.Errorf("evidence: outbox insert %s: %w", o.DedupeKey, err)
			}
		}
		log.Printf("evidence: facts committed tenant=%s entries=%d outbox=%d cursor_source=%s", batch.TenantID, len(batch.Entries), len(batch.Outbox), batch.CursorSource)
		return nil
	})
}

// ClaimOutbox claims queued outbox rows atomically and returns the claimed
// payloads. Delivery is at-least-once: a row claimed but not confirmed (crash
// between claim and send) is reclaimed once it is older than reclaimAfter;
// upstream dedupes on the payload dedupe key.
func (s *Store) ClaimOutbox(ctx context.Context, tenantID string, limit int, now time.Time, reclaimAfter time.Duration) ([]OutboxEntry, error) {
	var out []OutboxEntry
	err := s.st.WriteTx(ctx, func(tx store.WriteTx) error {
		rows, err := tx.QueryContext(ctx, "SELECT id, dedupe_key, payload_json FROM evidence_outbox WHERE tenant_id = ? AND (dispatched_at = 0 OR dispatched_at <= ?) ORDER BY id LIMIT ?", tenantID, now.Add(-reclaimAfter).Unix(), limit)
		if err != nil {
			return err
		}
		type claimed struct {
			id    int64
			entry OutboxEntry
		}
		var batch []claimed
		for rows.Next() {
			var c claimed
			if err := rows.Scan(&c.id, &c.entry.DedupeKey, &c.entry.PayloadJSON); err != nil {
				rows.Close()
				return err
			}
			batch = append(batch, c)
		}
		rows.Close()
		for _, c := range batch {
			if res, err := tx.ExecContext(ctx, "UPDATE evidence_outbox SET dispatched_at = ? WHERE id = ? AND (dispatched_at = 0 OR dispatched_at <= ?)", now.Unix(), c.id, now.Add(-reclaimAfter).Unix()); err != nil {
				return err
			} else if n, _ := res.RowsAffected(); n == 1 {
				out = append(out, c.entry)
			}
		}
		return nil
	})
	return out, err
}
