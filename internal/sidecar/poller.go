package sidecar

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/dahai80/factory-ai/internal/lead"
)

// EmailSource is the inbound polling surface the Poller consumes; *Client
// implements it, tests supply fakes.
type EmailSource interface {
	PollEmail(ctx context.Context, params PollEmailParams) ([]EmailLead, error)
}

// Poller turns polled emails into leads through the existing lead.create
// path: source=email, external_ref=Message-ID (the lead service's UNIQUE
// (source, external_ref) index is the authoritative dedup), the full raw
// payload as a JSON document into the artifact tree raw store, and each
// decoded attachment into the lead's attachments dir.
type Poller struct {
	src      EmailSource
	leads    *lead.Service
	params   PollEmailParams
	interval time.Duration
}

// NewPoller builds the email lead poller. interval <= 0 defaults to one
// minute (main.go decides the effective cadence).
func NewPoller(src EmailSource, leads *lead.Service, params PollEmailParams, interval time.Duration) *Poller {
	if interval <= 0 {
		interval = time.Minute
	}
	log.Printf("sidecar: email poller ready interval=%s folder=%q rules=%d", interval, params.Folder, len(params.Rules))
	return &Poller{src: src, leads: leads, params: params, interval: interval}
}

// PollOnce runs one poll+ingest cycle and returns how many new leads were
// created. A poll failure aborts the cycle with the error; individual
// ingest failures are logged and skipped so one bad email cannot starve the
// rest of the batch.
func (p *Poller) PollOnce(ctx context.Context) (int, error) {
	leads, err := p.src.PollEmail(ctx, p.params)
	if err != nil {
		return 0, err
	}
	created := 0
	for _, l := range leads {
		if l.MessageID == "" {
			log.Printf("sidecar: poll lead without message_id dropped subject=%q", l.Subject)
			continue
		}
		isNew, err := p.ingest(l)
		if err != nil {
			log.Printf("sidecar: ingest failed message_id=%s: %v", l.MessageID, err)
			continue
		}
		if isNew {
			created++
		}
	}
	log.Printf("sidecar: poll cycle done leads=%d created=%d", len(leads), created)
	return created, nil
}

// IngestEmail maps one fetched email onto the lead service using the poller
// mapping: source=email, external_ref=Message-ID, the full raw payload as a
// JSON document, and each decoded attachment. Shared by the poll loop and
// the source.ingest RPC so both take the exact same lead.create path.
// Returns the lead row and whether a new row was written (false = duplicate
// Message-ID, already ingested).
func IngestEmail(l EmailLead, leads *lead.Service) (*lead.LeadRow, bool, error) {
	atts := make(map[string][]byte, len(l.Attachments))
	for _, a := range l.Attachments {
		data, err := base64.StdEncoding.DecodeString(a.ContentB64)
		if err != nil {
			return nil, false, fmt.Errorf("decode attachment %s: %w", a.Name, err)
		}
		atts[a.Name] = data
	}
	raw, err := json.Marshal(l)
	if err != nil {
		return nil, false, fmt.Errorf("marshal raw payload: %w", err)
	}
	return leads.Create("email", l.MessageID, l.Subject, raw, atts)
}

// ingest maps one email onto lead.Create and returns whether a new lead row
// was written (false = duplicate message_id, already ingested).
func (p *Poller) ingest(l EmailLead) (bool, error) {
	row, created, err := IngestEmail(l, p.leads)
	if err != nil {
		return false, err
	}
	if !created {
		log.Printf("sidecar: duplicate email lead message_id=%s lead=%s", l.MessageID, row.ID)
	}
	return created, nil
}

// Run polls every interval until ctx is done. A failed cycle logs and waits
// for the next tick — the loop never takes the process down.
func (p *Poller) Run(ctx context.Context) {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Printf("sidecar: email poll loop stopped")
			return
		case <-ticker.C:
			if _, err := p.PollOnce(ctx); err != nil {
				log.Printf("sidecar: poll cycle failed: %v", err)
			}
		}
	}
}
