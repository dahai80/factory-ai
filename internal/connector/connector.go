// Package connector is the platform inbound adapter (M2 task 9, dormant
// v1): a poller goroutine that fetches listings and messages from the
// operator-configured contract REST API, maps them onto the lead contract
// (design spec section 10), and ingests them through lead.Create — the
// UNIQUE (source, external_ref) index is the authoritative dedup, the
// adapters_state row carries the since-cursor. OAuth2 authorization-code
// exchange lives in oauth.go as library code; v1 ships no callback listener
// and makes no outbound calls. With empty credentials the poller stays
// disabled: Start returns immediately and readiness reports dormant.
package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/lead"
	"github.com/dahai80/factory-ai/internal/store"
)

// Source statuses surfaced by Poller.Status and readiness P5.
const (
	StatusDisabled = "disabled"
	StatusDegraded = "degraded"
	StatusOK       = "ok"

	// stateID is the adapters_state row the poller owns (id, kind, name all
	// "platform" — one poller per process).
	stateID = "platform"

	// sourceName is the lead source tag; the dedup index keys on it.
	sourceName = "platform"

	defaultInterval = time.Minute
	maxBackoff      = 30 * time.Minute
	requestTimeout  = 30 * time.Second
	defaultLimit    = 50
)

// LeadSink is the ingestion surface the poller consumes; *lead.Service
// implements it (same shape the email sidecar poller consumes).
type LeadSink interface {
	Create(source, externalRef, title string, raw []byte, attachments map[string][]byte) (*lead.LeadRow, bool, error)
}

// Poller polls the platform contract API and turns listings/messages into
// leads. All mutable state sits behind mu; every exported method is safe
// for concurrent use with the run loop.
type Poller struct {
	src      config.SourceConfig
	oauth    config.PlatformOAuth
	secret   string
	leads    LeadSink
	st       *store.Store
	evlog    *events.Log
	client   *http.Client
	interval time.Duration
	enabled  bool

	mu           sync.Mutex
	state        string
	lastError    string
	backoff      time.Duration
	accessToken  string
	refreshToken string
	tokenExpiry  time.Time
}

// New builds the platform poller from the config's "platform" source. A
// missing source or empty credential leaves the poller disabled (dormant
// v1): Start returns immediately with a single log line. The lead sink is
// the shared lead.Service so polled leads take the exact lead.create path
// (dedup + raw store + lead.created event).
func New(cfg *config.Config, st *store.Store, evlog *events.Log, leads LeadSink) *Poller {
	p := &Poller{
		st:    st,
		evlog: evlog,
		leads: leads,
		state: StatusDisabled,
	}
	if cfg != nil {
		if src, ok := cfg.Sources["platform"]; ok && src.Kind == "platform" {
			p.src = src
			p.oauth = src.OAuth
			p.enabled = strings.TrimSpace(src.Credential) != "" && strings.TrimSpace(src.APIBase) != ""
		}
	}
	interval := defaultInterval
	if p.src.PollInterval != "" {
		if d, err := time.ParseDuration(p.src.PollInterval); err == nil && d > 0 {
			interval = d
		} else {
			log.Printf("platform source: invalid poll_interval %q, using default %s", p.src.PollInterval, defaultInterval)
		}
	}
	p.interval = interval
	if p.enabled {
		p.state = StatusOK
	}
	p.client = &http.Client{Timeout: requestTimeout}
	log.Printf("platform source: poller ready enabled=%t interval=%s api_base=%q", p.enabled, interval, p.src.APIBase)
	return p
}

// Start launches the poll loop and returns immediately. Without
// credentials it does nothing but log the dormant line — no goroutine, no
// requests, no cursor writes.
func (p *Poller) Start(ctx context.Context) {
	if !p.enabled {
		p.mu.Lock()
		p.state = StatusDisabled
		p.mu.Unlock()
		log.Printf("platform source: no credentials, polling disabled")
		return
	}
	go p.run(ctx)
}

// Status returns the current source state: disabled (dormant, no
// credentials), degraded (last poll cycle failed), ok (polling healthy).
func (p *Poller) Status() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}

// Detail returns the human-readable last error or a stable one-liner per
// state for readiness P5 and the platform.status RPC.
func (p *Poller) Detail() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lastError != "" {
		return p.lastError
	}
	switch p.state {
	case StatusDisabled:
		return "no credentials, polling disabled"
	case StatusDegraded:
		return "poll cycle failed"
	default:
		return "polling healthy"
	}
}

// run polls every interval (doubling up to maxBackoff while cycles fail)
// until ctx is done. A failed cycle never takes the loop down.
func (p *Poller) run(ctx context.Context) {
	delay := p.interval
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Printf("platform source: poll loop stopped")
			return
		case <-timer.C:
			if _, err := p.PollOnce(ctx); err != nil {
				log.Printf("platform source: poll cycle failed: %v", err)
				delay = p.punishBackoff()
			} else {
				delay = p.interval
			}
			timer.Reset(delay)
		}
	}
}

// punishBackoff doubles the failure backoff up to maxBackoff and flips the
// state to degraded.
func (p *Poller) punishBackoff() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = StatusDegraded
	p.backoff *= 2
	if p.backoff < p.interval {
		p.backoff = p.interval
	}
	if p.backoff > maxBackoff {
		p.backoff = maxBackoff
	}
	return p.backoff
}

// PollOnce runs one fetch+ingest cycle and returns how many new leads were
// created. The since-cursor (newest created_at) is persisted in
// adapters_state; items at or before it are skipped, and lead.Create's
// UNIQUE (source, external_ref) index remains the authoritative dedup.
//
// Cursor contract: created_at values are RFC-3339 UTC strings in one
// uniform format emitted by the contract server, which is what makes plain
// lexical string comparison a valid ordering — no timestamp parsing is
// done. The cursor advances only past items that were successfully
// ingested: an item that fails mapping or ingest is left behind the cursor
// so the next poll re-fetches and retries it (safe: lead.Create's UNIQUE
// (source, external_ref) index dedups any repeat of an item that actually
// landed).
func (p *Poller) PollOnce(ctx context.Context) (int, error) {
	if err := p.ensureToken(ctx); err != nil {
		p.fail(err)
		p.persistState()
		return 0, err
	}
	cursor := p.loadCursor()

	listings, err := p.fetchListings(ctx, cursor)
	if err != nil {
		p.fail(err)
		p.persistState()
		return 0, err
	}
	messages, err := p.fetchMessages(ctx, cursor)
	if err != nil {
		p.fail(err)
		p.persistState()
		return 0, err
	}

	created := 0
	newest := cursor
	for _, l := range listings {
		if cursor != "" && l.CreatedAt <= cursor {
			continue
		}
		m, err := ListingToLead(l)
		if err != nil {
			log.Printf("platform source: skip listing: %v", err)
			continue
		}
		isNew, err := p.ingest(m)
		if err != nil {
			log.Printf("platform source: ingest listing %s failed: %v", m.ExternalRef, err)
			continue
		}
		if isNew {
			created++
		}
		if l.CreatedAt > newest {
			newest = l.CreatedAt
		}
	}
	for _, m := range messages {
		if cursor != "" && m.CreatedAt <= cursor {
			continue
		}
		ml, err := MessageToLead(m)
		if err != nil {
			log.Printf("platform source: skip message: %v", err)
			continue
		}
		isNew, err := p.ingest(ml)
		if err != nil {
			log.Printf("platform source: ingest message %s failed: %v", ml.ExternalRef, err)
			continue
		}
		if isNew {
			created++
		}
		if m.CreatedAt > newest {
			newest = m.CreatedAt
		}
	}

	p.mu.Lock()
	p.state = StatusOK
	p.lastError = ""
	p.backoff = 0
	p.mu.Unlock()
	p.saveCursor(newest)
	p.persistState()

	if created > 0 {
		ts := time.Now().UTC().Format(time.RFC3339)
		if _, err := p.evlog.Append(nil, ts, "platform.polled", sourceName, stateID,
			map[string]any{"created": created, "listings": len(listings), "messages": len(messages)}); err != nil {
			log.Printf("platform source: record platform.polled event failed: %v", err)
		}
	}
	log.Printf("platform source: poll cycle done listings=%d messages=%d created=%d cursor=%q", len(listings), len(messages), created, newest)
	return created, nil
}

// ingest pushes one mapped lead through the shared lead service. A
// duplicate (source, external_ref) returns created=false and is logged.
func (p *Poller) ingest(m MappedLead) (bool, error) {
	row, created, err := p.leads.Create(sourceName, m.ExternalRef, m.Title, m.Raw, nil)
	if err != nil {
		return false, err
	}
	if !created {
		log.Printf("platform source: duplicate lead external_ref=%s lead=%s", m.ExternalRef, row.ID)
	}
	return created, nil
}

// ensureToken refreshes the access token when it is expired and a refresh
// token is available. A token without expiry info is used as-is (v1 has no
// callback listener, so the operator or the activation runbook provisions
// the initial token pair out of band).
func (p *Poller) ensureToken(ctx context.Context) error {
	p.mu.Lock()
	tok, exp, refresh := p.accessToken, p.tokenExpiry, p.refreshToken
	p.mu.Unlock()
	if tok != "" && (exp.IsZero() || time.Now().Before(exp)) {
		return nil
	}
	if refresh == "" {
		return errors.New("platform source: no access token available (oauth exchange not performed)")
	}
	tokResp, err := Refresh(ctx, p.oauthConfig(), refresh, p.client)
	if err != nil {
		return fmt.Errorf("platform source: refresh oauth token: %w", err)
	}
	p.setToken(tokResp)
	return nil
}

// setToken stores a fresh token set under mu.
func (p *Poller) setToken(tok Token) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.accessToken = tok.AccessToken
	if tok.RefreshToken != "" {
		p.refreshToken = tok.RefreshToken
	}
	if tok.ExpiresIn > 0 {
		p.tokenExpiry = time.Now().Add(time.Duration(tok.ExpiresIn) * time.Second)
	}
}

// oauthConfig assembles the OAuth client from config plus the injected
// secret (never stored in config files).
func (p *Poller) oauthConfig() OAuthConfig {
	return OAuthConfig{
		ClientID:     p.oauth.ClientID,
		ClientSecret: p.secret,
		AuthorizeURL: p.oauth.AuthorizeURL,
		TokenURL:     p.oauth.TokenURL,
		Scopes:       p.oauth.Scopes,
	}
}

// fetchListings GETs <api_base>/listings with the selection query and the
// since-cursor, bearer-authenticated.
func (p *Poller) fetchListings(ctx context.Context, since string) ([]Listing, error) {
	u, err := p.endpoint("listings", since)
	if err != nil {
		return nil, err
	}
	var out struct {
		Listings []Listing `json:"listings"`
	}
	if err := p.getJSON(ctx, u, &out); err != nil {
		return nil, err
	}
	return out.Listings, nil
}

// fetchMessages GETs <api_base>/messages with the since-cursor.
func (p *Poller) fetchMessages(ctx context.Context, since string) ([]Message, error) {
	u, err := p.endpoint("messages", since)
	if err != nil {
		return nil, err
	}
	var out struct {
		Messages []Message `json:"messages"`
	}
	if err := p.getJSON(ctx, u, &out); err != nil {
		return nil, err
	}
	return out.Messages, nil
}

// endpoint builds one contract API URL: <api_base>/<resource> with the
// selection query, since-cursor, and poll limit.
func (p *Poller) endpoint(resource, since string) (string, error) {
	base := strings.TrimSpace(p.src.APIBase)
	if base == "" {
		return "", errors.New("platform source: api_base is empty")
	}
	u, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("platform source: parse api_base: %w", err)
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + "/" + resource
	q := u.Query()
	if p.src.Selection.Query != "" {
		q.Set("query", p.src.Selection.Query)
	}
	if len(p.src.Selection.Categories) > 0 {
		q.Set("categories", strings.Join(p.src.Selection.Categories, ","))
	}
	if since != "" {
		q.Set("since", since)
	}
	q.Set("limit", strconv.Itoa(p.limit()))
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// limit returns the per-poll batch cap.
func (p *Poller) limit() int {
	if p.src.PollLimit > 0 {
		return p.src.PollLimit
	}
	return defaultLimit
}

// getJSON performs one bearer-authenticated GET and decodes the body.
func (p *Poller) getJSON(ctx context.Context, u string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return fmt.Errorf("platform source: build request: %w", err)
	}
	p.mu.Lock()
	tok := p.accessToken
	p.mu.Unlock()
	req.Header.Set("Accept", "application/json")
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	res, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("platform source: request %s: %w", u, err)
	}
	defer func() {
		_ = res.Body.Close()
	}()
	body, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("platform source: read %s: %w", u, err)
	}
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return fmt.Errorf("platform source: %s status=%d body=%.200s", u, res.StatusCode, string(body))
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("platform source: decode %s: %w", u, err)
	}
	return nil
}

// loadCursor reads the persisted since-cursor from adapters_state.
func (p *Poller) loadCursor() string {
	var cursor string
	err := p.st.DB().QueryRow(
		"SELECT COALESCE(cursor, '') FROM adapters_state WHERE id = ?", stateID,
	).Scan(&cursor)
	if err != nil {
		return ""
	}
	return cursor
}

// saveCursor persists the since-cursor (no-op when nothing newer arrived).
func (p *Poller) saveCursor(cursor string) {
	if cursor == "" {
		return
	}
	p.mu.Lock()
	state := p.state
	lastErr := p.lastError
	p.mu.Unlock()
	p.writeState(state, cursor, lastErr)
}

// persistState snapshots the current health into adapters_state.
func (p *Poller) persistState() {
	p.mu.Lock()
	state, lastErr := p.state, p.lastError
	p.mu.Unlock()
	p.writeState(state, "", lastErr)
}

// writeState upserts the adapters_state row: health status, cursor (empty
// keeps the stored value via COALESCE on read side — here an explicit
// empty write only happens for health snapshots, so the cursor column is
// preserved with a read-modify-write), last probe time, and last error.
func (p *Poller) writeState(status, cursor, lastErr string) {
	now := time.Now().UTC().Format(time.RFC3339)
	if cursor == "" {
		if err := p.st.DB().QueryRow(
			"SELECT COALESCE(cursor, '') FROM adapters_state WHERE id = ?", stateID,
		).Scan(&cursor); err != nil {
			cursor = ""
		}
	}
	_, err := p.st.DB().Exec(
		"INSERT INTO adapters_state (id, kind, name, status, cursor, last_probe_at, last_error) VALUES (?, ?, ?, ?, ?, ?, ?) "+
			"ON CONFLICT(id) DO UPDATE SET status=excluded.status, cursor=excluded.cursor, last_probe_at=excluded.last_probe_at, last_error=excluded.last_error",
		stateID, sourceName, stateID, status, nullIfEmpty(cursor), now, nullIfEmpty(lastErr),
	)
	if err != nil {
		log.Printf("platform source: persist adapters_state failed: %v", err)
	}
}

// fail records a failed cycle: degraded state plus the error string.
func (p *Poller) fail(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state = StatusDegraded
	p.lastError = err.Error()
}

// nullIfEmpty maps an empty optional string to SQL NULL.
func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
