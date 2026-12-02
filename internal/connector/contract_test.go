package connector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dahai80/factory-ai/internal/config"
	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/lead"
	"github.com/dahai80/factory-ai/internal/store"
)

// fakeSink records every Create call the poller makes. Create always
// reports a fresh lead so the poller's own cursor/dedup logic is what is
// under test (the lead service UNIQUE dedup is covered by the lead package).
type fakeSink struct {
	mu    sync.Mutex
	calls []fakeCall
}

type fakeCall struct {
	source      string
	externalRef string
	title       string
	raw         string
}

func (f *fakeSink) Create(source, externalRef, title string, raw []byte, _ map[string][]byte) (*lead.LeadRow, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fakeCall{source: source, externalRef: externalRef, title: title, raw: string(raw)})
	return &lead.LeadRow{ID: "lead-fake"}, true, nil
}

func (f *fakeSink) refs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.calls))
	for _, c := range f.calls {
		out = append(out, c.externalRef)
	}
	return out
}

// failSink records Create calls and fails them for selected external refs
// (injected ingest failures for the cursor-advance test).
type failSink struct {
	mu       sync.Mutex
	failRefs map[string]bool
	calls    []string
}

func (f *failSink) Create(_ string, externalRef, _ string, _ []byte, _ map[string][]byte) (*lead.LeadRow, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, externalRef)
	if f.failRefs[externalRef] {
		return nil, false, errors.New("injected ingest failure")
	}
	return &lead.LeadRow{ID: "lead-fake"}, true, nil
}

func (f *failSink) refs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

// newTestStore opens a migrated temp store for poller tests.
func newTestStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "factory-ai.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	if err := st.Migrate(); err != nil {
		t.Fatalf("migrate store: %v", err)
	}
	return st
}

// platformCfg builds a config whose platform source points at the mock
// contract server. credential non-empty enables the poller; interval is
// the poll_interval (tests that rely on the disabled gate pass a short
// value so an ungated poller would issue requests inside the test window).
func platformCfg(apiBase, credential, interval string) *config.Config {
	return &config.Config{
		Sources: map[string]config.SourceConfig{
			"platform": {
				Kind:         "platform",
				Credential:   credential,
				APIBase:      apiBase,
				PollLimit:    50,
				PollInterval: interval,
			},
		},
	}
}

func TestOAuthAuthURLBuilder(t *testing.T) {
	cfg := OAuthConfig{
		ClientID:     "cid",
		ClientSecret: "secret",
		AuthorizeURL: "https://auth.example.com/oauth/authorize",
		TokenURL:     "https://auth.example.com/oauth/token",
		RedirectURI:  "http://127.0.0.1:0/callback",
		Scopes:       []string{"listings:read", "messages:read"},
	}
	u, err := AuthURL(cfg, "state-abc")
	if err != nil {
		t.Fatalf("build auth url: %v", err)
	}
	for _, want := range []string{
		"response_type=code", "client_id=cid", "state=state-abc",
		"redirect_uri=", "scope=listings%3Aread+messages%3Aread",
	} {
		if !strings.Contains(u, want) {
			t.Errorf("auth url %q missing %q", u, want)
		}
	}
	if strings.Contains(u, "client_secret") {
		t.Errorf("auth url must not leak the client secret: %q", u)
	}
	if _, err := AuthURL(OAuthConfig{ClientID: "cid"}, "s"); err == nil {
		t.Errorf("auth url without authorize endpoint must fail, got nil")
	}
}

func TestOAuthTokenExchange(t *testing.T) {
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		if err := r.ParseForm(); err != nil {
			t.Errorf("parse token form: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.Form.Get("grant_type") {
		case "authorization_code":
			if r.Form.Get("code") != "auth-code-1" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
				return
			}
			if r.Form.Get("client_id") != "cid" || r.Form.Get("client_secret") != "secret" {
				t.Errorf("client credentials missing: %v", r.Form)
			}
			_, _ = w.Write([]byte(`{"access_token":"at-1","token_type":"Bearer","expires_in":3600,"refresh_token":"rt-1"}`))
		case "refresh_token":
			if r.Form.Get("refresh_token") != "rt-1" {
				t.Errorf("refresh_token = %q", r.Form.Get("refresh_token"))
			}
			_, _ = w.Write([]byte(`{"access_token":"at-2","token_type":"Bearer","expires_in":3600,"refresh_token":"rt-2"}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"unsupported_grant_type"}`))
		}
	}))
	defer srv.Close()

	cfg := OAuthConfig{
		ClientID:     "cid",
		ClientSecret: "secret",
		AuthorizeURL: srv.URL + "/authorize",
		TokenURL:     srv.URL + gotPath,
	}
	if !strings.HasSuffix(cfg.TokenURL, "/token") {
		cfg.TokenURL = srv.URL + "/token"
	}

	tok, err := ExchangeCode(context.Background(), cfg, "auth-code-1", srv.Client())
	if err != nil {
		t.Fatalf("exchange code: %v", err)
	}
	if tok.AccessToken != "at-1" || tok.RefreshToken != "rt-1" || tok.ExpiresIn != 3600 {
		t.Errorf("token = %+v", tok)
	}

	tok, err = Refresh(context.Background(), cfg, "rt-1", srv.Client())
	if err != nil {
		t.Fatalf("refresh token: %v", err)
	}
	if tok.AccessToken != "at-2" || tok.RefreshToken != "rt-2" {
		t.Errorf("refreshed token = %+v", tok)
	}

	if gotPath != "/token" {
		t.Errorf("token endpoint path = %q, want /token", gotPath)
	}

	// An error payload fails closed with the platform error string.
	bad := OAuthConfig{ClientID: "cid", ClientSecret: "s", TokenURL: srv.URL + "/token"}
	if _, err := ExchangeCode(context.Background(), bad, "nope", srv.Client()); err == nil {
		t.Errorf("exchange with unsupported grant must fail, got nil")
	}
}

func TestListingToLeadMapping(t *testing.T) {
	fixture := []byte(`{
        "id": "L-1001",
        "title": "Build a booking website",
        "description": "Need a quotation for a small booking site.",
        "budget": {"min": 500, "max": 1500, "currency": "USD"},
        "categories": ["web"],
        "buyer": "acme",
        "url": "https://platform.example.com/l/1001",
        "created_at": "2026-11-29T10:00:00Z"
    }`)
	var l Listing
	if err := json.Unmarshal(fixture, &l); err != nil {
		t.Fatalf("decode fixture: %v", err)
	}
	m, err := ListingToLead(l)
	if err != nil {
		t.Fatalf("map listing: %v", err)
	}
	if m.ExternalRef != "L-1001" {
		t.Errorf("external_ref = %q, want L-1001", m.ExternalRef)
	}
	if m.Title != "Build a booking website" {
		t.Errorf("title = %q", m.Title)
	}
	var raw map[string]any
	if err := json.Unmarshal(m.Raw, &raw); err != nil {
		t.Fatalf("raw payload not json: %v", err)
	}
	if raw["kind"] != "listing" {
		t.Errorf("raw kind = %v, want listing", raw["kind"])
	}
	payload, ok := raw["listing"].(map[string]any)
	if !ok {
		t.Fatalf("raw payload missing listing object: %v", raw)
	}
	if payload["id"] != "L-1001" || payload["description"] != "Need a quotation for a small booking site." {
		t.Errorf("raw listing payload wrong: %v", payload)
	}

	if _, err := ListingToLead(Listing{Title: "no id"}); err == nil {
		t.Errorf("listing without id must fail, got nil")
	}
	if _, err := ListingToLead(Listing{ID: "L-2"}); err == nil {
		t.Errorf("listing without title must fail, got nil")
	}
}

func TestMessageToLeadMapping(t *testing.T) {
	fixture := []byte(`{
        "id": "M-2001",
        "listing_id": "L-1001",
        "from": "acme",
        "subject": "Question about the quotation",
        "body": "Can you start next week?",
        "created_at": "2026-11-29T11:00:00Z"
    }`)
	var m Message
	if err := json.Unmarshal(fixture, &m); err != nil {
		t.Fatalf("decode fixture: %v", err)
	}
	got, err := MessageToLead(m)
	if err != nil {
		t.Fatalf("map message: %v", err)
	}
	if got.ExternalRef != "M-2001" {
		t.Errorf("external_ref = %q, want M-2001", got.ExternalRef)
	}
	if got.Title != "Question about the quotation" {
		t.Errorf("title = %q", got.Title)
	}
	var raw map[string]any
	if err := json.Unmarshal(got.Raw, &raw); err != nil {
		t.Fatalf("raw payload not json: %v", err)
	}
	if raw["kind"] != "message" {
		t.Errorf("raw kind = %v, want message", raw["kind"])
	}
	if payload, ok := raw["message"].(map[string]any); !ok || payload["body"] != "Can you start next week?" {
		t.Errorf("raw message payload wrong: %v", raw)
	}

	if _, err := MessageToLead(Message{Subject: "no id"}); err == nil {
		t.Errorf("message without id must fail, got nil")
	}
	// A subject-less message falls back to a derived title, not an error.
	got, err = MessageToLead(Message{ID: "M-3", Body: "hello"})
	if err != nil {
		t.Fatalf("map subject-less message: %v", err)
	}
	if got.Title == "" {
		t.Errorf("subject-less message must derive a non-empty title")
	}
}

func TestPollerDisabledWithoutCredentials(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"listings":[],"messages":[]}`))
	}))
	defer srv.Close()

	st := newTestStore(t)
	// Short interval + a provisioned token pin the gate: if the disabled
	// check in Start were removed, the run loop would fire a real request
	// within this window (token present, so ensureToken does not abort
	// before the fetch) and both assertions below would fail.
	p := New(platformCfg(srv.URL, "", "10ms"), st, events.New(st.DB()), &fakeSink{})
	p.accessToken = "test-token"
	if got := p.Status(); got != "disabled" {
		t.Fatalf("status = %q, want disabled before Start", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		p.Start(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return without credentials")
	}
	// Give an ungated poller time to run several 10ms ticks before the
	// assertions — without this wait Start returns before the first tick
	// and the test would pass even with the disabled check removed.
	time.Sleep(200 * time.Millisecond)
	if got := hits.Load(); got != 0 {
		t.Errorf("disabled poller issued %d requests, want 0", got)
	}
	if got := p.Status(); got != "disabled" {
		t.Errorf("status = %q, want disabled", got)
	}
}

func TestPollerCursorDedup(t *testing.T) {
	listing := Listing{
		ID:          "L-1001",
		Title:       "Build a booking website",
		Description: "Need a quotation.",
		CreatedAt:   "2026-11-29T10:00:00Z",
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch filepath.Base(r.URL.Path) {
		case "listings":
			_ = json.NewEncoder(w).Encode(map[string]any{"listings": []Listing{listing}})
		case "messages":
			_ = json.NewEncoder(w).Encode(map[string]any{"messages": []Message{}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	st := newTestStore(t)
	sink := &fakeSink{}
	p := New(platformCfg(srv.URL, "factory-ai-platform-oauth", "1h"), st, events.New(st.DB()), sink)
	p.accessToken = "test-token"
	if got := p.Status(); got != "ok" {
		t.Fatalf("enabled poller status = %q, want ok", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	created, err := p.PollOnce(ctx)
	if err != nil {
		t.Fatalf("first poll: %v", err)
	}
	if created != 1 {
		t.Fatalf("first poll created = %d, want 1", created)
	}
	created, err = p.PollOnce(ctx)
	if err != nil {
		t.Fatalf("second poll: %v", err)
	}
	if created != 0 {
		t.Fatalf("second poll created = %d, want 0 (cursor dedup)", created)
	}
	refs := sink.refs()
	if len(refs) != 1 || refs[0] != "L-1001" {
		t.Fatalf("sink calls = %v, want exactly one create for L-1001", refs)
	}

	var status, cursor string
	if err := st.DB().QueryRow(
		"SELECT status, COALESCE(cursor, '') FROM adapters_state WHERE id = ?",
		stateID,
	).Scan(&status, &cursor); err != nil {
		t.Fatalf("read adapters_state row: %v", err)
	}
	if status != "ok" {
		t.Errorf("adapters_state status = %q, want ok", status)
	}
	if cursor != "2026-11-29T10:00:00Z" {
		t.Errorf("adapters_state cursor = %q, want 2026-11-29T10:00:00Z", cursor)
	}
	if got := p.Status(); got != "ok" {
		t.Errorf("status = %q, want ok after successful poll", got)
	}
}

func TestPollerCursorAdvancesOnlyOnIngestSuccess(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch filepath.Base(r.URL.Path) {
		case "listings":
			_ = json.NewEncoder(w).Encode(map[string]any{"listings": []Listing{
				{ID: "L-1", Title: "First", CreatedAt: "2026-11-29T10:00:00Z"},
				{ID: "L-2", Title: "Second", CreatedAt: "2026-11-29T10:05:00Z"},
			}})
		case "messages":
			_ = json.NewEncoder(w).Encode(map[string]any{"messages": []Message{}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	st := newTestStore(t)
	sink := &failSink{failRefs: map[string]bool{"L-2": true}}
	p := New(platformCfg(srv.URL, "factory-ai-platform-oauth", "1h"), st, events.New(st.DB()), sink)
	p.accessToken = "test-token"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	created, err := p.PollOnce(ctx)
	if err != nil {
		t.Fatalf("first poll: %v", err)
	}
	if created != 1 {
		t.Fatalf("first poll created = %d, want 1 (L-1 only)", created)
	}
	var cursor string
	if err := st.DB().QueryRow(
		"SELECT COALESCE(cursor, '') FROM adapters_state WHERE id = ?",
		stateID,
	).Scan(&cursor); err != nil {
		t.Fatalf("read adapters_state cursor: %v", err)
	}
	if cursor != "2026-11-29T10:00:00Z" {
		t.Fatalf("cursor = %q, want 2026-11-29T10:00:00Z (must exclude only the ingested item)", cursor)
	}

	// Second poll with a working sink: the failed item is re-fetched behind
	// the cursor and ingested; the first is never re-ingested (cursor skip;
	// in production the lead UNIQUE index is the second dedup layer).
	p.leads = &failSink{}
	created, err = p.PollOnce(ctx)
	if err != nil {
		t.Fatalf("second poll: %v", err)
	}
	if created != 1 {
		t.Fatalf("second poll created = %d, want 1 (L-2 retry)", created)
	}
	first, retry := sink.refs(), p.leads.(*failSink).refs()
	if len(first) != 2 || first[0] != "L-1" || first[1] != "L-2" {
		t.Errorf("first poll sink calls = %v, want [L-1 L-2] (L-2 attempted, failed)", first)
	}
	if len(retry) != 1 || retry[0] != "L-2" {
		t.Errorf("second poll sink calls = %v, want [L-2] (no L-1 duplicate)", retry)
	}
}
