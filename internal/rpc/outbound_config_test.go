package rpc

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/store"
)

// seedOutbound writes a comment-bearing outbound.yaml under a temp config
// root and wires SetConfigRoot. The comments + report block double as the
// preservation assertions for the update path.
func seedOutbound(t *testing.T, f *fixture) string {
	t.Helper()
	dir := t.TempDir()
	doc := "# operator outbound channel\n" +
		"smtp_host: smtp.example.local\nsmtp_port: 25\nfrom: pipeline@example.local\nusername: pipeline@example.local\ncredential: outbound-smtp\n" +
		"transmit:\n  enabled: false\n  credential: \"\"\n" +
		"# weekly report (fixed operator address, not editable)\n" +
		"report:\n  to: operator@example.local\n  credential: report-smtp\n  interval: 168h\n"
	if err := os.WriteFile(filepath.Join(dir, "outbound.yaml"), []byte(doc), 0o644); err != nil {
		t.Fatalf("write outbound.yaml: %v", err)
	}
	f.svc.SetConfigRoot(dir)
	return dir
}

func TestOutboundConfigGetReturnsRefsNotSecrets(t *testing.T) {
	f := newFixture(t)
	dir := seedOutbound(t, f)
	res, err := f.svc.outboundConfigGet(nil)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	p := res.(outboundConfigPayload)
	if p.SMTPHost != "smtp.example.local" || p.SMTPPort != 25 || p.From != "pipeline@example.local" {
		t.Errorf("payload = %#v", p)
	}
	if p.Transmit.Enabled || p.Transmit.Credential != "" {
		t.Errorf("transmit = %#v, want disabled/empty", p.Transmit)
	}
	if p.Report.To != "operator@example.local" || p.Report.Interval != "168h" {
		t.Errorf("report = %#v", p.Report)
	}
	// Fail-visible on a missing file — no fabricated defaults.
	_ = os.Remove(filepath.Join(dir, "outbound.yaml"))
	if _, err := f.svc.outboundConfigGet(nil); err == nil {
		t.Errorf("get on missing file: want error, got nil")
	}
}

func TestOutboundConfigUpdateHappyPath(t *testing.T) {
	f := newFixture(t)
	dir := seedOutbound(t, f)
	p := outboundConfigPayload{
		SMTPHost: "smtp.new.example", SMTPPort: 587, From: "new@example.local",
		Username: "new@example.local", Credential: "outbound-smtp-v2",
		Transmit: outboundTransmitPayload{Enabled: true, Credential: "outbound-smtp-v2"},
	}
	out, err := f.svc.outboundConfigUpdate(mustJSON(t, p))
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	got := out.(outboundConfigPayload)
	if got.SMTPHost != "smtp.new.example" || got.SMTPPort != 587 || !got.Transmit.Enabled {
		t.Errorf("roundtrip payload = %#v", got)
	}
	data, err := os.ReadFile(filepath.Join(dir, "outbound.yaml"))
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	text := string(data)
	for _, want := range []string{"smtp_host: smtp.new.example", "smtp_port: 587", "enabled: true", "to: operator@example.local", "# operator outbound channel"} {
		if !strings.Contains(text, want) {
			t.Errorf("file missing %q:\n%s", want, text)
		}
	}
	// No tmp residue, event recorded.
	if _, err := os.Stat(filepath.Join(dir, "outbound.yaml.tmp")); !os.IsNotExist(err) {
		t.Errorf("tmp file survived")
	}
	var count int
	if err := f.st.DB().QueryRow(`SELECT COUNT(*) FROM events WHERE type = 'outbound.config.updated'`).Scan(&count); err != nil {
		t.Fatalf("event query: %v", err)
	}
	if count != 1 {
		t.Errorf("outbound.config.updated events = %d, want 1", count)
	}
}

// TestOutboundConfigUpdateReappliesLiveSendConfig pins the live-config leg:
// after a successful rename the registered reconfig hook has run exactly
// once (the sidecar SetSendConfig re-resolve), and a hook failure is
// disclosed as an error while the rewritten file still stands.
func TestOutboundConfigUpdateReappliesLiveSendConfig(t *testing.T) {
	f := newFixture(t)
	seedOutbound(t, f)
	calls := 0
	f.svc.SetOutboundReconfig(func() error { calls++; return nil })
	p := outboundConfigPayload{
		SMTPHost: "smtp.live.example", SMTPPort: 465, From: "live@example.local",
		Username: "live@example.local", Credential: "outbound-smtp",
		Transmit: outboundTransmitPayload{Enabled: true, Credential: "outbound-smtp"},
	}
	if _, err := f.svc.outboundConfigUpdate(mustJSON(t, p)); err != nil {
		t.Fatalf("update: %v", err)
	}
	if calls != 1 {
		t.Fatalf("reconfig hook calls = %d, want 1 (live send config must be re-applied)", calls)
	}

	// Hook failure: disclosed, never silent — and the file keeps the edit.
	f2 := newFixture(t)
	seedOutbound(t, f2)
	f2.svc.SetOutboundReconfig(func() error { return errors.New("sidecar down") })
	_, err := f2.svc.outboundConfigUpdate(mustJSON(t, p))
	if err == nil || !strings.Contains(err.Error(), "re-apply failed") {
		t.Fatalf("hook failure err = %v, want it to name the failed re-apply", err)
	}
	data, rerr := os.ReadFile(filepath.Join(filepath.Dir(f2.svc.outboundConfigPath()), "outbound.yaml"))
	if rerr != nil || !strings.Contains(string(data), "smtp.live.example") {
		t.Errorf("config file after hook failure = %q, err %v, want the edit to stand", data, rerr)
	}
}

// TestOutboundConfigUpdateEventFailureDisclosed aligns the event leg with
// rules.apply: an event-append failure after the rename returns an error
// naming that the config already stands — never a silent success.
func TestOutboundConfigUpdateEventFailureDisclosed(t *testing.T) {
	f := newFixture(t)
	seedOutbound(t, f)
	// Swap in an event log whose backing store is already closed so the
	// append fails; the update's own store stays open.
	dead, err := store.Open(filepath.Join(t.TempDir(), "dead.db"))
	if err != nil {
		t.Fatalf("open dead store: %v", err)
	}
	if err := dead.Close(); err != nil {
		t.Fatalf("close dead store: %v", err)
	}
	f.svc.evlog = events.New(dead.DB())
	p := outboundConfigPayload{
		SMTPHost: "smtp.ev.example", SMTPPort: 587, From: "ev@example.local",
		Username: "ev@example.local", Credential: "outbound-smtp",
	}
	_, err = f.svc.outboundConfigUpdate(mustJSON(t, p))
	if err == nil || !strings.Contains(err.Error(), "already stands") {
		t.Fatalf("event failure err = %v, want disclosure that the config already stands", err)
	}
	data, rerr := os.ReadFile(filepath.Join(filepath.Dir(f.svc.outboundConfigPath()), "outbound.yaml"))
	if rerr != nil || !strings.Contains(string(data), "smtp.ev.example") {
		t.Errorf("config file after event failure = %q, err %v, want the edit to stand", data, rerr)
	}
}

func TestOutboundConfigUpdateValidation(t *testing.T) {
	f := newFixture(t)
	seedOutbound(t, f)
	cases := []struct {
		name string
		p    outboundConfigPayload
		want string
	}{
		{"bad port", outboundConfigPayload{SMTPHost: "h", SMTPPort: 0, From: "a@b.c", Username: "u"}, "valid port"},
		{"port too big", outboundConfigPayload{SMTPHost: "h", SMTPPort: 70000, From: "a@b.c", Username: "u"}, "valid port"},
		{"empty host", outboundConfigPayload{SMTPHost: " ", SMTPPort: 25, From: "a@b.c", Username: "u"}, "smtp_host"},
		{"empty from", outboundConfigPayload{SMTPHost: "h", SMTPPort: 25, From: "", Username: "u"}, "from"},
		{"scheme credential", outboundConfigPayload{SMTPHost: "h", SMTPPort: 25, From: "a@b.c", Username: "u", Credential: "keychain://x"}, "bare keychain"},
		{"transmit needs host", outboundConfigPayload{SMTPHost: " ", SMTPPort: 25, From: "a@b.c", Username: "", Transmit: outboundTransmitPayload{Enabled: true}}, "smtp_host"},
		{"transmit needs username", outboundConfigPayload{SMTPHost: "h", SMTPPort: 25, From: "a@b.c", Username: "", Transmit: outboundTransmitPayload{Enabled: true}}, "username"},
	}
	for _, tc := range cases {
		_, err := f.svc.outboundConfigUpdate(mustJSON(t, tc.p))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want contains %q", tc.name, err, tc.want)
		}
	}
}
