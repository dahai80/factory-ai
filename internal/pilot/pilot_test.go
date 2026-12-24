package pilot

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/store"
)

func newFixture(t *testing.T) *Service {
	t.Helper()
	st, err := store.Open(t.TempDir() + "/pilot.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	return New(st)
}

func ev(id, kind, opp string, amount int64) string {
	return `{"event_id":"` + id + `","kind":"` + kind + `","opportunity_key":"` + opp + `","source":"freelancer","occurred_at":1000,"amount_minor":` + strconv.FormatInt(amount, 10) + `,"currency":"USD"}`
}

// Same tenant/event ID imports once; a replay of the same content is a
// duplicate, not a new event.
func TestImportDeduplicatesSameEventID(t *testing.T) {
	svc := newFixture(t)
	ctx := context.Background()
	r1, err := svc.Import(ctx, "t1", strings.NewReader(ev("e1", "first_seen", "opp-1", 0)+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if r1.Imported != 1 || r1.Duplicates != 0 {
		t.Fatalf("first import: %+v", r1)
	}
	r2, err := svc.Import(ctx, "t1", strings.NewReader(ev("e1", "first_seen", "opp-1", 0)+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if r2.Imported != 0 || r2.Duplicates != 1 {
		t.Fatalf("replay: %+v", r2)
	}
}

// Same event ID with different content pauses the import: nothing after the
// conflict is applied and the conflict is reported.
func TestImportConflictingContentPauses(t *testing.T) {
	svc := newFixture(t)
	ctx := context.Background()
	if _, err := svc.Import(ctx, "t1", strings.NewReader(ev("e1", "first_seen", "opp-1", 0)+"\n")); err != nil {
		t.Fatal(err)
	}
	r, err := svc.Import(ctx, "t1", strings.NewReader(ev("e1", "first_seen", "opp-1", 500)+"\n"+ev("e2", "submitted", "opp-1", 0)+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !r.Paused || len(r.Conflicts) != 1 || r.Conflicts[0] != "e1" {
		t.Fatalf("conflict receipt: %+v", r)
	}
	if r.Imported != 0 {
		t.Fatalf("events after conflict applied: %+v", r)
	}
	var n int
	if err := svc.DB().QueryRow("SELECT COUNT(*) FROM pilot_event WHERE event_id = 'e2'").Scan(&n); err != nil || n != 0 {
		t.Fatalf("post-conflict event persisted: %d", n)
	}
}

// Events sharing an opportunity key merge into one opportunity.
func TestImportMergesOpportunityKeys(t *testing.T) {
	svc := newFixture(t)
	ctx := context.Background()
	r, err := svc.Import(ctx, "t1", strings.NewReader(
		ev("e1", "first_seen", "opp-1", 0)+"\n"+
			ev("e2", "submitted", "opp-1", 0)+"\n"+
			ev("e3", "awarded", "opp-1", 0)+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if r.Imported != 3 || r.Opportunities != 1 {
		t.Fatalf("merge receipt: %+v", r)
	}
}

// A damaged line quarantines and the import continues with the rest; the
// quarantine record keeps the raw line and reason.
func TestImportQuarantinesDamagedTail(t *testing.T) {
	svc := newFixture(t)
	ctx := context.Background()
	r, err := svc.Import(ctx, "t1", strings.NewReader(
		ev("e1", "first_seen", "opp-1", 0)+"\n"+
			"{not json\n"+
			ev("e2", "submitted", "opp-1", 0)+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if r.Imported != 2 || r.Quarantined != 1 {
		t.Fatalf("quarantine receipt: %+v", r)
	}
	var reason, raw string
	if err := svc.DB().QueryRow("SELECT reason, raw FROM pilot_quarantine WHERE tenant_id = 't1'").Scan(&reason, &raw); err != nil {
		t.Fatal(err)
	}
	if raw != "{not json" {
		t.Fatalf("quarantined raw=%q", raw)
	}
}

// Legacy `1h+` labor strings parse as lower bounds, never exact.
func TestParseLaborTimeBounds(t *testing.T) {
	q, m, err := ParseLaborTime("1h+")
	if err != nil || q != QualityLowerBound || m != 60 {
		t.Fatalf("1h+: q=%q m=%d err=%v", q, m, err)
	}
	q, m, err = ParseLaborTime("2h 30m")
	if err != nil || q != QualityExact || m != 150 {
		t.Fatalf("2h 30m: q=%q m=%d err=%v", q, m, err)
	}
	q, m, err = ParseLaborTime("about 1h")
	if err != nil || q != QualityEstimated || m != 60 {
		t.Fatalf("about 1h: q=%q m=%d err=%v", q, m, err)
	}
	if _, _, err := ParseLaborTime("garbage"); err == nil {
		t.Fatal("garbage must not parse")
	}
}

// Duplicate handling events do not double-count minutes.
func TestHandlingEventsDoNotDoubleCount(t *testing.T) {
	svc := newFixture(t)
	ctx := context.Background()
	body := `{"event_id":"h1","kind":"labor","opportunity_key":"opp-1","source":"freelancer","occurred_at":1000,"minutes":60,"labor_quality":"exact"}` + "\n"
	if _, err := svc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Import(ctx, "t1", strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	rep, err := svc.LaborMinutes(ctx, "t1", 0, 2000)
	if err != nil || rep.ExactMinutes != 60 || rep.EstimatedMinutes != 0 || rep.LowerBoundMinutes != 0 {
		t.Fatalf("labor minutes: %+v err=%v", rep, err)
	}
}

// Durable checkpoint: a partial stream resumes at the last applied offset
// without re-importing prior events.
func TestImportCheckpointResumes(t *testing.T) {
	svc := newFixture(t)
	ctx := context.Background()
	r, err := svc.Import(ctx, "t1", strings.NewReader(ev("e1", "first_seen", "opp-1", 0)+"\n"+ev("e2", "submitted", "opp-1", 0)+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if r.Checkpoint == 0 {
		t.Fatalf("checkpoint not durable: %+v", r)
	}
	// Resume from the checkpoint with the same stream: no new events.
	r2, err := svc.Import(ctx, "t1", strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	if r2.Imported != 0 || r2.Checkpoint != r.Checkpoint {
		t.Fatalf("resume receipt: %+v (was %+v)", r2, r)
	}
}

// RecordLabor validates the quality enum exactly; unknown quality rejected.
func TestRecordLaborValidatesQuality(t *testing.T) {
	svc := newFixture(t)
	ctx := context.Background()
	if err := svc.RecordLabor(ctx, LaborFact{TenantID: "t1", OpportunityKey: "opp-1", Minutes: 90, Quality: QualityExact, OccurredAt: 1000}); err != nil {
		t.Fatal(err)
	}
	if err := svc.RecordLabor(ctx, LaborFact{TenantID: "t1", OpportunityKey: "opp-1", Minutes: 90, Quality: "roughly", OccurredAt: 1000}); err == nil {
		t.Fatal("unknown quality must be rejected")
	}
}

// RED (Task 9 review F1): the checkpoint is the byte offset after the last
// applied line, never the scanner readahead — a caller resuming from the
// documented checkpoint must re-see the conflicting line, not skip it.
func TestImportCheckpointExactOnPause(t *testing.T) {
	svc := newFixture(t)
	ctx := context.Background()
	line1 := ev("e1", "first_seen", "opp-1", 0) + "\n"
	line2 := ev("e1", "first_seen", "opp-1", 500) + "\n"
	line3 := ev("e2", "submitted", "opp-1", 0) + "\n"
	r, err := svc.Import(ctx, "t1", strings.NewReader(line1+line2+line3))
	if err != nil {
		t.Fatal(err)
	}
	if !r.Paused {
		t.Fatalf("expected pause on conflict: %+v", r)
	}
	if r.Checkpoint != int64(len(line1)) {
		t.Fatalf("checkpoint %d must be the offset after the last applied line (%d), not readahead", r.Checkpoint, len(line1))
	}
}

// RED: a fully consumed stream leaves the checkpoint at the stream end, so
// a resume re-delivers nothing and a re-import is all duplicates.
func TestImportCheckpointAtStreamEnd(t *testing.T) {
	svc := newFixture(t)
	ctx := context.Background()
	body := ev("e1", "first_seen", "opp-1", 0) + "\n" + ev("e2", "submitted", "opp-1", 0) + "\n"
	r, err := svc.Import(ctx, "t1", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if r.Checkpoint != int64(len(body)) {
		t.Fatalf("checkpoint %d != stream end %d", r.Checkpoint, len(body))
	}
}

// RED (Task 9 review F9/F10): business-rule violations quarantine and the
// stream continues — a poison line must never block the whole stream forever.
func TestImportQuarantinesRuleViolations(t *testing.T) {
	svc := newFixture(t)
	ctx := context.Background()
	noQuality := `{"event_id":"b1","kind":"labor","opportunity_key":"opp-1","source":"freelancer","occurred_at":1000,"minutes":30}` + "\n"
	badQuality := `{"event_id":"b2","kind":"labor","opportunity_key":"opp-1","source":"freelancer","occurred_at":1000,"minutes":30,"labor_quality":"roughly"}` + "\n"
	zeroAt := `{"event_id":"b3","kind":"first_seen","opportunity_key":"opp-2","source":"freelancer","occurred_at":0}` + "\n"
	good := ev("g1", "submitted", "opp-1", 0) + "\n"
	r, err := svc.Import(ctx, "t1", strings.NewReader(noQuality+badQuality+zeroAt+good))
	if err != nil {
		t.Fatalf("rule violations must quarantine, not abort: %v", err)
	}
	if r.Quarantined != 3 || r.Imported != 1 {
		t.Fatalf("quarantine pass: %+v", r)
	}
}
