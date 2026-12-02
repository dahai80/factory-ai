package approvals

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/store"
)

// newTestService builds a Service over a temp store with migrated schema v1
// and an event log on the same database handle.
func newTestService(t *testing.T) (*Service, *events.Log, *sql.DB) {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "approvals.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	if err := st.Migrate(); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	evlog := events.New(st.DB())
	return New(st, evlog), evlog, st.DB()
}

func approvalStatusOf(t *testing.T, db *sql.DB, id int64) (string, string) {
	t.Helper()
	var status, snapshot sql.NullString
	if err := db.QueryRow("SELECT status, channel_snapshot_json FROM approvals WHERE rowid = ?", id).Scan(&status, &snapshot); err != nil {
		t.Fatalf("read approval id=%d: %v", id, err)
	}
	return status.String, snapshot.String
}

func eventTypesOf(t *testing.T, evlog *events.Log, entity, entityID string) []string {
	t.Helper()
	evs, err := evlog.Query(entity, entityID)
	if err != nil {
		t.Fatalf("query events: %v", err)
	}
	out := make([]string, 0, len(evs))
	for _, ev := range evs {
		out = append(out, ev.Type)
	}
	return out
}

func TestRequestDecideHappyPath(t *testing.T) {
	svc, evlog, _ := newTestService(t)
	id, err := svc.Request("artifact", "abc123", "screen-accept")
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if id <= 0 {
		t.Fatalf("want positive rowid handle, got %d", id)
	}
	status, _ := approvalStatusOf(t, svc.st.DB(), id)
	if status != StatusPending {
		t.Fatalf("want pending after request, got %q", status)
	}
	got := eventTypesOf(t, evlog, EntityApproval, "")
	if len(got) != 1 || got[0] != EventRequested {
		t.Fatalf("want [approval.requested], got %v", got)
	}
	price := "19900"
	if err := svc.Decide(id, DecisionApprove, &price); err != nil {
		t.Fatalf("decide approve: %v", err)
	}
	status, snapshot := approvalStatusOf(t, svc.st.DB(), id)
	if status != StatusApproved {
		t.Fatalf("want approved after decide, got %q", status)
	}
	if !strings.Contains(snapshot, "19900") {
		t.Fatalf("want price override in channel snapshot, got %q", snapshot)
	}
	got = eventTypesOf(t, evlog, EntityApproval, "")
	if len(got) != 2 || got[0] != EventRequested || got[1] != EventDecided {
		t.Fatalf("want [requested decided], got %v", got)
	}
	if err := evlog.Verify(); err != nil {
		t.Fatalf("event chain verify: %v", err)
	}
}

func TestDecideAfterDecideFails(t *testing.T) {
	svc, _, _ := newTestService(t)
	id, err := svc.Request("artifact", "abc123", "quote-approve")
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if err := svc.Decide(id, DecisionApprove, nil); err != nil {
		t.Fatalf("first decide: %v", err)
	}
	err = svc.Decide(id, DecisionReject, nil)
	if err == nil {
		t.Fatalf("want error on decide-after-decide")
	}
	if !strings.Contains(err.Error(), "fails closed") || !strings.Contains(err.Error(), string(StatusPending)) {
		t.Fatalf("error should name the pending violation: %v", err)
	}
	status, _ := approvalStatusOf(t, svc.st.DB(), id)
	if status != StatusApproved {
		t.Fatalf("second decide must not flip status, got %q", status)
	}
}

func TestRequestGateActionRequiresHash(t *testing.T) {
	svc, _, _ := newTestService(t)
	if _, err := svc.Request("artifact", "", "screen-accept"); err == nil {
		t.Fatalf("want error: screen-accept with empty subject_hash")
	}
	if _, err := svc.Request("artifact", "", "award"); err == nil {
		t.Fatalf("want error: award with empty subject_hash")
	}
	id, err := svc.Request("artifact", "", "note")
	if err != nil {
		t.Fatalf("non-gate action may carry empty hash: %v", err)
	}
	if err := svc.Decide(id, DecisionApprove, nil); err != nil {
		t.Fatalf("decide non-gate approval: %v", err)
	}
}

func TestDecideGateActionEmptyHashFails(t *testing.T) {
	svc, _, db := newTestService(t)
	ts := "2026-11-27T00:00:00Z"
	if _, err := db.Exec(
		"INSERT INTO approvals (id, subject_type, subject_hash, action, status, requested_at) "+
			"VALUES ('apr-seed', 'artifact', '', 'screen-accept', 'pending', ?)", ts,
	); err != nil {
		t.Fatalf("seed unbound approval: %v", err)
	}
	var rowid int64
	if err := db.QueryRow("SELECT rowid FROM approvals WHERE id = 'apr-seed'").Scan(&rowid); err != nil {
		t.Fatalf("read seeded rowid: %v", err)
	}
	if err := svc.Decide(rowid, DecisionApprove, nil); err == nil {
		t.Fatalf("want fail-closed error deciding an unbound screen-accept")
	}
	status, _ := approvalStatusOf(t, db, rowid)
	if status != StatusPending {
		t.Fatalf("failed decide must not mutate status, got %q", status)
	}
}

func TestDecideValidation(t *testing.T) {
	svc, _, _ := newTestService(t)
	id, err := svc.Request("artifact", "abc123", "quote-approve")
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if err := svc.Decide(id, "maybe", nil); err == nil {
		t.Fatalf("want error for invalid decision value")
	}
	if err := svc.Decide(99999, DecisionApprove, nil); err == nil {
		t.Fatalf("want error for unknown approval id")
	}
	status, _ := approvalStatusOf(t, svc.st.DB(), id)
	if status != StatusPending {
		t.Fatalf("invalid decisions must not mutate, got %q", status)
	}
}

func TestLatestApprovedPrice(t *testing.T) {
	svc, _, _ := newTestService(t)
	id1, err := svc.Request("artifact", "h1", "quote-approve", "prj-1")
	if err != nil {
		t.Fatalf("request 1: %v", err)
	}
	rejectPrice := "9999.00"
	if err := svc.Decide(id1, DecisionReject, &rejectPrice); err != nil {
		t.Fatalf("decide reject: %v", err)
	}
	id2, err := svc.Request("artifact", "h2", "quote-approve", "prj-1")
	if err != nil {
		t.Fatalf("request 2: %v", err)
	}
	if err := svc.Decide(id2, DecisionApprove, nil); err != nil {
		t.Fatalf("decide approve without price: %v", err)
	}
	id3, err := svc.Request("artifact", "h3", "quote-approve", "prj-1")
	if err != nil {
		t.Fatalf("request 3: %v", err)
	}
	approvedPrice := "12800.00"
	if err := svc.Decide(id3, DecisionApprove, &approvedPrice); err != nil {
		t.Fatalf("decide approve with price: %v", err)
	}
	got, ok, err := svc.LatestApprovedPrice("prj-1", "quote-approve")
	if err != nil {
		t.Fatalf("latest approved price: %v", err)
	}
	if !ok || got != "12800.00" {
		t.Fatalf("want (12800.00, true), got (%q, %t) — rejected and priceless rows must be skipped", got, ok)
	}
	got, ok, err = svc.LatestApprovedPrice("prj-other", "quote-approve")
	if err != nil {
		t.Fatalf("other project lookup: %v", err)
	}
	if ok || got != "" {
		t.Fatalf("want empty miss for unbound project, got (%q, %t)", got, ok)
	}
	got, ok, err = svc.LatestApprovedPrice("prj-1", "award")
	if err != nil {
		t.Fatalf("other action lookup: %v", err)
	}
	if ok || got != "" {
		t.Fatalf("want empty miss for other action, got (%q, %t)", got, ok)
	}
}

func TestReApprovalLatestWins(t *testing.T) {
	svc, _, _ := newTestService(t)
	id1, err := svc.Request("artifact", "h1", "quote-approve", "prj-1")
	if err != nil {
		t.Fatalf("first request: %v", err)
	}
	first := "12800.00"
	if err := svc.Decide(id1, DecisionApprove, &first); err != nil {
		t.Fatalf("first decide: %v", err)
	}
	id2, err := svc.Request("artifact", "h2", "quote-approve", "prj-1")
	if err != nil {
		t.Fatalf("re-request: %v", err)
	}
	second := "13000.00"
	if err := svc.Decide(id2, DecisionApprove, &second); err != nil {
		t.Fatalf("re-approve: %v", err)
	}
	got, ok, err := svc.LatestApprovedPrice("prj-1", "quote-approve")
	if err != nil {
		t.Fatalf("lookup after re-approval: %v", err)
	}
	if !ok || got != "13000.00" {
		t.Fatalf("latest wins: want (13000.00, true), got (%q, %t)", got, ok)
	}
	id3, err := svc.Request("artifact", "h3", "quote-approve", "prj-1")
	if err != nil {
		t.Fatalf("blank-price request: %v", err)
	}
	blank := ""
	if err := svc.Decide(id3, DecisionApprove, &blank); err != nil {
		t.Fatalf("blank-price decide: %v", err)
	}
	got, ok, err = svc.LatestApprovedPrice("prj-1", "quote-approve")
	if err != nil {
		t.Fatalf("lookup after blank-price approval: %v", err)
	}
	if !ok || got != "13000.00" {
		t.Fatalf("empty price_override is not a price: want (13000.00, true), got (%q, %t)", got, ok)
	}
}

func TestListReturnsRows(t *testing.T) {
	svc, _, _ := newTestService(t)
	id1, err := svc.Request("artifact", "h1", "screen-accept")
	if err != nil {
		t.Fatalf("request 1: %v", err)
	}
	id2, err := svc.Request("artifact", "h2", "award")
	if err != nil {
		t.Fatalf("request 2: %v", err)
	}
	rows, err := svc.List()
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("want 2 rows, got %d", len(rows))
	}
	if rows[0].ID != id1 || rows[1].ID != id2 {
		t.Fatalf("want rowid order [%d %d], got [%d %d]", id1, id2, rows[0].ID, rows[1].ID)
	}
	if !strings.HasPrefix(rows[0].Ref, "apr-") {
		t.Fatalf("want apr- ref, got %q", rows[0].Ref)
	}
	if err := svc.Decide(id2, DecisionReject, nil); err != nil {
		t.Fatalf("decide reject: %v", err)
	}
	rows, err = svc.List()
	if err != nil {
		t.Fatalf("re-list: %v", err)
	}
	if rows[1].Status != StatusRejected || rows[1].DecidedAt == "" {
		t.Fatalf("want rejected decided row, got %+v", rows[1])
	}
}
