package rpc

import (
	"errors"
	"testing"
)

// requestQuote requests + approves (or rejects) a project-bound quote-approve
// approval with the given price, mirroring the G1 operator flow.
func requestQuote(t *testing.T, f *fixture, projectID, price, decision string) {
	t.Helper()
	reqRes, err := f.svc.approvalRequest(mustJSON(t, map[string]any{
		"subject_type": "artifact", "subject_hash": "hash-quote-" + projectID + "-" + price,
		"action": "quote-approve", "project_id": projectID,
	}))
	if err != nil {
		t.Fatalf("approval.request: %v", err)
	}
	id, ok := reqRes.(map[string]any)["id"].(int64)
	if !ok {
		t.Fatalf("approval.request returned no int64 id: %v", reqRes)
	}
	params := map[string]any{"id": id, "decision": decision}
	if price != "" {
		params["price_override"] = price
	}
	if _, err := f.svc.approvalDecide(mustJSON(t, params)); err != nil {
		t.Fatalf("approval.decide(%s): %v", decision, err)
	}
}

func financeRow(t *testing.T, res any, projectID string) map[string]any {
	t.Helper()
	out, ok := res.(map[string]any)
	if !ok {
		t.Fatalf("finance summary result shape: %v", res)
	}
	rows, ok := out["projects"].([]map[string]any)
	if !ok {
		t.Fatalf("finance summary projects shape: %v", out["projects"])
	}
	for _, r := range rows {
		if r["project_id"] == projectID {
			return r
		}
	}
	t.Fatalf("finance summary missing project %s", projectID)
	return nil
}

// TestFinanceSummaryQuotesAndMissingPrices covers the #18/#19 read contract:
// one batch row per project; active pre-G1 vs post-G1 distinguishable via
// has_approved_quote; missing prices stay null (never zero); repeated priced
// approvals pick the newest; a rejected approval never counts.
func TestFinanceSummaryQuotesAndMissingPrices(t *testing.T) {
	f := newFixture(t)
	pA := f.projectIDOf(f.createProject())
	pB := f.projectIDOf(f.createProject())

	// No approvals yet: both rows missing-price, explicit false.
	res, err := f.svc.financeSummary(nil)
	if err != nil {
		t.Fatalf("finance summary: %v", err)
	}
	if got, _ := res.(map[string]any)["currency"].(string); got != "CNY" {
		t.Errorf("currency default = %q, want CNY", got)
	}
	rowA := financeRow(t, res, pA)
	if rowA["has_approved_quote"] != false {
		t.Errorf("pre-G1 project must have has_approved_quote=false, got %v", rowA["has_approved_quote"])
	}
	if rowA["quote_price"] != nil {
		t.Errorf("missing price must be null, got %v", rowA["quote_price"])
	}

	// Approve a quote on A; B stays pre-G1.
	requestQuote(t, f, pA, "12800.00", "approve")
	res, err = f.svc.financeSummary(nil)
	if err != nil {
		t.Fatalf("finance summary after approve: %v", err)
	}
	rowA = financeRow(t, res, pA)
	if rowA["has_approved_quote"] != true || rowA["quote_price"] != "12800.00" {
		t.Errorf("post-G1 row = %v, want approved 12800.00", rowA)
	}
	rowB := financeRow(t, res, pB)
	if rowB["has_approved_quote"] != false || rowB["quote_price"] != nil {
		t.Errorf("pre-G1 row = %v, want missing quote", rowB)
	}

	// A rejected later approval does not shadow the earlier approved price.
	requestQuote(t, f, pA, "999", "reject")
	res, err = f.svc.financeSummary(nil)
	if err != nil {
		t.Fatalf("finance summary after reject: %v", err)
	}
	rowA = financeRow(t, res, pA)
	if rowA["quote_price"] != "12800.00" {
		t.Errorf("rejected approval must not shadow approved price, got %v", rowA["quote_price"])
	}

	// Repeated approved approvals: the newest priced one wins.
	requestQuote(t, f, pA, "15000.00", "approve")
	res, err = f.svc.financeSummary(nil)
	if err != nil {
		t.Fatalf("finance summary after re-approve: %v", err)
	}
	if got := financeRow(t, res, pA)["quote_price"]; got != "15000.00" {
		t.Errorf("latest approved price must win, got %v", got)
	}

	if err := f.evlog.Verify(); err != nil {
		t.Errorf("chain verify: %v", err)
	}
}

// TestFinanceSummaryArchivedAndCostSums pins the archived-project row and the
// optional costs.report sums (per #18): rows carry tokens/cost totals scoped
// to the project, zero-shaped when no costs exist.
func TestFinanceSummaryArchivedAndCostSums(t *testing.T) {
	f := newFixture(t)
	pA := f.projectIDOf(f.createProject())
	pB := f.projectIDOf(f.createProject())
	requestQuote(t, f, pA, "12800", "approve")

	// Cost rows: two for A, none for B.
	if _, err := f.st.DB().Exec(
		"INSERT INTO costs (id, project_id, stage, task_ref, tokens_in, tokens_out, est_cost) VALUES "+
			"('c1', ?, 'S1', 'task-1', 100, 200, 1.5), "+
			"('c2', ?, 'S1', 'task-2', 300, 400, 2.5)",
		pA, pA,
	); err != nil {
		t.Fatalf("insert costs: %v", err)
	}

	// Archive B through the state machine itself so the row set spans
	// statuses: Start opens the first stage, each Advance walks one stage,
	// and the Advance from the last stage archives the project (the fixture
	// pipeline declares fewer stages than production, so walk until the
	// terminal lands).
	if err := f.smm.Start(pB); err != nil {
		t.Fatalf("sm start: %v", err)
	}
	status := ""
	for i := 0; i < f.stageCount+1; i++ {
		if err := f.st.DB().QueryRow("SELECT status FROM projects WHERE id = ?", pB).Scan(&status); err != nil {
			t.Fatalf("read status: %v", err)
		}
		if status == "archived" {
			break
		}
		if err := f.smm.Advance(pB, true); err != nil {
			t.Fatalf("sm advance %d: %v", i, err)
		}
	}
	if status != "archived" {
		t.Fatalf("sm walk did not archive project, status=%q", status)
	}

	res, err := f.svc.financeSummary(nil)
	if err != nil {
		t.Fatalf("finance summary: %v", err)
	}
	rowA := financeRow(t, res, pA)
	if rowA["tokens_in"] != int64(400) || rowA["tokens_out"] != int64(600) {
		t.Errorf("cost token sums = %v/%v, want 400/600", rowA["tokens_in"], rowA["tokens_out"])
	}
	if rowA["est_cost"] != float64(4) {
		t.Errorf("est_cost sum = %v, want 4", rowA["est_cost"])
	}
	rowB := financeRow(t, res, pB)
	if rowB["status"] != "archived" {
		t.Errorf("archived project must appear with its status, got %v", rowB)
	}
	if rowB["tokens_in"] != int64(0) || rowB["est_cost"] != float64(0) {
		t.Errorf("no-cost project must surface zero-shaped sums, got %v", rowB)
	}
	if rowB["has_approved_quote"] != false {
		t.Errorf("archived project without quote must stay missing-quote, got %v", rowB)
	}
}

// TestFinanceSummaryRejectsParams pins the read-only verb as param-free: any
// non-empty params object is an unknown-field failure (-32602).
func TestFinanceSummaryRejectsParams(t *testing.T) {
	f := newFixture(t)
	_, err := f.svc.financeSummary(mustJSON(t, map[string]any{"project_id": "x"}))
	var re *rpcError
	if !errors.As(err, &re) || re.code != -32602 {
		t.Errorf("params on read-only verb: want -32602, got %v", err)
	}
}
