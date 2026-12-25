package approvals

import (
	"strings"
	"testing"

	"github.com/dahai80/factory-ai/internal/events"
	"github.com/dahai80/factory-ai/internal/harness"
	"github.com/dahai80/factory-ai/internal/harness/testdaemon"
	"github.com/dahai80/factory-ai/internal/store"
)

func newHarnessFixture(t *testing.T) (*Service, *store.Store, *testdaemon.Stub) {
	t.Helper()
	st, err := store.Open(t.TempDir() + "/approvals-harness.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	stub, err := testdaemon.Start(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stub.Close)
	svc := New(st, events.New(st.DB()))
	svc.SetGates(harness.NewClient(stub.SockPath))
	return svc, st, stub
}

// TestHarnessGatedDecideSingleWinner pins the P3 cutover contract: the
// request opens a harness gate, the first decide wins the CAS and flips the
// row, and a second decide fails closed on the local pending re-check — no
// double flip, no partial state.
func TestHarnessGatedDecideSingleWinner(t *testing.T) {
	svc, _, _ := newHarnessFixture(t)

	id, err := svc.Request("artifact", "hash-1", "quote-approve")
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	if err := svc.Decide(id, DecisionApprove, nil); err != nil {
		t.Fatalf("first decide: %v", err)
	}
	if err := svc.Decide(id, DecisionReject, nil); err == nil || !strings.Contains(err.Error(), "decide-after-decide") {
		t.Fatalf("second decide must fail closed: %v", err)
	}
	rows, err := svc.List()
	if err != nil || len(rows) != 1 || rows[0].Status != StatusApproved {
		t.Fatalf("list after decide: %+v %v", rows, err)
	}
}

// TestHarnessGateSelfHeal pins the restart self-heal: when the harness
// authority drops its gates (restart), a decide on the stored gate
// recreates a fresh gate, wins its CAS, and still flips the row exactly
// once — the local pending re-check stays the second winner filter.
func TestHarnessGateSelfHeal(t *testing.T) {
	svc, _, stub := newHarnessFixture(t)

	id, err := svc.Request("artifact", "hash-2", "screen-accept")
	if err != nil {
		t.Fatalf("request: %v", err)
	}

	// Authority restart: gates are in-memory, so closing the stub drops
	// every gate; a fresh stub simulates the restarted daemon.
	stub.Close()
	stub2, err := testdaemon.Start(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stub2.Close)
	svc.SetGates(harness.NewClient(stub2.SockPath))

	if err := svc.Decide(id, DecisionApprove, nil); err != nil {
		t.Fatalf("decide after authority restart must self-heal: %v", err)
	}
	if err := svc.Decide(id, DecisionReject, nil); err == nil {
		t.Fatal("second decide must still fail closed")
	}
}

// TestHarnessDownDecideFailsClosed pins the availability contract: with the
// gates wired but the daemon gone, decide refuses before ANY local write —
// the row stays pending.
func TestHarnessDownDecideFailsClosed(t *testing.T) {
	svc, _, stub := newHarnessFixture(t)

	id, err := svc.Request("artifact", "hash-3", "delivery-approve")
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	stub.Close()

	err = svc.Decide(id, DecisionApprove, nil)
	if err == nil || !strings.Contains(err.Error(), "harness") {
		t.Fatalf("decide with harness down must fail closed: %v", err)
	}
	rows, err := svc.List()
	if err != nil || len(rows) != 1 || rows[0].Status != StatusPending {
		t.Fatalf("row must stay pending: %+v %v", rows, err)
	}
}

// TestUnwiredModeLocalDecide pins the backward path: with no gates client,
// request + decide behave exactly as pre-cutover (no gate columns, local
// flip, price snapshot intact).
func TestUnwiredModeLocalDecide(t *testing.T) {
	st, err := store.Open(t.TempDir() + "/approvals-local.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	svc := New(st, events.New(st.DB()))

	id, err := svc.Request("artifact", "hash-4", "quote-approve")
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	price := "12800.00"
	if err := svc.Decide(id, DecisionApprove, &price); err != nil {
		t.Fatalf("local decide: %v", err)
	}
	got, ok, err := svc.LatestApprovedPrice("", "quote-approve")
	if err == nil && ok {
		t.Fatalf("empty project must not match: %q %t", got, ok)
	}
	rows, err := svc.List()
	if err != nil || len(rows) != 1 || rows[0].Status != StatusApproved {
		t.Fatalf("list: %+v %v", rows, err)
	}
	if _, ok, _ := svc.LatestApprovedPrice("proj-x", "quote-approve"); ok {
		t.Fatal("unbound row must not satisfy a project-bound price read")
	}
}
