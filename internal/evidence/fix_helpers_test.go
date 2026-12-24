package evidence

import (
	"testing"

	"github.com/dahai80/factory-ai/internal/store"
)

func openStore(t *testing.T, root string) *store.Store {
	t.Helper()
	st, err := store.Open(root + "/ev.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(); err != nil {
		t.Fatal(err)
	}
	return st
}
