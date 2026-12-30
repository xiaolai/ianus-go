package journal

import (
	"context"
	"path/filepath"
	"testing"
)

func TestCountActiveSessionsForServer(t *testing.T) {
	ctx := context.Background()
	st, err := Open(filepath.Join(t.TempDir(), "test.db"), Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	if _, err := st.RegisterAccountTx(ctx, AccountRecord{
		AccountID: "a1", Provider: "agy", IsolationMode: IsolationIsolated,
		ProfileDir: t.TempDir(), AuthState: AuthLoggedIn,
	}, nil); err != nil {
		t.Fatalf("RegisterAccountTx: %v", err)
	}
	if _, err := st.UpsertServer(ctx, ServerRecord{
		ServerID: "srv-1", Dialect: "acp-v1", Provider: "agy", AccountID: "a1",
		IsolationScope: "isolated:a1", State: ServerReady,
	}); err != nil {
		t.Fatalf("UpsertServer: %v", err)
	}

	for _, id := range []string{"s1", "s2"} {
		if _, err := st.CreateSession(ctx, SessionRecord{
			SessionID: id, ServerID: "srv-1", AccountID: "a1", Provider: "agy",
			Dialect: "acp-v1", AccountGeneration: 1, NativeID: "n-" + id,
			IsolationMode: IsolationIsolated, CWD: "/tmp", State: SessionActive,
		}); err != nil {
			t.Fatalf("CreateSession %s: %v", id, err)
		}
	}
	cnt, err := st.CountActiveSessionsForServer(ctx, "srv-1")
	if err != nil || cnt != 2 {
		t.Fatalf("CountActiveSessionsForServer = (%d, %v), want 2", cnt, err)
	}

	if err := st.UpdateSessionState(ctx, "s1", 1, SessionClosed, ""); err != nil {
		t.Fatalf("UpdateSessionState: %v", err)
	}
	cnt, err = st.CountActiveSessionsForServer(ctx, "srv-1")
	if err != nil || cnt != 1 {
		t.Fatalf("CountActiveSessionsForServer after close = (%d, %v), want 1", cnt, err)
	}
}
