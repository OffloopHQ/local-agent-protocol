//go:build !windows

package indexer

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestSessionEndedUsesOnlyAuthoritativeExitSignals(t *testing.T) {
	codexHome := t.TempDir()
	t.Setenv("CODEX_HOME", codexHome)
	lockDir := filepath.Join(codexHome, "thread-writer-locks")
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// A live Codex process holds the thread's writer lock.
	lock, err := os.OpenFile(filepath.Join(lockDir, "thread-live.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		sess *store.Session
		want bool
	}{
		{"nil", nil, false},
		{"running codex", &store.Session{SessionURI: "lap://codex/thread-gone", Driver: "codex", Status: "running"}, false},
		{"codex lock released", &store.Session{SessionURI: "lap://codex/thread-gone", Driver: "codex", Status: "stopped"}, true},
		{"codex lock still held", &store.Session{SessionURI: "lap://codex/thread-live", Driver: "codex", Status: "stopped"}, false},
		{"claude pid exited", &store.Session{SessionURI: "lap://claude-code/c1", Driver: "claude-code", Status: "stopped",
			CapabilitiesJSON: `{"statusSource":"claude_pid_exited"}`}, true},
		{"claude stopped without exit evidence", &store.Session{SessionURI: "lap://claude-code/c2", Driver: "claude-code", Status: "stopped",
			CapabilitiesJSON: `{"statusSource":"claude_session_descriptor"}`}, false},
		{"managed stopped", &store.Session{SessionURI: "lap://mock/m1", Driver: "mock", Ownership: "managed", Status: "stopped"}, true},
		{"managed crashed", &store.Session{SessionURI: "lap://mock/m2", Driver: "mock", Ownership: "managed", Status: "crashed"}, true},
		// Antigravity records an idle conversation as stopped; it can still be woken.
		{"antigravity idle conversation", &store.Session{SessionURI: "lap://antigravity/a1", Driver: "antigravity", Status: "stopped"}, false},
	}
	for _, tc := range cases {
		if got := SessionEnded(tc.sess); got != tc.want {
			t.Errorf("%s: SessionEnded = %v, want %v", tc.name, got, tc.want)
		}
	}

	// Without a writer-lock directory Codex liveness is unknown, which never counts as ended.
	t.Setenv("CODEX_HOME", t.TempDir())
	if SessionEnded(&store.Session{SessionURI: "lap://codex/thread-gone", Driver: "codex", Status: "stopped"}) {
		t.Fatal("SessionEnded reported a Codex thread ended without lock evidence")
	}
}
