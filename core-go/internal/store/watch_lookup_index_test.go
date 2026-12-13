package store

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// queryPlan returns the EXPLAIN QUERY PLAN details for query.
func queryPlan(t *testing.T, st *Store, query string, args ...any) string {
	t.Helper()
	rows, err := st.sqldb.QueryContext(context.Background(), "EXPLAIN QUERY PLAN "+query, args...)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN %s: %v", query, err)
	}
	defer rows.Close()
	var details []string
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		details = append(details, detail)
	}
	return strings.Join(details, "\n")
}

// Watch workers run these lookups on every state.db write by any LAP process, so none of them may
// scan the whole sessions or messages table.
func TestWatchLookupsUseIndexes(t *testing.T) {
	st := openTestStore(t)

	var sessions []Session
	cases := []struct {
		name, query, index string
	}{
		{"native alias", st.nativeAliasCandidatesQuery(&sessions, "lap://codex/thread-1").String(), "idx_sessions_native_bound"},
		{"active children", st.activeChildCandidatesQuery(&sessions, "lap://codex/parent-1").String(), "idx_sessions_active_updated"},
		{"latest sent message", `SELECT MAX(created_at) FROM messages WHERE from_uri = 'lap://codex/thread-1'`, "idx_messages_from_created"},
	}
	for _, tc := range cases {
		if plan := queryPlan(t, st, tc.query); !strings.Contains(plan, tc.index) {
			t.Errorf("%s lookup does not use %s:\n%s\nquery: %s", tc.name, tc.index, plan, tc.query)
		}
	}
}

func TestNativeAliasLookupFindsOnlyBoundSessions(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	now := time.Now().UnixMilli()
	nativeURI := "lap://codex/thread-native-1"
	if err := st.UpsertSessionsBatch(ctx, []*Session{
		{
			SessionURI:       "lap://codex/sess-managed-1",
			Driver:           "codex",
			Ownership:        "managed",
			Status:           "idle",
			CapabilitiesJSON: `{"nativeSessionUri":"` + nativeURI + `","nativeThreadId":"thread-native-1"}`,
			UpdatedAt:        now,
		},
		{
			// Mentions the URI without a native binding key: never an alias.
			SessionURI:       "lap://claude-code/child-1",
			Driver:           "claude-code",
			Ownership:        "observed",
			Status:           "idle",
			CapabilitiesJSON: `{"parentUri":"` + nativeURI + `"}`,
			UpdatedAt:        now + 1,
		},
	}); err != nil {
		t.Fatal(err)
	}

	got, err := st.GetSession(ctx, nativeURI)
	if err != nil || got == nil || got.SessionURI != "lap://codex/sess-managed-1" {
		t.Fatalf("GetSession(%s) = %+v, %v; want the managed session bound to it", nativeURI, got, err)
	}
	got, err = st.GetSession(ctx, "thread-native-1")
	if err != nil || got == nil || got.SessionURI != "lap://codex/sess-managed-1" {
		t.Fatalf("GetSession(bare native ID) = %+v, %v; want the managed session bound to it", got, err)
	}
	canonical, aliases := st.SessionIdentityAliases(ctx, nativeURI)
	if canonical != "lap://codex/sess-managed-1" || len(aliases) == 0 {
		t.Fatalf("SessionIdentityAliases(%s) = %q %v", nativeURI, canonical, aliases)
	}
}

// Only a probe that runs out of time leaves a live host alive. A stale socket left by an exited
// listener (for example after its PID was reused), a missing socket, or a dead PID still marks the
// peer gone.
func TestPeerLivenessIgnoresOnlyProbeTimeouts(t *testing.T) {
	// Keep socket paths under the 104-byte macOS limit.
	dir, err := os.MkdirTemp("", "lp")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	stale := filepath.Join(dir, "s.sock")
	ln, err := net.Listen("unix", stale)
	if err != nil {
		t.Fatal(err)
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := net.Dial("unix", stale); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("dial stale socket: %v, want ECONNREFUSED", err)
	}
	const deadPID = 99999999

	cases := []struct {
		name string
		sess Session
		want bool
	}{
		{"live pid, stale socket", Session{PID: os.Getpid(), SocketPath: stale}, false},
		{"live pid, socket removed", Session{PID: os.Getpid(), SocketPath: filepath.Join(dir, "m.sock")}, false},
		{"dead pid", Session{PID: deadPID, SocketPath: stale}, false},
		{"live pid, no socket", Session{PID: os.Getpid()}, true},
	}
	for _, tc := range cases {
		if got := isPeerAlive(&tc.sess); got != tc.want {
			t.Errorf("%s: isPeerAlive = %v, want %v", tc.name, got, tc.want)
		}
	}

	refused := &net.OpError{Op: "dial", Net: "unix", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	var d net.Dialer
	_, timedOut := d.DialContext(expired, "unix", stale)
	for _, tc := range []struct {
		name           string
		err            error
		deadlinePassed bool
		want           bool
	}{
		{"expired dial", timedOut, false, true},
		{"refused", refused, false, false},
		{"refused after the deadline passed", refused, true, false},
		{"connection closed at the deadline", net.ErrClosed, true, true},
		{"connection closed before the deadline", net.ErrClosed, false, false},
	} {
		if got := ProbeTimedOut(tc.err, tc.deadlinePassed); got != tc.want {
			t.Errorf("%s: ProbeTimedOut(%v, %v) = %v, want %v", tc.name, tc.err, tc.deadlinePassed, got, tc.want)
		}
	}
}
