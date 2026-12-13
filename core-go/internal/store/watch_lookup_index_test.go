package store

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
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

// Only a probe that runs out of time leaves a live host alive; a refused socket (nothing listening,
// for example after the PID was reused) or a dead PID still marks the peer gone.
func TestPeerLivenessIgnoresOnlyProbeTimeouts(t *testing.T) {
	dir := t.TempDir()
	notListening := filepath.Join(dir, "stale.sock")
	if err := os.WriteFile(notListening, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	const deadPID = 99999999

	cases := []struct {
		name string
		sess Session
		want bool
	}{
		{"live pid, nothing listening", Session{PID: os.Getpid(), SocketPath: notListening}, false},
		{"live pid, socket removed", Session{PID: os.Getpid(), SocketPath: filepath.Join(dir, "missing.sock")}, false},
		{"dead pid", Session{PID: deadPID, SocketPath: notListening}, false},
		{"live pid, no socket", Session{PID: os.Getpid()}, true},
	}
	for _, tc := range cases {
		if got := isPeerAlive(&tc.sess); got != tc.want {
			t.Errorf("%s: isPeerAlive = %v, want %v", tc.name, got, tc.want)
		}
	}

	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	var d net.Dialer
	if _, err := d.DialContext(expired, "unix", notListening); err == nil || !ProbeTimedOut(err) {
		t.Fatalf("expired dial: ProbeTimedOut(%v) = false, want true", err)
	}
	if _, err := net.Dial("unix", notListening); err == nil || ProbeTimedOut(err) {
		t.Fatalf("refused dial: ProbeTimedOut(%v) = true, want false", err)
	}
}
