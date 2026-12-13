package store

import (
	"context"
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

func TestWatchStoreSentinelTracksSubscriberStatus(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()
	now := time.Now().UnixMilli()
	subscriber := &Session{SessionURI: "lap://codex/subscriber-1", Driver: "codex", Ownership: "attached", Status: "idle", UpdatedAt: now}
	if err := st.UpsertSessionsBatch(ctx, []*Session{
		subscriber,
		{SessionURI: "lap://codex/target-1", Driver: "codex", Ownership: "observed", Status: "running", UpdatedAt: now},
	}); err != nil {
		t.Fatal(err)
	}
	sub, _, err := st.CreateOrReuseSubscription(ctx, &WatchSubscription{
		ID:            "sub-sentinel-subscriber",
		TargetURI:     "lap://codex/target-1",
		SubscriberURI: subscriber.SessionURI,
		TurnScope:     "next",
		WaitUntil:     "quiescent",
		Status:        "active",
		ExpiresAtMs:   now + 60_000,
	})
	if err != nil {
		t.Fatal(err)
	}

	before, err := st.WatchStoreSentinel(ctx, "lap://codex/target-1", sub.ID, false)
	if err != nil {
		t.Fatal(err)
	}
	subscriber.Status = "stopped"
	subscriber.UpdatedAt = now + 1
	if err := st.UpsertSession(ctx, subscriber); err != nil {
		t.Fatal(err)
	}
	after, err := st.WatchStoreSentinel(ctx, "lap://codex/target-1", sub.ID, false)
	if err != nil {
		t.Fatal(err)
	}
	if before == after {
		t.Fatalf("sentinel did not change when the subscriber stopped: %q", after)
	}
}

// A busy host can refuse or time out a probe connect; its live PID keeps it alive while the socket
// file exists, so list calls never unlink the socket of a running PeerHost.
func TestPeerLivenessTrustsLiveHostPID(t *testing.T) {
	dir := t.TempDir()
	notListening := filepath.Join(dir, "busy.sock")
	if err := os.WriteFile(notListening, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(dir, "missing.sock")
	const deadPID = 99999999

	cases := []struct {
		name string
		sess Session
		want bool
	}{
		{"live pid, socket file present but not accepting", Session{PID: os.Getpid(), SocketPath: notListening}, true},
		{"live pid, socket file removed", Session{PID: os.Getpid(), SocketPath: missing}, false},
		{"dead pid, socket file present", Session{PID: deadPID, SocketPath: notListening}, false},
		{"no pid, socket not accepting", Session{SocketPath: notListening}, false},
		{"live pid, no socket", Session{PID: os.Getpid()}, true},
	}
	for _, tc := range cases {
		if got := isPeerAlive(&tc.sess); got != tc.want {
			t.Errorf("%s: isPeerAlive = %v, want %v", tc.name, got, tc.want)
		}
	}
}
