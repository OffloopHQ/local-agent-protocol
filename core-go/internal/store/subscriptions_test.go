package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	st, err := Open(context.Background(), filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("Open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestLifecycleEventsIdempotentAndPagination(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	ev1 := &LifecycleEvent{
		EventID:    "ev-1",
		SessionURI: "lap://mock/s1",
		TurnID:     "turn-1",
		TurnSeq:    1,
		Method:     "event.turn",
		Kind:       "turn_started",
		Status:     "running",
	}
	inserted, seq1, err := st.AppendLifecycleEvent(ctx, ev1)
	if err != nil {
		t.Fatalf("AppendLifecycleEvent #1: %v", err)
	}
	if !inserted || seq1 <= 0 {
		t.Fatalf("expected inserted=true seq>0, got inserted=%v seq=%d", inserted, seq1)
	}

	// Duplicate event_id must be idempotent and return existing seq.
	dup := &LifecycleEvent{
		EventID:    "ev-1",
		SessionURI: "lap://mock/s1",
		TurnID:     "turn-1",
		TurnSeq:    1,
		Method:     "event.turn",
		Kind:       "turn_started",
		Status:     "running",
	}
	inserted2, seqDup, err := st.AppendLifecycleEvent(ctx, dup)
	if err != nil {
		t.Fatalf("AppendLifecycleEvent dup: %v", err)
	}
	if inserted2 || seqDup != seq1 {
		t.Fatalf("expected inserted=false seq=%d, got inserted=%v seq=%d", seq1, inserted2, seqDup)
	}

	ev2 := &LifecycleEvent{
		EventID:       "ev-2",
		SessionURI:    "lap://mock/s1",
		TurnID:        "turn-1",
		TurnSeq:       1,
		Method:        "event.turn",
		Kind:          "turn_completed",
		Status:        "completed",
		EndReason:     "completed",
		OutputSnippet: "done",
	}
	inserted3, seq2, err := st.AppendLifecycleEvent(ctx, ev2)
	if err != nil || !inserted3 || seq2 <= seq1 {
		t.Fatalf("AppendLifecycleEvent #2: inserted=%v seq=%d err=%v", inserted3, seq2, err)
	}

	latest, err := st.LatestLifecycleEventSeq(ctx, "lap://mock/s1")
	if err != nil || latest != seq2 {
		t.Fatalf("LatestLifecycleEventSeq: got %d err=%v, want %d", latest, err, seq2)
	}

	list, err := st.ListLifecycleEvents(ctx, "lap://mock/s1", seq1, 10)
	if err != nil {
		t.Fatalf("ListLifecycleEvents: %v", err)
	}
	if len(list) != 1 || list[0].EventID != "ev-2" || list[0].Seq != seq2 {
		t.Fatalf("unexpected events after seq1: %+v", list)
	}
}

func TestSubscriptionDedupLeaseCancelAckAndMailboxIdempotency(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	sub1, reused, err := st.CreateOrReuseSubscription(ctx, &WatchSubscription{
		ID:            "sub-1",
		DedupKey:      "dedup-target-1",
		TargetURI:     "lap://codex/t1",
		SubscriberURI: "lap://claude-code/lead",
		TurnScope:     "auto",
		WaitUntil:     "quiescent",
		Once:          true,
		Status:        "active",
	})
	if err != nil || reused || sub1.ID != "sub-1" {
		t.Fatalf("CreateOrReuseSubscription #1: sub=%+v reused=%v err=%v", sub1, reused, err)
	}

	// Second call with same dedup_key while active must reuse sub-1.
	sub2, reused2, err := st.CreateOrReuseSubscription(ctx, &WatchSubscription{
		ID:            "sub-2",
		DedupKey:      "dedup-target-1",
		TargetURI:     "lap://codex/t1",
		SubscriberURI: "lap://claude-code/lead",
		TurnScope:     "auto",
		WaitUntil:     "quiescent",
		Once:          true,
		Status:        "active",
	})
	if err != nil || !reused2 || sub2.ID != "sub-1" {
		t.Fatalf("CreateOrReuseSubscription reuse: sub=%+v reused=%v err=%v", sub2, reused2, err)
	}

	// Acquire lease with live current PID.
	myPID := os.Getpid()
	ok, err := st.TryAcquireSubscriptionLease(ctx, "sub-1", myPID, 30*time.Second)
	if err != nil || !ok {
		t.Fatalf("TryAcquireSubscriptionLease live pid: ok=%v err=%v", ok, err)
	}

	// Different PID cannot steal an unexpired lease held by a live PID.
	okOther, err := st.TryAcquireSubscriptionLease(ctx, "sub-1", myPID+1000, 30*time.Second)
	if err != nil || okOther {
		t.Fatalf("expected steal by other pid to fail while lease active, got ok=%v err=%v", okOther, err)
	}

	// Renew by owner succeeds; renew by non-owner fails.
	renewed, err := st.RenewSubscriptionLease(ctx, "sub-1", myPID, 45*time.Second)
	if err != nil || !renewed {
		t.Fatalf("RenewSubscriptionLease owner: renewed=%v err=%v", renewed, err)
	}
	renewedWrong, err := st.RenewSubscriptionLease(ctx, "sub-1", myPID+1000, 45*time.Second)
	if err != nil || renewedWrong {
		t.Fatalf("RenewSubscriptionLease non-owner: renewed=%v err=%v", renewedWrong, err)
	}

	// Simulate dead PID takeover.
	const deadPID = 999999
	if IsPIDAlive(deadPID) {
		t.Skip("unexpectedly found live process with PID 999999")
	}
	if _, err := st.db.NewUpdate().
		Model((*WatchSubscription)(nil)).
		Set("watcher_pid = ?", deadPID).
		Set("lease_until_ms = ?", time.Now().Add(10*time.Minute).UnixMilli()).
		Where("id = ?", "sub-1").
		Exec(ctx); err != nil {
		t.Fatalf("set dead watcher pid: %v", err)
	}

	orphans, err := st.ListOrphanedOrExpiredSubscriptions(ctx, time.Now().UnixMilli(), 10)
	if err != nil || len(orphans) != 1 || orphans[0].ID != "sub-1" {
		t.Fatalf("ListOrphanedOrExpiredSubscriptions: got %+v err=%v", orphans, err)
	}

	takenOver, err := st.TryAcquireSubscriptionLease(ctx, "sub-1", myPID, 30*time.Second)
	if err != nil || !takenOver {
		t.Fatalf("expected dead-PID lease takeover to succeed, got ok=%v err=%v", takenOver, err)
	}

	// SendMessageIdempotent: first insert returns true, second returns false.
	msg := &Message{
		ID:      "notif-msg-1",
		FromURI: "lap://codex/t1",
		ToURI:   "lap://claude-code/lead",
		Body:    "turn completed",
	}
	ins1, err := st.SendMessageIdempotent(ctx, msg)
	if err != nil || !ins1 {
		t.Fatalf("SendMessageIdempotent #1: ins=%v err=%v", ins1, err)
	}
	ins2, err := st.SendMessageIdempotent(ctx, msg)
	if err != nil || ins2 {
		t.Fatalf("SendMessageIdempotent #2: ins=%v err=%v", ins2, err)
	}

	// Record one-shot notification (transitions active -> delivered).
	if err := st.RecordSubscriptionNotification(ctx, "sub-1", 42, 3, "turn-3", "completed", "completed", "mailbox_queue", "queued_unread", false, "notif-msg-1", true); err != nil {
		t.Fatalf("RecordSubscriptionNotification: %v", err)
	}
	got, err := st.GetSubscription(ctx, "sub-1")
	if err != nil {
		t.Fatalf("GetSubscription: %v", err)
	}
	if got.Status != "delivered" || got.LastEventSeq != 42 || got.BaselineTurnSeq != 3 || got.NotificationMsgID != "notif-msg-1" {
		t.Fatalf("unexpected delivered subscription: %+v", got)
	}

	// AckSubscription advances acked_event_seq, transitions delivered -> acked, and acks linked mailbox message.
	acked, err := st.AckSubscription(ctx, "sub-1", 0)
	if err != nil {
		t.Fatalf("AckSubscription: %v", err)
	}
	if acked.Status != "acked" || acked.AckedEventSeq != 42 || acked.DeliveryState != "read_acked" {
		t.Fatalf("unexpected acked subscription: %+v", acked)
	}
	unread, err := st.InboxMessages(ctx, "lap://claude-code/lead", 10)
	if err != nil {
		t.Fatalf("InboxMessages: %v", err)
	}
	if len(unread) != 0 {
		t.Fatalf("expected linked notification message to be acked, still have %d unread", len(unread))
	}

	// CancelSubscription test on a new subscription.
	_, reused3, err := st.CreateOrReuseSubscription(ctx, &WatchSubscription{
		ID:        "sub-3",
		DedupKey:  "dedup-target-1", // previous one is acked, so new active row should be created
		TargetURI: "lap://codex/t1",
		TurnScope: "next",
		WaitUntil: "turn",
		Status:    "active",
	})
	if err != nil || reused3 {
		t.Fatalf("expected new subscription after prior acked, reused=%v err=%v", reused3, err)
	}
	cancelled, err := st.CancelSubscription(ctx, "sub-3")
	if err != nil || cancelled.Status != "cancelled" || cancelled.WatcherPID != 0 || cancelled.LeaseUntilMs != 0 {
		t.Fatalf("CancelSubscription: sub=%+v err=%v", cancelled, err)
	}
}

func TestListActiveChildSessionsAndWakeupCapabilities(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	if err := st.UpsertSession(ctx, &Session{
		SessionURI:       "lap://codex/child-running",
		Driver:           "codex",
		Ownership:        "observed",
		Status:           "running",
		CapabilitiesJSON: `{"parentUri":"lap://claude-code/parent-1"}`,
	}); err != nil {
		t.Fatalf("UpsertSession running child: %v", err)
	}
	if err := st.UpsertSession(ctx, &Session{
		SessionURI:       "lap://codex/child-idle",
		Driver:           "codex",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"parentSessionUri":"lap://claude-code/parent-1"}`,
	}); err != nil {
		t.Fatalf("UpsertSession idle child: %v", err)
	}

	children, err := st.ListActiveChildSessions(ctx, "lap://claude-code/parent-1")
	if err != nil {
		t.Fatalf("ListActiveChildSessions: %v", err)
	}
	if len(children) != 1 || children[0].SessionURI != "lap://codex/child-running" {
		t.Fatalf("unexpected active children: %+v", children)
	}

	// Verify WakeupCapability and CanWakeFromIdle in SummarizeSession.
	cases := []struct {
		name      string
		sess      Session
		wantCap   string
		wantWake  bool
	}{
		{
			name:     "live socket",
			sess:     Session{SessionURI: "lap://mock/live", Driver: "mock", SocketPath: "/tmp/live.sock"},
			wantCap:  "live_socket_push",
			wantWake: true,
		},
		{
			name:     "codex without socket",
			sess:     Session{SessionURI: "lap://codex/c1", Driver: "codex"},
			wantCap:  "codex_queue_resume",
			wantWake: true,
		},
		{
			name:     "claude-code without socket",
			sess:     Session{SessionURI: "lap://claude-code/cc1", Driver: "claude-code"},
			wantCap:  "claude_hook_next_turn",
			wantWake: false,
		},
		{
			name:     "antigravity without socket",
			sess:     Session{SessionURI: "lap://antigravity/a1", Driver: "antigravity"},
			wantCap:  "none",
			wantWake: false,
		},
	}
	for _, tc := range cases {
		sum := SummarizeSession(tc.sess)
		if sum.WakeupCapability != tc.wantCap || sum.CanWakeFromIdle != tc.wantWake {
			t.Fatalf("%s: got cap=%q wake=%v, want cap=%q wake=%v", tc.name, sum.WakeupCapability, sum.CanWakeFromIdle, tc.wantCap, tc.wantWake)
		}
	}
}

func TestSubscriptionPatrolStateAndDirectReplies(t *testing.T) {
	st := openTestStore(t)
	ctx := context.Background()

	// 1. Default progress & stall intervals when zero.
	subDefault, reused, err := st.CreateOrReuseSubscription(ctx, &WatchSubscription{
		ID:              "sub-patrol-default",
		TargetURI:       "lap://codex/worker-1",
		SubscriberURI:   "lap://antigravity/lead-1",
		IncludeProgress: true,
		Status:          "active",
	})
	if err != nil || reused {
		t.Fatalf("CreateOrReuseSubscription default: sub=%+v reused=%v err=%v", subDefault, reused, err)
	}
	if !subDefault.IncludeProgress || subDefault.ProgressIntervalMs != 60000 || subDefault.StallTimeoutMs != 180000 {
		t.Fatalf("unexpected default patrol fields: %+v", subDefault)
	}

	// 2. Negative intervals store 0 (disabled).
	subDisabled, _, err := st.CreateOrReuseSubscription(ctx, &WatchSubscription{
		ID:                 "sub-patrol-disabled",
		TargetURI:          "lap://codex/worker-2",
		SubscriberURI:      "lap://antigravity/lead-1",
		IncludeProgress:    true,
		ProgressIntervalMs: -1,
		StallTimeoutMs:     -1,
		Status:             "active",
	})
	if err != nil {
		t.Fatalf("CreateOrReuseSubscription disabled: %v", err)
	}
	if subDisabled.IncludeProgress || subDisabled.ProgressIntervalMs != 0 || subDisabled.StallTimeoutMs != 0 {
		t.Fatalf("expected disabled patrol fields (false, 0, 0), got %+v", subDisabled)
	}

	// 3. UpdateSubscriptionPatrolState persists all patrol cursors.
	if err := st.UpdateSubscriptionPatrolState(ctx, subDefault.ID, 1111, 2222, 2, "fp-milestone-1", "msg-reply-1"); err != nil {
		t.Fatalf("UpdateSubscriptionPatrolState: %v", err)
	}
	reloaded, err := st.GetSubscription(ctx, subDefault.ID)
	if err != nil {
		t.Fatalf("GetSubscription: %v", err)
	}
	if reloaded.LastProgressAtMs != 1111 || reloaded.LastStallAtMs != 2222 || reloaded.StallAlertCount != 2 ||
		reloaded.LastMilestoneFP != "fp-milestone-1" || reloaded.LastReplyMsgID != "msg-reply-1" {
		t.Fatalf("unexpected reloaded patrol state: %+v", reloaded)
	}

	// 4. ListDirectRepliesSince excludes channel='watch', enforces created_at >= cutoff, and skips <= afterMsgID.
	baseTs := time.Now().UnixMilli()
	msgs := []*Message{
		{
			ID:        "msg-old",
			FromURI:   "lap://codex/worker-1",
			ToURI:     "lap://antigravity/lead-1",
			Channel:   "direct",
			Body:      "too old",
			CreatedAt: baseTs - 5000,
		},
		{
			ID:        "msg-watch-notif",
			FromURI:   "lap://codex/worker-1",
			ToURI:     "lap://antigravity/lead-1",
			Channel:   "watch",
			Body:      "[LAP Lifecycle] watch notification must be ignored",
			CreatedAt: baseTs + 10,
		},
		{
			ID:        "msg-reply-1",
			FromURI:   "lap://codex/worker-1",
			ToURI:     "lap://antigravity/lead-1",
			Channel:   "direct",
			Body:      "first direct reply",
			CreatedAt: baseTs + 20,
		},
		{
			ID:        "msg-reply-2",
			FromURI:   "lap://codex/worker-1",
			ToURI:     "lap://antigravity/lead-1",
			Channel:   "",
			Body:      "second direct reply with empty channel",
			CreatedAt: baseTs + 30,
		},
		{
			ID:        "msg-other-sender",
			FromURI:   "lap://codex/other",
			ToURI:     "lap://antigravity/lead-1",
			Channel:   "direct",
			Body:      "unrelated sender",
			CreatedAt: baseTs + 40,
		},
	}
	for _, m := range msgs {
		if _, err := st.SendMessageIdempotent(ctx, m); err != nil {
			t.Fatalf("SendMessageIdempotent(%s): %v", m.ID, err)
		}
	}

	gotAll, err := st.ListDirectRepliesSince(ctx, "lap://codex/worker-1", "lap://antigravity/lead-1", baseTs, "", 10)
	if err != nil {
		t.Fatalf("ListDirectRepliesSince all: %v", err)
	}
	if len(gotAll) != 2 || gotAll[0].ID != "msg-reply-1" || gotAll[1].ID != "msg-reply-2" {
		t.Fatalf("expected [msg-reply-1, msg-reply-2], got %+v", gotAll)
	}

	gotAfter1, err := st.ListDirectRepliesSince(ctx, "lap://codex/worker-1", "lap://antigravity/lead-1", baseTs, "msg-reply-1", 10)
	if err != nil {
		t.Fatalf("ListDirectRepliesSince after msg-reply-1: %v", err)
	}
	if len(gotAfter1) != 1 || gotAfter1[0].ID != "msg-reply-2" {
		t.Fatalf("expected [msg-reply-2], got %+v", gotAfter1)
	}

	gotAfter2, err := st.ListDirectRepliesSince(ctx, "lap://codex/worker-1", "lap://antigravity/lead-1", baseTs, "msg-reply-2", 10)
	if err != nil {
		t.Fatalf("ListDirectRepliesSince after msg-reply-2: %v", err)
	}
	if len(gotAfter2) != 0 {
		t.Fatalf("expected 0 replies after msg-reply-2, got %+v", gotAfter2)
	}
}
