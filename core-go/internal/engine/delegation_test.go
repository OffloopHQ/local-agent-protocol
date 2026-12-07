package engine

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestDelegatedAutoWatch_SingleOwnerDedupAndCoalescedIdentity(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	now := time.Now().UnixMilli()
	coordURI := "lap://antigravity/coord-coalesce-1"
	managedURI := "lap://codex/sess-managed-coalesce"
	nativeURI := "lap://codex/0199aabb-ccdd-7000-8000-112233445566"

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       coordURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "idle",
			CapabilitiesJSON: `{"surface":"app","title":"Coordinator"}`,
			UpdatedAt:        now,
		},
		{
			SessionURI:       managedURI,
			Driver:           "codex",
			Ownership:        "managed",
			Status:           "running",
			CapabilitiesJSON: `{"title":"Managed Worker","nativeThreadId":"0199aabb-ccdd-7000-8000-112233445566","nativeSessionUri":"` + nativeURI + `"}`,
			UpdatedAt:        now,
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Auto-subscribe via managed URI.
	r1, err := EnsureDelegatedAutoWatch(ctx, st, mgr, AutoWatchRequest{
		TargetURI:     managedURI,
		SubscriberURI: coordURI,
		TargetTurnID:  "turn-1",
		TurnStatus:    "running",
		AutoSubscribe: true,
	})
	if err != nil {
		t.Fatalf("EnsureDelegatedAutoWatch(1): %v", err)
	}
	if !r1.AutoSubscribed || r1.SubscriptionID == "" || r1.SubscriptionReused || r1.SubscriptionStatus != "active" {
		t.Fatalf("unexpected first receipt: %+v", r1)
	}
	if r1.NativeSessionURI != nativeURI {
		t.Fatalf("expected nativeSessionUri=%q in receipt, got %q", nativeURI, r1.NativeSessionURI)
	}

	// Verify durable delegation link persisted in target session capabilities_json.
	sess, err := st.GetSession(ctx, nativeURI)
	if err != nil || sess == nil || sess.SessionURI != managedURI {
		t.Fatalf("expected GetSession(nativeURI) to resolve to canonical managedURI=%q, got sess=%+v err=%v", managedURI, sess, err)
	}
	var caps map[string]any
	if err := json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps); err != nil {
		t.Fatalf("unmarshal caps: %v", err)
	}
	if caps["delegatedBy"] != coordURI || caps["delegationSubscriptionId"] != r1.SubscriptionID {
		t.Fatalf("expected delegatedBy=%q and delegationSubscriptionId=%q, got caps=%+v", coordURI, r1.SubscriptionID, caps)
	}

	// 2. Second auto-subscribe targeting the coalesced native URI must reuse the exact single owner!
	r2, err := EnsureDelegatedAutoWatch(ctx, st, mgr, AutoWatchRequest{
		TargetURI:     nativeURI,
		SubscriberURI: coordURI,
		TargetTurnID:  "turn-2",
		TurnStatus:    "running",
		AutoSubscribe: true,
	})
	if err != nil {
		t.Fatalf("EnsureDelegatedAutoWatch(2): %v", err)
	}
	if !r2.AutoSubscribed || !r2.SubscriptionReused || r2.SubscriptionID != r1.SubscriptionID {
		t.Fatalf("expected single-owner reuse of %q across managed/native identity, got %+v", r1.SubscriptionID, r2)
	}

	// ListSubscriptions queried by either managed or native URI returns the single subscription.
	subsByNative, err := st.ListSubscriptions(ctx, nativeURI, coordURI, "active", 10)
	if err != nil || len(subsByNative) != 1 || subsByNative[0].ID != r1.SubscriptionID {
		t.Fatalf("expected 1 active subscription via native URI, got %+v err=%v", subsByNative, err)
	}

	// Verify ListSessionsFiltered hides duplicate observed shadow row when nativeSessionUri is bound to managed owner.
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       nativeURI,
		Driver:           "codex",
		Ownership:        "observed",
		Status:           "stopped",
		CapabilitiesJSON: `{"title":"Shadow Observed Row"}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatal(err)
	}
	listed, _, _, err := st.ListSessionsFiltered(ctx, store.SessionFilter{IncludeAll: true, Driver: "codex", Limit: 20})
	if err != nil {
		t.Fatalf("ListSessionsFiltered: %v", err)
	}
	if len(listed) != 1 || listed[0].SessionURI != managedURI {
		t.Fatalf("expected ListSessionsFiltered to coalesce shadow row and return only managedURI=%q, got %+v", managedURI, listed)
	}

	// 3. Direct peer reply sent from the worker's NATIVE URI correlates to the subscription!
	if err := st.SendMessage(ctx, &store.Message{
		ID:        "msg-native-reply-1",
		FromURI:   nativeURI,
		ToURI:     coordURI,
		Channel:   "direct",
		Body:      "Worker progress reply from native thread identity",
		CreatedAt: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	replies, err := st.ListDirectRepliesSince(ctx, managedURI, coordURI, now-1000, "", 10)
	if err != nil || len(replies) != 1 || replies[0].ID != "msg-native-reply-1" {
		t.Fatalf("expected direct reply from nativeURI to correlate under managedURI, got %+v err=%v", replies, err)
	}
}

func TestDelegatedAutoWatch_OptOutSelfGuardAndRestartRecovery(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	now := time.Now().UnixMilli()
	coordURI := "lap://claude-code/coord-recover-1"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       coordURI,
		Driver:           "claude-code",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"cli"}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatal(err)
	}

	// Spawn a managed mock session with 1 completed turn.
	spawned, err := mgr.StartHostedSession(ctx, runtime.SpawnRequest{
		Driver: "mock",
		Cwd:    t.TempDir(),
		Prompt: "recover me after restart",
	})
	if err != nil {
		t.Fatalf("StartHostedSession: %v", err)
	}

	// 1. Explicit opt-out creates zero subscriptions.
	optOut, err := EnsureDelegatedAutoWatch(ctx, st, mgr, AutoWatchRequest{
		TargetURI:     spawned.SessionURI,
		SubscriberURI: coordURI,
		AutoSubscribe: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if optOut.AutoSubscribed || !optOut.AutoSubscribeOptedOut || optOut.SubscriptionStatus != "opted_out" || optOut.SubscriptionID != "" {
		t.Fatalf("unexpected opt-out receipt: %+v", optOut)
	}
	subs, _ := st.ListSubscriptions(ctx, spawned.SessionURI, "", "", 10)
	if len(subs) != 0 {
		t.Fatalf("expected 0 subscriptions after opt-out, got %d", len(subs))
	}

	// 2. Self-subscription guard prevents notification loops.
	selfRec, err := EnsureDelegatedAutoWatch(ctx, st, mgr, AutoWatchRequest{
		TargetURI:     spawned.SessionURI,
		SubscriberURI: spawned.SessionURI,
		AutoSubscribe: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if selfRec.AutoSubscribed || selfRec.SubscriptionStatus != "skipped" {
		t.Fatalf("expected self-subscription to be skipped, got %+v", selfRec)
	}

	// 3. Crash/restart recovery: create an auto-subscription with BaselineTurnSeq=0 and dead watcher PID
	// after the turn already completed, then run ReconcileSubscriptions twice (idempotent delivery).
	rec, err := EnsureDelegatedAutoWatch(ctx, st, mgr, AutoWatchRequest{
		TargetURI:              spawned.SessionURI,
		SubscriberURI:          coordURI,
		TurnStatus:             "running",
		TurnSeq:                0,
		AlreadyCompletedInline: false,
		AutoSubscribe:          true,
		StartWorker:            nil, // simulate worker never started / crashed before delivery
	})
	if err != nil || !rec.AutoSubscribed {
		t.Fatalf("EnsureDelegatedAutoWatch: rec=%+v err=%v", rec, err)
	}

	reconciled1 := ReconcileSubscriptions(ctx, st, mgr, nil)
	if reconciled1 == 0 {
		t.Fatalf("expected ReconcileSubscriptions to recover orphaned auto-subscription")
	}
	msgs1, err := st.InboxMessages(ctx, coordURI, 20)
	if err != nil || len(msgs1) != 1 || !strings.Contains(msgs1[0].Body, "recover me after restart") {
		t.Fatalf("expected 1 recovered completion notification in coordinator inbox, got %+v err=%v", msgs1, err)
	}

	// Second reconcile must be strictly idempotent (zero duplicate notifications).
	_ = ReconcileSubscriptions(ctx, st, mgr, nil)
	msgs2, _ := st.InboxMessages(ctx, coordURI, 20)
	if len(msgs2) != 1 {
		t.Fatalf("expected idempotent reconciliation (still 1 message), got %d", len(msgs2))
	}
}

func TestDelegatedAutoWatch_FailureNotificationAndCleanStopClosure(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	now := time.Now().UnixMilli()
	coordURI := "lap://antigravity/coord-close-1"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       coordURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"app"}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatal(err)
	}

	// Case A: background failure notification on external/direct turn delivers turn_failed.
	extURI := "lap://codex/ext-fail-1"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       extURI,
		Driver:           "codex",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"cli"}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatal(err)
	}
	failRec, err := EnsureDelegatedAutoWatch(ctx, st, mgr, AutoWatchRequest{
		TargetURI:     extURI,
		SubscriberURI: coordURI,
		AutoSubscribe: true,
	})
	if err != nil || !failRec.AutoSubscribed {
		t.Fatalf("EnsureDelegatedAutoWatch(ext): %+v err=%v", failRec, err)
	}
	NotifyDelegatedTurnFailure(ctx, st, mgr, extURI, "turn-boom", 1, errors.New("backend exit status 1: permission denied"))
	failMsgs, _ := st.InboxMessages(ctx, coordURI, 20)
	if len(failMsgs) != 1 || !strings.Contains(failMsgs[0].Body, "turn_failed") || !strings.Contains(failMsgs[0].Body, "permission denied") {
		t.Fatalf("expected turn_failed notification with error detail, got %+v", failMsgs)
	}

	// Case B: stopping a managed session whose turn already completed inline closes cleanly with 0 spam.
	spawned, err := mgr.StartHostedSession(ctx, runtime.SpawnRequest{
		Driver: "mock",
		Cwd:    t.TempDir(),
		Prompt: "inline done",
	})
	if err != nil {
		t.Fatal(err)
	}
	inlineRec, err := EnsureDelegatedAutoWatch(ctx, st, mgr, AutoWatchRequest{
		TargetURI:              spawned.SessionURI,
		SubscriberURI:          coordURI,
		TargetTurnID:           spawned.TurnID,
		TurnStatus:             "completed",
		TurnSeq:                1,
		AlreadyCompletedInline: true,
		AutoSubscribe:          true,
	})
	if err != nil || !inlineRec.AutoSubscribed {
		t.Fatalf("EnsureDelegatedAutoWatch(inline): %+v err=%v", inlineRec, err)
	}
	beforeStop, _ := st.InboxMessages(ctx, coordURI, 50)
	if err := mgr.Stop(ctx, spawned.SessionURI); err != nil {
		t.Fatal(err)
	}
	closed := CloseSubscriptionsForStoppedManagedSession(ctx, st, mgr, spawned.SessionURI)
	if closed != 1 {
		t.Fatalf("expected 1 closed subscription, got %d", closed)
	}
	subAfter, err := st.GetSubscription(ctx, inlineRec.SubscriptionID)
	if err != nil || subAfter.Status != "delivered" {
		t.Fatalf("expected subscription status='delivered' after clean stop, got %+v err=%v", subAfter, err)
	}
	afterStop, _ := st.InboxMessages(ctx, coordURI, 50)
	if len(afterStop) != len(beforeStop) {
		t.Fatalf("expected 0 extra spam notifications when stopping already-completed session (before=%d after=%d)", len(beforeStop), len(afterStop))
	}
}
