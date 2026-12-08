package mcpserver

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestMCPAutoSubscribe_AgentSpawnBackgroundAndFollowUpTurn(t *testing.T) {
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()
	tmp := t.TempDir()
	isolateMCPTestEnv(t, tmp)
	now := time.Now().UnixMilli()

	coordURI := "lap://antigravity/mcp-autosub-coord-1"
	t.Setenv("LAP_CALLER_SESSION_URI", coordURI)
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       coordURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "running",
		CapabilitiesJSON: `{"surface":"app","title":"Coordinator"}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Spawn background mock task WITHOUT calling agent_wait — must auto-subscribe by default!
	spawnRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_spawn",
		Arguments: map[string]any{
			"driver":     "mock",
			"cwd":        tmp,
			"prompt":     "SLEEP:150ms delegated turn one",
			"background": true,
			"format":     "json",
		},
	})
	if err != nil || spawnRes.IsError {
		t.Fatalf("agent_spawn failed: err=%v text=%s", err, firstText(t, spawnRes))
	}
	var spawnOut struct {
		Status             string `json:"status"`
		SessionURI         string `json:"sessionUri"`
		AutoSubscribed     bool   `json:"autoSubscribed"`
		SubscriptionID     string `json:"subscriptionId"`
		SubscriptionStatus string `json:"subscriptionStatus"`
		SubscriptionReused bool   `json:"subscriptionReused"`
		NotifySessionURI   string `json:"notifySessionUri"`
		NotifyDelivery     string `json:"notifyDelivery"`
		DeliveryState      string `json:"deliveryState"`
		NextStep           string `json:"nextStep"`
	}
	if err := json.Unmarshal([]byte(firstText(t, spawnRes)), &spawnOut); err != nil {
		t.Fatalf("unmarshal spawnOut: %v", err)
	}
	if spawnOut.Status != "running" || spawnOut.SessionURI == "" {
		t.Fatalf("expected running background spawn, got %+v", spawnOut)
	}
	if !spawnOut.AutoSubscribed || spawnOut.SubscriptionID == "" || spawnOut.SubscriptionStatus != "active" || spawnOut.SubscriptionReused {
		t.Fatalf("expected active new auto-subscription in launch receipt, got %+v", spawnOut)
	}
	if spawnOut.NotifySessionURI != coordURI || spawnOut.NotifyDelivery == "" || spawnOut.DeliveryState == "" {
		t.Fatalf("expected truthful notifySessionUri/notifyDelivery/deliveryState, got %+v", spawnOut)
	}
	if !strings.Contains(spawnOut.NextStep, "auto-subscribed") {
		t.Fatalf("expected nextStep to explicitly confirm auto-subscription, got %q", spawnOut.NextStep)
	}
	t.Cleanup(func() {
		_, _ = st.CancelSubscription(context.Background(), spawnOut.SubscriptionID)
	})

	waitForInbox := func(substr string, timeout time.Duration) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			msgs, _ := st.InboxMessages(ctx, coordURI, 50)
			for _, m := range msgs {
				if strings.Contains(m.Body, substr) {
					return
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		msgs, _ := st.InboxMessages(ctx, coordURI, 50)
		t.Fatalf("timed out waiting for auto-subscribed notification containing %q; got %+v", substr, msgs)
	}

	// 2. WITHOUT calling agent_wait, coordinator inbox automatically receives Turn 1 completion,
	// and the default task-bound final-only subscription closes cleanly as "delivered"!
	waitForInbox("delegated turn one", 4*time.Second)
	var sub1After *store.WatchSubscription
	subDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(subDeadline) {
		sub1After, err = st.GetSubscription(ctx, spawnOut.SubscriptionID)
		if err == nil && sub1After != nil && sub1After.Status == "delivered" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil || sub1After == nil || sub1After.Status != "delivered" || !sub1After.Once || sub1After.EventFilter != "final,blocker" {
		t.Fatalf("expected task-bound final,blocker subscription closed as delivered, got %+v err=%v", sub1After, err)
	}

	// 3. Follow-up agent_send(mode="turn", background=true) creates a fresh task-bound subscription!
	turn2Res, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": spawnOut.SessionURI,
			"mode":       "turn",
			"message":    "SLEEP:120ms delegated turn two",
			"background": true,
			"format":     "json",
		},
	})
	if err != nil || turn2Res.IsError {
		t.Fatalf("agent_send(turn2) failed: err=%v text=%s", err, firstText(t, turn2Res))
	}
	var turn2Out struct {
		Status             string `json:"status"`
		AutoSubscribed     bool   `json:"autoSubscribed"`
		SubscriptionID     string `json:"subscriptionId"`
		SubscriptionReused bool   `json:"subscriptionReused"`
		Continuous         bool   `json:"continuous"`
		TaskBound          bool   `json:"taskBound"`
		EventFilter        string `json:"eventFilter"`
		NotifySessionURI   string `json:"notifySessionUri"`
	}
	if err := json.Unmarshal([]byte(firstText(t, turn2Res)), &turn2Out); err != nil {
		t.Fatalf("unmarshal turn2Out: %v", err)
	}
	if turn2Out.Status != "running" || !turn2Out.AutoSubscribed || turn2Out.SubscriptionReused || turn2Out.SubscriptionID == "" || turn2Out.SubscriptionID == spawnOut.SubscriptionID || turn2Out.Continuous || !turn2Out.TaskBound || turn2Out.EventFilter != "final,blocker" {
		t.Fatalf("expected fresh task-bound final,blocker subscription on follow-up turn, got %+v", turn2Out)
	}

	// Coordinator automatically receives Turn 2 completion!
	waitForInbox("delegated turn two", 4*time.Second)

	// Verify 2 task-bound delivered subscriptions exist for this target/caller pair.
	subs, err := st.ListSubscriptions(ctx, spawnOut.SessionURI, coordURI, "", 10)
	if err != nil || len(subs) != 2 {
		t.Fatalf("expected 2 task-bound subscriptions (1 per delegated turn), got %+v err=%v", subs, err)
	}

	// 4. Stopping the managed session cleanly leaves both subscriptions "delivered".
	stopRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_stop",
		Arguments: map[string]any{
			"sessionUri": spawnOut.SessionURI,
			"format":     "json",
		},
	})
	if err != nil || stopRes.IsError {
		t.Fatalf("agent_stop failed: err=%v text=%s", err, firstText(t, stopRes))
	}
	subAfterStop, err := st.GetSubscription(ctx, turn2Out.SubscriptionID)
	if err != nil || subAfterStop.Status != "delivered" {
		t.Fatalf("expected subscription cleanly closed ('delivered') after agent_stop, got %+v err=%v", subAfterStop, err)
	}
}

func TestMCPAutoSubscribe_SyncInlineNoDuplicateAndMarkdownReceipt(t *testing.T) {
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()
	tmp := t.TempDir()
	isolateMCPTestEnv(t, tmp)
	now := time.Now().UnixMilli()

	coordURI := "lap://claude-code/mcp-autosub-inline"
	t.Setenv("LAP_CALLER_SESSION_URI", coordURI)
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       coordURI,
		Driver:           "claude-code",
		Ownership:        "observed",
		Status:           "running",
		CapabilitiesJSON: `{"surface":"cli"}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatal(err)
	}

	// Synchronous completion within waitSec: Markdown receipt explicitly states Auto-Subscribed.
	mdRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_spawn",
		Arguments: map[string]any{
			"driver": "mock",
			"cwd":    tmp,
			"prompt": "fast sync result",
			"format": "markdown",
		},
	})
	if err != nil || mdRes.IsError {
		t.Fatalf("agent_spawn(md) failed: err=%v text=%s", err, firstText(t, mdRes))
	}
	mdText := firstText(t, mdRes)
	if !strings.Contains(mdText, "**Auto-Subscribed:** yes") || !strings.Contains(mdText, "sub-") {
		t.Fatalf("expected Markdown launch receipt to explicitly confirm Auto-Subscribed with sub- ID, got:\n%s", mdText)
	}

	// Default task-bound inline completion records a "delivered" subscription immediately (0 lingering active watchers).
	subs, _ := st.ListSubscriptions(ctx, "", coordURI, "", 10)
	if len(subs) != 1 || subs[0].Status != "delivered" || !subs[0].Once || subs[0].EventFilter != "final,blocker" {
		t.Fatalf("expected 1 delivered task-bound final,blocker subscription, got %+v", subs)
	}

	// Wait briefly to confirm Turn 1 (already returned inline) does NOT fire a duplicate notification.
	time.Sleep(350 * time.Millisecond)
	msgs, _ := st.InboxMessages(ctx, coordURI, 20)
	if len(msgs) != 0 {
		t.Fatalf("expected 0 duplicate notifications for inline-completed turn, got %+v", msgs)
	}

	// Follow-up async turn on the same session arms a new task-bound subscription and DOES deliver automatically!
	turn2Res, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": subs[0].TargetURI,
			"mode":       "turn",
			"message":    "SLEEP:100ms async followup after inline",
			"background": true,
			"format":     "json",
		},
	})
	if err != nil || turn2Res.IsError {
		t.Fatalf("agent_send(followup) failed: err=%v text=%s", err, firstText(t, turn2Res))
	}
	deadline := time.Now().Add(4 * time.Second)
	found := false
	for time.Now().Before(deadline) {
		msgs, _ = st.InboxMessages(ctx, coordURI, 20)
		for _, m := range msgs {
			if strings.Contains(m.Body, "async followup after inline") {
				found = true
				break
			}
		}
		if found {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !found {
		t.Fatalf("expected follow-up async turn to deliver automatically via reused subscription, got %+v", msgs)
	}
}

func TestMCPAutoSubscribe_OptOutAndOrdinaryMessageNeverAutoSubscribes(t *testing.T) {
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()
	tmp := t.TempDir()
	isolateMCPTestEnv(t, tmp)
	now := time.Now().UnixMilli()

	coordURI := "lap://antigravity/mcp-autosub-optout"
	t.Setenv("LAP_CALLER_SESSION_URI", coordURI)
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       coordURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "running",
		CapabilitiesJSON: `{"surface":"app"}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Explicit opt-out on agent_spawn creates zero subscriptions.
	spawnRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_spawn",
		Arguments: map[string]any{
			"driver":        "mock",
			"cwd":           tmp,
			"prompt":        "SLEEP:100ms opt out spawn",
			"background":    true,
			"autoSubscribe": false,
			"format":        "json",
		},
	})
	if err != nil || spawnRes.IsError {
		t.Fatalf("agent_spawn(opt-out) failed: err=%v text=%s", err, firstText(t, spawnRes))
	}
	var optOut struct {
		SessionURI            string `json:"sessionUri"`
		AutoSubscribed        bool   `json:"autoSubscribed"`
		AutoSubscribeOptedOut bool   `json:"autoSubscribeOptedOut"`
		SubscriptionStatus    string `json:"subscriptionStatus"`
		SubscriptionID        string `json:"subscriptionId"`
	}
	if err := json.Unmarshal([]byte(firstText(t, spawnRes)), &optOut); err != nil {
		t.Fatal(err)
	}
	if optOut.AutoSubscribed || !optOut.AutoSubscribeOptedOut || optOut.SubscriptionStatus != "opted_out" || optOut.SubscriptionID != "" {
		t.Fatalf("unexpected opt-out receipt: %+v", optOut)
	}

	// 2. Ordinary agent_send(mode="message") tracks delivery/read state ONLY and never auto-subscribes.
	msgRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": optOut.SessionURI,
			"fromUri":    coordURI,
			"mode":       "message",
			"message":    "ordinary peer message should never auto-subscribe",
			"format":     "json",
		},
	})
	if err != nil || msgRes.IsError {
		t.Fatalf("agent_send(message) failed: err=%v text=%s", err, firstText(t, msgRes))
	}
	var msgOut struct {
		MessageID            string `json:"messageId"`
		ActiveSubscriptionID string `json:"activeSubscriptionId"`
		RecipientRead        bool   `json:"recipientRead"`
	}
	if err := json.Unmarshal([]byte(firstText(t, msgRes)), &msgOut); err != nil {
		t.Fatal(err)
	}
	if msgOut.MessageID == "" || msgOut.ActiveSubscriptionID != "" || msgOut.RecipientRead {
		t.Fatalf("unexpected ordinary message receipt: %+v", msgOut)
	}

	subs, _ := st.ListSubscriptions(ctx, optOut.SessionURI, "", "", 10)
	if len(subs) != 0 {
		t.Fatalf("expected 0 subscriptions after opt-out spawn + ordinary message, got %+v", subs)
	}
}
