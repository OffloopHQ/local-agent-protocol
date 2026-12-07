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

	// 2. WITHOUT calling agent_wait, coordinator inbox automatically receives Turn 1 completion!
	waitForInbox("delegated turn one", 4*time.Second)

	// 3. Follow-up agent_send(mode="turn", background=true) reuses the exact single-owner subscription!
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
		NotifySessionURI   string `json:"notifySessionUri"`
	}
	if err := json.Unmarshal([]byte(firstText(t, turn2Res)), &turn2Out); err != nil {
		t.Fatalf("unmarshal turn2Out: %v", err)
	}
	if turn2Out.Status != "running" || !turn2Out.AutoSubscribed || !turn2Out.SubscriptionReused || turn2Out.SubscriptionID != spawnOut.SubscriptionID {
		t.Fatalf("expected single-owner reuse of %q on follow-up turn, got %+v", spawnOut.SubscriptionID, turn2Out)
	}

	// Coordinator automatically receives Turn 2 completion!
	waitForInbox("delegated turn two", 4*time.Second)

	// Verify only 1 subscription exists for this target/caller pair.
	subs, err := st.ListSubscriptions(ctx, spawnOut.SessionURI, coordURI, "", 10)
	if err != nil || len(subs) != 1 {
		t.Fatalf("expected exactly 1 deduplicated subscription, got %+v err=%v", subs, err)
	}

	// 4. Stopping the managed session cleanly closes the active subscription.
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
	subAfterStop, err := st.GetSubscription(ctx, spawnOut.SubscriptionID)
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

	subs, _ := st.ListSubscriptions(ctx, "", coordURI, "active", 10)
	if len(subs) != 1 {
		t.Fatalf("expected 1 active subscription, got %d", len(subs))
	}
	t.Cleanup(func() {
		_, _ = st.CancelSubscription(context.Background(), subs[0].ID)
	})

	// Wait briefly to confirm Turn 1 (already returned inline) does NOT fire a duplicate notification.
	time.Sleep(350 * time.Millisecond)
	msgs, _ := st.InboxMessages(ctx, coordURI, 20)
	if len(msgs) != 0 {
		t.Fatalf("expected 0 duplicate notifications for inline-completed turn, got %+v", msgs)
	}

	// Follow-up async turn on the same session reuses the subscription and DOES deliver automatically!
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
