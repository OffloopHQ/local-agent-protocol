package mcpserver

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func isolateMCPTestEnv(t *testing.T, tmp string) {
	t.Helper()
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-app"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("CLAUDE_SESSION_ID", "")
	t.Setenv("CODEX_THREAD_ID", "")
	t.Setenv("LAP_CALLER_SESSION_URI", "")
}

func appendJSONLLine(t *testing.T, path, line string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	if _, err := f.WriteString(line + "\n"); err != nil {
		_ = f.Close()
		t.Fatalf("write %s: %v", path, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

func TestMCPWatchE2E_ToolSurfaceStaysSevenTools(t *testing.T) {
	cs, _, _ := setupMCPTestClient(t)
	ctx := context.Background()

	listRes, err := cs.ListTools(ctx, &mcp.ListToolsParams{})
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if len(listRes.Tools) != 7 {
		names := make([]string, 0, len(listRes.Tools))
		for _, tool := range listRes.Tools {
			names = append(names, tool.Name)
		}
		t.Fatalf("expected strictly 7 core MCP tools, got %d: %v", len(listRes.Tools), names)
	}
}

func TestMCPWatchE2E_ContinuousSubagentPauseEventsAckAndCancel(t *testing.T) {
	t.Setenv("LAP_HOME", t.TempDir())
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()
	tmp := t.TempDir()
	isolateMCPTestEnv(t, tmp)
	now := time.Now().UnixMilli()

	parentURI := "lap://antigravity/mcp-parent-1629"
	childURI := "lap://antigravity/mcp-child-1629"
	subscriberURI := "lap://antigravity/mcp-app-sub"
	parentTranscript := filepath.Join(tmp, "parent.jsonl")

	appendJSONLLine(t, parentTranscript, `{"type":"USER_INPUT","step_index":1,"content":"Analyze repo"}`)
	appendJSONLLine(t, parentTranscript, `{"type":"PLANNER_RESPONSE","step_index":2,"status":"DONE","content":"Spawning child","tool_calls":[{"name":"invoke_subagent"}]}`)

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       parentURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "idle",
			CapabilitiesJSON: `{"surface":"app","title":"Parent","transcriptPath":` + jsonString(parentTranscript) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI:       childURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "running",
			CapabilitiesJSON: `{"surface":"app","title":"Child","isSubagent":true,"parentUri":` + jsonString(parentURI) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI:       subscriberURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "idle",
			CapabilitiesJSON: `{"surface":"app","title":"App Subscriber"}`,
			UpdatedAt:        now,
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Start continuous background watch over MCP; must timeout (NOT falsely complete while child runs).
	waitRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_wait",
		Arguments: map[string]any{
			"sessionUri":       parentURI,
			"timeoutMs":        120,
			"notifyOnComplete": true,
			"notifySessionUri": subscriberURI,
			"format":           "json",
		},
	})
	if err != nil || waitRes.IsError {
		t.Fatalf("agent_wait failed: err=%v text=%s", err, firstText(t, waitRes))
	}

	var wOut struct {
		TimedOut           bool   `json:"timedOut"`
		WatchingBackground bool   `json:"watchingInBackground"`
		SubscriptionID     string `json:"subscriptionId"`
		Continuous         bool   `json:"continuous"`
		WorkPending        bool   `json:"workPending"`
		EndReason          string `json:"endReason"`
		WakeupCapability   string `json:"wakeupCapability"`
	}
	if err := json.Unmarshal([]byte(firstText(t, waitRes)), &wOut); err != nil {
		t.Fatalf("unmarshal waitOut: %v", err)
	}
	if wOut.SubscriptionID != "" {
		t.Cleanup(func() {
			_, _ = st.CancelSubscription(context.Background(), wOut.SubscriptionID)
		})
	}
	if !wOut.TimedOut || !wOut.WatchingBackground || !wOut.Continuous || wOut.SubscriptionID == "" {
		t.Fatalf("expected active continuous background watch, got %+v", wOut)
	}
	if !wOut.WorkPending || wOut.EndReason != "awaiting_subagents" {
		t.Fatalf("expected workPending=true awaiting_subagents, got %+v", wOut)
	}
	if wOut.WakeupCapability != "none" {
		t.Fatalf("expected Antigravity App wakeupCapability='none', got %q", wOut.WakeupCapability)
	}

	// 2. Finish child and write Turn 2 completion.
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       childURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"app","title":"Child","isSubagent":true,"parentUri":` + jsonString(parentURI) + `}`,
		UpdatedAt:        time.Now().UnixMilli(),
	})
	appendJSONLLine(t, parentTranscript, `{"type":"USER_INPUT","step_index":3,"content":"Finish audit"}`)
	appendJSONLLine(t, parentTranscript, `{"type":"PLANNER_RESPONSE","step_index":4,"status":"DONE","content":"Turn 2 MCP completion"}`)

	deadline := time.Now().Add(3 * time.Second)
	var msgs []store.Message
	for time.Now().Before(deadline) {
		msgs, _ = st.InboxMessages(ctx, subscriberURI, 10)
		if len(msgs) >= 1 {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if len(msgs) != 1 || !strings.Contains(msgs[0].Body, "Turn 2 MCP completion") {
		t.Fatalf("expected Turn 2 notification in mailbox, got %+v", msgs)
	}

	// 3. Inspect subscription status via agent_wait(action="status") — must remain active (continuous).
	statusRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_wait",
		Arguments: map[string]any{
			"action":         "status",
			"subscriptionId": wOut.SubscriptionID,
			"format":         "json",
		},
	})
	if err != nil || statusRes.IsError {
		t.Fatalf("agent_wait(status) failed: err=%v text=%s", err, firstText(t, statusRes))
	}
	var stOut struct {
		Subscription store.WatchSubscription `json:"subscription"`
	}
	if err := json.Unmarshal([]byte(firstText(t, statusRes)), &stOut); err != nil {
		t.Fatal(err)
	}
	if stOut.Subscription.Status != "active" || stOut.Subscription.DeliveryState != "queued_unread" || stOut.Subscription.WakeupTriggered {
		t.Fatalf("expected active continuous sub with queued_unread and wakeupTriggered=false, got %+v", stOut.Subscription)
	}

	// 4. Replay lifecycle events via agent_wait(action="events").
	evRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_wait",
		Arguments: map[string]any{
			"action":        "events",
			"sessionUri":    parentURI,
			"afterEventSeq": 0,
			"format":        "json",
		},
	})
	if err != nil || evRes.IsError {
		t.Fatalf("agent_wait(events) failed: err=%v text=%s", err, firstText(t, evRes))
	}
	var evOut struct {
		Count  int                    `json:"count"`
		Events []store.LifecycleEvent `json:"events"`
	}
	if err := json.Unmarshal([]byte(firstText(t, evRes)), &evOut); err != nil {
		t.Fatal(err)
	}
	if evOut.Count == 0 {
		t.Fatalf("expected lifecycle events for %s, got 0", parentURI)
	}

	// 5. Cancel subscription via agent_wait(action="cancel") and verify Turn 3 produces 0 new notifications.
	cancelRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_wait",
		Arguments: map[string]any{
			"action":         "cancel",
			"subscriptionId": wOut.SubscriptionID,
			"format":         "json",
		},
	})
	if err != nil || cancelRes.IsError {
		t.Fatalf("agent_wait(cancel) failed: err=%v text=%s", err, firstText(t, cancelRes))
	}
	appendJSONLLine(t, parentTranscript, `{"type":"USER_INPUT","step_index":5,"content":"Turn 3 after cancel"}`)
	appendJSONLLine(t, parentTranscript, `{"type":"PLANNER_RESPONSE","step_index":6,"status":"DONE","content":"Turn 3 should not notify"}`)
	time.Sleep(250 * time.Millisecond)
	msgsAfterCancel, _ := st.InboxMessages(ctx, subscriberURI, 10)
	if len(msgsAfterCancel) != 1 {
		t.Fatalf("expected no additional notifications after cancel, got %d", len(msgsAfterCancel))
	}
}

func TestMCPWatchE2E_OrphanRecoveryAndAckViaAgentWait(t *testing.T) {
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()
	tmp := t.TempDir()
	isolateMCPTestEnv(t, tmp)
	now := time.Now().UnixMilli()

	targetURI := "lap://codex/mcp-orphan-target"
	subURI := "lap://claude-code/mcp-orphan-sub"
	rolloutPath := filepath.Join(tmp, "rollout-orphan.jsonl")
	appendJSONLLine(t, rolloutPath, `{"type":"event_msg","payload":{"type":"task_started","turn_id":"T-orph"}}`)
	appendJSONLLine(t, rolloutPath, `{"type":"event_msg","payload":{"type":"task_complete","turn_id":"T-orph","last_agent_message":"Orphan turn done"}}`)

	_ = st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       targetURI,
			Driver:           "codex",
			Ownership:        "attached",
			Status:           "running",
			CapabilitiesJSON: `{"rolloutPath":` + jsonString(rolloutPath) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI: subURI,
			Driver:     "claude-code",
			Ownership:  "observed",
			Status:     "idle",
			UpdatedAt:  now,
		},
	})

	sub, _, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:            "sub-orphan-mcp-1",
		TargetURI:     targetURI,
		SubscriberURI: subURI,
		TurnScope:     "auto",
		WaitUntil:     "quiescent",
		Once:          true,
		WatcherPID:    999999,
		LeaseUntilMs:  now - 5000,
		ExpiresAtMs:   now + 60_000,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Calling agent_wait(action="list") opportunistically reconciles the orphaned subscription!
	listRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_wait",
		Arguments: map[string]any{
			"action":     "list",
			"sessionUri": targetURI,
			"format":     "json",
		},
	})
	if err != nil || listRes.IsError {
		t.Fatalf("agent_wait(list) failed: err=%v text=%s", err, firstText(t, listRes))
	}

	gotSub, err := st.GetSubscription(ctx, sub.ID)
	if err != nil || gotSub.Status != "delivered" {
		t.Fatalf("expected orphaned one-shot sub to be delivered via opportunistic reconcile, got %+v err=%v", gotSub, err)
	}

	// Ack via MCP agent_wait(action="ack").
	ackRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_wait",
		Arguments: map[string]any{
			"action":         "ack",
			"subscriptionId": sub.ID,
			"ackEventSeq":    gotSub.LastEventSeq,
			"format":         "json",
		},
	})
	if err != nil || ackRes.IsError {
		t.Fatalf("agent_wait(ack) failed: err=%v text=%s", err, firstText(t, ackRes))
	}
	ackedSub, err := st.GetSubscription(ctx, sub.ID)
	if err != nil || ackedSub.Status != "acked" {
		t.Fatalf("expected status=acked, got %+v err=%v", ackedSub, err)
	}
}
