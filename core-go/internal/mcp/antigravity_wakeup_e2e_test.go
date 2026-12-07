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

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/engine"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// TestMCPAntigravityWakeupE2E reproduces the exact scenario reported on
// lap://antigravity/74626602-c3f7-47bb-8e45-fed2932d7359 and verifies the
// 3-tuple (deliveryActual, wakeupTriggered, recipientRead) across:
//   - App without Sidecar (honest queued_mailbox fallback)
//   - App with live user-enabled Sidecar (antigravity_sidecar_push, wakeupTriggered=true, recipientRead=false)
//   - IDE with live App Sidecar (remains queued_mailbox, IDE unsupported boundary)
//   - Watch notification delivery (DeliverWatchNotificationForSub -> antigravity_sidecar_push)
//   - Explicit agent_send(mode="ack") transitioning delivered_unacked -> read_acked (recipientRead=true)
func TestMCPAntigravityWakeupE2E(t *testing.T) {
	cs, st, tmp := setupMCPTestClient(t)
	ctx := context.Background()

	sockDir, err := os.MkdirTemp("", "lap-agy-mcp-*")
	if err != nil {
		t.Fatalf("mkdirtemp sock: %v", err)
	}
	defer func() { _ = os.RemoveAll(sockDir) }()
	sockPath := filepath.Join(sockDir, "bridge.sock")

	mockBin := filepath.Join(tmp, "mock-agentapi")
	if err := os.WriteFile(mockBin, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write mock agentapi: %v", err)
	}
	t.Setenv("LAP_ANTIGRAVITY_BRIDGE_SOCK", sockPath)
	t.Setenv("LAP_AGENTAPI_BIN", mockBin)

	now := time.Now().UnixMilli()
	appURI := "lap://antigravity/74626602-c3f7-47bb-8e45-fed2932d7359"
	ideURI := "lap://antigravity/ide-74626602-boundary"
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       appURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		Cwd:              "/workspace/lap",
		CapabilitiesJSON: `{"surface":"app"}`,
		UpdatedAt:        now,
	})
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       ideURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		Cwd:              "/workspace/lap",
		CapabilitiesJSON: `{"surface":"ide"}`,
		UpdatedAt:        now,
	})

	// 1. Without Sidecar: honest queued_mailbox / wakeupTriggered=false / recipientRead=false.
	sendBefore, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": appURI,
			"fromUri":    "lap://codex/01a24f79-07b9-7171-8bd5-b5e66618d9cd",
			"message":    "Check indexing lifecycle (before sidecar)",
			"format":     "json",
		},
	})
	if err != nil || sendBefore.IsError {
		t.Fatalf("agent_send before sidecar failed: err=%v res=%+v", err, sendBefore)
	}
	var resBefore map[string]any
	if err := json.Unmarshal([]byte(firstText(t, sendBefore)), &resBefore); err != nil {
		t.Fatalf("unmarshal sendBefore: %v", err)
	}
	if resBefore["deliveryActual"] != "queued_mailbox" || resBefore["wakeupTriggered"] != false || resBefore["recipientRead"] != false {
		t.Fatalf("unexpected before-sidecar receipt: %+v", resBefore)
	}
	if note, _ := resBefore["deliveryNote"].(string); !strings.Contains(note, "LAP Peer Wakeup Bridge") {
		t.Fatalf("expected opt-in sidecar hint in App deliveryNote, got %q", note)
	}

	// 2. Start live Antigravity App Sidecar bridge.
	sidecarCtx, cancelSidecar := context.WithCancel(ctx)
	defer cancelSidecar()
	go func() {
		_ = runtime.ServeAntigravitySidecar(sidecarCtx)
	}()
	deadline := time.Now().Add(3 * time.Second)
	for !runtime.IsAntigravitySidecarAlive(ctx) && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	if !runtime.IsAntigravitySidecarAlive(ctx) {
		t.Fatalf("sidecar did not start")
	}

	// 3. Send to App session via MCP agent_send -> antigravity_sidecar_push, wakeupTriggered=true, recipientRead=false.
	sendAfter, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": appURI,
			"fromUri":    "lap://codex/01a24f79-07b9-7171-8bd5-b5e66618d9cd",
			"message":    "Wake Antigravity App session via Sidecar",
			"format":     "json",
		},
	})
	if err != nil || sendAfter.IsError {
		t.Fatalf("agent_send with sidecar failed: err=%v res=%+v", err, sendAfter)
	}
	var resAfter map[string]any
	if err := json.Unmarshal([]byte(firstText(t, sendAfter)), &resAfter); err != nil {
		t.Fatalf("unmarshal sendAfter: %v", err)
	}
	if resAfter["deliveryActual"] != "antigravity_sidecar_push" || resAfter["wakeupTriggered"] != true || resAfter["recipientRead"] != false {
		t.Fatalf("expected antigravity_sidecar_push/wakeupTriggered=true/recipientRead=false, got %+v", resAfter)
	}
	if resAfter["wakeupCapability"] != "antigravity_sidecar_push" {
		t.Fatalf("expected wakeupCapability=antigravity_sidecar_push, got %+v", resAfter)
	}
	pushedMsgID, _ := resAfter["messageId"].(string)

	// 4. Inspect inbox via session_read(view="inbox"): delivered_unacked, wakeupDelivered=true, recipientRead=false.
	inboxRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "session_read",
		Arguments: map[string]any{
			"sessionUri": appURI,
			"view":       "inbox",
			"messageId":  pushedMsgID,
			"format":     "json",
		},
	})
	if err != nil || inboxRes.IsError {
		t.Fatalf("session_read inbox failed: err=%v res=%+v", err, inboxRes)
	}
	var inboxPayload struct {
		Messages []struct {
			ID              string `json:"id"`
			State           string `json:"state"`
			WakeupDelivered bool   `json:"wakeupDelivered"`
			RecipientRead   bool   `json:"recipientRead"`
		} `json:"messages"`
	}
	if err := json.Unmarshal([]byte(firstText(t, inboxRes)), &inboxPayload); err != nil {
		t.Fatalf("unmarshal inboxPayload: %v", err)
	}
	if len(inboxPayload.Messages) != 1 || inboxPayload.Messages[0].State != "delivered_unacked" || !inboxPayload.Messages[0].WakeupDelivered || inboxPayload.Messages[0].RecipientRead {
		t.Fatalf("expected delivered_unacked/wakeupDelivered=true/recipientRead=false, got %+v", inboxPayload.Messages)
	}

	// 5. Watch notification delivery to App session also uses antigravity_sidecar_push.
	watchMgr := runtime.NewManager(st)
	defer watchMgr.CloseAll(context.Background())
	watchRep, err := engine.DeliverWatchNotificationForSub(ctx, st, watchMgr, &engine.WatchResult{
		Session:           store.SessionSummary{SessionURI: "lap://codex/target-1", Status: "idle"},
		ObservedTurnID:    "T1",
		TurnSeq:           1,
		TurnStatus:        "completed",
		EndReason:         "completed",
		EvidenceFreshness: "fresh",
		LatestOutput:      "Completed",
	}, appURI, nil, 1)
	if err != nil {
		t.Fatalf("DeliverWatchNotificationForSub: %v", err)
	}
	if watchRep.DeliveryChannel != "antigravity_sidecar_push" || watchRep.DeliveryState != "transport_delivered" || !watchRep.WakeupTriggered {
		t.Fatalf("expected watch delivery via antigravity_sidecar_push, got %+v", watchRep)
	}

	// 6. IDE session MUST remain queued_mailbox even while App Sidecar is alive.
	sendIDE, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": ideURI,
			"fromUri":    "lap://codex/01a24f79-07b9-7171-8bd5-b5e66618d9cd",
			"message":    "Message to Antigravity IDE",
			"format":     "json",
		},
	})
	if err != nil || sendIDE.IsError {
		t.Fatalf("agent_send IDE failed: err=%v res=%+v", err, sendIDE)
	}
	var resIDE map[string]any
	if err := json.Unmarshal([]byte(firstText(t, sendIDE)), &resIDE); err != nil {
		t.Fatalf("unmarshal sendIDE: %v", err)
	}
	if resIDE["deliveryActual"] != "queued_mailbox" || resIDE["wakeupTriggered"] != false || resIDE["recipientRead"] != false {
		t.Fatalf("expected IDE queued_mailbox/wakeupTriggered=false/recipientRead=false, got %+v", resIDE)
	}
	if note, _ := resIDE["deliveryNote"].(string); !strings.Contains(note, "Antigravity IDE does not support Sidecars") {
		t.Fatalf("expected explicit IDE boundary in deliveryNote, got %q", note)
	}

	// 7. Explicit ack transitions delivered_unacked -> read_acked (recipientRead=true).
	ackRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": appURI,
			"mode":       "ack",
			"messageIds": []string{pushedMsgID},
			"format":     "json",
		},
	})
	if err != nil || ackRes.IsError {
		t.Fatalf("agent_send ack failed: err=%v res=%+v", err, ackRes)
	}
	inboxAfterAck, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "session_read",
		Arguments: map[string]any{
			"sessionUri":   appURI,
			"view":         "inbox",
			"messageId":    pushedMsgID,
			"includeAcked": true,
			"format":       "json",
		},
	})
	if err != nil || inboxAfterAck.IsError {
		t.Fatalf("session_read inbox after ack failed: err=%v res=%+v", err, inboxAfterAck)
	}
	if err := json.Unmarshal([]byte(firstText(t, inboxAfterAck)), &inboxPayload); err != nil {
		t.Fatalf("unmarshal inboxAfterAck: %v", err)
	}
	if len(inboxPayload.Messages) != 1 || inboxPayload.Messages[0].State != "read_acked" || !inboxPayload.Messages[0].RecipientRead {
		t.Fatalf("expected read_acked/recipientRead=true after explicit ack, got %+v", inboxPayload.Messages)
	}
}
