package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestAntigravityHooksLifecycle(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("LAP_HOME", tmp)
	ctx := context.Background()

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()

	convID := "74626602-c3f7-47bb-8e45-fed2932d7359"
	uri := "lap://antigravity/" + convID
	now := time.Now().UnixMilli()

	// Seed observed App session with custom capability field to ensure hooks preserve it.
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       uri,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		Cwd:              "/workspace/lap",
		CapabilitiesJSON: `{"surface":"app","customTag":"keep-me"}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatalf("upsert session: %v", err)
	}

	// Queue one unread peer message.
	msgID := "msg-agy-hook-1"
	if err := st.SendMessage(ctx, &store.Message{
		ID:        msgID,
		FromURI:   "lap://codex/coord-1",
		ToURI:     uri,
		Body:      "Please verify indexing lifecycle fix.",
		CreatedAt: now,
	}); err != nil {
		t.Fatalf("send message: %v", err)
	}

	// 1. PreInvocation injects undelivered mail via injectSteps and sets delivered_at ONLY (never acked_at!).
	var preOut bytes.Buffer
	preIn := strings.NewReader(`{
		"conversationId": "` + convID + `",
		"hookEventName": "PreInvocation",
		"transcriptPath": "/Users/dev/.gemini/antigravity/brain/` + convID + `/.system_generated/logs/transcript.jsonl",
		"workspacePaths": ["/workspace/lap"]
	}`)
	if err := HandleHookCheckWithEvent(ctx, st, "PreInvocation", preIn, &preOut); err != nil {
		t.Fatalf("PreInvocation hook failed: %v", err)
	}
	var preResp struct {
		InjectSteps []struct {
			SystemMessage struct {
				SystemMessage string `json:"systemMessage"`
			} `json:"systemMessage"`
		} `json:"injectSteps"`
	}
	if err := json.Unmarshal(preOut.Bytes(), &preResp); err != nil {
		t.Fatalf("unmarshal PreInvocation response (%q): %v", preOut.String(), err)
	}
	if len(preResp.InjectSteps) != 1 || !strings.Contains(preResp.InjectSteps[0].SystemMessage.SystemMessage, "Please verify indexing lifecycle fix.") {
		t.Fatalf("expected injectSteps with message body, got %s", preOut.String())
	}

	// Verify delivered_unacked (delivered_at != nil, acked_at == nil -> recipientRead=false).
	msgs, err := st.ListMessages(ctx, uri, true, msgID, 1)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("list message: %+v err=%v", msgs, err)
	}
	if msgs[0].DeliveredAt == nil {
		t.Fatalf("expected delivered_at to be set after PreInvocation")
	}
	if msgs[0].AckedAt != nil {
		t.Fatalf("expected acked_at to remain nil (recipientRead=false), got %v", *msgs[0].AckedAt)
	}

	// Verify session capabilities preserved customTag and added hookAttached=true + wakeupCapability=antigravity_hook_next_turn.
	sess, err := st.GetSession(ctx, uri)
	if err != nil || sess == nil {
		t.Fatalf("get session: %v", err)
	}
	if !strings.Contains(sess.CapabilitiesJSON, `"customTag":"keep-me"`) || !strings.Contains(sess.CapabilitiesJSON, `"hookAttached":true`) {
		t.Fatalf("expected preserved capabilities with hookAttached=true, got %s", sess.CapabilitiesJSON)
	}
	sum := store.SummarizeSession(*sess)
	if sum.WakeupCapability != "antigravity_hook_next_turn" || sum.CanWakeFromIdle {
		t.Fatalf("expected antigravity_hook_next_turn & canWakeFromIdle=false, got cap=%q canWake=%v", sum.WakeupCapability, sum.CanWakeFromIdle)
	}

	// 2. Second PreInvocation is idempotent (no duplicate injection because delivered_at is already set).
	var preOut2 bytes.Buffer
	if err := HandleHookCheckWithEvent(ctx, st, "PreInvocation", strings.NewReader(`{"conversationId":"`+convID+`","hookEventName":"PreInvocation"}`), &preOut2); err != nil {
		t.Fatalf("second PreInvocation hook failed: %v", err)
	}
	if strings.TrimSpace(preOut2.String()) != "{}" {
		t.Fatalf("expected empty JSON {} on second PreInvocation, got %q", preOut2.String())
	}

	// 3. Queue a second message and test Stop hook decisions.
	msgID2 := "msg-agy-hook-2"
	if err := st.SendMessage(ctx, &store.Message{
		ID:        msgID2,
		FromURI:   "lap://codex/coord-1",
		ToURI:     uri,
		Body:      "Follow-up before going idle.",
		CreatedAt: now + 1000,
	}); err != nil {
		t.Fatalf("send second message: %v", err)
	}

	// 3a. Stop with continuationActive=true -> MUST return allow without consuming msgID2 (loop prevention).
	var stopLoopOut bytes.Buffer
	if err := HandleHookCheckWithEvent(ctx, st, "Stop", strings.NewReader(`{"conversationId":"`+convID+`","hookEventName":"Stop","terminationReason":"NO_TOOL_CALL","continuationActive":true}`), &stopLoopOut); err != nil {
		t.Fatalf("Stop (continuationActive=true) failed: %v", err)
	}
	if !strings.Contains(stopLoopOut.String(), `"decision":"allow"`) {
		t.Fatalf("expected decision=allow when continuationActive=true, got %s", stopLoopOut.String())
	}
	m2, _ := st.ListMessages(ctx, uri, true, msgID2, 1)
	if len(m2) != 1 || m2[0].DeliveredAt != nil || m2[0].AckedAt != nil {
		t.Fatalf("expected msgID2 to stay untouched when continuationActive=true, got %+v", m2)
	}

	// 3b. Stop with terminationReason=USER_CANCELED -> MUST return allow without consuming msgID2.
	var stopCancelOut bytes.Buffer
	if err := HandleHookCheckWithEvent(ctx, st, "Stop", strings.NewReader(`{"conversationId":"`+convID+`","hookEventName":"Stop","terminationReason":"USER_CANCELED","continuationActive":false}`), &stopCancelOut); err != nil {
		t.Fatalf("Stop (USER_CANCELED) failed: %v", err)
	}
	if !strings.Contains(stopCancelOut.String(), `"decision":"allow"`) {
		t.Fatalf("expected decision=allow on USER_CANCELED, got %s", stopCancelOut.String())
	}

	// 3c. Stop with NO_TOOL_CALL & continuationActive=false -> returns decision=continue and marks delivered_at only.
	var stopContOut bytes.Buffer
	if err := HandleHookCheckWithEvent(ctx, st, "Stop", strings.NewReader(`{"conversationId":"`+convID+`","hookEventName":"Stop","terminationReason":"NO_TOOL_CALL","continuationActive":false}`), &stopContOut); err != nil {
		t.Fatalf("Stop (NO_TOOL_CALL) failed: %v", err)
	}
	if !strings.Contains(stopContOut.String(), `"decision":"continue"`) || !strings.Contains(stopContOut.String(), "Follow-up before going idle.") {
		t.Fatalf("expected decision=continue with msgID2 body, got %s", stopContOut.String())
	}
	m2, _ = st.ListMessages(ctx, uri, true, msgID2, 1)
	if len(m2) != 1 || m2[0].DeliveredAt == nil || m2[0].AckedAt != nil {
		t.Fatalf("expected msgID2 delivered_unacked (delivered_at!=nil, acked_at==nil), got %+v", m2)
	}

	// 4. Explicit AckMessages transitions messages to read_acked.
	acked, err := st.AckMessages(ctx, []string{msgID, msgID2})
	if err != nil || acked != 2 {
		t.Fatalf("expected acked=2, got %d err=%v", acked, err)
	}
	m1, _ := st.ListMessages(ctx, uri, true, msgID, 1)
	if len(m1) != 1 || m1[0].AckedAt == nil {
		t.Fatalf("expected msgID read_acked after AckMessages, got %+v", m1)
	}
}

func TestAntigravitySidecarBridgePushAndFallback(t *testing.T) {
	tmp := t.TempDir()
	sockDir, err := os.MkdirTemp("", "lap-agy-*")
	if err != nil {
		t.Fatalf("mkdirtemp sock: %v", err)
	}
	defer func() { _ = os.RemoveAll(sockDir) }()

	sockPath := filepath.Join(sockDir, "bridge.sock")
	logPath := filepath.Join(tmp, "agentapi.log")
	mockBin := filepath.Join(tmp, "mock-agentapi")
	script := "#!/bin/sh\n" +
		"echo \"$@\" >> \"" + logPath + "\"\n" +
		"if [ \"$MOCK_AGENTAPI_FAIL\" = \"1\" ]; then\n" +
		"  echo \"conversation unavailable\" >&2\n" +
		"  exit 1\n" +
		"fi\n" +
		"exit 0\n"
	if err := os.WriteFile(mockBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock agentapi: %v", err)
	}

	t.Setenv("LAP_ANTIGRAVITY_BRIDGE_SOCK", sockPath)
	t.Setenv("LAP_AGENTAPI_BIN", mockBin)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer func() { _ = st.Close() }()
	mgr := NewManager(st)
	defer mgr.CloseAll(context.Background())

	now := time.Now().UnixMilli()
	appURI := "lap://antigravity/74626602-c3f7-47bb-8e45-fed2932d7359"
	ideURI := "lap://antigravity/ide-session-1111"
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       appURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"app"}`,
		UpdatedAt:        now,
	})
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       ideURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"ide"}`,
		UpdatedAt:        now,
	})

	// Before sidecar starts: IsAntigravitySidecarAlive=false, delivery falls back to queued_mailbox.
	if IsAntigravitySidecarAlive(ctx) {
		t.Fatalf("expected sidecar not alive before start")
	}
	preRes, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://codex/coord-1",
		ToURI:    appURI,
		Body:     "before sidecar",
		Delivery: "auto",
	})
	if err != nil {
		t.Fatalf("RouteMessage before sidecar: %v", err)
	}
	if preRes.DeliveryActual != "queued_mailbox" || preRes.WakeupTriggered || preRes.RecipientRead {
		t.Fatalf("expected queued_mailbox/wakeup=false/read=false before sidecar, got %+v", preRes)
	}

	// Start live sidecar bridge on 0600 UDS.
	sidecarCtx, cancelSidecar := context.WithCancel(ctx)
	sidecarDone := make(chan error, 1)
	go func() {
		sidecarDone <- ServeAntigravitySidecar(sidecarCtx)
	}()
	deadline := time.Now().Add(3 * time.Second)
	for !IsAntigravitySidecarAlive(ctx) && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}
	if !IsAntigravitySidecarAlive(ctx) {
		t.Fatalf("sidecar did not become alive at %s", sockPath)
	}

	// Check capability summary: App -> antigravity_sidecar_push (canWakeFromIdle=true); IDE -> none (canWakeFromIdle=false).
	appSess, _ := st.GetSession(ctx, appURI)
	appSum := store.SummarizeSession(*appSess)
	if appSum.MessageDelivery != "live_push" || appSum.WakeupCapability != "antigravity_sidecar_push" || !appSum.CanWakeFromIdle {
		t.Fatalf("expected live_push/antigravity_sidecar_push/canWakeFromIdle=true for App, got %+v", appSum)
	}
	ideSess, _ := st.GetSession(ctx, ideURI)
	ideSum := store.SummarizeSession(*ideSess)
	if ideSum.MessageDelivery != "mailbox_queue" || ideSum.WakeupCapability != "none" || ideSum.CanWakeFromIdle {
		t.Fatalf("expected mailbox_queue/none/canWakeFromIdle=false for IDE, got %+v", ideSum)
	}

	// 1. App session auto delivery -> antigravity_sidecar_push, wakeupTriggered=true, recipientRead=false.
	pushRes, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://codex/coord-1",
		ToURI:    appURI,
		Body:     "wake app session now",
		Delivery: "auto",
	})
	if err != nil {
		t.Fatalf("RouteMessage sidecar push: %v", err)
	}
	if pushRes.DeliveryActual != "antigravity_sidecar_push" || !pushRes.WakeupTriggered || pushRes.RecipientRead {
		t.Fatalf("expected antigravity_sidecar_push/wakeup=true/read=false, got %+v", pushRes)
	}
	logBytes, err := os.ReadFile(logPath)
	if err != nil || !strings.Contains(string(logBytes), "send-message 74626602-c3f7-47bb-8e45-fed2932d7359") {
		t.Fatalf("expected mock agentapi invocation in log, got %q err=%v", string(logBytes), err)
	}
	pushedMsgs, _ := st.ListMessages(ctx, appURI, true, pushRes.MessageID, 1)
	if len(pushedMsgs) != 1 || pushedMsgs[0].DeliveredAt == nil || pushedMsgs[0].AckedAt != nil {
		t.Fatalf("expected pushed message delivered_unacked (delivered_at!=nil, acked_at==nil), got %+v", pushedMsgs)
	}

	// 2. Explicit delivery="queue" MUST bypass sidecar and stay queued_mailbox.
	qRes, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://codex/coord-1",
		ToURI:    appURI,
		Body:     "queue only please",
		Delivery: "queue",
	})
	if err != nil {
		t.Fatalf("RouteMessage queue: %v", err)
	}
	if qRes.DeliveryActual != "queued_mailbox" || qRes.WakeupTriggered || qRes.RecipientRead {
		t.Fatalf("expected queued_mailbox/wakeup=false/read=false for delivery=queue, got %+v", qRes)
	}

	// 3. IDE session MUST NOT use App Sidecar.
	ideRes, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://codex/coord-1",
		ToURI:    ideURI,
		Body:     "message to ide",
		Delivery: "auto",
	})
	if err != nil {
		t.Fatalf("RouteMessage IDE: %v", err)
	}
	if ideRes.DeliveryActual != "queued_mailbox" || ideRes.WakeupTriggered || ideRes.RecipientRead {
		t.Fatalf("expected IDE to stay queued_mailbox/wakeup=false/read=false, got %+v", ideRes)
	}

	// 4. Fail-closed fallback when agentapi exits non-zero.
	t.Setenv("MOCK_AGENTAPI_FAIL", "1")
	failRes, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://codex/coord-1",
		ToURI:    appURI,
		Body:     "should fail closed to mailbox",
		Delivery: "auto",
	})
	if err != nil {
		t.Fatalf("RouteMessage fail-closed: %v", err)
	}
	if failRes.DeliveryActual != "queued_mailbox" || failRes.WakeupTriggered || failRes.RecipientRead || failRes.DeliveryWarning == "" {
		t.Fatalf("expected fail-closed queued_mailbox with warning, got %+v", failRes)
	}

	// Stop sidecar cleanly and verify socket is removed.
	cancelSidecar()
	select {
	case <-sidecarDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("sidecar did not exit on cancel")
	}
	if IsAntigravitySidecarAlive(ctx) {
		t.Fatalf("expected sidecar not alive after stop")
	}
}
