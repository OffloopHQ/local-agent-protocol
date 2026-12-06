package mcpserver

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestMCPProactiveFollowUpE2E_ClosedLoopLifecycle(t *testing.T) {
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()
	tmp := t.TempDir()
	isolateMCPTestEnv(t, tmp)
	now := time.Now().UnixMilli()

	workerURI := "lap://antigravity/mcp-proactive-worker"
	coordinatorURI := "lap://antigravity/mcp-proactive-coord"
	transcriptPath := filepath.Join(tmp, "worker-transcript.jsonl")

	// Start worker in an active running turn with an initial focus milestone.
	appendJSONLLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":1,"content":"Implement proactive patrol and run tests"}`)
	appendJSONLLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":2,"status":"RUNNING","tool_calls":[{"name":"update_focus","args":{"focus":"Step 1: Running unit tests"}}]}`)

	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       workerURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "running",
			CapabilitiesJSON: `{"surface":"app","title":"Proactive Worker","transcriptPath":` + jsonString(transcriptPath) + `}`,
			UpdatedAt:        now,
		},
		{
			SessionURI:       coordinatorURI,
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "idle",
			CapabilitiesJSON: `{"surface":"app","title":"Coordinator"}`,
			UpdatedAt:        now,
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Delegate via agent_send and verify followUpHint is returned before any subscription exists.
	sendRes1, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": workerURI,
			"fromUri":    coordinatorURI,
			"mode":       "message",
			"message":    "Implement proactive patrol and run tests",
			"format":     "json",
		},
	})
	if err != nil || sendRes1.IsError {
		t.Fatalf("agent_send(1) failed: err=%v text=%s", err, firstText(t, sendRes1))
	}
	var sendOut1 struct {
		MessageID            string `json:"messageId"`
		ActiveSubscriptionID string `json:"activeSubscriptionId"`
		FollowUpHint         string `json:"followUpHint"`
	}
	if err := json.Unmarshal([]byte(firstText(t, sendRes1)), &sendOut1); err != nil {
		t.Fatalf("unmarshal sendOut1: %v", err)
	}
	if sendOut1.ActiveSubscriptionID != "" {
		t.Fatalf("expected no activeSubscriptionId before subscribing, got %q", sendOut1.ActiveSubscriptionID)
	}
	if !strings.Contains(sendOut1.FollowUpHint, "agent_wait") || !strings.Contains(sendOut1.FollowUpHint, "includeProgress: true") {
		t.Fatalf("expected followUpHint guiding proactive subscription, got %q", sendOut1.FollowUpHint)
	}

	// 2. Subscribe via agent_wait(notifyOnComplete=true, continuous=true, includeProgress=true, progressIntervalMs=120, stallTimeoutMs=250).
	waitRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_wait",
		Arguments: map[string]any{
			"sessionUri":         workerURI,
			"timeoutMs":          120,
			"notifyOnComplete":   true,
			"notifySessionUri":   coordinatorURI,
			"continuous":         true,
			"includeProgress":    true,
			"progressIntervalMs": 120,
			"stallTimeoutMs":     250,
			"format":             "json",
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
	}
	if err := json.Unmarshal([]byte(firstText(t, waitRes)), &wOut); err != nil {
		t.Fatalf("unmarshal wOut: %v", err)
	}
	if wOut.SubscriptionID != "" {
		t.Cleanup(func() {
			_, _ = st.CancelSubscription(context.Background(), wOut.SubscriptionID)
		})
	}
	if !wOut.TimedOut || !wOut.WatchingBackground || !wOut.Continuous || wOut.SubscriptionID == "" {
		t.Fatalf("expected active continuous background watch, got %+v", wOut)
	}

	sub, err := st.GetSubscription(ctx, wOut.SubscriptionID)
	if err != nil {
		t.Fatalf("GetSubscription: %v", err)
	}
	if !sub.IncludeProgress || sub.ProgressIntervalMs != 120 || sub.StallTimeoutMs != 250 {
		t.Fatalf("expected patrol settings persisted on subscription, got includeProgress=%t progressIntervalMs=%d stallTimeoutMs=%d",
			sub.IncludeProgress, sub.ProgressIntervalMs, sub.StallTimeoutMs)
	}

	waitForMsg := func(substr string, timeout time.Duration) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			msgs, _ := st.InboxMessages(ctx, coordinatorURI, 50)
			for _, m := range msgs {
				if strings.Contains(m.Body, substr) {
					return
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		msgs, _ := st.InboxMessages(ctx, coordinatorURI, 50)
		t.Fatalf("timed out waiting for mailbox message containing %q; got %+v", substr, msgs)
	}

	// 3. Observe throttled turn_progress milestone.
	waitForMsg("event=turn_progress", 3*time.Second)

	// 4. Transition worker to blocked via ask_question and observe session_blocked.
	appendJSONLLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":3,"status":"DONE","tool_calls":[{"name":"ask_question","args":{"questions":[{"question":"Proceed with running full test suite?"}]}}]}`)
	waitForMsg("event=session_blocked", 3*time.Second)

	// 5. Unblock with user answer and complete Turn 1 (quiescent checkpoint — incomplete deliverable).
	appendJSONLLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":4,"content":"Yes, proceed."}`)
	appendJSONLLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":5,"status":"DONE","content":"Turn 1 done, 1 test still failing"}`)
	waitForMsg("Turn 1 done, 1 test still failing", 3*time.Second)

	// 6. Inspect & send targeted repair via agent_send — must report activeSubscriptionId instead of followUpHint!
	repairRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": workerURI,
			"fromUri":    coordinatorURI,
			"mode":       "message",
			"message":    "Fix the remaining failing unit test and re-run go test",
			"format":     "json",
		},
	})
	if err != nil || repairRes.IsError {
		t.Fatalf("agent_send(repair) failed: err=%v text=%s", err, firstText(t, repairRes))
	}
	var repairOut struct {
		ActiveSubscriptionID string `json:"activeSubscriptionId"`
		FollowUpHint         string `json:"followUpHint"`
	}
	if err := json.Unmarshal([]byte(firstText(t, repairRes)), &repairOut); err != nil {
		t.Fatalf("unmarshal repairOut: %v", err)
	}
	if repairOut.ActiveSubscriptionID != wOut.SubscriptionID {
		t.Fatalf("expected activeSubscriptionId=%q, got %q (hint=%q)", wOut.SubscriptionID, repairOut.ActiveSubscriptionID, repairOut.FollowUpHint)
	}

	// 7. Simulate Turn 2 completion (passing acceptance) on the same continuous subscription.
	appendJSONLLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":6,"content":"Fix remaining failing test"}`)
	appendJSONLLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":7,"status":"DONE","content":"Turn 2 verified: all tests pass"}`)
	waitForMsg("Turn 2 verified: all tests pass", 3*time.Second)

	// 8. Replay events via agent_wait(action="events") and ack via agent_wait(action="ack").
	evRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_wait",
		Arguments: map[string]any{
			"action":        "events",
			"sessionUri":    workerURI,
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
		t.Fatalf("unmarshal evOut: %v", err)
	}
	if evOut.Count == 0 {
		t.Fatalf("expected lifecycle events for %s, got 0", workerURI)
	}
	lastSeq := evOut.Events[len(evOut.Events)-1].Seq

	ackRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_wait",
		Arguments: map[string]any{
			"action":         "ack",
			"subscriptionId": wOut.SubscriptionID,
			"ackEventSeq":    lastSeq,
			"format":         "json",
		},
	})
	if err != nil || ackRes.IsError {
		t.Fatalf("agent_wait(ack) failed: err=%v text=%s", err, firstText(t, ackRes))
	}

	// 9. Cancel subscription cleanly via agent_wait(action="cancel") and verify Turn 3 produces 0 further notifications.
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

	beforeTurn3, _ := st.InboxMessages(ctx, coordinatorURI, 50)
	appendJSONLLine(t, transcriptPath, `{"type":"USER_INPUT","step_index":8,"content":"Turn 3 after cancel"}`)
	appendJSONLLine(t, transcriptPath, `{"type":"PLANNER_RESPONSE","step_index":9,"status":"DONE","content":"Turn 3 after cancel should never notify"}`)
	time.Sleep(300 * time.Millisecond)

	afterTurn3, _ := st.InboxMessages(ctx, coordinatorURI, 50)
	if len(afterTurn3) != len(beforeTurn3) {
		t.Fatalf("expected 0 further notifications after cancel (had %d, now %d)", len(beforeTurn3), len(afterTurn3))
	}
}
