package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestMCPPhase2ZeroConfigListBatchReadSearchSpawnWaitAndWorkflow(t *testing.T) {
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()

	now := time.Now()
	// Seed 1 active running session (older timestamp) + 2 newer stopped sessions.
	if err := st.UpsertSessionsBatch(ctx, []*store.Session{
		{
			SessionURI:       "lap://codex/active-pinned",
			Driver:           "codex",
			Ownership:        "attached",
			Status:           "running",
			PID:              os.Getpid(),
			Cwd:              "/work/core",
			CapabilitiesJSON: `{"title":"Live active work"}`,
			UpdatedAt:        now.Add(-2 * time.Hour).UnixMilli(),
		},
		{
			SessionURI:       "lap://antigravity/hist-1",
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "stopped",
			Cwd:              "/work/lap",
			CapabilitiesJSON: `{"title":"Fix lap/agents_list crash"}`,
			UpdatedAt:        now.Add(-10 * time.Minute).UnixMilli(),
		},
		{
			SessionURI:       "lap://claude-code/hist-2",
			Driver:           "claude-code",
			Ownership:        "observed",
			Status:           "stopped",
			Cwd:              "/work/auth",
			CapabilitiesJSON: `{"title":"Auth-fix server.go:350"}`,
			UpdatedAt:        now.Add(-5 * time.Minute).UnixMilli(),
		},
	}); err != nil {
		t.Fatalf("seed sessions: %v", err)
	}

	// 1. Zero-arg agents_list({}) pins active session first AND includes recent historical sessions.
	zeroRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "agents_list",
		Arguments: map[string]any{"noSync": true, "format": "json"},
	})
	if err != nil || zeroRes.IsError {
		t.Fatalf("zero-arg agents_list failed: err=%v res=%+v", err, zeroRes)
	}
	var listParsed struct {
		Sessions []store.SessionSummary `json:"sessions"`
	}
	if err := json.Unmarshal([]byte(firstText(t, zeroRes)), &listParsed); err != nil {
		t.Fatalf("unmarshal zero-arg list: %v", err)
	}
	if len(listParsed.Sessions) != 3 {
		t.Fatalf("expected 3 sessions (1 active + 2 historical), got %d", len(listParsed.Sessions))
	}
	if listParsed.Sessions[0].SessionURI != "lap://codex/active-pinned" {
		t.Fatalf("expected running session pinned first, got %s", listParsed.Sessions[0].SessionURI)
	}

	// activeOnly=true returns strictly active session.
	activeRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "agents_list",
		Arguments: map[string]any{"activeOnly": true, "noSync": true, "format": "json"},
	})
	if err != nil {
		t.Fatalf("activeOnly list: %v", err)
	}
	if err := json.Unmarshal([]byte(firstText(t, activeRes)), &listParsed); err != nil {
		t.Fatalf("unmarshal activeOnly: %v", err)
	}
	if len(listParsed.Sessions) != 1 || listParsed.Sessions[0].SessionURI != "lap://codex/active-pinned" {
		t.Fatalf("expected only active-pinned, got %+v", listParsed.Sessions)
	}

	// 2. Seed transcript events for FTS5 special-char search & dedup & turns shorthand.
	evs := []*store.TranscriptEvent{}
	for i := 1; i <= 5; i++ {
		evs = append(evs, &store.TranscriptEvent{
			SessionURI:  "lap://antigravity/hist-1",
			Seq:         i,
			Role:        "assistant",
			Kind:        "message",
			TextSnippet: fmt.Sprintf("Turn %d investigated lap/agents_list and server.go:350 auth-fix", i),
		})
	}
	evs = append(evs, &store.TranscriptEvent{
		SessionURI:  "lap://claude-code/hist-2",
		Seq:         1,
		Role:        "assistant",
		Kind:        "message",
		TextSnippet: "Confirmed lap/agents_list fix in server.go:350",
	})
	if err := st.InsertTranscriptEventsBatch(ctx, evs); err != nil {
		t.Fatalf("seed events: %v", err)
	}

	// Search with FTS5-hostile characters ('/', ':', '-') + per-session dedup (maxHitsPerSession=2).
	for _, q := range []string{"lap/agents_list", "server.go:350", "auth-fix"} {
		sRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
			Name: "sessions_search",
			Arguments: map[string]any{
				"query":             q,
				"maxHitsPerSession": 2,
				"noSync":            true,
				"format":            "json",
			},
		})
		if err != nil || sRes.IsError {
			t.Fatalf("sessions_search(%q) failed: err=%v text=%s", q, err, firstText(t, sRes))
		}
		var sp struct {
			Hits []struct {
				SessionURI string `json:"sessionUri"`
				Driver     string `json:"driver"`
				Title      string `json:"title"`
				Cwd        string `json:"cwd"`
			} `json:"hits"`
		}
		if err := json.Unmarshal([]byte(firstText(t, sRes)), &sp); err != nil {
			t.Fatalf("unmarshal search %q: %v", q, err)
		}
		if len(sp.Hits) == 0 {
			t.Fatalf("expected hits for %q, got 0", q)
		}
		// Verify enrichment and per-session cap <= 2.
		counts := map[string]int{}
		for _, h := range sp.Hits {
			counts[h.SessionURI]++
			if h.Driver == "" || h.Title == "" || h.Cwd == "" {
				t.Fatalf("expected enriched driver/title/cwd on hit, got %+v", h)
			}
		}
		if counts["lap://antigravity/hist-1"] > 2 {
			t.Fatalf("expected <= 2 hits per session, got %d", counts["lap://antigravity/hist-1"])
		}
	}

	// 3. Batch session_read(sessionUris) + turns shorthand ("2:3").
	batchRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "session_read",
		Arguments: map[string]any{
			"sessionUris": []string{"lap://antigravity/hist-1", "lap://claude-code/hist-2"},
			"maxChars":    4000,
		},
	})
	if err != nil || batchRes.IsError {
		t.Fatalf("batch session_read failed: err=%v text=%s", err, firstText(t, batchRes))
	}
	bText := firstText(t, batchRes)
	if !strings.Contains(bText, "lap://antigravity/hist-1") || !strings.Contains(bText, "lap://claude-code/hist-2") {
		t.Fatalf("batch summary missing URIs:\n%s", bText)
	}

	turnsRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "session_read",
		Arguments: map[string]any{
			"sessionUri": "lap://antigravity/hist-1",
			"view":       "slice",
			"turns":      "2:3",
			"format":     "json",
		},
	})
	if err != nil || turnsRes.IsError {
		t.Fatalf("turns shorthand slice failed: %v", err)
	}
	var sliceOut struct {
		Events []struct {
			Seq int `json:"seq"`
		} `json:"events"`
	}
	if err := json.Unmarshal([]byte(firstText(t, turnsRes)), &sliceOut); err != nil {
		t.Fatalf("unmarshal turns slice: %v", err)
	}
	if len(sliceOut.Events) != 2 || sliceOut.Events[0].Seq != 2 || sliceOut.Events[1].Seq != 3 {
		t.Fatalf("expected seq 2..3, got %+v", sliceOut.Events)
	}

	// 4. agent_spawn bounded waitSec timeout immunity + agent_wait latestOutput.
	spawnRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_spawn",
		Arguments: map[string]any{
			"driver":  "mock",
			"prompt":  "long work [sleep:1200ms]",
			"waitSec": 1,
			"format":  "json",
		},
	})
	if err != nil || spawnRes.IsError {
		t.Fatalf("agent_spawn failed: err=%v text=%s", err, firstText(t, spawnRes))
	}
	var spOut struct {
		Status     string `json:"status"`
		SessionURI string `json:"sessionUri"`
	}
	if err := json.Unmarshal([]byte(firstText(t, spawnRes)), &spOut); err != nil {
		t.Fatalf("unmarshal spawn: %v", err)
	}
	if spOut.Status != "running" || spOut.SessionURI == "" {
		t.Fatalf("expected status=running after 1s waitSec on 1.2s turn, got %+v", spOut)
	}
	waitRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_wait",
		Arguments: map[string]any{
			"sessionUri": spOut.SessionURI,
			"timeoutMs":  5000,
			"format":     "json",
		},
	})
	if err != nil || waitRes.IsError {
		t.Fatalf("agent_wait failed: err=%v text=%s", err, firstText(t, waitRes))
	}
	var wOut struct {
		TimedOut     bool   `json:"timedOut"`
		LatestOutput string `json:"latestOutput"`
	}
	if err := json.Unmarshal([]byte(firstText(t, waitRes)), &wOut); err != nil {
		t.Fatalf("unmarshal wait: %v", err)
	}
	if wOut.TimedOut || !strings.Contains(wOut.LatestOutput, "long work") {
		t.Fatalf("expected completed wait with latestOutput, got %+v", wOut)
	}

	// 5. Legacy opt-in workflow_run MCP tool (LAP_MCP_ALL_TOOLS=1) with `workspace:` alias and `{{steps.a.output}}`.
	t.Setenv("LAP_MCP_ALL_TOOLS", "1")
	csAll, _, _ := setupMCPTestClient(t)
	specYAML := `
name: phase2-demo
steps:
  - id: a
    driver: mock
    workspace: shared
    prompt: "alpha-result"
  - id: b
    dependsOn: [a]
    driver: mock
    prompt: "got={{steps.a.output}}"
`
	wfRes, err := csAll.CallTool(ctx, &mcp.CallToolParams{
		Name: "workflow_run",
		Arguments: map[string]any{
			"specYaml": specYAML,
			"format":   "json",
		},
	})
	if err != nil || wfRes.IsError {
		t.Fatalf("workflow_run failed: err=%v text=%s", err, firstText(t, wfRes))
	}
	if !strings.Contains(firstText(t, wfRes), "got=mock:alpha-result") {
		t.Fatalf("expected mustache interpolated step output, got:\n%s", firstText(t, wfRes))
	}
}

func TestMCPCodexRegressions_SelectorAndAntigravityMailbox(t *testing.T) {
	t.Setenv("LAP_HOME", t.TempDir())
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()

	now := time.Now().UnixMilli()
	targetURI := "lap://antigravity/1ce8f80f-42fb-4b0d-a0c4-658db7f1608d"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       targetURI,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		Cwd:              "/Users/dev/polyx",
		CapabilitiesJSON: `{"surface":"app","title":"Local Agent Communication Protocol Design"}`,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatalf("upsert target session: %v", err)
	}
	if err := st.InsertTranscriptEvent(ctx, &store.TranscriptEvent{
		SessionURI:  targetURI,
		Seq:         1,
		Role:        "user",
		Kind:        "message",
		TextSnippet: "Investigate LAP MCP dogfooding issues",
		RawFile:     "memory",
		CreatedAt:   now,
	}); err != nil {
		t.Fatalf("insert event: %v", err)
	}

	// 1. All 4 valid selectors must resolve to targetURI.
	for _, selector := range []string{
		"658db7f1608d",                         // UUID suffix (Codex report #1)
		"1ce8f80f",                             // 8-char UUID prefix
		"1ce8f80f-42fb-4b0d-a0c4-658db7f1608d", // full bare UUID
		targetURI,                              // full canonical URI
	} {
		res, err := cs.CallTool(ctx, &mcp.CallToolParams{
			Name: "session_read",
			Arguments: map[string]any{
				"sessionUri": selector,
				"view":       "summary",
				"format":     "json",
			},
		})
		if err != nil || res.IsError {
			t.Fatalf("session_read(%q) failed: err=%v text=%s", selector, err, firstText(t, res))
		}
		txt := firstText(t, res)
		if !strings.Contains(txt, targetURI) {
			t.Fatalf("session_read(%q) missing canonical URI: %s", selector, txt)
		}
		if !strings.Contains(txt, `"canSteer":false`) || !strings.Contains(txt, `"canSendTurn":false`) || !strings.Contains(txt, `"messageDelivery":"mailbox_queue"`) {
			t.Fatalf("session_read(%q) missing truthful capability flags: %s", selector, txt)
		}
	}

	// 2. Too-short selector (<4 chars) returns specific guidance.
	shortRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "session_read",
		Arguments: map[string]any{"sessionUri": "1ce"},
	})
	if err != nil || !shortRes.IsError {
		t.Fatalf("expected IsError for too-short selector, got err=%v res=%+v", err, shortRes)
	}
	if !strings.Contains(firstText(t, shortRes), "minimum 4") {
		t.Fatalf("expected min-length hint, got: %s", firstText(t, shortRes))
	}

	// 3. Ambiguous prefix returns candidate URIs.
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       "lap://antigravity/1ce8ffff-0000-0000-0000-000000000001",
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "stopped",
		CapabilitiesJSON: `{"surface":"app","title":"Sibling session"}`,
		UpdatedAt:        now - 1000,
	})
	ambRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "session_read",
		Arguments: map[string]any{"sessionUri": "1ce8"},
	})
	if err != nil || !ambRes.IsError {
		t.Fatalf("expected IsError for ambiguous selector, got err=%v", err)
	}
	if !strings.Contains(firstText(t, ambRes), "ambiguous session selector") || !strings.Contains(firstText(t, ambRes), targetURI) {
		t.Fatalf("expected ambiguous error with candidate URIs, got: %s", firstText(t, ambRes))
	}

	// 4. Antigravity App GUI session: agent_send(mode='steer') must NOT suggest mode='turn', and agent_send(mode='turn') must refuse upfront.
	steerRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": targetURI,
			"mode":       "steer",
			"message":    "ping",
			"strategy":   "inject",
		},
	})
	if err != nil || !steerRes.IsError {
		t.Fatalf("expected steer error on observed App session, got err=%v", err)
	}
	steerTxt := firstText(t, steerRes)
	if !strings.Contains(steerTxt, "canSendTurn=false") || strings.Contains(steerTxt, `mode: "turn"`) {
		t.Fatalf("agent_send(mode=steer) hint should explain canSendTurn=false and never suggest mode='turn', got:\n%s", steerTxt)
	}

	// Consolidated session_read(view='handoff') works cleanly on default 7-tool surface.
	handoffRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "session_read",
		Arguments: map[string]any{
			"sessionUri":   "658db7f1608d",
			"view":         "handoff",
			"targetDriver": "codex",
		},
	})
	if err != nil || handoffRes.IsError || !strings.Contains(firstText(t, handoffRes), targetURI) {
		t.Fatalf("session_read(view=handoff) failed: err=%v text=%s", err, firstText(t, handoffRes))
	}

	turnRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": targetURI,
			"mode":       "turn",
			"message":    "ping",
		},
	})
	if err != nil || !turnRes.IsError {
		t.Fatalf("expected upfront refusal for mode='turn' on Antigravity App session, got err=%v", err)
	}
	if !strings.Contains(firstText(t, turnRes), "antigravity-cli") {
		t.Fatalf("expected isolated store explanation in mode='turn' refusal, got:\n%s", firstText(t, turnRes))
	}

	// 5. 3-state mailbox lifecycle using default 7-tool surface: agent_send(message) -> session_read(view=inbox) -> agent_send(mode=ack) -> session_read(view=inbox, includeAcked=true).
	msgRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": "658db7f1608d", // shorthand suffix also resolves!
			"mode":       "message",
			"message":    "Codex feedback payload",
			"format":     "json",
		},
	})
	if err != nil || msgRes.IsError {
		t.Fatalf("agent_send(message) failed: err=%v text=%s", err, firstText(t, msgRes))
	}
	var sent struct {
		MessageID         string `json:"messageId"`
		SessionURI        string `json:"sessionUri"`
		DeliveryActual    string `json:"deliveryActual"`
		LivePushSupported bool   `json:"livePushSupported"`
		RecipientRead     bool   `json:"recipientRead"`
	}
	if err := json.Unmarshal([]byte(firstText(t, msgRes)), &sent); err != nil {
		t.Fatalf("unmarshal send response: %v", err)
	}
	if sent.SessionURI != targetURI || sent.DeliveryActual != "queued_mailbox" || sent.LivePushSupported || sent.RecipientRead {
		t.Fatalf("unexpected send metadata: %+v", sent)
	}

	// Read-only peek via session_read(view='inbox') -> stays queued_unread.
	peekRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "session_read",
		Arguments: map[string]any{
			"sessionUri": "1ce8f80f",
			"view":       "inbox",
			"format":     "json",
		},
	})
	if err != nil || peekRes.IsError {
		t.Fatalf("session_read(view=inbox) failed: %v", err)
	}
	if !strings.Contains(firstText(t, peekRes), `"state":"queued_unread"`) {
		t.Fatalf("expected queued_unread on peek, got: %s", firstText(t, peekRes))
	}

	// Ack via agent_send(mode='ack') -> transitions to read_acked.
	ackRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": targetURI,
			"mode":       "ack",
			"format":     "json",
		},
	})
	if err != nil || ackRes.IsError {
		t.Fatalf("agent_send(mode=ack) failed: err=%v text=%s", err, firstText(t, ackRes))
	}
	if !strings.Contains(firstText(t, ackRes), `"acked":1`) {
		t.Fatalf("expected acked=1, got: %s", firstText(t, ackRes))
	}

	// Sender checks delivery/read status by messageId with includeAcked=true via session_read(view='inbox').
	checkRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "session_read",
		Arguments: map[string]any{
			"sessionUri":   targetURI,
			"view":         "inbox",
			"messageId":    sent.MessageID,
			"includeAcked": true,
			"format":       "json",
		},
	})
	if err != nil || checkRes.IsError {
		t.Fatalf("session_read(view=inbox, messageId) failed: %v", err)
	}
	if !strings.Contains(firstText(t, checkRes), `"state":"read_acked"`) || !strings.Contains(firstText(t, checkRes), `"ackedAtIso"`) {
		t.Fatalf("expected read_acked with ackedAtIso, got: %s", firstText(t, checkRes))
	}
}
