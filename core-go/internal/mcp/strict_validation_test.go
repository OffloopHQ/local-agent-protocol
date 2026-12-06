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

func TestMCPCoreSurfaceRemains7Tools(t *testing.T) {
	t.Setenv("LAP_MCP_ALL_TOOLS", "")
	cs, _, _ := setupMCPTestClient(t)
	listRes, err := cs.ListTools(context.Background(), &mcp.ListToolsParams{})
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	want := map[string]bool{
		"agents_list":     true,
		"sessions_search": true,
		"session_read":    true,
		"agent_wait":      true,
		"agent_spawn":     true,
		"agent_send":      true,
		"agent_stop":      true,
	}
	if len(listRes.Tools) != len(want) {
		names := make([]string, 0, len(listRes.Tools))
		for _, tl := range listRes.Tools {
			names = append(names, tl.Name)
		}
		t.Fatalf("expected %d core tools, got %d: %v", len(want), len(listRes.Tools), names)
	}
	for _, tl := range listRes.Tools {
		if !want[tl.Name] {
			t.Fatalf("unexpected tool in default core surface: %q", tl.Name)
		}
	}
}

func TestMCPStrictInputValidationRejections(t *testing.T) {
	t.Setenv("LAP_MCP_ALL_TOOLS", "1")
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()

	// Seed one valid session so lookup errors don't mask validation errors.
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: "lap://codex/valid-1",
		Driver:     "codex",
		Ownership:  "observed",
		Status:     "idle",
		UpdatedAt:  time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("seed session: %v", err)
	}

	cases := []struct {
		name      string
		tool      string
		args      map[string]any
		wantSubstr string
	}{
		// format
		{name: "list bad format", tool: "agents_list", args: map[string]any{"format": "xml", "noSync": true}, wantSubstr: "invalid format"},
		{name: "search bad format", tool: "sessions_search", args: map[string]any{"query": "hi", "format": "yaml", "noSync": true}, wantSubstr: "invalid format"},
		{name: "read bad format", tool: "session_read", args: map[string]any{"sessionUri": "lap://codex/valid-1", "format": "csv"}, wantSubstr: "invalid format"},
		{name: "spawn bad format", tool: "agent_spawn", args: map[string]any{"driver": "mock", "format": "toml"}, wantSubstr: "invalid format"},
		{name: "send bad format", tool: "agent_send", args: map[string]any{"sessionUri": "lap://codex/valid-1", "message": "hi", "format": "html"}, wantSubstr: "invalid format"},
		{name: "wait bad format", tool: "agent_wait", args: map[string]any{"sessionUri": "lap://codex/valid-1", "format": "yaml"}, wantSubstr: "invalid format"},
		{name: "stop bad format", tool: "agent_stop", args: map[string]any{"sessionUri": "lap://codex/valid-1", "format": "xml"}, wantSubstr: "invalid format"},

		// enums
		{name: "read bad view", tool: "session_read", args: map[string]any{"sessionUri": "lap://codex/valid-1", "view": "rawdump"}, wantSubstr: "invalid view"},
		{name: "send bad mode", tool: "agent_send", args: map[string]any{"sessionUri": "lap://codex/valid-1", "mode": "whisper", "message": "hi"}, wantSubstr: "invalid mode"},
		{name: "send bad delivery", tool: "agent_send", args: map[string]any{"sessionUri": "lap://codex/valid-1", "delivery": "pigeon", "message": "hi"}, wantSubstr: "invalid delivery"},
		{name: "send bad strategy", tool: "agent_send", args: map[string]any{"sessionUri": "lap://codex/valid-1", "mode": "steer", "strategy": "force_kill", "message": "hi"}, wantSubstr: "invalid strategy"},
		{name: "spawn bad workspace", tool: "agent_spawn", args: map[string]any{"driver": "mock", "workspace": "ephemeral"}, wantSubstr: "invalid workspace"},
		{name: "spawn conflicting worktree+readonly", tool: "agent_spawn", args: map[string]any{"driver": "mock", "worktree": true, "workspace": "readonly"}, wantSubstr: "conflicting options"},
		{name: "stop bad cleanupWorktree", tool: "agent_stop", args: map[string]any{"sessionUri": "lap://codex/valid-1", "cleanupWorktree": "nuke"}, wantSubstr: "invalid cleanupWorktree"},

		// negative numeric bounds
		{name: "list negative limit", tool: "agents_list", args: map[string]any{"limit": -1, "noSync": true}, wantSubstr: "limit must be >= 0"},
		{name: "list negative offset", tool: "agents_list", args: map[string]any{"offset": -5, "noSync": true}, wantSubstr: "offset must be >= 0"},
		{name: "list negative sinceHours", tool: "agents_list", args: map[string]any{"sinceHours": -2, "noSync": true}, wantSubstr: "sinceHours must be >= 0"},
		{name: "search negative limit", tool: "sessions_search", args: map[string]any{"query": "hi", "limit": -1, "noSync": true}, wantSubstr: "limit must be >= 0"},
		{name: "search negative maxHitsPerSession", tool: "sessions_search", args: map[string]any{"query": "hi", "maxHitsPerSession": -1, "noSync": true}, wantSubstr: "maxHitsPerSession must be >= 0"},
		{name: "read negative maxChars", tool: "session_read", args: map[string]any{"sessionUri": "lap://codex/valid-1", "maxChars": -10}, wantSubstr: "maxChars must be >= 0"},
		{name: "read negative maxImages", tool: "session_read", args: map[string]any{"sessionUri": "lap://codex/valid-1", "maxImages": -1}, wantSubstr: "maxImages must be >= 0"},
		{name: "wait negative timeoutMs", tool: "agent_wait", args: map[string]any{"sessionUri": "lap://codex/valid-1", "timeoutMs": -100}, wantSubstr: "timeoutMs must be >= 0"},
		{name: "spawn negative waitSec", tool: "agent_spawn", args: map[string]any{"driver": "mock", "waitSec": -1}, wantSubstr: "waitSec must be >= 0"},

		// cursor
		{name: "list non-numeric cursor", tool: "agents_list", args: map[string]any{"cursor": "abc", "noSync": true}, wantSubstr: "invalid pagination cursor"},
		{name: "read non-numeric cursor", tool: "session_read", args: map[string]any{"sessionUri": "lap://codex/valid-1", "cursor": "-1"}, wantSubstr: "invalid pagination cursor"},

		// turns / turnStart / turnEnd
		{name: "read reversed turns", tool: "session_read", args: map[string]any{"sessionUri": "lap://codex/valid-1", "view": "slice", "turns": "25:10"}, wantSubstr: "invalid turns range"},
		{name: "read zero turns", tool: "session_read", args: map[string]any{"sessionUri": "lap://codex/valid-1", "view": "slice", "turns": "0"}, wantSubstr: "invalid turns expression"},
		{name: "read reversed turnStart/turnEnd", tool: "session_read", args: map[string]any{"sessionUri": "lap://codex/valid-1", "view": "slice", "turnStart": 10, "turnEnd": 5}, wantSubstr: "invalid turn range"},

		// since
		{name: "list invalid since", tool: "agents_list", args: map[string]any{"since": "yesterday", "noSync": true}, wantSubstr: "invalid since"},
		{name: "search invalid since", tool: "sessions_search", args: map[string]any{"query": "hi", "since": "yesterday", "noSync": true}, wantSubstr: "invalid since"},

		// URIs & driver slugs
		{name: "read malformed lap URI", tool: "session_read", args: map[string]any{"sessionUri": "lap://onlydriver"}, wantSubstr: "invalid sessionUri"},
		{name: "read URI with space", tool: "session_read", args: map[string]any{"sessionUri": "lap://codex/has space"}, wantSubstr: "invalid sessionUri"},
		{name: "read bare selector with slash", tool: "session_read", args: map[string]any{"sessionUri": "foo/bar"}, wantSubstr: "invalid session selector"},
		{name: "list invalid driver slug", tool: "agents_list", args: map[string]any{"driver": "Bad Driver!", "noSync": true}, wantSubstr: "invalid driver"},
		{name: "search empty query", tool: "sessions_search", args: map[string]any{"query": "   ", "noSync": true}, wantSubstr: "query is required"},

		// extended --all-tools
		{name: "adopt bad onConflict", tool: "session_adopt", args: map[string]any{"sessionUri": "lap://codex/valid-1", "onConflict": "overwrite"}, wantSubstr: "invalid onConflict"},
		{name: "task_board bad action", tool: "task_board", args: map[string]any{"action": "destroy"}, wantSubstr: "invalid action"},
		{name: "task_board bad status", tool: "task_board", args: map[string]any{"action": "list", "status": "unknown_state"}, wantSubstr: "invalid status"},
		{name: "handoff negative budget", tool: "session_handoff", args: map[string]any{"sessionUri": "lap://codex/valid-1", "budget": -50}, wantSubstr: "budget must be >= 0"},
		{name: "workflow negative waitSec", tool: "workflow_run", args: map[string]any{"specYaml": "name: x", "waitSec": -1}, wantSubstr: "waitSec must be >= 0"},
		{name: "inbox negative limit", tool: "inbox_read", args: map[string]any{"sessionUri": "lap://codex/valid-1", "limit": -5}, wantSubstr: "limit must be >= 0"},
		{name: "steer bad strategy", tool: "agent_steer", args: map[string]any{"sessionUri": "lap://codex/valid-1", "message": "hi", "strategy": "nuke"}, wantSubstr: "invalid strategy"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := cs.CallTool(ctx, &mcp.CallToolParams{
				Name:      tc.tool,
				Arguments: tc.args,
			})
			if err != nil {
				t.Fatalf("CallTool transport error: %v", err)
			}
			if !res.IsError {
				t.Fatalf("expected IsError=true for %s, got success: %s", tc.name, firstText(t, res))
			}
			txt := firstText(t, res)
			if !strings.Contains(strings.ToLower(txt), strings.ToLower(tc.wantSubstr)) {
				t.Fatalf("expected error containing %q, got:\n%s", tc.wantSubstr, txt)
			}
		})
	}
}

func TestMCPValidAliasesAndCanonicalSteerReceipts(t *testing.T) {
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()

	// 1. delivery="mailbox" alias -> queued_mailbox, and deliveryNote does not reference retired inbox_read.
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       "lap://antigravity/alias-test-1",
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"app"}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("seed antigravity session: %v", err)
	}
	msgRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri": "lap://antigravity/alias-test-1",
			"mode":       "message",
			"delivery":   "mailbox",
			"message":    "hello via mailbox alias",
			"format":     "json",
		},
	})
	if err != nil || msgRes.IsError {
		t.Fatalf("agent_send(delivery=mailbox) failed: err=%v text=%s", err, firstText(t, msgRes))
	}
	msgTxt := firstText(t, msgRes)
	if !strings.Contains(msgTxt, `"deliveryActual":"queued_mailbox"`) {
		t.Fatalf("expected queued_mailbox, got: %s", msgTxt)
	}
	if strings.Contains(msgTxt, "inbox_read") {
		t.Fatalf("stale retired tool name 'inbox_read' found in deliveryNote: %s", msgTxt)
	}

	// 2. Spawn a long-running mock session so we can test canonical SteerReceipt values over MCP.
	spawnRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_spawn",
		Arguments: map[string]any{
			"driver":     "mock",
			"prompt":     "slow task [sleep:800ms]",
			"background": true,
			"format":     "json",
		},
	})
	if err != nil || spawnRes.IsError {
		t.Fatalf("agent_spawn failed: err=%v text=%s", err, firstText(t, spawnRes))
	}
	var sp struct {
		SessionURI string `json:"sessionUri"`
		TurnID     string `json:"turnId"`
	}
	if err := json.Unmarshal([]byte(firstText(t, spawnRes)), &sp); err != nil {
		t.Fatalf("unmarshal spawn: %v", err)
	}

	// 2a. strategy="in_turn" alias -> accepted_in_turn + canonical effectiveStrategy="inject".
	steerInject, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri":     sp.SessionURI,
			"mode":           "steer",
			"strategy":       "in_turn",
			"expectedTurnId": sp.TurnID,
			"message":        "steer via alias",
			"format":         "json",
		},
	})
	if err != nil || steerInject.IsError {
		t.Fatalf("agent_send(steer, in_turn) failed: err=%v text=%s", err, firstText(t, steerInject))
	}
	var rcpt1 struct {
		DeliveryStatus    string `json:"deliveryStatus"`
		EffectiveStrategy string `json:"effectiveStrategy"`
	}
	if err := json.Unmarshal([]byte(firstText(t, steerInject)), &rcpt1); err != nil {
		t.Fatalf("unmarshal rcpt1: %v", err)
	}
	if rcpt1.DeliveryStatus != "accepted_in_turn" || rcpt1.EffectiveStrategy != "inject" {
		t.Fatalf("expected accepted_in_turn/inject, got %+v", rcpt1)
	}

	// 2b. strategy="queue_next" -> queued_for_next_turn + queue_next.
	steerQueue, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri":     sp.SessionURI,
			"mode":           "steer",
			"strategy":       "queue_next",
			"expectedTurnId": sp.TurnID,
			"message":        "queued next",
			"format":         "json",
		},
	})
	if err != nil || steerQueue.IsError {
		t.Fatalf("agent_send(steer, queue_next) failed: err=%v text=%s", err, firstText(t, steerQueue))
	}
	var rcpt2 struct {
		DeliveryStatus    string `json:"deliveryStatus"`
		EffectiveStrategy string `json:"effectiveStrategy"`
	}
	if err := json.Unmarshal([]byte(firstText(t, steerQueue)), &rcpt2); err != nil {
		t.Fatalf("unmarshal rcpt2: %v", err)
	}
	if rcpt2.DeliveryStatus != "queued_for_next_turn" || rcpt2.EffectiveStrategy != "queue_next" {
		t.Fatalf("expected queued_for_next_turn/queue_next, got %+v", rcpt2)
	}

	// 2c. strategy="interrupt_and_replace" -> degraded_interrupt + interrupt_and_replace.
	steerReplace, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_send",
		Arguments: map[string]any{
			"sessionUri":     sp.SessionURI,
			"mode":           "steer",
			"strategy":       "interrupt_and_replace",
			"expectedTurnId": sp.TurnID,
			"message":        "replace now",
			"format":         "json",
		},
	})
	if err != nil || steerReplace.IsError {
		t.Fatalf("agent_send(steer, interrupt_and_replace) failed: err=%v text=%s", err, firstText(t, steerReplace))
	}
	var rcpt3 struct {
		DeliveryStatus    string `json:"deliveryStatus"`
		EffectiveStrategy string `json:"effectiveStrategy"`
	}
	if err := json.Unmarshal([]byte(firstText(t, steerReplace)), &rcpt3); err != nil {
		t.Fatalf("unmarshal rcpt3: %v", err)
	}
	if rcpt3.DeliveryStatus != "degraded_interrupt" || rcpt3.EffectiveStrategy != "interrupt_and_replace" {
		t.Fatalf("expected degraded_interrupt/interrupt_and_replace, got %+v", rcpt3)
	}

	// 3. workspace="worktree" alias passes input validation (does not fail with "invalid workspace").
	wtRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agent_spawn",
		Arguments: map[string]any{
			"driver":    "mock",
			"workspace": "worktree",
			"cwd":       t.TempDir(),
		},
	})
	if err != nil {
		t.Fatalf("agent_spawn(workspace=worktree) transport err: %v", err)
	}
	if wtRes.IsError && strings.Contains(strings.ToLower(firstText(t, wtRes)), "invalid workspace") {
		t.Fatalf("expected workspace='worktree' alias to be accepted, got: %s", firstText(t, wtRes))
	}
}
