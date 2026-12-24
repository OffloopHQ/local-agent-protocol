package mcpserver

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// Minimal valid 1x1 transparent PNG.
var tinyPNG = func() []byte {
	b, _ := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII=")
	return b
}()

func setupMCPTestClient(t *testing.T) (*mcp.ClientSession, *store.Store, string) {
	t.Helper()
	tmp := t.TempDir()
	// Isolate host discovery paths so sync never touches real workstation files during tests.
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-as"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(tmp, "grokbot-app"))
	t.Setenv("LAP_GROKBOT_HOME", filepath.Join(tmp, "grokbot"))
	t.Setenv("LAP_DSH_HOME", filepath.Join(tmp, "dsh"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")

	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	mgr := runtime.NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })

	srv := NewServer(st, mgr, "test-v1")
	t1, t2 := mcp.NewInMemoryTransports()

	srvCtx, cancelSrv := context.WithCancel(ctx)
	t.Cleanup(cancelSrv)
	go func() {
		_ = srv.Run(srvCtx, t1)
	}()

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0.1.0"}, nil)
	cs, err := client.Connect(ctx, t2, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })

	return cs, st, tmp
}

func firstText(t *testing.T, res *mcp.CallToolResult) string {
	t.Helper()
	if res == nil || len(res.Content) == 0 {
		t.Fatalf("expected non-empty tool result content")
	}
	tc, ok := res.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("expected first content to be TextContent, got %T", res.Content[0])
	}
	return tc.Text
}

func TestMCPAgentsList500SessionsPaginationSinceAndFlattenedJSON(t *testing.T) {
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()

	now := time.Now()
	batch := make([]*store.Session, 0, 500)
	for i := 0; i < 500; i++ {
		// 100 recent sessions (within 3 days), 400 old sessions (20+ days ago).
		var ts time.Time
		if i < 100 {
			ts = now.Add(-time.Duration(i) * time.Minute)
		} else {
			ts = now.Add(-time.Duration(20*24+i) * time.Hour)
		}
		caps := fmt.Sprintf(`{"title":"Session #%d","preview":"Working on feature %d","surface":"app"}`, i, i)
		batch = append(batch, &store.Session{
			SessionURI:       fmt.Sprintf("lap://antigravity/sess-%04d", i),
			Driver:           "antigravity",
			Ownership:        "observed",
			Status:           "stopped",
			Cwd:              "/work/repo",
			CapabilitiesJSON: caps,
			UpdatedAt:        ts.UnixMilli(),
		})
	}
	if err := st.UpsertSessionsBatch(ctx, batch); err != nil {
		t.Fatalf("seed 500 sessions: %v", err)
	}

	// 1. Default Markdown list: compact (< 16 KB), paginated with cursor.
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agents_list",
		Arguments: map[string]any{
			"includeArchived": true,
			"noSync":          true,
		},
	})
	if err != nil {
		t.Fatalf("agents_list markdown: %v", err)
	}
	if res.IsError {
		t.Fatalf("unexpected IsError: %s", firstText(t, res))
	}
	md := firstText(t, res)
	if len(md) >= 16*1024 {
		t.Fatalf("markdown response too large: %d bytes (want < 16384)", len(md))
	}
	if !strings.Contains(md, "25 of 500") || !strings.Contains(md, `cursor: "25"`) {
		t.Fatalf("expected pagination summary and cursor 25 in markdown, got:\n%s", md[:min(len(md), 500)])
	}

	// 2. Follow cursor="30" + since="7d" + format="json": flattened JSON, NO capabilitiesJson string!
	resJSON, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agents_list",
		Arguments: map[string]any{
			"includeArchived": true,
			"since":           "7d",
			"cursor":          "30",
			"limit":           25,
			"noSync":          true,
			"format":          "json",
		},
	})
	if err != nil {
		t.Fatalf("agents_list json: %v", err)
	}
	rawJSON := firstText(t, resJSON)
	if strings.Contains(rawJSON, "capabilitiesJson") {
		t.Fatalf("flattened JSON must NOT contain capabilitiesJson: %s", rawJSON[:min(len(rawJSON), 400)])
	}
	var parsed struct {
		Sessions     []store.SessionSummary `json:"sessions"`
		TotalMatched int                    `json:"totalMatched"`
		HasMore      bool                   `json:"hasMore"`
		NextCursor   string                 `json:"nextCursor"`
	}
	if err := json.Unmarshal([]byte(rawJSON), &parsed); err != nil {
		t.Fatalf("unmarshal agents_list json: %v", err)
	}
	if parsed.TotalMatched != 100 {
		t.Fatalf("expected 100 sessions within since='7d', got %d", parsed.TotalMatched)
	}
	if len(parsed.Sessions) != 25 || !parsed.HasMore || parsed.NextCursor != "55" {
		t.Fatalf("unexpected page: len=%d hasMore=%v nextCursor=%q", len(parsed.Sessions), parsed.HasMore, parsed.NextCursor)
	}
	if parsed.Sessions[0].Title == "" || parsed.Sessions[0].Surface != "app" {
		t.Fatalf("expected promoted top-level title & surface, got %+v", parsed.Sessions[0])
	}
}

func TestMCPSessionReadSummary200FilesAndPagination(t *testing.T) {
	cs, st, _ := setupMCPTestClient(t)
	ctx := context.Background()

	uri := "lap://codex/big-files-session"
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       uri,
		Driver:           "codex",
		Ownership:        "observed",
		Status:           "stopped",
		Cwd:              "/work/bigrepo",
		CapabilitiesJSON: `{"title":"Big refactor"}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("upsert session: %v", err)
	}

	files := make([]string, 200)
	for i := 0; i < 200; i++ {
		files[i] = fmt.Sprintf("packages/mod-%03d/file_%03d.go", i, i)
	}
	filesJSON, _ := json.Marshal(files)
	if err := st.InsertTranscriptEventsBatch(ctx, []*store.TranscriptEvent{
		{
			SessionURI:  uri,
			Seq:         1,
			Role:        "user",
			Kind:        "message",
			TextSnippet: "Refactor 200 files across the monorepo cleanly",
		},
		{
			SessionURI:   uri,
			Seq:          2,
			Role:         "assistant",
			Kind:         "tool_call",
			ToolName:     "apply_patch",
			FilesTouched: string(filesJSON),
			TextSnippet:  "Applied patches to 200 files",
		},
		{
			SessionURI:  uri,
			Seq:         3,
			Role:        "assistant",
			Kind:        "message",
			TextSnippet: "All 200 files refactored and verified.",
		},
	}); err != nil {
		t.Fatalf("insert events: %v", err)
	}

	// Summary obeys maxChars=2000, shows top 8 files + hint to paginate view="files".
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "session_read",
		Arguments: map[string]any{
			"sessionUri": uri,
			"view":       "summary",
			"maxChars":   2000,
		},
	})
	if err != nil {
		t.Fatalf("session_read summary: %v", err)
	}
	md := firstText(t, res)
	if len(md) > 2000 {
		t.Fatalf("summary exceeded maxChars=2000: got %d", len(md))
	}
	if !strings.Contains(md, "192 more files") || !strings.Contains(md, `view: "files"`) {
		t.Fatalf("expected top-8 cap and view='files' hint, got:\n%s", md)
	}

	// Paginate view="files" in JSON.
	resFiles, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "session_read",
		Arguments: map[string]any{
			"sessionUri": uri,
			"view":       "files",
			"offset":     50,
			"limit":      25,
			"format":     "json",
		},
	})
	if err != nil {
		t.Fatalf("session_read files: %v", err)
	}
	var fPage struct {
		TotalFiles int      `json:"totalFiles"`
		Files      []string `json:"files"`
		HasMore    bool     `json:"hasMore"`
		NextOffset int      `json:"nextOffset"`
	}
	if err := json.Unmarshal([]byte(firstText(t, resFiles)), &fPage); err != nil {
		t.Fatalf("unmarshal files page: %v", err)
	}
	if fPage.TotalFiles != 200 || len(fPage.Files) != 25 || !fPage.HasMore || fPage.NextOffset != 75 {
		t.Fatalf("unexpected files pagination: %+v", fPage)
	}
}

func TestMCPSessionReadMultimodalImagesAndResources(t *testing.T) {
	cs, st, tmp := setupMCPTestClient(t)
	ctx := context.Background()

	convDir := filepath.Join(tmp, "agy", "antigravity", "brain", "conv-media-1")
	transcriptPath := filepath.Join(convDir, ".system_generated", "logs", "transcript.jsonl")
	if err := os.MkdirAll(filepath.Dir(transcriptPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(transcriptPath, []byte(`{"step_index":0,"type":"USER_INPUT","content":"Check screenshot"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	uploadedDir := filepath.Join(convDir, ".user_uploaded")
	if err := os.MkdirAll(uploadedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(uploadedDir, "ui_bug.png"), tinyPNG, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(convDir, "walkthrough.md"), []byte("# Walkthrough\nFixed bug.\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	uri := "lap://antigravity/conv-media-1"
	caps, _ := json.Marshal(map[string]any{
		"surface":        "app",
		"title":          "Visual Bug Fix",
		"transcriptPath": transcriptPath,
	})
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       uri,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "stopped",
		CapabilitiesJSON: string(caps),
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("upsert session: %v", err)
	}

	// 1. Multimodal session_read(view="media", includeImages=true)
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "session_read",
		Arguments: map[string]any{
			"sessionUri":    uri,
			"view":          "media",
			"includeImages": true,
		},
	})
	if err != nil {
		t.Fatalf("session_read media: %v", err)
	}
	var gotImage, gotLink bool
	for _, c := range res.Content {
		switch blk := c.(type) {
		case *mcp.ImageContent:
			if blk.MIMEType == "image/png" && len(blk.Data) == len(tinyPNG) {
				gotImage = true
			}
		case *mcp.ResourceLink:
			if strings.Contains(blk.URI, "/media/ui_bug.png") {
				gotLink = true
			}
		}
	}
	if !gotImage || !gotLink {
		t.Fatalf("expected ImageContent (image/png) and ResourceLink, gotImage=%v gotLink=%v", gotImage, gotLink)
	}

	// 2. Read MCP Resources: summary, files, image Blob, markdown Text
	sumRes, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: uri})
	if err != nil || len(sumRes.Contents) != 1 || !strings.Contains(sumRes.Contents[0].Text, "Visual Bug Fix") {
		t.Fatalf("ReadResource summary failed: res=%+v err=%v", sumRes, err)
	}
	imgRes, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: uri + "/media/ui_bug.png"})
	if err != nil || len(imgRes.Contents) != 1 || imgRes.Contents[0].MIMEType != "image/png" || len(imgRes.Contents[0].Blob) != len(tinyPNG) {
		t.Fatalf("ReadResource image blob failed: res=%+v err=%v", imgRes, err)
	}
	mdRes, err := cs.ReadResource(ctx, &mcp.ReadResourceParams{URI: uri + "/media/walkthrough.md"})
	if err != nil || len(mdRes.Contents) != 1 || !strings.Contains(mdRes.Contents[0].Text, "Fixed bug.") {
		t.Fatalf("ReadResource artifact text failed: res=%+v err=%v", mdRes, err)
	}
}

func TestMCPErrorsAnnotationsPromptsAndTaskBoard(t *testing.T) {
	cs, _, _ := setupMCPTestClient(t)
	ctx := context.Background()

	// 1. Actionable IsError: true on unknown session URI
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      "session_read",
		Arguments: map[string]any{"sessionUri": "lap://codex/does-not-exist"},
	})
	if err != nil {
		t.Fatalf("unexpected transport error: %v", err)
	}
	if !res.IsError {
		t.Fatalf("expected IsError=true on unknown session URI")
	}
	errTxt := firstText(t, res)
	if !strings.Contains(errTxt, "Error:") || !strings.Contains(errTxt, "Retryable:") || !strings.Contains(errTxt, "Next step:") {
		t.Fatalf("expected actionable error format, got:\n%s", errTxt)
	}

	// 2. Verify default surface has strictly 7 core tools and ReadOnlyHint on all 4 read tools
	toolsRes, err := cs.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	if len(toolsRes.Tools) != 7 {
		t.Fatalf("expected 7 default core tools, got %d", len(toolsRes.Tools))
	}
	expectedCore := map[string]bool{
		"agents_list":     true,
		"sessions_search": true,
		"session_read":    true,
		"agent_spawn":     true,
		"agent_wait":      true,
		"agent_send":      true,
		"agent_stop":      true,
	}
	readOnlyExpected := map[string]bool{
		"agents_list":     true,
		"sessions_search": true,
		"session_read":    true,
		"agent_wait":      true,
	}
	for _, tl := range toolsRes.Tools {
		if !expectedCore[tl.Name] {
			t.Errorf("unexpected tool %q in default 7-tool surface", tl.Name)
		}
		if readOnlyExpected[tl.Name] {
			if tl.Annotations == nil || !tl.Annotations.ReadOnlyHint {
				t.Errorf("tool %q must have ReadOnlyHint=true", tl.Name)
			}
		}
	}

	// 3. Verify Prompts
	promptsRes, err := cs.ListPrompts(ctx, nil)
	if err != nil {
		t.Fatalf("ListPrompts: %v", err)
	}
	if len(promptsRes.Prompts) != 3 {
		t.Fatalf("expected 3 prompts, got %d", len(promptsRes.Prompts))
	}
	gp, err := cs.GetPrompt(ctx, &mcp.GetPromptParams{
		Name:      "weekly_recap",
		Arguments: map[string]string{"days": "14"},
	})
	if err != nil || len(gp.Messages) != 1 {
		t.Fatalf("GetPrompt weekly_recap failed: %+v err=%v", gp, err)
	}

	// 4. Verify opt-in --all-tools (LAP_MCP_ALL_TOOLS=1) exposes all 15 tools including task_board
	t.Setenv("LAP_MCP_ALL_TOOLS", "1")
	csAll, _, _ := setupMCPTestClient(t)
	allToolsRes, err := csAll.ListTools(ctx, nil)
	if err != nil || len(allToolsRes.Tools) != 15 {
		t.Fatalf("expected 15 tools when LAP_MCP_ALL_TOOLS=1, got %d (err=%v)", len(allToolsRes.Tools), err)
	}
	createRes, err := csAll.CallTool(ctx, &mcp.CallToolParams{
		Name: "task_board",
		Arguments: map[string]any{
			"action":  "create",
			"team":    "core",
			"subject": "Fix MCP sync latency",
		},
	})
	if err != nil || createRes.IsError {
		t.Fatalf("task_board create failed: res=%+v err=%v", createRes, err)
	}
	var created store.Task
	if err := json.Unmarshal([]byte(firstText(t, createRes)), &created); err != nil || created.ID == "" {
		t.Fatalf("unmarshal created task: %v", err)
	}
	listRes, err := csAll.CallTool(ctx, &mcp.CallToolParams{
		Name:      "task_board",
		Arguments: map[string]any{"action": "list", "team": "core"},
	})
	if err != nil || !strings.Contains(firstText(t, listRes), created.ID) {
		t.Fatalf("task_board list did not include created task: %v", err)
	}
}
