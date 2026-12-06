package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestMCPScaleBudgetsAndConcurrentWALReads(t *testing.T) {
	cs, st, tmp := setupMCPTestClient(t)
	ctx := context.Background()

	// Seed 1,000 sessions across drivers into file-backed WAL state.db.
	drivers := []string{"codex", "claude-code", "antigravity", "opencode", "gemini-cli"}
	now := time.Now()
	sessions := make([]*store.Session, 0, 1001)
	for i := 0; i < 1000; i++ {
		drv := drivers[i%len(drivers)]
		ts := now.Add(-time.Duration(i) * time.Minute)
		caps := fmt.Sprintf(`{"title":"Scale session #%d","preview":"Working on module %d","surface":"cli"}`, i, i)
		sessions = append(sessions, &store.Session{
			SessionURI:       fmt.Sprintf("lap://%s/scale-%04d", drv, i),
			Driver:           drv,
			Ownership:        "observed",
			Status:           "stopped",
			Cwd:              filepath.Join(tmp, "repo", fmt.Sprintf("svc-%d", i%10)),
			CapabilitiesJSON: caps,
			UpdatedAt:        ts.UnixMilli(),
		})
	}

	// Plus 1 large session with 300 changed files and 200 transcript events.
	bigURI := "lap://codex/scale-large-session"
	sessions = append(sessions, &store.Session{
		SessionURI:       bigURI,
		Driver:           "codex",
		Ownership:        "observed",
		Status:           "stopped",
		Cwd:              filepath.Join(tmp, "repo", "monorepo"),
		CapabilitiesJSON: `{"title":"Large 300-file refactor","preview":"Refactored 300 files across 200 events"}`,
		UpdatedAt:        now.Add(1 * time.Second).UnixMilli(),
	})
	if err := st.UpsertSessionsBatch(ctx, sessions); err != nil {
		t.Fatalf("seed 1001 sessions: %v", err)
	}

	files300 := make([]string, 300)
	for i := 0; i < 300; i++ {
		files300[i] = fmt.Sprintf("services/pkg-%03d/handler_%03d.go", i, i)
	}
	filesJSON, _ := json.Marshal(files300)

	events := make([]*store.TranscriptEvent, 0, 200)
	for seq := 1; seq <= 200; seq++ {
		role := "assistant"
		kind := "message"
		ft := ""
		if seq == 1 {
			role = "user"
		}
		if seq == 2 {
			kind = "tool_call"
			ft = string(filesJSON)
		}
		events = append(events, &store.TranscriptEvent{
			SessionURI:   bigURI,
			TurnID:       fmt.Sprintf("turn-%d", (seq+1)/2),
			Seq:          seq,
			Role:         role,
			Kind:         kind,
			FilesTouched: ft,
			TextSnippet:  fmt.Sprintf("Scale transcript event #%d touching auth_token_refresh pipeline", seq),
			RawFile:      "",
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
		t.Fatalf("seed 200 transcript events: %v", err)
	}

	// 1. agents_list default Markdown response < 32 KB and latency < 500 ms.
	start := time.Now()
	listRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "agents_list",
		Arguments: map[string]any{
			"noSync": true,
		},
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("agents_list: %v", err)
	}
	if listRes.IsError {
		t.Fatalf("agents_list IsError: %s", firstText(t, listRes))
	}
	listMD := firstText(t, listRes)
	if len(listMD) >= 32*1024 {
		t.Fatalf("agents_list markdown exceeded 32 KB budget: got %d bytes", len(listMD))
	}
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("agents_list latency exceeded 500ms budget: got %v", elapsed)
	}

	// 2. session_read(view="summary") on the 300-file session < 16 KB, caps files, hints view="files".
	sumRes, err := cs.CallTool(ctx, &mcp.CallToolParams{
		Name: "session_read",
		Arguments: map[string]any{
			"sessionUri": bigURI,
			"view":       "summary",
		},
	})
	if err != nil {
		t.Fatalf("session_read summary: %v", err)
	}
	if sumRes.IsError {
		t.Fatalf("session_read summary IsError: %s", firstText(t, sumRes))
	}
	sumMD := firstText(t, sumRes)
	if len(sumMD) >= 16*1024 {
		t.Fatalf("session_read summary exceeded 16 KB budget: got %d bytes", len(sumMD))
	}
	if !strings.Contains(sumMD, `view: "files"`) || !strings.Contains(sumMD, "more files") {
		t.Fatalf("expected capped files list with view='files' hint, got:\n%s", sumMD)
	}

	// 3. 16 concurrent goroutines calling agents_list, sessions_search, session_read, agent_send
	// alongside BackgroundSyncManager.TriggerOrJoin — zero SQLITE_BUSY / lock errors.
	bgMgr := indexer.NewBackgroundSyncManager(0)
	var wg sync.WaitGroup
	errCh := make(chan string, 64)

	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			bgMgr.TriggerOrJoin(ctx, st, indexer.SyncOptions{}, 20*time.Millisecond)

			var (
				res *mcp.CallToolResult
				err error
			)
			switch id % 4 {
			case 0:
				res, err = cs.CallTool(ctx, &mcp.CallToolParams{
					Name:      "agents_list",
					Arguments: map[string]any{"limit": 10, "noSync": true},
				})
			case 1:
				res, err = cs.CallTool(ctx, &mcp.CallToolParams{
					Name:      "sessions_search",
					Arguments: map[string]any{"query": "auth_token_refresh", "limit": 5, "noSync": true},
				})
			case 2:
				res, err = cs.CallTool(ctx, &mcp.CallToolParams{
					Name:      "session_read",
					Arguments: map[string]any{"sessionUri": bigURI, "view": "summary"},
				})
			case 3:
				res, err = cs.CallTool(ctx, &mcp.CallToolParams{
					Name: "agent_send",
					Arguments: map[string]any{
						"sessionUri": bigURI,
						"fromUri":    fmt.Sprintf("lap://test/worker-%d", id),
						"message":    fmt.Sprintf("concurrent msg %d", id),
						"delivery":   "queue",
					},
				})
			}
			if err != nil {
				errCh <- fmt.Sprintf("goroutine %d transport err: %v", id, err)
				return
			}
			if res.IsError {
				txt := firstText(t, res)
				if strings.Contains(strings.ToLower(txt), "busy") || strings.Contains(strings.ToLower(txt), "locked") {
					errCh <- fmt.Sprintf("goroutine %d sqlite lock error: %s", id, txt)
				} else {
					errCh <- fmt.Sprintf("goroutine %d unexpected IsError: %s", id, txt)
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)

	var errs []string
	for e := range errCh {
		errs = append(errs, e)
	}
	if len(errs) > 0 {
		t.Fatalf("concurrent MCP + WAL sync errors (%d):\n%s", len(errs), strings.Join(errs, "\n"))
	}
}
