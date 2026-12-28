package mcpserver

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestMCPShortLived_BackgroundSyncAutoCompactsColdRows(t *testing.T) {
	tmp := t.TempDir()
	lapHome := filepath.Join(tmp, "lap")
	codexHome := filepath.Join(tmp, "codex")
	t.Setenv("LAP_HOME", lapHome)
	t.Setenv("CODEX_HOME", codexHome)
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("CLAUDE_CONFIG_DIR", "")
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-app"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_GROKBOT_HOME", filepath.Join(tmp, "grok"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", filepath.Join(tmp, "grok-as"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("LAP_TRANSCRIPT_RETENTION_DAYS", "")

	dbPath := filepath.Join(lapHome, "state.db")
	ctx := context.Background()
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	payload := strings.Repeat("mcp short lived background sync compressible payload ", 18)
	seed := make([]*store.TranscriptEvent, 0, 4990)
	for i := 1; i <= 4990; i++ {
		seed = append(seed, &store.TranscriptEvent{
			SessionURI:  "lap://codex/mcp-seed",
			Seq:         i,
			Role:        "tool",
			Kind:        "tool_result",
			TextSnippet: payload,
			RawFile:     filepath.Join(tmp, "mcp-seed.jsonl"),
			RawOffset:   int64(i * 950),
			RawLen:      950,
			CreatedAt:   int64(1000 + i),
		})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, seed); err != nil {
		t.Fatal(err)
	}

	codexDir := filepath.Join(codexHome, "sessions", "2026", "12", "28")
	if err := os.MkdirAll(codexDir, 0o755); err != nil {
		t.Fatal(err)
	}
	var lines []string
	lines = append(lines, `{"timestamp":"2026-12-28T10:00:00Z","type":"session_meta","payload":{"id":"mcp-cross-1","cwd":"`+tmp+`"}}`)
	for i := 0; i < 30; i++ {
		lines = append(lines, `{"timestamp":"2026-12-28T10:00:01Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"mcp_cross_tok `+payload+`"}]}}`)
	}
	if err := os.WriteFile(filepath.Join(codexDir, "rollout-2026-12-28T10-00-00-mcp-cross-1.jsonl"), []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	countCompressed := func() int {
		t.Helper()
		db, err := sql.Open("sqlite", "file:"+store.EscapeSQLiteURIPath(dbPath)+"?mode=ro")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM transcript_events WHERE snippet_codec = 1`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// 1. With LAP_DISABLE_AUTO_COMPACT=1, BackgroundSyncManager indexes without compressing.
	t.Setenv("LAP_DISABLE_AUTO_COMPACT", "1")
	bgDisabled := indexer.NewBackgroundSyncManager(1 * time.Millisecond)
	_ = bgDisabled.TriggerOrJoin(ctx, st, indexer.SyncOptions{Drivers: []string{"codex"}}, 2*time.Second)
	waitCtx1, cancel1 := context.WithTimeout(ctx, 2*time.Second)
	defer cancel1()
	bgDisabled.WaitForMaintenance(waitCtx1)
	if n := countCompressed(); n != 0 {
		t.Fatalf("expected 0 compressed rows with LAP_DISABLE_AUTO_COMPACT=1, got %d", n)
	}

	// 2. Short-lived MCP syncCoordinator (same path used by stdio, broker, and HTTP MCP):
	//    unblocks foreground sync immediately and drains bounded post-sync compaction on shutdown.
	t.Setenv("LAP_DISABLE_AUTO_COMPACT", "")
	sc := newSyncCoordinator()
	inBG := sc.bg.TriggerOrJoin(ctx, st, indexer.SyncOptions{Drivers: []string{"codex"}}, 2*time.Second)
	if inBG {
		t.Fatalf("expected warm MCP TriggerOrJoin to finish synchronously without waiting on compaction")
	}
	sc.drainMaintenance(2 * time.Second)
	if n := countCompressed(); n != 20 {
		t.Fatalf("expected short-lived MCP background sync to auto-compact 20 cold rows, got %d", n)
	}
}
