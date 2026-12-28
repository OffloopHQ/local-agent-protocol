package mcpserver

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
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

	// 3. Cold-start / grace=0 barrier test: even when TriggerOrJoin returns immediately while
	//    SyncAll is still in flight, WaitForMaintenance MUST wait for sync + compaction to finish
	//    (never exiting early with count=0), and MUST respect its bounded timeout when blocked!
	if _, err := st.DecompressAllTranscriptSnippets(ctx, 100); err != nil {
		t.Fatal(err)
	}
	if n := countCompressed(); n != 0 {
		t.Fatalf("expected 0 compressed rows after decompress, got %d", n)
	}

	t.Run("grace_zero_waits_for_sync_and_compaction", func(t *testing.T) {
		syncInProgress := make(chan struct{})
		releaseSync := make(chan struct{})
		var once sync.Once

		scBarrier := newSyncCoordinator()
		inBG := scBarrier.bg.TriggerOrJoin(ctx, st, indexer.SyncOptions{
			Drivers: []string{"codex"},
			OnProgress: func(driver, message string, current, total int) {
				once.Do(func() {
					close(syncInProgress)
					<-releaseSync
				})
			},
		}, 0) // grace=0 returns immediately!
		if !inBG {
			close(releaseSync)
			t.Fatalf("expected grace=0 with blocked SyncAll to return inBackground=true")
		}
		select {
		case <-syncInProgress:
		case <-time.After(3 * time.Second):
			close(releaseSync)
			t.Fatal("timed out waiting for SyncAll barrier")
		}

		// Start WaitForMaintenance while SyncAll is STILL blocked on the barrier.
		drainDone := make(chan bool, 1)
		go func() {
			waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			drainDone <- scBarrier.bg.WaitForMaintenance(waitCtx)
		}()

		// Confirm WaitForMaintenance does NOT return prematurely while SyncAll is blocked!
		select {
		case early := <-drainDone:
			close(releaseSync)
			t.Fatalf("WaitForMaintenance returned prematurely (ok=%v) while SyncAll was blocked under grace=0", early)
		case <-time.After(80 * time.Millisecond):
		}

		// Release SyncAll barrier -> sync finishes -> detached auto-compaction runs -> drain returns true!
		close(releaseSync)
		select {
		case ok := <-drainDone:
			if !ok {
				t.Fatalf("expected WaitForMaintenance to return true after barrier release")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for WaitForMaintenance after barrier release")
		}
		if n := countCompressed(); n != 20 {
			t.Fatalf("expected grace=0 drain to complete auto-compaction of 20 cold rows, got %d", n)
		}
	})

	t.Run("grace_zero_bounded_timeout_exit", func(t *testing.T) {
		syncInProgress := make(chan struct{})
		releaseSync := make(chan struct{})
		var once sync.Once

		scTimeout := newSyncCoordinator()
		_ = scTimeout.bg.TriggerOrJoin(ctx, st, indexer.SyncOptions{
			Drivers: []string{"codex"},
			OnProgress: func(driver, message string, current, total int) {
				once.Do(func() {
					close(syncInProgress)
					<-releaseSync
				})
			},
		}, 0)
		select {
		case <-syncInProgress:
		case <-time.After(3 * time.Second):
			close(releaseSync)
			t.Fatal("timed out waiting for timeout-test SyncAll barrier")
		}

		t0 := time.Now()
		waitCtx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
		defer cancel()
		ok := scTimeout.bg.WaitForMaintenance(waitCtx)
		elapsed := time.Since(t0)
		if ok {
			close(releaseSync)
			t.Fatalf("expected WaitForMaintenance to time out (ok=false) while SyncAll remained blocked")
		}
		if elapsed < 50*time.Millisecond || elapsed > 500*time.Millisecond {
			close(releaseSync)
			t.Fatalf("expected WaitForMaintenance timeout around 80ms, got %v", elapsed)
		}

		// Cleanly release and drain so background goroutine finishes before TempDir cleanup.
		close(releaseSync)
		cleanupCtx, cleanupCancel := context.WithTimeout(ctx, 3*time.Second)
		defer cleanupCancel()
		if !scTimeout.bg.WaitForMaintenance(cleanupCtx) {
			t.Fatalf("cleanup WaitForMaintenance timed out after releasing barrier")
		}
	})
}

func TestServeBroker_ProbeHandshakeReportsSchemaVersionAndExitsCleanly(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("UDS broker is Unix-only")
	}
	lapHome, err := os.MkdirTemp("/tmp", "lap-bprobe-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(lapHome)
	sockPath := filepath.Join(lapHome, "mcp.sock")
	t.Setenv("LAP_HOME", lapHome)
	t.Setenv("LAP_MCP_BROKER_SOCK", sockPath)

	brokerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		errCh <- ServeBroker(brokerCtx, "0.1.22-test", BrokerOptions{
			SocketPath:             sockPath,
			IdleTimeout:            5 * time.Second,
			DisableHotReload:       true,
			DisableBackgroundPrune: true,
			Ready:                  ready,
		})
	}()
	select {
	case <-ready:
	case err := <-errCh:
		t.Fatalf("ServeBroker exited before ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for ServeBroker ready")
	}

	conn, err := net.DialTimeout("unix", sockPath, time.Second)
	if err != nil {
		t.Fatalf("dial broker: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if _, err := conn.Write([]byte("{\"v\":1,\"version\":\"probe\",\"probe\":true}\n")); err != nil {
		t.Fatalf("write probe hello: %v", err)
	}
	br := bufio.NewReader(conn)
	line, err := br.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read probe ack: %v", err)
	}
	var ack brokerAck
	if err := json.Unmarshal(line, &ack); err != nil {
		t.Fatalf("unmarshal probe ack: %v (%q)", err, string(line))
	}
	if !ack.OK || ack.Version != "0.1.22-test" || ack.PID != os.Getpid() || ack.SchemaVersion != store.CurrentReaderSchemaVersion {
		t.Fatalf("unexpected broker probe ack: %+v", ack)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("ServeBroker shutdown error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for ServeBroker shutdown")
	}
}
