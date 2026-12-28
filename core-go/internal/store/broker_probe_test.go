package store

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func startMockBrokerUDS(t *testing.T, sockPath string, ackPayload map[string]any) (stop func()) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("UDS broker sockets are Unix-only")
	}
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen mock broker unix %s: %v", sockPath, err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(time.Second))
				br := bufio.NewReader(c)
				if _, err := br.ReadBytes('\n'); err != nil {
					return
				}
				raw, _ := json.Marshal(ackPayload)
				_, _ = c.Write(append(raw, '\n'))
			}(conn)
		}
	}()
	return func() {
		_ = ln.Close()
		<-done
		_ = os.Remove(sockPath)
	}
}

func TestOpen_DefersCompressionUpgradeWhenLegacyMCPBrokerActive(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("UDS broker probe test requires Unix domain sockets")
	}
	ctx := context.Background()
	lapHome, err := os.MkdirTemp("/tmp", "lap-bp-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(lapHome)
	dbPath := filepath.Join(lapHome, "state.db")
	sockPath := filepath.Join(lapHome, "mcp.sock")
	t.Setenv("LAP_HOME", lapHome)
	t.Setenv("LAP_MCP_BROKER_SOCK", sockPath)

	// 1. Seed a legacy v8 database with one existing transcript event.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, LegacyWritableReaderSchemaVersion); err != nil {
		_ = rawDB.Close()
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`
		INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
		VALUES ('lap://codex/legacy-broker-s1', '', 1, 'user', 'message', '', '', 'legacy_broker_seed_token', '/tmp/lb.jsonl', 0, 24, 1000)
	`); err != nil {
		_ = rawDB.Close()
		t.Fatal(err)
	}
	_ = rawDB.Close()

	// 2. Start a mock legacy v0.1.21 MCP broker (omits schemaVersion in brokerAck).
	stopLegacy := startMockBrokerUDS(t, sockPath, map[string]any{
		"ok":      true,
		"version": "0.1.21",
		"pid":     999991,
	})

	st1, err := Open(ctx, dbPath)
	if err != nil {
		stopLegacy()
		t.Fatalf("Open while legacy broker active failed: %v", err)
	}
	if st1.NormalizedTranscriptSchema() {
		stopLegacy()
		_ = st1.Close()
		t.Fatalf("Open MUST defer v9 upgrade while legacy MCP broker is active")
	}
	deferred, reason := st1.DeferredCompressionUpgrade()
	if !deferred || !strings.Contains(reason, "0.1.21") || !strings.Contains(reason, "999991") {
		stopLegacy()
		_ = st1.Close()
		t.Fatalf("expected DeferredCompressionUpgrade with legacy broker version/pid, got deferred=%v reason=%q", deferred, reason)
	}
	var ver int64
	if err := st1.sqldb.QueryRowContext(ctx, `SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`).Scan(&ver); err != nil || ver != LegacyWritableReaderSchemaVersion {
		stopLegacy()
		_ = st1.Close()
		t.Fatalf("expected schema to remain v%d while legacy broker active, got v%d err=%v", LegacyWritableReaderSchemaVersion, ver, err)
	}

	// Normal v8 reads and writes MUST keep working cleanly in deferred mode!
	if err := st1.InsertTranscriptEvent(ctx, &TranscriptEvent{
		SessionURI:  "lap://codex/legacy-broker-s1",
		Seq:         2,
		Role:        "assistant",
		Kind:        "message",
		TextSnippet: "deferred_v8_write_token",
		RawFile:     "/tmp/lb.jsonl",
		RawOffset:   24,
		RawLen:      24,
		CreatedAt:   2000,
	}); err != nil {
		stopLegacy()
		_ = st1.Close()
		t.Fatalf("v8 write during deferred upgrade failed: %v", err)
	}
	hits, err := st1.SearchTranscripts(ctx, "deferred_v8_write_token", 5)
	if err != nil || len(hits) != 1 {
		stopLegacy()
		_ = st1.Close()
		t.Fatalf("expected v8 search hit during deferred mode, got %+v err=%v", hits, err)
	}
	_ = st1.Close()

	// 3. Stop the legacy broker -> next Open automatically completes upgrade to v9 preserving all events!
	stopLegacy()

	st2, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open after legacy broker stopped failed: %v", err)
	}
	defer st2.Close()
	if !st2.NormalizedTranscriptSchema() {
		t.Fatalf("expected automatic upgrade to v9 once legacy broker exited")
	}
	if def2, _ := st2.DeferredCompressionUpgrade(); def2 {
		t.Fatalf("expected DeferredCompressionUpgrade == false after upgrade completed")
	}
	for _, tok := range []string{"legacy_broker_seed_token", "deferred_v8_write_token"} {
		h, err := st2.SearchTranscripts(ctx, tok, 5)
		if err != nil || len(h) != 1 {
			t.Fatalf("expected %s searchable after deferred->v9 upgrade, got %+v err=%v", tok, h, err)
		}
	}
}

func TestOpen_BrokerProbeRespectsSchemaVersionScopeAndBlocksDowngrade(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("UDS broker probe test requires Unix domain sockets")
	}
	ctx := context.Background()
	lapHome, err := os.MkdirTemp("/tmp", "lap-bp2-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(lapHome)
	dbPath := filepath.Join(lapHome, "state.db")
	sockPath := filepath.Join(lapHome, "mcp.sock")
	t.Setenv("LAP_HOME", lapHome)
	t.Setenv("LAP_MCP_BROKER_SOCK", sockPath)

	// 1. Broker advertising schemaVersion=9 does NOT block v8 -> v9 upgrade.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, LegacyWritableReaderSchemaVersion); err != nil {
		_ = rawDB.Close()
		t.Fatal(err)
	}
	_ = rawDB.Close()

	stopV9Broker := startMockBrokerUDS(t, sockPath, map[string]any{
		"ok":            true,
		"version":       "0.1.22",
		"pid":           999992,
		"schemaVersion": CurrentReaderSchemaVersion,
	})
	st, err := Open(ctx, dbPath)
	if err != nil {
		stopV9Broker()
		t.Fatalf("Open with v9-capable broker failed: %v", err)
	}
	defer st.Close()
	if !st.NormalizedTranscriptSchema() {
		stopV9Broker()
		t.Fatalf("v9-capable broker should not defer v9 upgrade")
	}

	// 2. While the v9 broker is active on this DB, DowngradeLegacyTranscriptSchema MUST refuse cleanly!
	if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
		SessionURI:  "lap://codex/down-guard",
		Seq:         1,
		Role:        "tool",
		Kind:        "tool_result",
		TextSnippet: makeCompressibleSnippet("broker_down_guard", 14),
		RawFile:     "/tmp/dg.jsonl",
		RawOffset:   0,
		RawLen:      700,
		CreatedAt:   1000,
	}); err != nil {
		stopV9Broker()
		t.Fatal(err)
	}
	if _, err := st.DowngradeLegacyTranscriptSchema(ctx); err == nil || !strings.Contains(err.Error(), "999992") {
		stopV9Broker()
		t.Fatalf("expected downgrade refusal naming active broker pid 999992, got %v", err)
	}
	if !st.NormalizedTranscriptSchema() {
		stopV9Broker()
		t.Fatalf("v9 schema must stay intact after broker-blocked downgrade")
	}

	// 3. Once broker stops, downgrade succeeds cleanly!
	stopV9Broker()
	rep, err := st.DowngradeLegacyTranscriptSchema(ctx)
	if err != nil || rep.SchemaVersion != LegacyWritableReaderSchemaVersion {
		t.Fatalf("expected downgrade to succeed once broker stopped, got rep=%+v err=%v", rep, err)
	}

	// 4. Separate private DB is unaffected by another DB's active legacy broker!
	otherDir := t.TempDir()
	otherDB := filepath.Join(otherDir, "state.db")
	rawOther, err := sql.Open("sqlite", otherDB)
	if err != nil {
		t.Fatal(err)
	}
	if err := applyMigrationsUpToNoLock(ctx, rawOther, otherDB, LegacyWritableReaderSchemaVersion); err != nil {
		_ = rawOther.Close()
		t.Fatal(err)
	}
	_ = rawOther.Close()

	stopUnrelated := startMockBrokerUDS(t, sockPath, map[string]any{
		"ok":      true,
		"version": "0.1.21",
		"pid":     999993,
	})
	defer stopUnrelated()

	otherSt, err := Open(ctx, otherDB)
	if err != nil {
		t.Fatalf("Open separate DB failed: %v", err)
	}
	defer otherSt.Close()
	if !otherSt.NormalizedTranscriptSchema() {
		t.Fatalf("unrelated broker on %s must not block upgrade of %s", sockPath, otherDB)
	}
	_ = fmt.Sprintf("verified broker isolation for %s", otherDB)
}
