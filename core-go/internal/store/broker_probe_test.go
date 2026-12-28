package store

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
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

func TestOpen_DefersDuringLegacyBrokerStartupWindowBeforeListenAndAllowsNewBrokerSelfStart(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("UDS broker startup-lock test requires Unix domain sockets")
	}
	ctx := context.Background()

	t.Run("legacy_broker_opened_v8_paused_before_listen", func(t *testing.T) {
		lapHome, err := os.MkdirTemp("/tmp", "lap-bp-start-")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(lapHome)
		dbPath := filepath.Join(lapHome, "state.db")
		sockPath := filepath.Join(lapHome, "mcp.sock")
		t.Setenv("LAP_HOME", lapHome)
		t.Setenv("LAP_MCP_BROKER_SOCK", sockPath)

		// 1. Seed legacy v8 DB and simulate legacy broker having completed store.Open
		//    (migrate.lock released) while its parent shim still holds <sockPath>.lock
		//    and net.Listen has NOT been called yet.
		legacyDB, err := sql.Open("sqlite", dbPath+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
		if err != nil {
			t.Fatal(err)
		}
		defer legacyDB.Close()
		if err := applyMigrationsUpToNoLock(ctx, legacyDB, dbPath, LegacyWritableReaderSchemaVersion); err != nil {
			t.Fatal(err)
		}
		if _, err := legacyDB.Exec(`
			INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
			VALUES ('lap://codex/startup-win', '', 1, 'user', 'message', '', '', 'startup_window_seed', '/tmp/sw.jsonl', 0, 20, 1000)
		`); err != nil {
			t.Fatal(err)
		}

		lockFile, err := os.OpenFile(sockPath+".lock", os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		acq, lockErr := tryLockFile(lockFile)
		if lockErr != nil || !acq {
			_ = lockFile.Close()
			t.Fatalf("failed to hold mock parent startup lock: acq=%v err=%v", acq, lockErr)
		}
		defer func() {
			_ = unlockFile(lockFile)
			_ = lockFile.Close()
		}()

		// 2. Concurrent new CLI calls Open() during this startup window -> MUST defer v9!
		cliSt, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("Open during broker startup window failed: %v", err)
		}
		if cliSt.NormalizedTranscriptSchema() {
			_ = cliSt.Close()
			t.Fatalf("Open MUST defer v9 while <sockPath>.lock is held (broker starting before net.Listen)")
		}
		def, reason := cliSt.DeferredCompressionUpgrade()
		if !def || !strings.Contains(reason, "starting") {
			_ = cliSt.Close()
			t.Fatalf("expected deferred reason mentioning starting broker, got def=%v reason=%q", def, reason)
		}

		// Legacy broker's cached v8 SQL querying session_uri MUST still succeed!
		var uri string
		if err := legacyDB.QueryRow(`SELECT session_uri FROM transcript_events WHERE seq = 1`).Scan(&uri); err != nil || uri != "lap://codex/startup-win" {
			_ = cliSt.Close()
			t.Fatalf("legacy broker v8 query failed during startup window: uri=%q err=%v", uri, err)
		}
		_ = cliSt.Close()
	})

	t.Run("new_broker_self_start_does_not_deadlock_or_self_defer", func(t *testing.T) {
		lapHome, err := os.MkdirTemp("/tmp", "lap-bp-self-")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(lapHome)
		dbPath := filepath.Join(lapHome, "state.db")
		sockPath := filepath.Join(lapHome, "mcp.sock")
		t.Setenv("LAP_HOME", lapHome)
		t.Setenv("LAP_MCP_BROKER_SOCK", sockPath)

		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, LegacyWritableReaderSchemaVersion); err != nil {
			_ = rawDB.Close()
			t.Fatal(err)
		}
		_ = rawDB.Close()

		// Simulate new parent shim holding <sockPath>.lock while spawning new ServeBroker.
		lockFile, err := os.OpenFile(sockPath+".lock", os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		acq, lockErr := tryLockFile(lockFile)
		if lockErr != nil || !acq {
			_ = lockFile.Close()
			t.Fatalf("failed to hold parent startup lock: acq=%v err=%v", acq, lockErr)
		}
		defer func() {
			_ = unlockFile(lockFile)
			_ = lockFile.Close()
		}()

		// New ServeBroker passes WithBrokerStartupSocket(ctx, sockPath) -> upgrades cleanly to v9!
		st, err := Open(WithBrokerStartupSocket(ctx, sockPath), dbPath)
		if err != nil {
			t.Fatalf("new broker self-start Open failed: %v", err)
		}
		defer st.Close()
		if !st.NormalizedTranscriptSchema() {
			t.Fatalf("new broker self-start MUST NOT defer to v8 due to its own parent shim's startup lock")
		}
		if def, _ := st.DeferredCompressionUpgrade(); def {
			t.Fatalf("new broker self-start should not report deferred upgrade")
		}

		// Meanwhile, an unrelated downgrade call (without WithBrokerStartupSocket) MUST refuse while startup lock is held!
		if _, err := st.DowngradeLegacyTranscriptSchema(ctx); err == nil || !strings.Contains(err.Error(), "starting") {
			t.Fatalf("expected downgrade to refuse while broker startup lock is held, got %v", err)
		}
	})
}

func TestOpen_SharedLegacyLeaseProtectsOpenV8StoreAfterLegacyBrokerExits(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("UDS broker probe test requires Unix domain sockets")
	}
	ctx := context.Background()
	lapHome, err := os.MkdirTemp("/tmp", "lap-bp-lease-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(lapHome)
	dbPath := filepath.Join(lapHome, "state.db")
	sockPath := filepath.Join(lapHome, "mcp.sock")
	t.Setenv("LAP_HOME", lapHome)
	t.Setenv("LAP_MCP_BROKER_SOCK", sockPath)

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
		VALUES ('lap://codex/lease-s1', '', 1, 'user', 'message', '', '', 'lease_seed_token', '/tmp/lease.jsonl', 0, 20, 1000)
	`); err != nil {
		_ = rawDB.Close()
		t.Fatal(err)
	}
	_ = rawDB.Close()

	// 1. Start mock legacy v0.1.21 broker and open st1 (e.g. long-lived HTTP MCP) -> defers to v8 and holds shared lease.
	stopLegacy := startMockBrokerUDS(t, sockPath, map[string]any{
		"ok":      true,
		"version": "0.1.21",
		"pid":     999994,
	})
	st1, err := Open(ctx, dbPath)
	if err != nil {
		stopLegacy()
		t.Fatalf("st1 Open failed: %v", err)
	}
	if st1.NormalizedTranscriptSchema() {
		stopLegacy()
		_ = st1.Close()
		t.Fatalf("expected st1 to defer v9 while legacy broker active")
	}

	// 2. Legacy broker exits while st1 REMAINS OPEN!
	stopLegacy()

	// 3. Second Open (e.g. BackgroundSyncManager or another CLI) MUST observe st1's shared
	//    legacy lease, stay on v8, and allow BOTH st1 and st2 to read & write without error!
	st2, err := Open(ctx, dbPath)
	if err != nil {
		_ = st1.Close()
		t.Fatalf("st2 Open while st1 holds legacy lease failed: %v", err)
	}
	if st2.NormalizedTranscriptSchema() {
		_ = st1.Close()
		_ = st2.Close()
		t.Fatalf("st2 MUST NOT upgrade to v9 while st1 still holds an open deferred v8 Store")
	}
	if def2, _ := st2.DeferredCompressionUpgrade(); !def2 {
		_ = st1.Close()
		_ = st2.Close()
		t.Fatalf("expected st2 to report DeferredCompressionUpgrade=true")
	}

	if err := st1.InsertTranscriptEvent(ctx, &TranscriptEvent{
		SessionURI: "lap://codex/lease-s1", Seq: 2, Role: "user", Kind: "message",
		TextSnippet: "lease_st1_write_token", RawFile: "/tmp/lease.jsonl", RawOffset: 20, RawLen: 24, CreatedAt: 2000,
	}); err != nil {
		_ = st1.Close()
		_ = st2.Close()
		t.Fatalf("st1 v8 write after st2 Open failed: %v", err)
	}
	if err := st2.InsertTranscriptEvent(ctx, &TranscriptEvent{
		SessionURI: "lap://codex/lease-s1", Seq: 3, Role: "assistant", Kind: "message",
		TextSnippet: "lease_st2_write_token", RawFile: "/tmp/lease.jsonl", RawOffset: 44, RawLen: 24, CreatedAt: 3000,
	}); err != nil {
		_ = st1.Close()
		_ = st2.Close()
		t.Fatalf("st2 v8 write failed: %v", err)
	}
	for _, tok := range []string{"lease_seed_token", "lease_st1_write_token", "lease_st2_write_token"} {
		if h, err := st1.SearchTranscripts(ctx, tok, 5); err != nil || len(h) != 1 {
			_ = st1.Close()
			_ = st2.Close()
			t.Fatalf("st1 search %s failed: hits=%+v err=%v", tok, h, err)
		}
		if h, err := st2.SearchTranscripts(ctx, tok, 5); err != nil || len(h) != 1 {
			_ = st1.Close()
			_ = st2.Close()
			t.Fatalf("st2 search %s failed: hits=%+v err=%v", tok, h, err)
		}
	}

	// 4. Close st1 while st2 stays open -> st3 STILL defers to v8!
	_ = st1.Close()
	st3, err := Open(ctx, dbPath)
	if err != nil {
		_ = st2.Close()
		t.Fatalf("st3 Open failed: %v", err)
	}
	if st3.NormalizedTranscriptSchema() {
		_ = st2.Close()
		_ = st3.Close()
		t.Fatalf("st3 MUST still defer v9 while st2 holds shared legacy lease")
	}

	// 5. Close ALL remaining v8 Stores -> st4 automatically upgrades to v9 with all 3 events intact!
	_ = st2.Close()
	_ = st3.Close()

	st4, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("st4 Open after all legacy leases closed failed: %v", err)
	}
	defer st4.Close()
	if !st4.NormalizedTranscriptSchema() {
		t.Fatalf("expected st4 to automatically upgrade to v9 once all deferred v8 stores closed")
	}
	for _, tok := range []string{"lease_seed_token", "lease_st1_write_token", "lease_st2_write_token"} {
		if h, err := st4.SearchTranscripts(ctx, tok, 5); err != nil || len(h) != 1 {
			t.Fatalf("expected %s searchable after final v9 upgrade, got %+v err=%v", tok, h, err)
		}
	}
}

func TestBrokerProbe_DeterministicStartupToListenHandoffUpgradeAndDowngrade(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("UDS broker handoff test requires Unix domain sockets")
	}
	ctx := context.Background()
	lapHome, err := os.MkdirTemp("/tmp", "lap-bp-handoff-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(lapHome)
	dbPath := filepath.Join(lapHome, "state.db")
	sockPath := filepath.Join(lapHome, "mcp.sock")
	t.Setenv("LAP_HOME", lapHome)
	t.Setenv("LAP_MCP_BROKER_SOCK", sockPath)

	// 1. Seed legacy v8 DB.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, LegacyWritableReaderSchemaVersion); err != nil {
		_ = rawDB.Close()
		t.Fatal(err)
	}
	_ = rawDB.Close()

	// 2. Deterministic handoff during UPGRADE:
	//    Startup lock check runs first (sees no lock), then BEFORE Dial runs, the hook
	//    completes the legacy broker handoff (starts listening on sockPath). Because we
	//    check startup lock FIRST and dial SECOND, Dial catches the newly listening broker
	//    and defers v9 upgrade (eliminating the dial-first TOCTOU window!).
	var stopHandoff func()
	origHook := afterStartupLockCheckTestHook
	afterStartupLockCheckTestHook = func(sp string) {
		if sp == filepath.Clean(sockPath) && stopHandoff == nil {
			stopHandoff = startMockBrokerUDS(t, sockPath, map[string]any{
				"ok":      true,
				"version": "0.1.21",
				"pid":     999995,
			})
		}
	}
	stUp, err := Open(ctx, dbPath)
	afterStartupLockCheckTestHook = origHook
	if stopHandoff != nil {
		defer stopHandoff()
	}
	if err != nil {
		t.Fatalf("Open across startup->listen handoff failed: %v", err)
	}
	if stUp.NormalizedTranscriptSchema() {
		_ = stUp.Close()
		t.Fatalf("Open MUST detect legacy broker across startup->listen handoff and defer v9")
	}
	if def, reason := stUp.DeferredCompressionUpgrade(); !def || !strings.Contains(reason, "999995") {
		_ = stUp.Close()
		t.Fatalf("expected handoff deferral naming pid 999995, got def=%v reason=%q", def, reason)
	}
	_ = stUp.Close()
	if stopHandoff != nil {
		stopHandoff()
		stopHandoff = nil
	}

	// 3. Upgrade cleanly to v9 once broker is stopped, then verify the SAME handoff blocks DOWNGRADE!
	stV9, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("clean v9 Open failed: %v", err)
	}
	defer stV9.Close()
	if !stV9.NormalizedTranscriptSchema() {
		t.Fatalf("expected clean upgrade to v9")
	}

	var stopDownHandoff func()
	afterStartupLockCheckTestHook = func(sp string) {
		if sp == filepath.Clean(sockPath) && stopDownHandoff == nil {
			stopDownHandoff = startMockBrokerUDS(t, sockPath, map[string]any{
				"ok":            true,
				"version":       "0.1.22",
				"pid":           999996,
				"schemaVersion": CurrentReaderSchemaVersion,
			})
		}
	}
	_, downErr := stV9.DowngradeLegacyTranscriptSchema(ctx)
	afterStartupLockCheckTestHook = origHook
	if stopDownHandoff != nil {
		stopDownHandoff()
	}
	if downErr == nil || !strings.Contains(downErr.Error(), "999996") {
		t.Fatalf("expected downgrade to catch newly listening broker across handoff (pid 999996), got %v", downErr)
	}
	if !stV9.NormalizedTranscriptSchema() {
		t.Fatalf("v9 schema must remain intact after handoff-blocked downgrade")
	}
}

func TestOpenForReader_AllowWritableLegacyFailsClosedOnLeaseErrorAndBlocksCrossProcessUpgrade(t *testing.T) {
	ctx := context.Background()

	// 1. Injected shared-lease acquisition failure MUST fail closed (never return unprotected rw_indexed).
	t.Run("injected_shared_lease_failure_fails_closed", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "state.db")
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, LegacyWritableReaderSchemaVersion); err != nil {
			_ = rawDB.Close()
			t.Fatal(err)
		}
		_ = rawDB.Close()

		origFn := acquireLegacyLeaseSharedFn
		acquireLegacyLeaseSharedFn = func(string) (func(), bool) { return nil, false }
		defer func() { acquireLegacyLeaseSharedFn = origFn }()

		st, mode, err := OpenForReader(ctx, dbPath, OpenForReaderOpts{
			ReadOnly:                            false,
			AllowWritableLegacyTranscriptSchema: true,
		})
		if st != nil {
			_ = st.Close()
		}
		if !errors.Is(err, ErrDBLockTimeout) || mode == ReaderDBModeRWIndexed {
			t.Fatalf("expected ErrDBLockTimeout and non-rw_indexed when shared lease fails, got mode=%s err=%v", mode, err)
		}
	})

	// 2. Real OS subprocess holds a writable legacy v8 Reader shared lease (parent in-process
	//    count is 0): parent store.Open MUST defer v9 upgrade via cross-process OS flock until
	//    subprocess exits, then upgrade cleanly to v9!
	t.Run("cross_process_subprocess_legacy_lease_blocks_then_allows_upgrade", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("subprocess flock test is Unix-specific here")
		}
		dbPath := filepath.Join(t.TempDir(), "state.db")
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
			VALUES ('lap://codex/xproc-lease', '', 1, 'user', 'message', '', '', 'xproc_lease_token', '/tmp/xp.jsonl', 0, 20, 1000)
		`); err != nil {
			_ = rawDB.Close()
			t.Fatal(err)
		}
		_ = rawDB.Close()

		cmd := exec.Command(os.Args[0], "-test.run=^TestHelperProcess_HoldLegacyReaderLease$")
		cmd.Env = append(os.Environ(),
			"LAP_TEST_HOLD_LEGACY_LEASE=1",
			"LAP_TEST_LEASE_DB="+dbPath,
		)
		stdinPipe, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		stdoutPipe, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatalf("start lease helper subprocess: %v", err)
		}
		br := bufio.NewReader(stdoutPipe)
		readyLine, err := br.ReadString('\n')
		if err != nil || strings.TrimSpace(readyLine) != "LEASE_HELD" {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("helper subprocess did not signal LEASE_HELD: line=%q err=%v", readyLine, err)
		}

		// Parent process has ZERO in-process leases; only the separate OS subprocess holds flock(LOCK_SH).
		parentSt, err := Open(ctx, dbPath)
		if err != nil {
			_ = stdinPipe.Close()
			_ = cmd.Wait()
			t.Fatalf("parent Open while subprocess holds legacy lease failed: %v", err)
		}
		if parentSt.NormalizedTranscriptSchema() {
			_ = parentSt.Close()
			_ = stdinPipe.Close()
			_ = cmd.Wait()
			t.Fatalf("parent Open MUST defer v9 upgrade while separate OS subprocess holds legacy v8 lease")
		}
		_ = parentSt.Close()

		// Release subprocess cleanly -> OS releases LOCK_SH -> parent Open now upgrades to v9!
		_, _ = io.WriteString(stdinPipe, "release\n")
		_ = stdinPipe.Close()
		if err := cmd.Wait(); err != nil {
			t.Fatalf("lease helper subprocess exited with error: %v", err)
		}

		upgradedSt, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("parent Open after subprocess exit failed: %v", err)
		}
		defer upgradedSt.Close()
		if !upgradedSt.NormalizedTranscriptSchema() {
			t.Fatalf("expected parent Open to upgrade to v9 once subprocess released cross-process legacy lease")
		}
		if h, err := upgradedSt.SearchTranscripts(ctx, "xproc_lease_token", 5); err != nil || len(h) != 1 {
			t.Fatalf("expected xproc_lease_token searchable after v9 upgrade, got %+v err=%v", h, err)
		}
	})
}

func TestHelperProcess_HoldLegacyReaderLease(t *testing.T) {
	if os.Getenv("LAP_TEST_HOLD_LEGACY_LEASE") != "1" {
		return
	}
	dbPath := os.Getenv("LAP_TEST_LEASE_DB")
	st, mode, err := OpenForReader(context.Background(), dbPath, OpenForReaderOpts{
		ReadOnly:                            false,
		AllowWritableLegacyTranscriptSchema: true,
	})
	if err != nil || mode != ReaderDBModeRWIndexed {
		fmt.Fprintf(os.Stderr, "helper open failed: mode=%s err=%v\n", mode, err)
		os.Exit(2)
	}
	fmt.Println("LEASE_HELD")
	_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
	// Verify v8 SQL still works right before closing!
	var uri string
	if err := st.sqldb.QueryRow(`SELECT session_uri FROM transcript_events WHERE seq = 1`).Scan(&uri); err != nil || uri != "lap://codex/xproc-lease" {
		fmt.Fprintf(os.Stderr, "helper v8 read failed before exit: uri=%q err=%v\n", uri, err)
		_ = st.Close()
		os.Exit(3)
	}
	_ = st.Close()
	os.Exit(0)
}
