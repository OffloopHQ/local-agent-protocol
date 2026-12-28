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

func setupBrokerTestEnv(t *testing.T, prefix string) (dbPath, sockPath string) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("UDS broker test requires Unix domain sockets")
	}
	lapHome, err := os.MkdirTemp("/tmp", prefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(lapHome) })
	dbPath = filepath.Join(lapHome, "state.db")
	sockPath = filepath.Join(lapHome, "mcp.sock")
	t.Setenv("LAP_HOME", lapHome)
	t.Setenv("LAP_MCP_BROKER_SOCK", sockPath)
	return dbPath, sockPath
}

func seedLegacyTranscriptTestDB(t *testing.T, dbPath, sessionURI, snippet string) {
	t.Helper()
	ctx := context.Background()
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	if err := applyMigrationsUpToNoLock(ctx, rawDB, dbPath, LegacyWritableReaderSchemaVersion); err != nil {
		t.Fatal(err)
	}
	if sessionURI != "" {
		if _, err := rawDB.Exec(`
			INSERT INTO transcript_events (session_uri, turn_id, seq, role, kind, tool_name, files_touched, text_snippet, raw_file, raw_offset, raw_len, created_at)
			VALUES (?, '', 1, 'user', 'message', '', '', ?, '/tmp/seed.jsonl', 0, 24, 1000)
		`, sessionURI, snippet); err != nil {
			t.Fatal(err)
		}
	}
}

func startMockBrokerUDS(t *testing.T, sockPath string, ackPayload map[string]any) func() {
	t.Helper()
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
				if _, err := bufio.NewReader(c).ReadBytes('\n'); err != nil {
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

func holdMockStartupLock(t *testing.T, sockPath string) func() {
	t.Helper()
	f, err := os.OpenFile(sockPath+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if acq, lockErr := tryLockFile(f); lockErr != nil || !acq {
		_ = f.Close()
		t.Fatalf("failed to hold mock startup lock: acq=%v err=%v", acq, lockErr)
	}
	return func() {
		_ = unlockFile(f)
		_ = f.Close()
	}
}

func assertSearchableTokens(t *testing.T, st *Store, tokens ...string) {
	t.Helper()
	for _, tok := range tokens {
		if h, err := st.SearchTranscripts(context.Background(), tok, 5); err != nil || len(h) != 1 {
			t.Fatalf("expected %q searchable (1 hit), got %+v err=%v", tok, h, err)
		}
	}
}

func TestOpen_DefersCompressionUpgradeWhenLegacyMCPBrokerActive(t *testing.T) {
	ctx := context.Background()
	dbPath, sockPath := setupBrokerTestEnv(t, "lap-bp-")
	seedLegacyTranscriptTestDB(t, dbPath, "lap://codex/legacy-broker-s1", "legacy_broker_seed_token")

	stopLegacy := startMockBrokerUDS(t, sockPath, map[string]any{"ok": true, "version": "0.1.21", "pid": 999991})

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
	if deferred, reason := st1.DeferredCompressionUpgrade(); !deferred || !strings.Contains(reason, "0.1.21") || !strings.Contains(reason, "999991") {
		stopLegacy()
		_ = st1.Close()
		t.Fatalf("expected DeferredCompressionUpgrade with legacy broker version/pid, got deferred=%v reason=%q", deferred, reason)
	}
	var ver int64
	if err := st1.sqldb.QueryRowContext(ctx, `SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`).Scan(&ver); err != nil || ver != LegacyWritableReaderSchemaVersion {
		stopLegacy()
		_ = st1.Close()
		t.Fatalf("expected schema v%d while legacy broker active, got v%d err=%v", LegacyWritableReaderSchemaVersion, ver, err)
	}
	if err := st1.InsertTranscriptEvent(ctx, &TranscriptEvent{
		SessionURI: "lap://codex/legacy-broker-s1", Seq: 2, Role: "assistant", Kind: "message",
		TextSnippet: "deferred_v8_write_token", RawFile: "/tmp/lb.jsonl", RawOffset: 24, RawLen: 24, CreatedAt: 2000,
	}); err != nil {
		stopLegacy()
		_ = st1.Close()
		t.Fatalf("v8 write during deferred upgrade failed: %v", err)
	}
	assertSearchableTokens(t, st1, "deferred_v8_write_token")
	_ = st1.Close()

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
	assertSearchableTokens(t, st2, "legacy_broker_seed_token", "deferred_v8_write_token")
}

func TestOpen_BrokerProbeRespectsSchemaVersionScopeAndBlocksDowngrade(t *testing.T) {
	ctx := context.Background()
	dbPath, sockPath := setupBrokerTestEnv(t, "lap-bp2-")
	seedLegacyTranscriptTestDB(t, dbPath, "", "")

	stopV9Broker := startMockBrokerUDS(t, sockPath, map[string]any{
		"ok": true, "version": "0.1.22", "pid": 999992, "schemaVersion": CurrentReaderSchemaVersion,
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

	if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
		SessionURI: "lap://codex/down-guard", Seq: 1, Role: "tool", Kind: "tool_result",
		TextSnippet: makeCompressibleSnippet("broker_down_guard", 14), RawFile: "/tmp/dg.jsonl", RawOffset: 0, RawLen: 700, CreatedAt: 1000,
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

	stopV9Broker()
	if rep, err := st.DowngradeLegacyTranscriptSchema(ctx); err != nil || rep.SchemaVersion != LegacyWritableReaderSchemaVersion {
		t.Fatalf("expected downgrade to succeed once broker stopped, got rep=%+v err=%v", rep, err)
	}

	// Separate private DB is unaffected by another DB's active legacy broker.
	otherDB := filepath.Join(t.TempDir(), "state.db")
	seedLegacyTranscriptTestDB(t, otherDB, "", "")
	stopUnrelated := startMockBrokerUDS(t, sockPath, map[string]any{"ok": true, "version": "0.1.21", "pid": 999993})
	defer stopUnrelated()

	otherSt, err := Open(ctx, otherDB)
	if err != nil {
		t.Fatalf("Open separate DB failed: %v", err)
	}
	defer otherSt.Close()
	if !otherSt.NormalizedTranscriptSchema() {
		t.Fatalf("unrelated broker on %s must not block upgrade of %s", sockPath, otherDB)
	}
}

func TestOpen_DefersDuringLegacyBrokerStartupWindowBeforeListenAndAllowsNewBrokerSelfStart(t *testing.T) {
	ctx := context.Background()

	t.Run("legacy_broker_opened_v8_paused_before_listen", func(t *testing.T) {
		dbPath, sockPath := setupBrokerTestEnv(t, "lap-bp-start-")
		seedLegacyTranscriptTestDB(t, dbPath, "lap://codex/startup-win", "startup_window_seed")

		legacyDB, err := sql.Open("sqlite", dbPath+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
		if err != nil {
			t.Fatal(err)
		}
		defer legacyDB.Close()
		defer holdMockStartupLock(t, sockPath)()

		cliSt, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("Open during broker startup window failed: %v", err)
		}
		defer cliSt.Close()
		if cliSt.NormalizedTranscriptSchema() {
			t.Fatalf("Open MUST defer v9 while <sockPath>.lock is held")
		}
		if def, reason := cliSt.DeferredCompressionUpgrade(); !def || !strings.Contains(reason, "starting") {
			t.Fatalf("expected deferred reason mentioning starting broker, got def=%v reason=%q", def, reason)
		}
		var uri string
		if err := legacyDB.QueryRow(`SELECT session_uri FROM transcript_events WHERE seq = 1`).Scan(&uri); err != nil || uri != "lap://codex/startup-win" {
			t.Fatalf("legacy broker v8 query failed during startup window: uri=%q err=%v", uri, err)
		}
	})

	t.Run("new_broker_self_start_does_not_deadlock_or_self_defer", func(t *testing.T) {
		dbPath, sockPath := setupBrokerTestEnv(t, "lap-bp-self-")
		seedLegacyTranscriptTestDB(t, dbPath, "", "")
		defer holdMockStartupLock(t, sockPath)()

		st, err := Open(WithBrokerStartupSocket(ctx, sockPath), dbPath)
		if err != nil {
			t.Fatalf("new broker self-start Open failed: %v", err)
		}
		defer st.Close()
		if !st.NormalizedTranscriptSchema() {
			t.Fatalf("new broker self-start MUST NOT defer to v8 due to its own startup lock")
		}
		if def, _ := st.DeferredCompressionUpgrade(); def {
			t.Fatalf("new broker self-start should not report deferred upgrade")
		}
		if _, err := st.DowngradeLegacyTranscriptSchema(ctx); err == nil || !strings.Contains(err.Error(), "starting") {
			t.Fatalf("expected downgrade to refuse while broker startup lock is held, got %v", err)
		}
	})
}

func TestOpen_SharedLegacyLeaseProtectsOpenV8StoreAfterLegacyBrokerExits(t *testing.T) {
	ctx := context.Background()
	dbPath, sockPath := setupBrokerTestEnv(t, "lap-bp-lease-")
	seedLegacyTranscriptTestDB(t, dbPath, "lap://codex/lease-s1", "lease_seed_token")

	stopLegacy := startMockBrokerUDS(t, sockPath, map[string]any{"ok": true, "version": "0.1.21", "pid": 999994})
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
	stopLegacy() // Legacy broker exits while st1 remains open!

	st2, err := Open(ctx, dbPath)
	if err != nil {
		_ = st1.Close()
		t.Fatalf("st2 Open while st1 holds legacy lease failed: %v", err)
	}
	if st2.NormalizedTranscriptSchema() {
		_ = st1.Close()
		_ = st2.Close()
		t.Fatalf("st2 MUST NOT upgrade to v9 while st1 holds deferred v8 lease")
	}
	if def2, _ := st2.DeferredCompressionUpgrade(); !def2 {
		_ = st1.Close()
		_ = st2.Close()
		t.Fatalf("expected st2 to report DeferredCompressionUpgrade=true")
	}

	for _, w := range []struct {
		st  *Store
		seq int
		tok string
	}{
		{st1, 2, "lease_st1_write_token"},
		{st2, 3, "lease_st2_write_token"},
	} {
		if err := w.st.InsertTranscriptEvent(ctx, &TranscriptEvent{
			SessionURI: "lap://codex/lease-s1", Seq: w.seq, Role: "user", Kind: "message",
			TextSnippet: w.tok, RawFile: "/tmp/lease.jsonl", RawOffset: int64(w.seq * 20), RawLen: 24, CreatedAt: int64(w.seq * 1000),
		}); err != nil {
			_ = st1.Close()
			_ = st2.Close()
			t.Fatalf("v8 write %s failed: %v", w.tok, err)
		}
	}
	assertSearchableTokens(t, st1, "lease_seed_token", "lease_st1_write_token", "lease_st2_write_token")
	assertSearchableTokens(t, st2, "lease_seed_token", "lease_st1_write_token", "lease_st2_write_token")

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
	assertSearchableTokens(t, st4, "lease_seed_token", "lease_st1_write_token", "lease_st2_write_token")
}

func TestBrokerProbe_DeterministicStartupToListenHandoffUpgradeAndDowngrade(t *testing.T) {
	ctx := context.Background()
	dbPath, sockPath := setupBrokerTestEnv(t, "lap-bp-handoff-")
	seedLegacyTranscriptTestDB(t, dbPath, "", "")

	var stopHandoff func()
	origHook := afterStartupLockCheckTestHook
	afterStartupLockCheckTestHook = func(sp string) {
		if sp == filepath.Clean(sockPath) && stopHandoff == nil {
			stopHandoff = startMockBrokerUDS(t, sockPath, map[string]any{"ok": true, "version": "0.1.21", "pid": 999995})
		}
	}
	stUp, err := Open(ctx, dbPath)
	afterStartupLockCheckTestHook = origHook
	if err != nil {
		if stopHandoff != nil {
			stopHandoff()
		}
		t.Fatalf("Open across handoff failed: %v", err)
	}
	if stUp.NormalizedTranscriptSchema() {
		_ = stUp.Close()
		if stopHandoff != nil {
			stopHandoff()
		}
		t.Fatalf("Open MUST detect legacy broker across startup->listen handoff")
	}
	if def, reason := stUp.DeferredCompressionUpgrade(); !def || !strings.Contains(reason, "999995") {
		_ = stUp.Close()
		if stopHandoff != nil {
			stopHandoff()
		}
		t.Fatalf("expected handoff deferral naming pid 999995, got def=%v reason=%q", def, reason)
	}
	_ = stUp.Close()
	if stopHandoff != nil {
		stopHandoff()
	}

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
				"ok": true, "version": "0.1.22", "pid": 999996, "schemaVersion": CurrentReaderSchemaVersion,
			})
		}
	}
	_, downErr := stV9.DowngradeLegacyTranscriptSchema(ctx)
	afterStartupLockCheckTestHook = origHook
	if stopDownHandoff != nil {
		stopDownHandoff()
	}
	if downErr == nil || !strings.Contains(downErr.Error(), "999996") || !stV9.NormalizedTranscriptSchema() {
		t.Fatalf("expected downgrade refusal across handoff (pid 999996) preserving v9, got %v", downErr)
	}
}

func TestOpenForReader_AllowWritableLegacyFailsClosedOnLeaseErrorAndBlocksCrossProcessUpgrade(t *testing.T) {
	ctx := context.Background()

	t.Run("injected_shared_lease_failure_fails_closed", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "state.db")
		seedLegacyTranscriptTestDB(t, dbPath, "", "")

		origFn := acquireLegacyLeaseSharedFn
		acquireLegacyLeaseSharedFn = func(string) (func(), bool) { return nil, false }
		defer func() { acquireLegacyLeaseSharedFn = origFn }()

		st, mode, err := OpenForReader(ctx, dbPath, OpenForReaderOpts{AllowWritableLegacyTranscriptSchema: true})
		if st != nil {
			_ = st.Close()
		}
		if !errors.Is(err, ErrDBLockTimeout) || mode == ReaderDBModeRWIndexed {
			t.Fatalf("expected ErrDBLockTimeout and non-rw_indexed when shared lease fails, got mode=%s err=%v", mode, err)
		}
	})

	t.Run("cross_process_subprocess_legacy_lease_blocks_then_allows_upgrade", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("subprocess flock test is Unix-specific here")
		}
		dbPath := filepath.Join(t.TempDir(), "state.db")
		seedLegacyTranscriptTestDB(t, dbPath, "lap://codex/xproc-lease", "xproc_lease_token")

		cmd := exec.Command(os.Args[0], "-test.run=^TestHelperProcess_HoldLegacyReaderLease$")
		cmd.Env = append(os.Environ(), "LAP_TEST_HOLD_LEGACY_LEASE=1", "LAP_TEST_LEASE_DB="+dbPath)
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
		if line, err := bufio.NewReader(stdoutPipe).ReadString('\n'); err != nil || strings.TrimSpace(line) != "LEASE_HELD" {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("helper subprocess did not signal LEASE_HELD: line=%q err=%v", line, err)
		}

		parentSt, err := Open(ctx, dbPath)
		if err != nil {
			_ = stdinPipe.Close()
			_ = cmd.Wait()
			t.Fatalf("parent Open failed: %v", err)
		}
		if parentSt.NormalizedTranscriptSchema() {
			_ = parentSt.Close()
			_ = stdinPipe.Close()
			_ = cmd.Wait()
			t.Fatalf("parent Open MUST defer v9 while separate OS subprocess holds legacy v8 lease")
		}
		_ = parentSt.Close()

		_, _ = io.WriteString(stdinPipe, "release\n")
		_ = stdinPipe.Close()
		if err := cmd.Wait(); err != nil {
			t.Fatalf("lease helper subprocess failed: %v", err)
		}

		upgradedSt, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("parent Open after subprocess exit failed: %v", err)
		}
		defer upgradedSt.Close()
		if !upgradedSt.NormalizedTranscriptSchema() {
			t.Fatalf("expected parent Open to upgrade to v9 after subprocess exited")
		}
		assertSearchableTokens(t, upgradedSt, "xproc_lease_token")
	})
}

func TestHelperProcess_HoldLegacyReaderLease(t *testing.T) {
	if os.Getenv("LAP_TEST_HOLD_LEGACY_LEASE") != "1" {
		return
	}
	st, mode, err := OpenForReader(context.Background(), os.Getenv("LAP_TEST_LEASE_DB"), OpenForReaderOpts{
		AllowWritableLegacyTranscriptSchema: true,
	})
	if err != nil || mode != ReaderDBModeRWIndexed {
		fmt.Fprintf(os.Stderr, "helper open failed: mode=%s err=%v\n", mode, err)
		os.Exit(2)
	}
	fmt.Println("LEASE_HELD")
	_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
	var uri string
	if err := st.sqldb.QueryRow(`SELECT session_uri FROM transcript_events WHERE seq = 1`).Scan(&uri); err != nil || uri != "lap://codex/xproc-lease" {
		fmt.Fprintf(os.Stderr, "helper v8 read failed before exit: uri=%q err=%v\n", uri, err)
		_ = st.Close()
		os.Exit(3)
	}
	_ = st.Close()
	os.Exit(0)
}
