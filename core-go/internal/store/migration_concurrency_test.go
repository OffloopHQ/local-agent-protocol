package store

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/pressly/goose/v3"
	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/spec"
)

// TestMigrationWorkerSubprocess is a self-exec helper invoked by multi-process concurrency tests
// when LAP_MIGRATE_WORKER_DB is set. In normal `go test` runs it returns immediately.
func TestMigrationWorkerSubprocess(t *testing.T) {
	dbPath := os.Getenv("LAP_MIGRATE_WORKER_DB")
	if dbPath == "" {
		return
	}
	if startAtStr := os.Getenv("LAP_MIGRATE_START_AT_NS"); startAtStr != "" {
		var startAtNs int64
		if _, err := fmt.Sscanf(startAtStr, "%d", &startAtNs); err == nil {
			if wait := time.Until(time.Unix(0, startAtNs)); wait > 0 && wait < 5*time.Second {
				time.Sleep(wait)
			}
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("subprocess store.Open(%s) failed: %v", dbPath, err)
	}
	defer st.Close()

	// Verify schema v3 columns are queryable immediately after Open.
	if _, err := st.ListSubscriptions(ctx, "", "", "", 10); err != nil {
		t.Fatalf("subprocess ListSubscriptions failed: %v", err)
	}
}

func runParallelMigrationSubprocesses(t *testing.T, dbPath string, workers int) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	// Coordinate all subprocesses to enter store.Open simultaneously.
	startAt := time.Now().Add(150 * time.Millisecond).UnixNano()

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cmd := exec.Command(exe, "-test.run=^TestMigrationWorkerSubprocess$")
			cmd.Env = append(os.Environ(),
				"LAP_MIGRATE_WORKER_DB="+dbPath,
				fmt.Sprintf("LAP_MIGRATE_START_AT_NS=%d", startAt),
			)
			out, runErr := cmd.CombinedOutput()
			if runErr != nil {
				errs <- fmt.Errorf("worker %d failed: %v\n%s", idx, runErr, string(out))
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
}

func assertSchemaVersionClean(t *testing.T, dbPath string, wantMaxVersion int64) {
	t.Helper()
	sqldb, err := sql.Open("sqlite", fmt.Sprintf("file:%s?mode=ro", dbPath))
	if err != nil {
		t.Fatalf("open ro sqlite: %v", err)
	}
	defer sqldb.Close()

	rows, err := sqldb.Query(`SELECT version_id, COUNT(*) FROM goose_db_version WHERE is_applied = 1 GROUP BY version_id ORDER BY version_id`)
	if err != nil {
		t.Fatalf("query goose_db_version: %v", err)
	}
	defer rows.Close()

	var maxVer int64
	for rows.Next() {
		var ver, cnt int64
		if err := rows.Scan(&ver, &cnt); err != nil {
			t.Fatal(err)
		}
		if cnt != 1 {
			t.Fatalf("expected exactly 1 applied row for migration version %d, got %d", ver, cnt)
		}
		if ver > maxVer {
			maxVer = ver
		}
	}
	if maxVer != wantMaxVersion {
		t.Fatalf("expected max migration version %d, got %d", wantMaxVersion, maxVer)
	}
}

func applySubsetMigrations(t *testing.T, dbPath string, files ...string) *sql.DB {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		t.Fatal(err)
	}
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(10000)&_pragma=foreign_keys(ON)", dbPath)
	sqldb, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	sqldb.SetMaxOpenConns(1)

	migFS, err := fs.Sub(spec.MigrationsFS, "v0.1/migrations")
	if err != nil {
		t.Fatal(err)
	}
	subset := fstest.MapFS{}
	for _, name := range files {
		data, rErr := fs.ReadFile(migFS, name)
		if rErr != nil {
			t.Fatalf("read migration %s: %v", name, rErr)
		}
		subset[name] = &fstest.MapFile{Data: data}
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, sqldb, subset)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Up(context.Background()); err != nil {
		t.Fatal(err)
	}
	return sqldb
}

func TestStoreOpen_ConcurrentGoroutinesColdStart(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "lap", "state.db")
	ctx := context.Background()

	const workers = 24
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			st, err := Open(ctx, dbPath)
			if err != nil {
				errs <- fmt.Errorf("goroutine %d Open: %w", idx, err)
				return
			}
			_ = st.Close()
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatal(err)
	}
	assertSchemaVersionClean(t, dbPath, CurrentReaderSchemaVersion)
}

func TestStoreOpen_MultiProcessColdStartSubprocesses(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "isolated-lap", "state.db")
	runParallelMigrationSubprocesses(t, dbPath, 16)
	assertSchemaVersionClean(t, dbPath, CurrentReaderSchemaVersion)
}

func TestStoreOpen_MultiProcessUpgradeFromV1AndV2PreservesSubscriptionsAndAcks(t *testing.T) {
	t.Run("v2_to_v3_preserves_5_subscriptions_and_message_acks", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "v2-lap", "state.db")
		sqldb := applySubsetMigrations(t, dbPath, "0001_init.sql", "0002_lifecycle_subscriptions.sql")

		now := time.Now().UnixMilli()
		ackedAt := now - 5000

		// Seed 5 legacy v2 watch_subscriptions (3 active, 2 acked) + acked/unread messages + lifecycle events.
		for i := 1; i <= 5; i++ {
			id := fmt.Sprintf("sub-legacy-%d", i)
			status := "active"
			deliveryState := "pending"
			ackedSeq := int64(0)
			msgID := ""
			if i >= 4 {
				status = "acked"
				deliveryState = "read_acked"
				ackedSeq = int64(10 + i)
				msgID = fmt.Sprintf("msg-acked-%d", i)
			}
			if _, err := sqldb.Exec(`
				INSERT INTO watch_subscriptions (
					id, dedup_key, target_uri, subscriber_uri, turn_scope, wait_until,
					target_turn_id, baseline_turn_seq, baseline_event_seq, once, status,
					watcher_pid, lease_until_ms, expires_at_ms, last_event_seq, acked_event_seq,
					result_turn_id, result_status, result_end_reason, delivery_channel,
					delivery_state, wakeup_triggered, notification_msg_id, last_error,
					created_at, updated_at
				) VALUES (?, ?, ?, ?, 'auto', 'quiescent', '', 5, 0, 0, ?, 0, 0, ?, ?, ?, 'step:1', 'completed', 'planner_turn_done', 'queued_mailbox', ?, 0, ?, '', ?, ?)`,
				id, "dedup-"+id, fmt.Sprintf("lap://antigravity/target-%d", i), "lap://codex/sub-owner",
				status, now+60000, ackedSeq, ackedSeq, deliveryState, msgID, now-10000, now-2000,
			); err != nil {
				t.Fatalf("seed v2 subscription %d: %v", i, err)
			}
		}

		if _, err := sqldb.Exec(`
			INSERT INTO messages (id, from_uri, to_uri, channel, body, delivered_at, acked_at, created_at)
			VALUES
				('msg-acked-4', 'lap://antigravity/target-4', 'lap://codex/sub-owner', 'watch', 'done 4', ?, ?, ?),
				('msg-unread-1', 'lap://antigravity/target-1', 'lap://codex/sub-owner', '', 'still unread', NULL, NULL, ?)`,
			ackedAt, ackedAt, now-9000, now-1000,
		); err != nil {
			t.Fatalf("seed v2 messages: %v", err)
		}
		if err := sqldb.Close(); err != nil {
			t.Fatal(err)
		}

		// Launch 16 parallel OS subprocesses upgrading v2 -> current simultaneously.
		runParallelMigrationSubprocesses(t, dbPath, 16)
		assertSchemaVersionClean(t, dbPath, CurrentReaderSchemaVersion)

		// Verify all 5 subscriptions, their ACK state, v3 defaults, and message acks are 100% preserved.
		ctx := context.Background()
		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("Open upgraded DB: %v", err)
		}
		defer st.Close()

		subs, err := st.ListSubscriptions(ctx, "", "lap://codex/sub-owner", "", 20)
		if err != nil {
			t.Fatalf("ListSubscriptions: %v", err)
		}
		if len(subs) != 5 {
			t.Fatalf("expected 5 preserved subscriptions, got %d", len(subs))
		}
		byID := map[string]WatchSubscription{}
		for _, s := range subs {
			byID[s.ID] = s
			if !s.IncludeProgress || s.ProgressIntervalMs != 60000 || s.StallTimeoutMs != 180000 {
				t.Fatalf("expected v3 defaults on %s, got %+v", s.ID, s)
			}
		}
		if byID["sub-legacy-1"].Status != "active" || byID["sub-legacy-4"].Status != "acked" || byID["sub-legacy-4"].AckedEventSeq != 14 || byID["sub-legacy-4"].DeliveryState != "read_acked" {
			t.Fatalf("subscription status/ack not preserved: %+v", byID)
		}

		ackedMsgs, err := st.ListMessages(ctx, "lap://codex/sub-owner", true, "msg-acked-4", 5)
		if err != nil || len(ackedMsgs) != 1 || ackedMsgs[0].AckedAt == nil || *ackedMsgs[0].AckedAt != ackedAt {
			t.Fatalf("expected msg-acked-4 acked_at=%d preserved, got %+v err=%v", ackedAt, ackedMsgs, err)
		}
		unreadMsgs, err := st.InboxMessages(ctx, "lap://codex/sub-owner", 10)
		if err != nil || len(unreadMsgs) != 1 || unreadMsgs[0].ID != "msg-unread-1" {
			t.Fatalf("expected msg-unread-1 unread preserved, got %+v err=%v", unreadMsgs, err)
		}
	})

	t.Run("v1_to_v3_preserves_sessions_and_message_acks", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "v1-lap", "state.db")
		sqldb := applySubsetMigrations(t, dbPath, "0001_init.sql")

		now := time.Now().UnixMilli()
		ackedAt := now - 3000
		if _, err := sqldb.Exec(`
			INSERT INTO sessions (session_uri, driver, ownership, status, capabilities_json, updated_at)
			VALUES ('lap://codex/v1-sess', 'codex', 'attached', 'idle', '{}', ?)`, now,
		); err != nil {
			t.Fatal(err)
		}
		if _, err := sqldb.Exec(`
			INSERT INTO messages (id, from_uri, to_uri, body, acked_at, created_at)
			VALUES ('msg-v1-acked', 'lap://codex/v1-sess', 'lap://antigravity/main', 'v1 acked', ?, ?)`,
			ackedAt, now-4000,
		); err != nil {
			t.Fatal(err)
		}
		if err := sqldb.Close(); err != nil {
			t.Fatal(err)
		}

		runParallelMigrationSubprocesses(t, dbPath, 12)
		assertSchemaVersionClean(t, dbPath, CurrentReaderSchemaVersion)

		ctx := context.Background()
		st, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()

		sess, err := st.GetSession(ctx, "lap://codex/v1-sess")
		if err != nil || sess.Status != "idle" {
			t.Fatalf("expected v1 session preserved, got %+v err=%v", sess, err)
		}
		msgs, err := st.ListMessages(ctx, "lap://antigravity/main", true, "msg-v1-acked", 5)
		if err != nil || len(msgs) != 1 || msgs[0].AckedAt == nil || *msgs[0].AckedAt != ackedAt {
			t.Fatalf("expected v1 acked message preserved, got %+v err=%v", msgs, err)
		}
		if eventSubs, err := st.ListActiveMCPEventSubscriptions(ctx, "", time.Now().UnixMilli()); err != nil || len(eventSubs) != 0 {
			t.Fatalf("expected empty mcp_event_subscriptions table after v5 upgrade, got %+v err=%v", eventSubs, err)
		}
	})
}
