package reader

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pressly/goose/v3"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/spec"
)

func seedLegacyDBForReaderOptimizeTest(t *testing.T, dbPath string, totalEvents int) {
	t.Helper()
	ctx := context.Background()
	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer sqldb.Close()

	migFS, err := fs.Sub(spec.MigrationsFS, "v0.1/migrations")
	if err != nil {
		t.Fatalf("sub migrations fs: %v", err)
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, sqldb, migFS)
	if err != nil {
		t.Fatalf("goose provider: %v", err)
	}
	if _, err := provider.UpTo(ctx, store.LegacyWritableReaderSchemaVersion); err != nil {
		t.Fatalf("migrate up to v8: %v", err)
	}
	now := time.Now().UnixMilli()
	if _, err := sqldb.ExecContext(ctx, `
		INSERT INTO sessions (session_uri, driver, ownership, status, capabilities_json, updated_at)
		VALUES ('lap://claude/rdr-opt', 'claude', 'observed', 'idle', '{}', ?)
	`, now); err != nil {
		t.Fatalf("insert session: %v", err)
	}
	tx, err := sqldb.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin tx: %v", err)
	}
	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO transcript_events (session_uri, seq, role, kind, text_snippet, files_touched, raw_file, raw_offset, raw_len, created_at)
		VALUES ('lap://claude/rdr-opt', ?, 'assistant', 'message', ?, '[]', '/tmp/rdr-opt.jsonl', 0, 0, ?)
	`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("prepare insert: %v", err)
	}
	pad := strings.Repeat("reader optimize compressible block ", 18)
	for seq := 1; seq <= totalEvents; seq++ {
		if _, err := stmt.ExecContext(ctx, seq, fmt.Sprintf("rdr_opt_tok_%05d %s", seq, pad), now+int64(seq)); err != nil {
			_ = stmt.Close()
			_ = tx.Rollback()
			t.Fatalf("insert event: %v", err)
		}
	}
	_ = stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func TestReaderOptimize_RefusesImplicitAndSharedDefaultStore(t *testing.T) {
	ctx := context.Background()
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	t.Setenv("USERPROFILE", fakeHome)

	sharedDir := filepath.Join(fakeHome, ".agents", "lap")
	if err := os.MkdirAll(sharedDir, 0o700); err != nil {
		t.Fatalf("mkdir shared dir: %v", err)
	}
	sharedDB := filepath.Join(sharedDir, "state.db")
	if err := os.WriteFile(sharedDB, []byte("placeholder"), 0o600); err != nil {
		t.Fatalf("write shared placeholder: %v", err)
	}

	aliasDir := t.TempDir()
	symDB := filepath.Join(aliasDir, "sym.db")
	if err := os.Symlink(sharedDB, symDB); err != nil {
		t.Fatalf("symlink shared db: %v", err)
	}
	hardDB := filepath.Join(aliasDir, "hard.db")
	if err := os.Link(sharedDB, hardDB); err != nil {
		t.Fatalf("hardlink shared db: %v", err)
	}

	cases := []struct {
		name   string
		dbPath string
	}{
		{"empty_db_path", ""},
		{"shared_default_path", sharedDB},
		{"symlink_to_shared", symDB},
		{"hardlink_to_shared", hardDB},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rdr := New(Config{DBPath: tc.dbPath})
			_, err := rdr.Optimize(ctx, OptimizeRequest{V: ProtocolVersion})
			var rErr *Error
			if !errors.As(err, &rErr) || rErr.Code != ErrInvalidRequest {
				t.Fatalf("expected ErrInvalidRequest for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestReaderOptimize_RejectsUnsupportedProtocolAndOldSchema(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	rdr := New(Config{DBPath: dbPath})

	if _, err := rdr.Optimize(ctx, OptimizeRequest{V: ProtocolVersion + 1}); err == nil {
		t.Fatalf("expected unsupported version error")
	} else {
		var rErr *Error
		if !errors.As(err, &rErr) || rErr.Code != ErrUnsupportedVersion {
			t.Fatalf("expected ErrUnsupportedVersion, got %v", err)
		}
	}

	// Seed a v4 database (read-only compat only, ineligible for Optimize).
	sqldb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	migFS, err := fs.Sub(spec.MigrationsFS, "v0.1/migrations")
	if err != nil {
		t.Fatalf("sub migrations fs: %v", err)
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, sqldb, migFS)
	if err != nil {
		_ = sqldb.Close()
		t.Fatalf("goose provider: %v", err)
	}
	if _, err := provider.UpTo(ctx, store.MinReadOnlyCompatSchemaVersion); err != nil {
		_ = sqldb.Close()
		t.Fatalf("migrate to v4: %v", err)
	}
	_ = sqldb.Close()

	_, err = rdr.Optimize(ctx, OptimizeRequest{V: ProtocolVersion})
	var rErr *Error
	if !errors.As(err, &rErr) || rErr.Code != ErrSourceUnavailable || rErr.Retryable {
		t.Fatalf("expected non-retryable ErrSourceUnavailable on v4 db, got %v", err)
	}
}

func TestReaderOptimize_EndToEndUpgradeAndIdempotentNoop(t *testing.T) {
	ctx := context.Background()
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	t.Setenv("USERPROFILE", fakeHome)

	dbPath := filepath.Join(t.TempDir(), "private-state.db")
	rdr := New(Config{
		DBPath:                              dbPath,
		AllowWritableLegacyTranscriptSchema: true,
	})

	// Absent DB -> noop without creating a file.
	noopResp, err := rdr.Optimize(ctx, OptimizeRequest{V: ProtocolVersion})
	if err != nil {
		t.Fatalf("Optimize(absent): %v", err)
	}
	if !noopResp.Ok || noopResp.Action != "noop" {
		t.Fatalf("expected ok noop on absent DB, got %+v", noopResp)
	}
	if _, statErr := os.Stat(dbPath); !os.IsNotExist(statErr) {
		t.Fatalf("Optimize created absent db")
	}

	// Seed legacy v8 DB, then optimize in a single call.
	seedLegacyDBForReaderOptimizeTest(t, dbPath, 5_080)
	upResp, err := rdr.Optimize(ctx, OptimizeRequest{V: ProtocolVersion})
	if err != nil {
		t.Fatalf("Optimize(legacy): %v", err)
	}
	if !upResp.Ok || upResp.Action != "upgraded" {
		t.Fatalf("expected ok upgraded, got %+v", upResp)
	}
	if upResp.TotalBytesAfter >= upResp.TotalBytesBefore {
		t.Fatalf("expected total bytes to shrink: before=%d after=%d",
			upResp.TotalBytesBefore, upResp.TotalBytesAfter)
	}

	// Second call is a fast no-op.
	againResp, err := rdr.Optimize(ctx, OptimizeRequest{V: ProtocolVersion})
	if err != nil {
		t.Fatalf("Optimize(second): %v", err)
	}
	if !againResp.Ok || againResp.Action != "noop" {
		t.Fatalf("expected ok noop on second call, got %+v", againResp)
	}
}
