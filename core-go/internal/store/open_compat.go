package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/sqlitedialect"
)

const (
	// CurrentReaderSchemaVersion is the latest Goose migration version supported for read-write indexing.
	CurrentReaderSchemaVersion int64 = 8
	// MinReadOnlyCompatSchemaVersion is the oldest Goose migration version allowed for read-only FTS queries
	// without running migrations.
	MinReadOnlyCompatSchemaVersion int64 = 4
)

// ReaderDBMode describes how OpenForReader opened state.db.
type ReaderDBMode string

const (
	ReaderDBModeRWIndexed    ReaderDBMode = "rw_indexed"
	ReaderDBModeROCompat     ReaderDBMode = "ro_compat"
	ReaderDBModeDiskFallback ReaderDBMode = "disk_fallback"
)

var (
	// ErrDBIncompatible indicates the existing state.db has an unsupported schema version or is corrupted.
	ErrDBIncompatible = errors.New("state.db schema version is unsupported or database is unreadable")
	// ErrDBLockTimeout indicates acquiring the migration lock or SQLite lock timed out.
	ErrDBLockTimeout = errors.New("state.db lock acquisition timed out")
)

// OpenForReaderOpts configures version-gated opening of state.db.
type OpenForReaderOpts struct {
	// MigrationLockTimeout caps how long OpenForReader waits on <dbPath>-migrate.lock (default 1s).
	MigrationLockTimeout time.Duration
	// BusyTimeoutMs sets SQLite busy_timeout pragma (default 1500ms).
	BusyTimeoutMs int
}

// OpenForReader opens state.db safely without unintentionally migrating an older user database:
//   - If dbPath does not exist: creates parent dir (0700), initializes the latest schema, returns rw_indexed.
//   - If dbPath exists at CurrentReaderSchemaVersion: opens read-write without running migrations, returns rw_indexed.
//   - If dbPath exists at [MinReadOnlyCompatSchemaVersion..CurrentReaderSchemaVersion): opens strictly read-only
//     (mode=ro + query_only=ON) without running migrations, returns ro_compat.
//   - Otherwise (older/newer/corrupt): returns ErrDBIncompatible so callers can fall back to disk scan.
func OpenForReader(ctx context.Context, dbPath string, opts OpenForReaderOpts) (*Store, ReaderDBMode, error) {
	lockTimeout := opts.MigrationLockTimeout
	if lockTimeout <= 0 {
		lockTimeout = time.Second
	}
	busyMs := opts.BusyTimeoutMs
	if busyMs <= 0 {
		busyMs = 1500
	}

	lockCtx, cancel := context.WithTimeout(ctx, lockTimeout)
	defer cancel()

	var (
		opened *Store
		mode   ReaderDBMode
	)
	lockErr := withMigrationLock(lockCtx, dbPath, func() error {
		info, statErr := os.Stat(dbPath)
		if statErr != nil {
			if os.IsNotExist(statErr) {
				st, err := openFreshNoLock(ctx, dbPath, busyMs)
				if err != nil {
					return err
				}
				opened = st
				mode = ReaderDBModeRWIndexed
				return nil
			}
			return statErr
		}
		if info.IsDir() {
			return fmt.Errorf("%w: db path is a directory", ErrDBIncompatible)
		}

		// Probe existing database strictly read-only first (never triggers migration or schema writes).
		roStore, version, probeErr := openReadOnlyAndInspect(ctx, dbPath, busyMs)
		if probeErr != nil {
			return probeErr
		}

		switch {
		case version == CurrentReaderSchemaVersion:
			_ = roStore.Close()
			rwStore, err := openExistingRWNoMigrate(ctx, dbPath, busyMs)
			if err != nil {
				return err
			}
			opened = rwStore
			mode = ReaderDBModeRWIndexed
			return nil

		case version >= MinReadOnlyCompatSchemaVersion && version < CurrentReaderSchemaVersion:
			opened = roStore
			mode = ReaderDBModeROCompat
			return nil

		default:
			_ = roStore.Close()
			return fmt.Errorf("%w: schema version %d", ErrDBIncompatible, version)
		}
	})
	if lockErr != nil {
		if errors.Is(lockErr, context.DeadlineExceeded) || isSQLiteBusyErr(lockErr) {
			return nil, ReaderDBModeDiskFallback, fmt.Errorf("%w: %v", ErrDBLockTimeout, lockErr)
		}
		return nil, ReaderDBModeDiskFallback, lockErr
	}
	return opened, mode, nil
}

func openFreshNoLock(ctx context.Context, dbPath string, busyMs int) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("create lap home dir: %w", err)
	}
	sqldb, err := openSQLiteRW(dbPath, busyMs)
	if err != nil {
		return nil, err
	}
	if err := applyMigrationsNoLock(ctx, sqldb); err != nil {
		_ = sqldb.Close()
		return nil, err
	}
	return &Store{dbPath: dbPath, sqldb: sqldb, db: bun.NewDB(sqldb, sqlitedialect.New())}, nil
}

func openExistingRWNoMigrate(ctx context.Context, dbPath string, busyMs int) (*Store, error) {
	sqldb, err := openSQLiteRW(dbPath, busyMs)
	if err != nil {
		return nil, err
	}
	if err := sqldb.PingContext(ctx); err != nil {
		_ = sqldb.Close()
		return nil, err
	}
	return &Store{dbPath: dbPath, sqldb: sqldb, db: bun.NewDB(sqldb, sqlitedialect.New())}, nil
}

func openReadOnlyAndInspect(ctx context.Context, dbPath string, busyMs int) (*Store, int64, error) {
	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=query_only(ON)&_pragma=busy_timeout(%d)", dbPath, busyMs)
	sqldb, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: %v", ErrDBIncompatible, err)
	}
	sqldb.SetMaxOpenConns(1)

	var version int64
	if err := sqldb.QueryRowContext(
		ctx,
		`SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`,
	).Scan(&version); err != nil {
		_ = sqldb.Close()
		if isSQLiteBusyErr(err) {
			return nil, 0, fmt.Errorf("%w: %v", ErrDBLockTimeout, err)
		}
		return nil, 0, fmt.Errorf("%w: read goose_db_version: %v", ErrDBIncompatible, err)
	}

	var tableCount int
	if err := sqldb.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN ('sessions', 'transcript_events', 'transcript_sources', 'transcript_fts')`,
	).Scan(&tableCount); err != nil || tableCount < 4 {
		_ = sqldb.Close()
		if err != nil && isSQLiteBusyErr(err) {
			return nil, 0, fmt.Errorf("%w: %v", ErrDBLockTimeout, err)
		}
		return nil, 0, fmt.Errorf("%w: missing required transcript tables (%d/4)", ErrDBIncompatible, tableCount)
	}

	var probe int
	if err := sqldb.QueryRowContext(ctx, `SELECT COALESCE(MAX(id), 0) FROM transcript_events`).Scan(&probe); err != nil {
		_ = sqldb.Close()
		if isSQLiteBusyErr(err) {
			return nil, 0, fmt.Errorf("%w: %v", ErrDBLockTimeout, err)
		}
		return nil, 0, fmt.Errorf("%w: probe transcript_events: %v", ErrDBIncompatible, err)
	}

	return &Store{dbPath: dbPath, sqldb: sqldb, db: bun.NewDB(sqldb, sqlitedialect.New())}, version, nil
}

// IsSQLiteBusyError reports whether err indicates SQLite lock contention.
func IsSQLiteBusyError(err error) bool {
	return isSQLiteBusyErr(err)
}

func isSQLiteBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sqlite_busy") || strings.Contains(msg, "database is locked")
}
