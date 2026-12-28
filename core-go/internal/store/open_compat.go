package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/sqlitedialect"
)

const (
	// CurrentReaderSchemaVersion is the latest Goose migration version supported for read-write indexing.
	CurrentReaderSchemaVersion int64 = 9
	// LegacyWritableReaderSchemaVersion is the immediate pre-compression schema version
	// allowed for opt-in native-format read-write indexing when
	// OpenForReaderOpts.AllowWritableLegacyTranscriptSchema is set.
	LegacyWritableReaderSchemaVersion int64 = 8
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
	// ReadOnly opens an existing state.db strictly read-only without creating a new database,
	// running migrations, or writing <dbPath>-migrate.lock. Returns os.ErrNotExist if absent.
	ReadOnly bool
	// AllowWritableLegacyTranscriptSchema opts in to opening an existing pre-compression
	// legacy transcript database (schema v8) read-write in its native format without running
	// migration. Default false; intended only for dedicated private databases (such as Relay's
	// lap-state/state.db). Ignored when ReadOnly is true and never widens access for v4..v7.
	AllowWritableLegacyTranscriptSchema bool
}

// EscapeSQLiteURIPath percent-encodes characters with special meaning in SQLite file: URIs
// ('%', '?', '#') so arbitrary filesystem paths never corrupt query parameters like mode=ro.
func EscapeSQLiteURIPath(p string) string {
	p = filepath.ToSlash(p)
	p = strings.ReplaceAll(p, "%", "%25")
	p = strings.ReplaceAll(p, "?", "%3F")
	p = strings.ReplaceAll(p, "#", "%23")
	return p
}

// OpenForReader opens state.db safely without unintentionally migrating an older user database:
//   - If opts.ReadOnly is true: never creates state.db or <dbPath>-migrate.lock; returns os.ErrNotExist
//     when absent, or opens an existing v4..v8 database strictly read-only.
//   - If dbPath does not exist: creates parent dir (0700), atomically initializes up to CurrentReaderSchemaVersion,
//     returns rw_indexed.
//   - If dbPath exists at CurrentReaderSchemaVersion: opens read-write without running migrations, returns rw_indexed.
//   - If dbPath exists at LegacyWritableReaderSchemaVersion (v8) and opts.AllowWritableLegacyTranscriptSchema is true
//     (and opts.ReadOnly is false): opens read-write in native legacy format without migrating, returns rw_indexed.
//   - If dbPath exists at [MinReadOnlyCompatSchemaVersion..CurrentReaderSchemaVersion) otherwise: opens strictly
//     read-only (mode=ro + query_only=ON) without running migrations, returns ro_compat.
//   - Otherwise (older/newer/corrupt): returns ErrDBIncompatible so callers can fall back to disk scan.
func OpenForReader(ctx context.Context, dbPath string, opts OpenForReaderOpts) (*Store, ReaderDBMode, error) {
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, ReaderDBModeDiskFallback, fmt.Errorf("%w: %w", ErrDBLockTimeout, err)
		}
		return nil, ReaderDBModeDiskFallback, err
	}
	lockTimeout := opts.MigrationLockTimeout
	if lockTimeout <= 0 {
		lockTimeout = time.Second
	}
	busyMs := opts.BusyTimeoutMs
	if busyMs <= 0 {
		busyMs = 1500
	}

	if opts.ReadOnly {
		return openExistingReadOnlyForReader(ctx, dbPath, busyMs, false)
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

		case version == LegacyWritableReaderSchemaVersion && opts.AllowWritableLegacyTranscriptSchema:
			_ = roStore.Close()
			rwStore, err := openExistingRWNoMigrate(ctx, dbPath, busyMs)
			if err != nil {
				return err
			}
			rel, ok := acquireLegacyLeaseSharedFn(dbPath)
			if !ok {
				_ = rwStore.Close()
				return fmt.Errorf("%w: could not acquire shared legacy lease on %s", ErrDBLockTimeout, dbPath)
			}
			rwStore.legacyLeaseRelease = rel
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
		if isReadOnlyOrPermissionErr(lockErr) {
			if st, roMode, roErr := openExistingReadOnlyForReader(ctx, dbPath, busyMs, true); roErr == nil {
				return st, roMode, nil
			}
		}
		if errors.Is(lockErr, context.Canceled) {
			return nil, ReaderDBModeDiskFallback, lockErr
		}
		if errors.Is(lockErr, context.DeadlineExceeded) || isSQLiteBusyErr(lockErr) {
			return nil, ReaderDBModeDiskFallback, fmt.Errorf("%w: %w", ErrDBLockTimeout, lockErr)
		}
		return nil, ReaderDBModeDiskFallback, lockErr
	}
	return opened, mode, nil
}

func openExistingReadOnlyForReader(ctx context.Context, dbPath string, busyMs int, forceROCompat bool) (*Store, ReaderDBMode, error) {
	info, statErr := os.Stat(dbPath)
	if statErr != nil {
		return nil, ReaderDBModeDiskFallback, statErr
	}
	if info.IsDir() {
		return nil, ReaderDBModeDiskFallback, fmt.Errorf("%w: db path is a directory", ErrDBIncompatible)
	}
	roStore, version, probeErr := openReadOnlyAndInspect(ctx, dbPath, busyMs)
	if probeErr != nil {
		return nil, ReaderDBModeDiskFallback, probeErr
	}
	switch {
	case version == CurrentReaderSchemaVersion:
		if forceROCompat {
			return roStore, ReaderDBModeROCompat, nil
		}
		return roStore, ReaderDBModeRWIndexed, nil
	case version >= MinReadOnlyCompatSchemaVersion && version < CurrentReaderSchemaVersion:
		return roStore, ReaderDBModeROCompat, nil
	default:
		_ = roStore.Close()
		return nil, ReaderDBModeDiskFallback, fmt.Errorf("%w: schema version %d", ErrDBIncompatible, version)
	}
}

func isReadOnlyOrPermissionErr(err error) bool {
	return errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EROFS) || errors.Is(err, syscall.EACCES)
}

func openFreshNoLock(ctx context.Context, dbPath string, busyMs int) (*Store, error) {
	dir := filepath.Dir(dbPath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create lap home dir: %w", err)
	}
	// Initialize in a sibling temp file and rename atomically so cancellation or
	// migration errors never leave a half-migrated state.db that poisons future opens.
	tmpFile, err := os.CreateTemp(dir, ".lap-init-*.db")
	if err != nil {
		return nil, fmt.Errorf("create temp state.db: %w", err)
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	cleanupTmp := func() {
		_ = os.Remove(tmpPath)
		_ = os.Remove(tmpPath + "-wal")
		_ = os.Remove(tmpPath + "-shm")
	}

	tmpSQLDB, err := openSQLiteRW(tmpPath, busyMs)
	if err != nil {
		cleanupTmp()
		return nil, err
	}
	if err := configureFreshAutoVacuum(ctx, tmpSQLDB); err != nil {
		_ = tmpSQLDB.Close()
		cleanupTmp()
		return nil, err
	}
	if err := applyMigrationsUpToNoLock(ctx, tmpSQLDB, tmpPath, CurrentReaderSchemaVersion); err != nil {
		_ = tmpSQLDB.Close()
		cleanupTmp()
		return nil, err
	}
	// Switch out of WAL before renaming so no -wal/-shm sidecar is left behind.
	if _, err := tmpSQLDB.ExecContext(ctx, `PRAGMA journal_mode=DELETE`); err != nil {
		_ = tmpSQLDB.Close()
		cleanupTmp()
		return nil, err
	}
	if err := tmpSQLDB.Close(); err != nil {
		cleanupTmp()
		return nil, err
	}
	_ = os.Remove(tmpPath + "-wal")
	_ = os.Remove(tmpPath + "-shm")

	if err := os.Rename(tmpPath, dbPath); err != nil {
		cleanupTmp()
		return nil, fmt.Errorf("publish initialized state.db: %w", err)
	}
	return openExistingRWNoMigrate(ctx, dbPath, busyMs)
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
	norm, err := detectNormalizedTranscriptSchema(ctx, sqldb)
	if err != nil {
		_ = sqldb.Close()
		return nil, err
	}
	return &Store{dbPath: dbPath, sqldb: sqldb, db: bun.NewDB(sqldb, sqlitedialect.New()), normalizedTranscripts: norm}, nil
}

func openReadOnlyAndInspect(ctx context.Context, dbPath string, busyMs int) (*Store, int64, error) {
	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=query_only(ON)&_pragma=busy_timeout(%d)", EscapeSQLiteURIPath(dbPath), busyMs)
	sqldb, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: %w", ErrDBIncompatible, err)
	}
	sqldb.SetMaxOpenConns(1)

	classifyProbeErr := func(stage string, err error) error {
		if ctx != nil && ctx.Err() != nil {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return fmt.Errorf("%w: %w", ErrDBLockTimeout, ctx.Err())
			}
			return ctx.Err()
		}
		if errors.Is(err, context.Canceled) {
			return err
		}
		if errors.Is(err, context.DeadlineExceeded) || isSQLiteBusyErr(err) {
			return fmt.Errorf("%w: %w", ErrDBLockTimeout, err)
		}
		return fmt.Errorf("%w: %s: %w", ErrDBIncompatible, stage, err)
	}

	var version int64
	if err := sqldb.QueryRowContext(
		ctx,
		`SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`,
	).Scan(&version); err != nil {
		_ = sqldb.Close()
		return nil, 0, classifyProbeErr("read goose_db_version", err)
	}

	var tableCount int
	if err := sqldb.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN ('sessions', 'transcript_events', 'transcript_sources', 'transcript_fts')`,
	).Scan(&tableCount); err != nil {
		_ = sqldb.Close()
		return nil, 0, classifyProbeErr("check required transcript tables", err)
	}
	if tableCount < 4 {
		_ = sqldb.Close()
		return nil, 0, fmt.Errorf("%w: missing required transcript tables (%d/4)", ErrDBIncompatible, tableCount)
	}

	norm, err := detectNormalizedTranscriptSchema(ctx, sqldb)
	if err != nil {
		_ = sqldb.Close()
		return nil, 0, classifyProbeErr("detect transcript schema", err)
	}
	if version >= 9 {
		if !norm {
			_ = sqldb.Close()
			return nil, 0, fmt.Errorf("%w: schema v%d missing normalized transcript columns", ErrDBIncompatible, version)
		}
		var refTables int
		if err := sqldb.QueryRowContext(
			ctx,
			`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN ('transcript_session_refs', 'transcript_path_refs')`,
		).Scan(&refTables); err != nil {
			_ = sqldb.Close()
			return nil, 0, classifyProbeErr("check transcript ref tables", err)
		}
		if refTables < 2 {
			_ = sqldb.Close()
			return nil, 0, fmt.Errorf("%w: missing required transcript ref tables (%d/2)", ErrDBIncompatible, refTables)
		}
	}

	var probe int
	if err := sqldb.QueryRowContext(ctx, `SELECT COALESCE(MAX(id), 0) FROM transcript_events`).Scan(&probe); err != nil {
		_ = sqldb.Close()
		return nil, 0, classifyProbeErr("probe transcript_events", err)
	}

	return &Store{dbPath: dbPath, sqldb: sqldb, db: bun.NewDB(sqldb, sqlitedialect.New()), normalizedTranscripts: norm}, version, nil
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
	return strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "sqlite_locked") ||
		strings.Contains(msg, "database table is locked")
}
