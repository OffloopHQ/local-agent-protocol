package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// MeasureStorageBytes returns on-disk sizes (in bytes) of the main SQLite database,
// its WAL sidecar, and their combined total.
func MeasureStorageBytes(dbPath string) (dbBytes, walBytes, totalBytes int64) {
	dbBytes = fileSizeOrZero(dbPath)
	walBytes = fileSizeOrZero(dbPath + "-wal")
	totalBytes = dbBytes + walBytes
	return
}

// IsDiskSpaceError reports whether err is ErrInsufficientDiskSpace.
func IsDiskSpaceError(err error) bool {
	return errors.Is(err, ErrInsufficientDiskSpace) || strings.Contains(strings.ToLower(fmt.Sprint(err)), "insufficient free disk space")
}

// OptimizeStoreOpts configures OptimizePrivateTranscriptStore lock and busy timeouts.
type OptimizeStoreOpts struct {
	MigrationLockTimeout time.Duration
	BusyTimeoutMs        int
}

// OptimizeStoreReport summarizes a single OptimizePrivateTranscriptStore pass.
type OptimizeStoreReport struct {
	Action           string `json:"action"`
	DeferredReason   string `json:"deferredReason,omitempty"`
	VacuumSkipped    string `json:"vacuumSkipped,omitempty"`
	DBBytesBefore    int64  `json:"dbBytesBefore"`
	WALBytesBefore   int64  `json:"walBytesBefore"`
	TotalBytesBefore int64  `json:"totalBytesBefore"`
	DBBytesAfter     int64  `json:"dbBytesAfter"`
	WALBytesAfter    int64  `json:"walBytesAfter"`
	TotalBytesAfter  int64  `json:"totalBytesAfter"`
	DurationMs       int64  `json:"durationMs"`
}

// OptimizePrivateTranscriptStore runs a single idempotent, context-bounded storage
// optimization pass on a file-backed database:
//  1. Absent DB -> "noop" (never creates an empty database).
//  2. Legacy writable schema -> in-place atomic upgrade via store.Open (deferring
//     cleanly with "deferred_busy" when an active legacy lease or MCP broker holds it).
//  3. Normalized schema -> acquires compact.lock, compresses remaining cold snippets,
//     and reclaims space (running one-time PRAGMA auto_vacuum=INCREMENTAL + VACUUM when
//     auto_vacuum is not yet incremental and free disk space is sufficient; skipping full
//     VACUUM with VacuumSkipped="insufficient_disk_space" when disk is tight so any
//     completed upgrade is preserved).
func OptimizePrivateTranscriptStore(ctx context.Context, dbPath string, opts OptimizeStoreOpts) (*OptimizeStoreReport, error) {
	if isInMemoryDBPath(dbPath) {
		return nil, errors.New("optimization requires a file-backed database")
	}
	busyMs := opts.BusyTimeoutMs
	if busyMs <= 0 {
		busyMs = 1500
	}

	start := time.Now()
	rep := &OptimizeStoreReport{}
	rep.DBBytesBefore, rep.WALBytesBefore, rep.TotalBytesBefore = MeasureStorageBytes(dbPath)

	finalize := func() {
		rep.DBBytesAfter, rep.WALBytesAfter, rep.TotalBytesAfter = MeasureStorageBytes(dbPath)
		rep.DurationMs = time.Since(start).Milliseconds()
	}

	if _, statErr := os.Stat(dbPath); statErr != nil {
		if os.IsNotExist(statErr) {
			rep.Action = "noop"
			finalize()
			return rep, nil
		}
		finalize()
		return rep, statErr
	}

	roStore, curVer, probeErr := openReadOnlyAndInspect(ctx, dbPath, busyMs)
	if probeErr != nil {
		if os.IsNotExist(probeErr) {
			rep.Action = "noop"
			finalize()
			return rep, nil
		}
		finalize()
		return rep, probeErr
	}
	_ = roStore.Close()

	if curVer != LegacyWritableReaderSchemaVersion && curVer != CurrentReaderSchemaVersion {
		finalize()
		return rep, fmt.Errorf("%w: optimization requires legacy v%d or normalized schema v%d (got v%d)",
			ErrDBIncompatible, LegacyWritableReaderSchemaVersion, CurrentReaderSchemaVersion, curVer)
	}

	var (
		st       *Store
		upgraded bool
		openErr  error
	)
	if curVer == LegacyWritableReaderSchemaVersion {
		st, openErr = Open(ctx, dbPath)
		if openErr != nil {
			finalize()
			return rep, openErr
		}
		if deferred, reason := st.DeferredCompressionUpgrade(); deferred || !st.NormalizedTranscriptSchema() {
			_ = st.Close()
			rep.Action = "deferred_busy"
			rep.DeferredReason = reason
			finalize()
			return rep, nil
		}
		upgraded = true
	} else {
		st, _, openErr = OpenForReader(ctx, dbPath, OpenForReaderOpts{
			MigrationLockTimeout: opts.MigrationLockTimeout,
			BusyTimeoutMs:        busyMs,
			ReadOnly:             false,
		})
		if openErr != nil {
			finalize()
			return rep, openErr
		}
		if !st.NormalizedTranscriptSchema() {
			_ = st.Close()
			finalize()
			return rep, fmt.Errorf("%w: expected normalized transcript schema", ErrDBIncompatible)
		}
	}

	releaseLock, acquired := tryAcquireCompactLock(dbPath)
	if !acquired {
		if upgraded {
			_ = st.CheckpointTruncate(ctx)
			rep.Action = "upgraded"
			rep.DeferredReason = "compact_lock_busy"
		} else {
			rep.Action = "deferred_busy"
			rep.DeferredReason = "compact_lock_busy"
		}
		_ = st.Close()
		finalize()
		return rep, nil
	}
	defer releaseLock()

	enableIncVac := false
	if _, avMode, avErr := readAutoVacuumMode(ctx, st.sqldb); avErr == nil && avMode != 2 {
		if ok, skipReason := preflightFullVacuumDiskSpace(dbPath); ok {
			enableIncVac = true
		} else {
			rep.VacuumSkipped = skipReason
		}
	}

	compRep, compErr := st.CompactTranscriptSnippets(ctx, CompactOpts{
		Level:                   CompressionLevelFast,
		Resume:                  true,
		IncrementalVacuum:       true,
		EnableIncrementalVacuum: enableIncVac,
	})
	if compErr != nil {
		_ = st.Close()
		finalize()
		return rep, compErr
	}
	if !compRep.Vacuumed && !compRep.IncrementalVacuumed && (upgraded || compRep.RowsCompressed > 0) {
		_ = st.CheckpointTruncate(ctx)
	}
	_ = st.Close()

	switch {
	case upgraded:
		rep.Action = "upgraded"
	case compRep.RowsCompressed > 0 || compRep.Vacuumed || compRep.IncrementalVacuumed:
		rep.Action = "optimized"
	default:
		rep.Action = "noop"
	}
	finalize()
	return rep, nil
}

// preflightFullVacuumDiskSpace checks the conservative SQLite worst-case 2*(DB+WAL) + margin
// requirement before enabling full VACUUM. Fails closed (skipping only full VACUUM, never
// upgrade or compaction) if free space is below the threshold or cannot be probed.
func preflightFullVacuumDiskSpace(dbPath string) (bool, string) {
	srcBytes := fileSizeOrZero(dbPath) + fileSizeOrZero(dbPath+"-wal")
	needBytes := 2*srcBytes + boundedDiskMargin(srcBytes)
	avail, err := availableDiskBytesFn(filepath.Dir(dbPath))
	if err != nil {
		return false, "disk_space_check_failed"
	}
	if needBytes > 0 && avail < uint64(needBytes) {
		return false, "insufficient_disk_space"
	}
	return true, ""
}
