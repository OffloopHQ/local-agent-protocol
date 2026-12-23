package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var inProcessMigrateLocks sync.Map // map[string]chan struct{}

func getInProcessMigrateSem(key string) chan struct{} {
	if existing, ok := inProcessMigrateLocks.Load(key); ok {
		return existing.(chan struct{})
	}
	sem := make(chan struct{}, 1)
	sem <- struct{}{}
	actual, _ := inProcessMigrateLocks.LoadOrStore(key, sem)
	return actual.(chan struct{})
}

func isInMemoryDBPath(dbPath string) bool {
	p := strings.TrimSpace(dbPath)
	return p == "" || p == ":memory:" || strings.HasPrefix(p, "file::memory:") || strings.Contains(p, "mode=memory")
}

// withMigrationLock serializes SQLite schema version checks and Goose migrations
// across both concurrent goroutines in the same process and separate OS processes
// opening the same state.db concurrently (cold start or v1/v2 -> v3 upgrades).
//
// Both in-process and cross-process waits respect ctx cancellation/deadlines.
// The lock file is placed at <dbPath>-migrate.lock (e.g. state.db-migrate.lock),
// colocated with state.db alongside SQLite's own state.db-wal / state.db-shm files.
func withMigrationLock(ctx context.Context, dbPath string, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("wait for migration lock: %w", err)
	}
	cleanKey := filepath.Clean(dbPath)
	if !isInMemoryDBPath(dbPath) {
		if abs, absErr := filepath.Abs(cleanKey); absErr == nil {
			cleanKey = abs
		}
	}
	sem := getInProcessMigrateSem(cleanKey)
	select {
	case <-sem:
		defer func() { sem <- struct{}{} }()
	case <-ctx.Done():
		return fmt.Errorf("wait for in-process migration lock %s: %w", cleanKey, ctx.Err())
	}

	if isInMemoryDBPath(dbPath) {
		return fn()
	}

	lockPath := dbPath + "-migrate.lock"
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		return fmt.Errorf("create migration lock dir: %w", err)
	}

	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open migration lock %s: %w", lockPath, err)
	}
	defer func() {
		_ = f.Close()
	}()

	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		acquired, lockErr := tryLockFile(f)
		if lockErr != nil {
			return fmt.Errorf("acquire migration lock %s: %w", lockPath, lockErr)
		}
		if acquired {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for migration lock %s: %w", lockPath, ctx.Err())
		case <-ticker.C:
		}
	}
	defer func() {
		_ = unlockFile(f)
	}()

	return fn()
}
