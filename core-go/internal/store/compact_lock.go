package store

import (
	"os"
	"path/filepath"
	"sync"
)

var inProcessCompactLocks sync.Map // map[string]chan struct{}

func getInProcessCompactSem(key string) chan struct{} {
	if existing, ok := inProcessCompactLocks.Load(key); ok {
		return existing.(chan struct{})
	}
	sem := make(chan struct{}, 1)
	sem <- struct{}{}
	actual, _ := inProcessCompactLocks.LoadOrStore(key, sem)
	return actual.(chan struct{})
}

// tryAcquireCompactLock attempts a non-blocking exclusive lock for automatic cold-snippet
// compaction (<dbPath>-compact.lock plus an in-process semaphore). Unlike sync.lock or
// migrate.lock, automatic compaction is best-effort and MUST never block interactive syncs
// or queries.
func tryAcquireCompactLock(dbPath string) (func(), bool) {
	cleanKey := filepath.Clean(dbPath)
	if !isInMemoryDBPath(dbPath) {
		if abs, err := filepath.Abs(cleanKey); err == nil {
			cleanKey = abs
		}
	}
	sem := getInProcessCompactSem(cleanKey)
	select {
	case <-sem:
	default:
		return nil, false
	}

	if isInMemoryDBPath(dbPath) {
		return func() { sem <- struct{}{} }, true
	}

	lockPath := dbPath + "-compact.lock"
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		sem <- struct{}{}
		return nil, false
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		sem <- struct{}{}
		return nil, false
	}
	acquired, lockErr := tryLockFile(f)
	if lockErr != nil || !acquired {
		_ = f.Close()
		sem <- struct{}{}
		return nil, false
	}
	return func() {
		_ = unlockFile(f)
		_ = f.Close()
		sem <- struct{}{}
	}, true
}
