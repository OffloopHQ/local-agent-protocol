//go:build !windows

package indexer

import (
	"os"
	"path/filepath"
	"syscall"
)

type syncFileLock struct {
	f *os.File
}

// TryAcquireSyncLock attempts a non-blocking exclusive flock on <dir>/sync.lock.
// Returns (lock, true) if acquired, or (nil, false) if another process is currently syncing.
func TryAcquireSyncLock(dir string) (*syncFileLock, bool) {
	if dir == "" {
		return nil, true
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, true
	}
	lockPath := filepath.Join(dir, "sync.lock")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, true
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, false
	}
	return &syncFileLock{f: f}, true
}

func (l *syncFileLock) Release() {
	if l == nil || l.f == nil {
		return
	}
	_ = syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
	_ = l.f.Close()
	l.f = nil
}

// IsSyncLockHeld reports whether another process currently holds <dir>/sync.lock.
func IsSyncLockHeld(dir string) bool {
	if dir == "" {
		return false
	}
	lock, acquired := TryAcquireSyncLock(dir)
	if acquired {
		lock.Release()
		return false
	}
	return true
}
