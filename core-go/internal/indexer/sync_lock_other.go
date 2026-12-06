//go:build windows

package indexer

type syncFileLock struct{}

func TryAcquireSyncLock(_ string) (*syncFileLock, bool) {
	return &syncFileLock{}, true
}

func (l *syncFileLock) Release() {}

// IsSyncLockHeld reports whether another process currently holds <dir>/sync.lock.
func IsSyncLockHeld(_ string) bool {
	return false
}
