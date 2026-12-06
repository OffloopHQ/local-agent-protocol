//go:build windows

package indexer

type syncFileLock struct{}

func TryAcquireSyncLock(_ string) (*syncFileLock, bool) {
	return &syncFileLock{}, true
}

func (l *syncFileLock) Release() {}
