package store

import (
	"os"
	"path/filepath"
	"sync"
)

type inProcessLegacyLeaseState struct {
	mu          sync.Mutex
	sharedCount int
	exclusive   bool
}

var (
	inProcessLegacyLeases      sync.Map // map[string]*inProcessLegacyLeaseState
	acquireLegacyLeaseSharedFn = acquireLegacyLeaseShared
)

func getInProcessLegacyLeaseState(key string) *inProcessLegacyLeaseState {
	if existing, ok := inProcessLegacyLeases.Load(key); ok {
		return existing.(*inProcessLegacyLeaseState)
	}
	st := &inProcessLegacyLeaseState{}
	actual, _ := inProcessLegacyLeases.LoadOrStore(key, st)
	return actual.(*inProcessLegacyLeaseState)
}

func canonicalLockKey(dbPath string) string {
	cleanKey := filepath.Clean(dbPath)
	if !isInMemoryDBPath(dbPath) {
		if abs, err := filepath.Abs(cleanKey); err == nil {
			cleanKey = abs
		}
	}
	return cleanKey
}

// acquireLegacyLease acquires an in-process + cross-process shared (exclusive=false)
// or exclusive (exclusive=true) lease on <dbPath>-legacy-lease.lock.
func acquireLegacyLease(dbPath string, exclusive bool) (func(), bool) {
	state := getInProcessLegacyLeaseState(canonicalLockKey(dbPath))
	state.mu.Lock()
	if state.exclusive || (exclusive && state.sharedCount > 0) {
		state.mu.Unlock()
		return nil, false
	}
	if exclusive {
		state.exclusive = true
	} else {
		state.sharedCount++
	}
	state.mu.Unlock()

	releaseMem := func() {
		state.mu.Lock()
		if exclusive {
			state.exclusive = false
		} else {
			state.sharedCount--
		}
		state.mu.Unlock()
	}

	if isInMemoryDBPath(dbPath) {
		var once sync.Once
		return func() { once.Do(releaseMem) }, true
	}

	lockPath := dbPath + "-legacy-lease.lock"
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		releaseMem()
		return nil, false
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		releaseMem()
		return nil, false
	}
	var (
		acquired bool
		lockErr  error
	)
	if exclusive {
		acquired, lockErr = tryLockFile(f)
	} else {
		acquired, lockErr = tryLockFileShared(f)
	}
	if lockErr != nil || !acquired {
		_ = f.Close()
		releaseMem()
		return nil, false
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = unlockFile(f)
			_ = f.Close()
			releaseMem()
		})
	}, true
}

func acquireLegacyLeaseShared(dbPath string) (func(), bool) {
	return acquireLegacyLease(dbPath, false)
}

func tryAcquireLegacyLeaseExclusive(dbPath string) (func(), bool) {
	return acquireLegacyLease(dbPath, true)
}
