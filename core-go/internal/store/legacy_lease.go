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
	inProcessLegacyLeases       sync.Map // map[string]*inProcessLegacyLeaseState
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

func canonicalLegacyLeaseKey(dbPath string) string {
	cleanKey := filepath.Clean(dbPath)
	if !isInMemoryDBPath(dbPath) {
		if abs, err := filepath.Abs(cleanKey); err == nil {
			cleanKey = abs
		}
	}
	return cleanKey
}

// acquireLegacyLeaseShared acquires an in-process + cross-process shared lease
// (<dbPath>-legacy-lease.lock) held by any Store operating on a legacy v8 schema
// (e.g. deferred v9 upgrade or opt-in writable v8 Reader). While at least one shared
// lease is active, no process may acquire the exclusive upgrade lease to run migration
// 0009, preventing open v8 handles from failing with "no such column: session_uri".
// Callers MUST invoke the returned release function on Store.Close().
func acquireLegacyLeaseShared(dbPath string) (func(), bool) {
	key := canonicalLegacyLeaseKey(dbPath)
	state := getInProcessLegacyLeaseState(key)

	state.mu.Lock()
	if state.exclusive {
		state.mu.Unlock()
		return nil, false
	}
	state.sharedCount++
	state.mu.Unlock()

	if isInMemoryDBPath(dbPath) {
		var once sync.Once
		return func() {
			once.Do(func() {
				state.mu.Lock()
				state.sharedCount--
				state.mu.Unlock()
			})
		}, true
	}

	lockPath := dbPath + "-legacy-lease.lock"
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		state.mu.Lock()
		state.sharedCount--
		state.mu.Unlock()
		return nil, false
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		state.mu.Lock()
		state.sharedCount--
		state.mu.Unlock()
		return nil, false
	}
	acquired, lockErr := tryLockFileShared(f)
	if lockErr != nil || !acquired {
		_ = f.Close()
		state.mu.Lock()
		state.sharedCount--
		state.mu.Unlock()
		return nil, false
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = unlockFile(f)
			_ = f.Close()
			state.mu.Lock()
			state.sharedCount--
			state.mu.Unlock()
		})
	}, true
}

// tryAcquireLegacyLeaseExclusive attempts a non-blocking in-process + cross-process
// exclusive lease on <dbPath>-legacy-lease.lock before running the breaking schema v9
// migration. Returns (nil, false) if any live Store holds a shared legacy v8 lease.
func tryAcquireLegacyLeaseExclusive(dbPath string) (func(), bool) {
	key := canonicalLegacyLeaseKey(dbPath)
	state := getInProcessLegacyLeaseState(key)

	state.mu.Lock()
	if state.exclusive || state.sharedCount > 0 {
		state.mu.Unlock()
		return nil, false
	}
	state.exclusive = true
	state.mu.Unlock()

	if isInMemoryDBPath(dbPath) {
		var once sync.Once
		return func() {
			once.Do(func() {
				state.mu.Lock()
				state.exclusive = false
				state.mu.Unlock()
			})
		}, true
	}

	lockPath := dbPath + "-legacy-lease.lock"
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		state.mu.Lock()
		state.exclusive = false
		state.mu.Unlock()
		return nil, false
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		state.mu.Lock()
		state.exclusive = false
		state.mu.Unlock()
		return nil, false
	}
	acquired, lockErr := tryLockFile(f)
	if lockErr != nil || !acquired {
		_ = f.Close()
		state.mu.Lock()
		state.exclusive = false
		state.mu.Unlock()
		return nil, false
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = unlockFile(f)
			_ = f.Close()
			state.mu.Lock()
			state.exclusive = false
			state.mu.Unlock()
		})
	}, true
}
