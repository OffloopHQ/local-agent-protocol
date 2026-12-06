package indexer

import (
	"context"
	"path/filepath"
	"sync"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// BackgroundSyncManager deduplicates and runs SyncAll in a detached background goroutine
// using its own SQLite WAL connection + cross-process flock so foreground MCP/CLI reads
// NEVER block on cold indexing and never abort an in-flight index pass.
type BackgroundSyncManager struct {
	mu         sync.Mutex
	inFlight   bool
	doneCh     chan struct{}
	lastSynced time.Time
	lastErr    error
	ttl        time.Duration
}

// NewBackgroundSyncManager constructs a manager with the given warm-sync TTL.
func NewBackgroundSyncManager(ttl time.Duration) *BackgroundSyncManager {
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	return &BackgroundSyncManager{ttl: ttl}
}

// IsSyncing reports whether a background sync pass is currently running in this process.
func (m *BackgroundSyncManager) IsSyncing() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.inFlight
}

// LastSynced returns the completion time of the last successful sync pass.
func (m *BackgroundSyncManager) LastSynced() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lastSynced
}

// TriggerOrJoin ensures a background sync is running (unless still within TTL and not forced).
// It waits at most grace for the sync to finish (e.g. ~150ms so ~37ms warm syncs return fresh
// synchronously), and if still running after grace, returns (inBackground=true) while letting
// the background sync continue uninterrupted to completion.
func (m *BackgroundSyncManager) TriggerOrJoin(ctx context.Context, st *store.Store, opts SyncOptions, grace time.Duration) (inBackground bool) {
	if st == nil {
		return false
	}

	m.mu.Lock()
	if !opts.IncludeCloud && !opts.FullScan && !m.inFlight && !m.lastSynced.IsZero() && time.Since(m.lastSynced) < m.ttl {
		m.mu.Unlock()
		return false
	}

	var ch chan struct{}
	if m.inFlight {
		ch = m.doneCh
	} else {
		m.inFlight = true
		ch = make(chan struct{})
		m.doneCh = ch
		dbPath := st.DBPath()
		go m.runDetached(dbPath, st, opts, ch)
	}
	m.mu.Unlock()

	if grace <= 0 {
		select {
		case <-ch:
			return false
		default:
			return true
		}
	}

	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-ch:
		return false
	case <-timer.C:
		return true
	case <-ctx.Done():
		return true
	}
}

func (m *BackgroundSyncManager) runDetached(dbPath string, fallbackStore *store.Store, opts SyncOptions, doneCh chan struct{}) {
	defer func() {
		m.mu.Lock()
		m.inFlight = false
		close(doneCh)
		m.mu.Unlock()
	}()

	var lock *syncFileLock
	if dbPath != "" && dbPath != ":memory:" {
		var acquired bool
		lock, acquired = TryAcquireSyncLock(filepath.Dir(dbPath))
		if !acquired {
			// Another process is actively indexing state.db; avoid contention.
			return
		}
		defer lock.Release()
	}

	// Open a dedicated SQLite WAL connection so background writes never block
	// foreground readers sharing fallbackStore's single sql.DB connection.
	bgCtx := context.Background()
	syncStore := fallbackStore
	var opened *store.Store
	if dbPath != "" && dbPath != ":memory:" {
		if s, err := store.Open(bgCtx, dbPath); err == nil {
			opened = s
			syncStore = s
			defer opened.Close()
		}
	}

	_, err := SyncAll(bgCtx, syncStore, opts)
	m.mu.Lock()
	m.lastErr = err
	if err == nil {
		m.lastSynced = time.Now()
	}
	m.mu.Unlock()
}
