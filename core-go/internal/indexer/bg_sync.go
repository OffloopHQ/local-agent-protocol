package indexer

import (
	"context"
	"path/filepath"
	"sync"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// SyncSnapshot reports the honest freshness, coverage, and background state of the local index.
type SyncSnapshot struct {
	State            string   `json:"state"`     // "fresh" | "syncing_in_background" | "skipped_no_sync" | "degraded" | "unknown"
	Freshness        string   `json:"freshness"` // "fresh" | "stale_cached" | "direct_fallback" | "unknown"
	Coverage         string   `json:"coverage"`  // "complete" | "partial" | "unknown"
	InFlight         bool     `json:"inFlight"`
	ExternalSyncLock bool     `json:"externalSyncLock,omitempty"`
	LastSyncedAtMs   int64    `json:"lastSyncedAtMs,omitempty"`
	LastSyncedAtISO  string   `json:"lastSyncedAtIso,omitempty"`
	CacheAgeSec      *int64   `json:"cacheAgeSec,omitempty"`
	DriversSynced    []string `json:"driversSynced,omitempty"`
	DriversPending   []string `json:"driversPending,omitempty"`
	Warnings         []string `json:"warnings,omitempty"`
}

var canonicalSyncDrivers = []string{"codex", "claude", "gemini", "opencode", "antigravity", "grok-bot", "deepseek-harness"}

// CanonicalSyncDrivers returns a copy of the canonical driver sync order used by SyncAll.
func CanonicalSyncDrivers() []string {
	return append([]string(nil), canonicalSyncDrivers...)
}

// BackgroundSyncManager deduplicates and runs SyncAll in a detached background goroutine
// using its own SQLite WAL connection + cross-process flock so foreground MCP/CLI reads
// NEVER block on cold indexing and never abort an in-flight index pass.
type BackgroundSyncManager struct {
	mu              sync.Mutex
	inFlight        bool
	doneCh          chan struct{}
	lastSynced      time.Time
	lastErr         error
	ttl             time.Duration
	driversSynced   []string
	driversPending  []string
	lastWarnings    []string
	lastSkippedLock bool
	maintenanceWg   sync.WaitGroup
}

// WaitForMaintenance waits for any detached post-sync auto-compaction goroutines to finish
// until ctx expires, returning true if all completed cleanly.
func (m *BackgroundSyncManager) WaitForMaintenance(ctx context.Context) bool {
	if m == nil {
		return true
	}
	done := make(chan struct{})
	go func() {
		m.maintenanceWg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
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
		m.driversSynced = nil
		m.driversPending = append([]string(nil), canonicalSyncDrivers...)
		m.lastSkippedLock = false
		ch = make(chan struct{})
		m.doneCh = ch
		dbPath := st.DBPath()
		// Register maintenanceWg BEFORE launching runDetached so even grace=0 / early-return
		// callers (e.g. cold-start short-lived MCP) properly wait on WaitForMaintenance until
		// sync + post-sync compaction complete or the shutdown drain timeout expires.
		m.maintenanceWg.Add(1)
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
	handedOffToMaint := false
	defer func() {
		if !handedOffToMaint {
			m.maintenanceWg.Done()
		}
	}()

	doneClosed := false
	finishSync := func() {
		if doneClosed {
			return
		}
		doneClosed = true
		m.mu.Lock()
		m.inFlight = false
		close(doneCh)
		m.mu.Unlock()
	}
	defer finishSync()

	m.mu.Lock()
	m.driversSynced = nil
	m.driversPending = append([]string(nil), canonicalSyncDrivers...)
	m.lastSkippedLock = false
	m.mu.Unlock()

	var lock *syncFileLock
	releaseSyncLock := func() {
		if lock != nil {
			lock.Release()
			lock = nil
		}
	}
	defer releaseSyncLock()

	if dbPath != "" && dbPath != ":memory:" {
		var acquired bool
		lock, acquired = TryAcquireSyncLock(filepath.Dir(dbPath))
		if !acquired {
			// Another process is actively indexing state.db; avoid contention and never pretend sync succeeded.
			m.mu.Lock()
			m.lastSkippedLock = true
			m.driversSynced = nil
			m.driversPending = nil
			m.mu.Unlock()
			return
		}
	}

	// Open a dedicated SQLite WAL connection so background writes never block
	// foreground readers sharing fallbackStore's single sql.DB connection.
	bgCtx := context.Background()
	syncStore := fallbackStore
	var opened *store.Store
	closeOpened := true
	if dbPath != "" && dbPath != ":memory:" {
		if s, err := store.Open(bgCtx, dbPath); err == nil {
			opened = s
			syncStore = s
			defer func() {
				if closeOpened && opened != nil {
					_ = opened.Close()
				}
			}()
		}
	}

	origProgress := opts.OnProgress
	opts.OnProgress = func(driver, message string, current, total int) {
		m.mu.Lock()
		idx := -1
		for i, d := range canonicalSyncDrivers {
			if d == driver {
				idx = i
				break
			}
		}
		if idx >= 0 {
			if idx > 0 {
				m.driversSynced = append([]string(nil), canonicalSyncDrivers[:idx]...)
			} else {
				m.driversSynced = nil
			}
			m.driversPending = append([]string(nil), canonicalSyncDrivers[idx:]...)
		} else if current > 0 && current <= len(canonicalSyncDrivers) {
			if current > 1 {
				m.driversSynced = append([]string(nil), canonicalSyncDrivers[:current-1]...)
			} else {
				m.driversSynced = nil
			}
			m.driversPending = append([]string(nil), canonicalSyncDrivers[current-1:]...)
		}
		m.mu.Unlock()
		if origProgress != nil {
			origProgress(driver, message, current, total)
		}
	}

	rep, err := SyncAll(bgCtx, syncStore, opts)
	// Release sync.lock immediately after SyncAll completes so concurrent syncs are never
	// delayed by post-sync maintenance.
	releaseSyncLock()

	m.mu.Lock()
	m.lastErr = err
	if err == nil {
		m.lastSynced = time.Now()
		m.lastSkippedLock = false
		m.driversSynced = append([]string(nil), canonicalSyncDrivers...)
		m.driversPending = nil
		if rep != nil && len(rep.Warnings) > 0 {
			w := rep.Warnings
			if len(w) > 10 {
				w = w[:10]
			}
			m.lastWarnings = append([]string(nil), w...)
		} else {
			m.lastWarnings = nil
		}
	}
	m.mu.Unlock()

	// Transfer the already-registered maintenanceWg slot to the detached maintenance
	// goroutine BEFORE unblocking TriggerOrJoin waiters (finishSync) so every exit path
	// releases maintenanceWg exactly once and WaitForMaintenance never observes count=0 early.
	var maintStore *store.Store
	var maintOpts store.AutoCompactOpts
	if err == nil && opened != nil && opened.NormalizedTranscriptSchema() {
		maintOpts = store.AutoCompactOpts{
			Budget:                 150 * time.Millisecond,
			Cooldown:               15 * time.Minute,
			BatchSize:              200,
			IncrementalVacuumPages: 512,
		}
		if rep != nil && rep.EventsIndexed >= 200 {
			maintOpts.Cooldown = 0
		}
		closeOpened = false
		handedOffToMaint = true
		maintStore = opened
	}

	// Unblock foreground TriggerOrJoin waiters BEFORE launching detached maintenance so
	// warm MCP tool calls incur zero foreground compaction latency.
	finishSync()

	if maintStore != nil {
		go func() {
			defer m.maintenanceWg.Done()
			defer maintStore.Close()
			_, _, _ = maintStore.MaybeAutoCompactTranscripts(context.Background(), maintOpts)
		}()
	}
}

// Snapshot returns a structured, brutally honest view of the index freshness,
// coverage, and in-flight / external-lock status.
func (m *BackgroundSyncManager) Snapshot(_ context.Context, st *store.Store, noSync bool, usedDirectFallback bool) SyncSnapshot {
	m.mu.Lock()
	inFlight := m.inFlight
	lastSynced := m.lastSynced
	lastErr := m.lastErr
	lastSkippedLock := m.lastSkippedLock
	ttl := m.ttl
	driversSynced := append([]string(nil), m.driversSynced...)
	driversPending := append([]string(nil), m.driversPending...)
	warnings := append([]string(nil), m.lastWarnings...)
	m.mu.Unlock()

	dbPath := ""
	if st != nil {
		dbPath = st.DBPath()
	}
	externalLock := false
	if !inFlight && dbPath != "" && dbPath != ":memory:" {
		externalLock = IsSyncLockHeld(filepath.Dir(dbPath))
	}

	var lastSyncedAtMs int64
	var lastSyncedAtISO string
	var ageSec int64
	if !lastSynced.IsZero() {
		lastSyncedAtMs = lastSynced.UnixMilli()
		lastSyncedAtISO = lastSynced.UTC().Format(time.RFC3339)
		ageSec = int64(time.Since(lastSynced).Seconds())
		if ageSec < 0 {
			ageSec = 0
		}
	}

	snap := SyncSnapshot{
		InFlight:        inFlight,
		LastSyncedAtMs:  lastSyncedAtMs,
		LastSyncedAtISO: lastSyncedAtISO,
		DriversSynced:   driversSynced,
		DriversPending:  driversPending,
		Warnings:        warnings,
	}

	switch {
	case usedDirectFallback:
		if inFlight || externalLock || lastSkippedLock {
			snap.State = "syncing_in_background"
		} else {
			snap.State = "degraded"
		}
		snap.Freshness = "direct_fallback"
		snap.Coverage = "partial"
		snap.ExternalSyncLock = externalLock || lastSkippedLock
		if lastSyncedAtMs > 0 {
			age := ageSec
			snap.CacheAgeSec = &age
		}
	case inFlight || externalLock || lastSkippedLock:
		snap.State = "syncing_in_background"
		snap.ExternalSyncLock = externalLock || lastSkippedLock
		if !inFlight && (externalLock || lastSkippedLock) {
			snap.Coverage = "unknown"
		} else {
			snap.Coverage = "partial"
		}
		if lastSyncedAtMs > 0 {
			snap.Freshness = "stale_cached"
			age := ageSec
			snap.CacheAgeSec = &age
		} else {
			snap.Freshness = "unknown"
		}
	case noSync:
		snap.State = "skipped_no_sync"
		if lastSyncedAtMs > 0 {
			age := ageSec
			snap.CacheAgeSec = &age
			if time.Since(lastSynced) < ttl {
				snap.Freshness = "fresh"
				snap.Coverage = "complete"
			} else {
				snap.Freshness = "stale_cached"
				snap.Coverage = "partial"
			}
		} else {
			snap.Freshness = "unknown"
			snap.Coverage = "unknown"
		}
	case lastErr != nil:
		snap.State = "degraded"
		snap.Coverage = "partial"
		if lastSyncedAtMs > 0 {
			snap.Freshness = "stale_cached"
			age := ageSec
			snap.CacheAgeSec = &age
		} else {
			snap.Freshness = "unknown"
		}
	case lastSyncedAtMs > 0:
		snap.State = "fresh"
		snap.Freshness = "fresh"
		snap.Coverage = "complete"
		age := ageSec
		snap.CacheAgeSec = &age
	default:
		snap.State = "unknown"
		snap.Freshness = "unknown"
		snap.Coverage = "unknown"
	}

	return snap
}
