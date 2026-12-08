package engine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

type watchKind uint8

const (
	watchKindStore watchKind = iota + 1
	watchKindTarget
)

// sessionEventWatcher multiplexes OS-kernel filesystem notifications (kqueue/inotify/ReadDirectoryChangesW)
// and PeerHost Unix Domain Socket `status.wait` push notifications so WaitForCompletion and
// RunSubscriptionWorker sleep with 0% CPU and wake in <1ms on real state transitions.
type sessionEventWatcher struct {
	ctx          context.Context
	cancel       context.CancelFunc
	st           *store.Store
	fallbackPoll time.Duration

	targetWakeCh chan struct{}
	storeWakeCh  chan struct{}

	mu                   sync.Mutex
	fsw                  *fsnotify.Watcher
	fswBroken            bool
	fileKinds            map[string]watchKind
	dirFilters           map[string]map[string]watchKind // dir -> baseName (or "*") -> kind
	watchedDirs          map[string]struct{}
	dynamicDriverDBFiles map[string]struct{}

	activeSock           string
	udsCancel            context.CancelFunc
	legacyUDS            bool
	runningExternalNoUDS bool

	fallbackTicker *time.Ticker
	fallbackDur    time.Duration
	closed         bool
	wg             sync.WaitGroup
}

func newSessionEventWatcher(parent context.Context, st *store.Store, fallbackPoll time.Duration) *sessionEventWatcher {
	ctx, cancel := context.WithCancel(parent)
	w := &sessionEventWatcher{
		ctx:                  ctx,
		cancel:               cancel,
		st:                   st,
		fallbackPoll:         fallbackPoll,
		targetWakeCh:         make(chan struct{}, 1),
		storeWakeCh:          make(chan struct{}, 1),
		fileKinds:            make(map[string]watchKind),
		dirFilters:           make(map[string]map[string]watchKind),
		watchedDirs:          make(map[string]struct{}),
		dynamicDriverDBFiles: make(map[string]struct{}),
	}

	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		w.fswBroken = true
	} else {
		w.fsw = fsw
		if st != nil && strings.TrimSpace(st.DBPath()) != "" {
			// POSIX fcntl lock safety: NEVER call fsnotify.Add on LAP_HOME (on macOS kqueue,
			// watching a directory opens/closes fds on every file inside it, including state.db
			// and state.db-shm, which releases SQLite fcntl locks in the same process!).
			// Watch only the dedicated 1-byte `state.db-notify` signal file (and `state.db-wal`
			// directly if already present, without watching its parent directory).
			if sigPath, sErr := st.EnsureNotifySignalFile(); sErr == nil && sigPath != "" {
				w.addDirectFileWatchOnlyLocked(sigPath, watchKindStore)
			}
			dbPath := filepath.Clean(st.DBPath())
			w.addDirectFileWatchOnlyLocked(dbPath+"-wal", watchKindStore)
		}
		w.wg.Add(1)
		go w.runFSNotifyLoop()
	}

	w.reconcileFallbackLocked()
	return w
}

func (w *sessionEventWatcher) TargetWake() <-chan struct{} {
	return w.targetWakeCh
}

func (w *sessionEventWatcher) StoreWake() <-chan struct{} {
	return w.storeWakeCh
}

func (w *sessionEventWatcher) FallbackTick() <-chan time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fallbackTicker == nil {
		return nil
	}
	return w.fallbackTicker.C
}

func (w *sessionEventWatcher) Close() {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.closed = true
	if w.udsCancel != nil {
		w.udsCancel()
		w.udsCancel = nil
	}
	if w.fallbackTicker != nil {
		w.fallbackTicker.Stop()
		w.fallbackTicker = nil
	}
	fsw := w.fsw
	w.fsw = nil
	w.mu.Unlock()

	w.cancel()
	if fsw != nil {
		_ = fsw.Close()
	}
	w.wg.Wait()
}

func (w *sessionEventWatcher) signalTarget() {
	select {
	case w.targetWakeCh <- struct{}{}:
	default:
	}
}

func (w *sessionEventWatcher) signalStore() {
	select {
	case w.storeWakeCh <- struct{}{}:
	default:
	}
}

func isSQLiteLockedFile(path string) bool {
	lower := strings.ToLower(strings.TrimSpace(path))
	return strings.HasSuffix(lower, ".db") ||
		strings.HasSuffix(lower, ".sqlite") ||
		strings.HasSuffix(lower, ".sqlite3") ||
		strings.HasSuffix(lower, "-shm")
}

func (w *sessionEventWatcher) addDirFileFilterLocked(path string, kind watchKind) bool {
	if w.fsw == nil || strings.TrimSpace(path) == "" {
		return false
	}
	clean := filepath.Clean(path)
	added := false
	dir := filepath.Dir(clean)
	base := filepath.Base(clean)
	if dir != "" && base != "" {
		if _, ok := w.dirFilters[dir]; !ok {
			w.dirFilters[dir] = make(map[string]watchKind)
		}
		if prev, exists := w.dirFilters[dir][base]; !exists || prev != kind {
			w.dirFilters[dir][base] = kind
			added = true
		}
		if _, watched := w.watchedDirs[dir]; !watched {
			if fi, err := os.Stat(dir); err == nil && fi.IsDir() {
				if err := w.fsw.Add(dir); err == nil {
					w.watchedDirs[dir] = struct{}{}
					added = true
				}
			}
		}
	}
	return added
}

// addDirectFileWatchOnlyLocked watches a single non-DB file directly WITHOUT adding its
// parent directory to fsnotify. Required for files co-located with SQLite databases (`state.db-notify`,
// `state.db-wal`, `conversation_summaries.db-wal`, `opencode.db-wal`) so macOS kqueue never opens
// or closes descriptors on sibling `.db` / `-shm` files.
func (w *sessionEventWatcher) addDirectFileWatchOnlyLocked(path string, kind watchKind) bool {
	if w.fsw == nil || strings.TrimSpace(path) == "" {
		return false
	}
	clean := filepath.Clean(path)
	if isSQLiteLockedFile(clean) {
		return false
	}
	fi, err := os.Stat(clean)
	if err != nil || fi.IsDir() {
		return false
	}
	if prev, exists := w.fileKinds[clean]; exists && prev == kind {
		return false
	}
	if err := w.fsw.Add(clean); err != nil {
		return false
	}
	w.fileKinds[clean] = kind
	return true
}

func (w *sessionEventWatcher) addFileWatchLocked(path string, kind watchKind) bool {
	if w.fsw == nil || strings.TrimSpace(path) == "" {
		return false
	}
	clean := filepath.Clean(path)
	added := w.addDirFileFilterLocked(clean, kind)
	if isSQLiteLockedFile(clean) {
		return added
	}

	if fi, err := os.Stat(clean); err == nil && !fi.IsDir() {
		if prev, exists := w.fileKinds[clean]; !exists || prev != kind {
			if err := w.fsw.Add(clean); err == nil {
				w.fileKinds[clean] = kind
				added = true
			}
		}
	}
	return added
}

func (w *sessionEventWatcher) removeFileWatchLocked(path string) {
	if w.fsw == nil || strings.TrimSpace(path) == "" {
		return
	}
	clean := filepath.Clean(path)
	if _, ok := w.fileKinds[clean]; ok {
		_ = w.fsw.Remove(clean)
		delete(w.fileKinds, clean)
	}
	dir := filepath.Dir(clean)
	base := filepath.Base(clean)
	if m, ok := w.dirFilters[dir]; ok {
		delete(m, base)
		if len(m) == 0 {
			delete(w.dirFilters, dir)
			if _, watched := w.watchedDirs[dir]; watched {
				_ = w.fsw.Remove(dir)
				delete(w.watchedDirs, dir)
			}
		}
	}
}

func (w *sessionEventWatcher) addSubagentDirWatchLocked(subDir string) bool {
	if w.fsw == nil || strings.TrimSpace(subDir) == "" {
		return false
	}
	clean := filepath.Clean(subDir)
	fi, err := os.Stat(clean)
	if err != nil || !fi.IsDir() {
		return false
	}
	added := false
	if _, ok := w.dirFilters[clean]; !ok {
		w.dirFilters[clean] = make(map[string]watchKind)
	}
	if _, exists := w.dirFilters[clean]["*"]; !exists {
		w.dirFilters[clean]["*"] = watchKindTarget
		added = true
	}
	if _, watched := w.watchedDirs[clean]; !watched {
		if err := w.fsw.Add(clean); err == nil {
			w.watchedDirs[clean] = struct{}{}
			added = true
		}
	}
	if entries, rErr := os.ReadDir(clean); rErr == nil {
		for _, e := range entries {
			if !e.IsDir() && strings.HasSuffix(strings.ToLower(e.Name()), ".jsonl") {
				if w.addFileWatchLocked(filepath.Join(clean, e.Name()), watchKindTarget) {
					added = true
				}
			}
		}
	}
	return added
}

func (w *sessionEventWatcher) runFSNotifyLoop() {
	defer w.wg.Done()
	for {
		w.mu.Lock()
		fsw := w.fsw
		w.mu.Unlock()
		if fsw == nil {
			return
		}
		select {
		case <-w.ctx.Done():
			return
		case ev, ok := <-fsw.Events:
			if !ok {
				return
			}
			w.handleFSEvent(ev)
		case _, ok := <-fsw.Errors:
			if !ok {
				return
			}
		}
	}
}

func (w *sessionEventWatcher) handleFSEvent(ev fsnotify.Event) {
	clean := filepath.Clean(ev.Name)
	dir := filepath.Dir(clean)
	base := filepath.Base(clean)

	w.mu.Lock()
	if w.closed || w.fsw == nil {
		w.mu.Unlock()
		return
	}

	kind, matched := w.fileKinds[clean]
	if !matched {
		if filters, ok := w.dirFilters[dir]; ok {
			if k, ok2 := filters[base]; ok2 {
				kind = k
				matched = true
			} else if k, ok3 := filters["*"]; ok3 && strings.HasSuffix(strings.ToLower(base), ".jsonl") {
				kind = k
				matched = true
			}
		}
	}

	if matched && !isSQLiteLockedFile(clean) && (ev.Has(fsnotify.Create) || ev.Has(fsnotify.Rename) || ev.Has(fsnotify.Remove)) {
		// Re-attach direct file watch whenever a watched file is created or atomically replaced
		// (critical on macOS kqueue for WAL recreation after TRUNCATE checkpoint and atomic renames).
		if fi, err := os.Stat(clean); err == nil && !fi.IsDir() {
			if err := w.fsw.Add(clean); err == nil {
				w.fileKinds[clean] = kind
			}
		} else {
			delete(w.fileKinds, clean)
		}
	}
	w.mu.Unlock()

	if !matched {
		return
	}
	switch kind {
	case watchKindTarget:
		w.signalTarget()
	case watchKindStore:
		w.signalStore()
	}
}

// UpdateTargets reconciles the OS file watches and PeerHost UDS `status.wait` stream
// against the latest TurnProbeSnapshot. Returns true if any new watch source was attached
// (signaling the caller to perform one immediate re-probe to avoid startup race windows).
func (w *sessionEventWatcher) UpdateTargets(snap *TurnProbeSnapshot) bool {
	if w == nil || snap == nil || snap.Session == nil {
		return false
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return false
	}

	added := false
	sess := snap.Session
	drv := strings.ToLower(strings.TrimSpace(sess.Driver))
	isRunningOrPending := snap.TurnState == "running" || snap.WorkPending || len(snap.ActiveChildren) > 0

	// 1. Watch target raw transcript/rollout file (if present and not a .sock).
	rawPath := ""
	if p := strings.TrimSpace(snap.Evidence.SourcePath); p != "" && !strings.HasSuffix(strings.ToLower(p), ".sock") {
		rawPath = p
	}
	if rawPath == "" {
		rawPath = extractRawSourcePath(sess.CapabilitiesJSON)
	}
	if rawPath != "" {
		if w.addFileWatchLocked(rawPath, watchKindTarget) {
			added = true
		}
		// Claude parent sessions may write nested child subagent JSONLs under <dir>/<sid>/subagents/.
		if drv == "claude-code" || drv == "claude" || drv == "claude-cowork" {
			subSep := string(filepath.Separator) + "subagents" + string(filepath.Separator)
			if !strings.Contains(rawPath, subSep) {
				sid := strings.TrimSuffix(filepath.Base(rawPath), filepath.Ext(rawPath))
				subDir := filepath.Join(filepath.Dir(rawPath), sid, "subagents")
				if w.addSubagentDirWatchLocked(subDir) {
					added = true
				}
			}
		}
	}

	// 2. Driver metadata DB watches:
	//    - Watch ONLY `-wal` files directly (NEVER the parent directory containing `.db`/`-shm`!)
	//    - Antigravity: watch conversation_summaries.db-wal ONLY while actively running/pending
	//      or when rawPath is not yet known. When idle/stopped, detach so unrelated conversations
	//      never wake this watcher!
	//    - OpenCode: watch opencode.db-wal because state lives in SQLite.
	desiredDriverDBs := make(map[string]struct{})
	switch drv {
	case "antigravity", "agy":
		if isRunningOrPending || rawPath == "" {
			for _, root := range indexer.AntigravityRoots() {
				walPath := filepath.Clean(filepath.Join(root.Dir, "conversation_summaries.db-wal"))
				if _, err := os.Stat(walPath); err == nil {
					desiredDriverDBs[walPath] = struct{}{}
				}
			}
		}
	case "opencode":
		if dir := indexer.OpenCodeDataDir(); dir != "" {
			walPath := filepath.Clean(filepath.Join(dir, "opencode.db-wal"))
			if _, err := os.Stat(walPath); err == nil {
				desiredDriverDBs[walPath] = struct{}{}
			}
		}
	}
	for oldP := range w.dynamicDriverDBFiles {
		if _, keep := desiredDriverDBs[oldP]; !keep {
			w.removeFileWatchLocked(oldP)
			delete(w.dynamicDriverDBFiles, oldP)
		}
	}
	for newP := range desiredDriverDBs {
		if _, already := w.dynamicDriverDBFiles[newP]; !already {
			if w.addDirectFileWatchOnlyLocked(newP, watchKindTarget) {
				added = true
			}
			w.dynamicDriverDBFiles[newP] = struct{}{}
		}
	}

	// 3. Managed PeerHost UDS `status.wait` push loop (active while socket exists and session not terminal).
	wantSock := ""
	if s := strings.TrimSpace(sess.SocketPath); s != "" && sess.Status != "stopped" && sess.Status != "crashed" {
		wantSock = s
	}
	if wantSock != w.activeSock {
		if w.udsCancel != nil {
			w.udsCancel()
			w.udsCancel = nil
		}
		w.activeSock = wantSock
		w.legacyUDS = false
		if wantSock != "" {
			udsCtx, udsCancel := context.WithCancel(w.ctx)
			w.udsCancel = udsCancel
			w.wg.Add(1)
			go w.runUDSWaitLoop(udsCtx, wantSock)
			added = true
		}
	}

	// 4. Fallback timer policy: ZERO polling when idle/stopped/crashed or connected via UDS.
	//    Only arm a coarse 3s liveness check while an external (non-UDS) session is actively running
	//    so silent external PID crashes / lock releases are still detected.
	w.runningExternalNoUDS = isRunningOrPending && w.activeSock == ""
	w.reconcileFallbackLocked()
	return added
}

func (w *sessionEventWatcher) reconcileFallbackLocked() {
	var want time.Duration
	switch {
	case w.fswBroken:
		want = w.fallbackPoll
		if want <= 0 {
			want = 500 * time.Millisecond
		}
	case w.legacyUDS:
		want = w.fallbackPoll
		if want <= 0 || want > 500*time.Millisecond {
			want = 500 * time.Millisecond
		}
	case w.runningExternalNoUDS:
		// Coarse liveness safety net ONLY while an external (non-UDS) process is actively running.
		want = 3 * time.Second
	default:
		want = 0
	}

	if want == w.fallbackDur {
		return
	}
	if w.fallbackTicker != nil {
		w.fallbackTicker.Stop()
		w.fallbackTicker = nil
	}
	w.fallbackDur = want
	if want > 0 && !w.closed {
		w.fallbackTicker = time.NewTicker(want)
	}
}

func (w *sessionEventWatcher) runUDSWaitLoop(ctx context.Context, sockPath string) {
	defer w.wg.Done()

	var lastVer uint64
	// Capture current StateVersion from PeerHost.
	initCtx, initCancel := context.WithTimeout(ctx, 2*time.Second)
	rawInit, err := rpc.CallUnix(initCtx, sockPath, "status.get", nil)
	initCancel()
	if err != nil {
		if ctx.Err() == nil {
			w.signalTarget()
		}
		return
	}
	var initInfo runtime.PeerStatusInfo
	if json.Unmarshal(rawInit, &initInfo) == nil {
		lastVer = initInfo.StateVersion
	}

	for {
		if ctx.Err() != nil {
			return
		}
		callCtx, callCancel := context.WithTimeout(ctx, 35*time.Second)
		raw, err := rpc.CallUnix(callCtx, sockPath, "status.wait", map[string]any{
			"afterVersion": lastVer,
			"timeoutMs":    30000,
		})
		callCancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			var rpcErr *rpc.Error
			if errors.As(err, &rpcErr) && rpcErr.Code == -32601 {
				// Connected to a legacy pre-v0.1.10 PeerHost without status.wait.
				w.mu.Lock()
				if w.activeSock == sockPath {
					w.legacyUDS = true
					w.reconcileFallbackLocked()
				}
				w.mu.Unlock()
				return
			}
			// Socket EOF / PeerHost exited or crashed: wake watcher immediately!
			w.signalTarget()
			return
		}

		var info runtime.PeerStatusInfo
		if json.Unmarshal(raw, &info) == nil {
			if info.StateVersion > lastVer || info.Status == "stopped" {
				lastVer = info.StateVersion
				w.signalTarget()
			}
			if info.Status == "stopped" {
				return
			}
		}
	}
}
