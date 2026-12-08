package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
)

const (
	envMCPChildBackend = "LAP_MCP_CHILD_BACKEND"
	envMCPWatchBinary  = "LAP_MCP_WATCH_BINARY"
)

// hotReloadBackend wraps a hot-reloaded child MCP ClientSession with in-flight call reference
// counting so a superseded child process is closed and reaped immediately once all in-flight
// tool calls complete (or immediately if none are in flight).
type hotReloadBackend struct {
	cs       *mcp.ClientSession
	pid      int
	mu       sync.Mutex
	inFlight int
	retired  bool
	closed   bool
}

func newHotReloadBackend(cs *mcp.ClientSession, pid int) *hotReloadBackend {
	return &hotReloadBackend{cs: cs, pid: pid}
}

func (b *hotReloadBackend) acquire() *mcp.ClientSession {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.cs == nil {
		return nil
	}
	b.inFlight++
	return b.cs
}

func (b *hotReloadBackend) release(onClosed func(*hotReloadBackend)) {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.inFlight > 0 {
		b.inFlight--
	}
	shouldClose := b.retired && b.inFlight == 0 && !b.closed
	if shouldClose {
		b.closed = true
	}
	cs := b.cs
	b.mu.Unlock()
	if shouldClose {
		if cs != nil {
			_ = cs.Close()
		}
		if onClosed != nil {
			onClosed(b)
		}
	}
}

func (b *hotReloadBackend) retire(onClosed func(*hotReloadBackend)) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.retired = true
	shouldClose := b.inFlight == 0 && !b.closed
	if shouldClose {
		b.closed = true
	}
	cs := b.cs
	b.mu.Unlock()
	if shouldClose {
		if cs != nil {
			_ = cs.Close()
		}
		if onClosed != nil {
			onClosed(b)
		}
	}
}

func (b *hotReloadBackend) forceClose() {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.retired = true
	b.closed = true
	cs := b.cs
	b.mu.Unlock()
	if cs != nil {
		_ = cs.Close()
	}
}

// BinaryHotReloader watches the on-disk `agents` executable path and, whenever a newer binary
// is installed (atomic replace / upgrade), starts an internal child MCP backend over stdio pipe,
// updates all registered tools on the live `*mcp.Server` (emitting `notifications/tools/list_changed`),
// transparently proxies tool calls to the upgraded binary without disconnecting the host client
// or interrupting active SQLite watch_subscriptions, and reaps the superseded child backend once
// any in-flight tool calls drain.
type BinaryHotReloader struct {
	srv             *mcp.Server
	watchedPath     string
	includeAllTools bool
	minCheckGap     time.Duration

	mu              sync.Mutex
	activeInfo      os.FileInfo
	lastCheck       time.Time
	clientImpl      *mcp.Implementation
	activeBackend   *hotReloadBackend
	draining        map[*hotReloadBackend]struct{}
	registeredTools map[string]struct{}
	reloading       bool
	closed          bool

	closeWg sync.WaitGroup
}

// AttachBinaryHotReloader attaches on-disk binary upgrade detection and live tool/backend reload
// to srv. It is a no-op inside child backend processes (LAP_MCP_CHILD_BACKEND=1) or when no
// executable path can be resolved. Call the returned close function on server shutdown.
func AttachBinaryHotReloader(ctx context.Context, srv *mcp.Server, includeAllTools bool) (reloader *BinaryHotReloader, closeFn func()) {
	if srv == nil || os.Getenv(envMCPChildBackend) == "1" {
		return nil, func() {}
	}
	watchPath := resolveWatchedExecutablePath()
	if watchPath == "" {
		return nil, func() {}
	}
	fi, err := os.Stat(watchPath)
	if err != nil || fi.IsDir() {
		return nil, func() {}
	}

	r := &BinaryHotReloader{
		srv:             srv,
		watchedPath:     watchPath,
		includeAllTools: includeAllTools,
		minCheckGap:     2 * time.Second,
		activeInfo:      fi,
		draining:        make(map[*hotReloadBackend]struct{}),
		registeredTools: make(map[string]struct{}),
	}

	// Capture host client info on initialize and check for binary upgrades before tools/list or tools/call.
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(reqCtx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "initialize" && req != nil {
				if initReq, ok := req.(*mcp.InitializeRequest); ok && initReq.Params != nil && initReq.Params.ClientInfo != nil {
					r.setClientInfo(initReq.Params.ClientInfo)
				}
			}
			if method == "tools/list" || method == "tools/call" {
				r.CheckAndReload(reqCtx, false)
			}
			return next(reqCtx, method, req)
		}
	})

	// Event-driven filesystem watch on the binary's parent directory so idle long-lived
	// Desktop/IDE stdio servers proactively emit notifications/tools/list_changed shortly
	// after an on-disk binary upgrade with zero periodic polling.
	bgCtx, cancelBg := context.WithCancel(ctx)
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		r.watchBinaryEvents(bgCtx)
	}()

	return r, func() {
		cancelBg()
		<-watcherDone
		r.Close()
	}
}

// isSafeBinaryWatchDir guards against calling fsnotify.Add on any directory containing an open
// SQLite database (such as LAP_HOME). On macOS kqueue, fsnotify opens and closes O_EVTONLY fds
// for files in watched directories, which can drop POSIX fcntl locks held by SQLite in the same process.
func isSafeBinaryWatchDir(dir string) bool {
	clean := filepath.Clean(strings.TrimSpace(dir))
	if clean == "" || clean == "." {
		return false
	}
	if lapHome, err := paths.HomeDir(); err == nil && filepath.Clean(lapHome) == clean {
		return false
	}
	if _, err := os.Stat(filepath.Join(clean, "state.db")); err == nil {
		return false
	}
	return true
}

func (r *BinaryHotReloader) watchBinaryEvents(ctx context.Context) {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return
	}
	defer func() { _ = watcher.Close() }()

	watchedDirs := make(map[string]struct{})
	targetBases := make(map[string]struct{})
	addWatchForPath := func(p string) {
		dir := filepath.Clean(filepath.Dir(p))
		base := filepath.Base(p)
		if base == "" || base == "." || base == string(filepath.Separator) {
			return
		}
		if !isSafeBinaryWatchDir(dir) {
			return
		}
		if _, already := watchedDirs[dir]; !already {
			if err := watcher.Add(dir); err != nil {
				return
			}
			watchedDirs[dir] = struct{}{}
		}
		targetBases[base] = struct{}{}
	}

	addWatchForPath(r.watchedPath)
	if resolved, err := filepath.EvalSymlinks(r.watchedPath); err == nil && resolved != "" {
		addWatchForPath(resolved)
	}
	if len(watchedDirs) == 0 {
		return
	}

	const debounceDelay = 50 * time.Millisecond
	var debounceTimer *time.Timer
	var debounceCh <-chan time.Time
	resetDebounce := func() {
		if debounceTimer == nil {
			debounceTimer = time.NewTimer(debounceDelay)
			debounceCh = debounceTimer.C
			return
		}
		if !debounceTimer.Stop() {
			select {
			case <-debounceTimer.C:
			default:
			}
		}
		debounceTimer.Reset(debounceDelay)
		debounceCh = debounceTimer.C
	}
	defer func() {
		if debounceTimer != nil {
			debounceTimer.Stop()
		}
	}()

	const relevantOps = fsnotify.Create | fsnotify.Write | fsnotify.Rename | fsnotify.Remove | fsnotify.Chmod
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-watcher.Events:
			if !ok {
				return
			}
			if ev.Op&relevantOps == 0 {
				continue
			}
			if _, match := targetBases[filepath.Base(ev.Name)]; match {
				resetDebounce()
			}
		case _, ok := <-watcher.Errors:
			if !ok {
				return
			}
		case <-debounceCh:
			debounceCh = nil
			r.CheckAndReload(ctx, true)
		}
	}
}

func (r *BinaryHotReloader) removeDraining(b *hotReloadBackend) {
	if r == nil || b == nil {
		return
	}
	r.mu.Lock()
	delete(r.draining, b)
	r.mu.Unlock()
}

func (r *BinaryHotReloader) activeBackendPID() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.activeBackend == nil {
		return 0
	}
	return r.activeBackend.pid
}

func (r *BinaryHotReloader) setClientInfo(info *mcp.Implementation) {
	if info == nil {
		return
	}
	r.mu.Lock()
	cp := *info
	r.clientImpl = &cp
	r.mu.Unlock()
}

// CheckAndReload stats the watched binary path and hot-reloads the tool catalog and execution
// backend when the on-disk executable changed. Returns true if a reload was applied.
func (r *BinaryHotReloader) CheckAndReload(ctx context.Context, force bool) bool {
	if r == nil || r.watchedPath == "" {
		return false
	}

	r.mu.Lock()
	if r.reloading {
		r.mu.Unlock()
		return false
	}
	now := time.Now()
	if !force && !r.lastCheck.IsZero() && now.Sub(r.lastCheck) < r.minCheckGap {
		r.mu.Unlock()
		return false
	}
	r.lastCheck = now
	prevInfo := r.activeInfo
	clientImpl := r.clientImpl
	r.mu.Unlock()

	newInfo, err := os.Stat(r.watchedPath)
	if err != nil || newInfo.IsDir() || newInfo.Size() == 0 {
		return false
	}
	if prevInfo != nil && os.SameFile(prevInfo, newInfo) &&
		prevInfo.ModTime().UnixNano() == newInfo.ModTime().UnixNano() &&
		prevInfo.Size() == newInfo.Size() {
		return false
	}

	r.mu.Lock()
	if r.reloading {
		r.mu.Unlock()
		return false
	}
	r.reloading = true
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.reloading = false
		r.mu.Unlock()
	}()

	args := []string{"mcp"}
	if r.includeAllTools {
		args = append(args, "--all-tools")
	}
	cmd := exec.Command(r.watchedPath, args...)
	cmd.Env = append(os.Environ(), envMCPChildBackend+"=1")

	impl := &mcp.Implementation{Name: "lap-hot-reload-proxy", Version: "0.1"}
	if clientImpl != nil && strings.TrimSpace(clientImpl.Name) != "" {
		impl = clientImpl
	}
	client := mcp.NewClient(impl, nil)

	connectCtx, cancelConnect := context.WithTimeout(ctx, 10*time.Second)
	defer cancelConnect()
	cs, err := client.Connect(connectCtx, &mcp.CommandTransport{Command: cmd}, nil)
	if err != nil {
		return false
	}

	listRes, err := cs.ListTools(connectCtx, nil)
	if err != nil || listRes == nil || len(listRes.Tools) == 0 {
		_ = cs.Close()
		return false
	}

	pid := 0
	if cmd.Process != nil {
		pid = cmd.Process.Pid
	}
	nextBackend := newHotReloadBackend(cs, pid)

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		_ = cs.Close()
		return false
	}
	oldBackend := r.activeBackend
	oldTools := r.registeredTools
	r.activeBackend = nextBackend
	if oldBackend != nil {
		if r.draining == nil {
			r.draining = make(map[*hotReloadBackend]struct{})
		}
		r.draining[oldBackend] = struct{}{}
	}
	r.activeInfo = newInfo
	nextTools := make(map[string]struct{}, len(listRes.Tools))
	for _, t := range listRes.Tools {
		if t != nil && t.Name != "" {
			nextTools[t.Name] = struct{}{}
		}
	}
	r.registeredTools = nextTools
	r.mu.Unlock()

	// Replace/add every tool from the upgraded binary; go-sdk/mcp automatically emits
	// notifications/tools/list_changed to connected sessions.
	for _, tool := range listRes.Tools {
		if tool == nil || tool.Name == "" {
			continue
		}
		toolCopy := *tool
		toolName := tool.Name
		r.srv.AddTool(&toolCopy, func(callCtx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return r.proxyCallTool(callCtx, toolName, req)
		})
	}
	var toRemove []string
	for oldName := range oldTools {
		if _, exists := nextTools[oldName]; !exists {
			toRemove = append(toRemove, oldName)
		}
	}
	if len(toRemove) > 0 {
		r.srv.RemoveTools(toRemove...)
	}

	// Retire the superseded child backend asynchronously so any in-flight tool calls
	// finish cleanly while idle superseded child processes are closed and reaped immediately.
	if oldBackend != nil {
		r.closeWg.Add(1)
		go func(b *hotReloadBackend) {
			defer r.closeWg.Done()
			b.retire(r.removeDraining)
		}(oldBackend)
	}
	return true
}

func (r *BinaryHotReloader) proxyCallTool(ctx context.Context, toolName string, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	r.mu.Lock()
	b := r.activeBackend
	cs := b.acquire()
	r.mu.Unlock()
	if cs == nil {
		return &mcp.CallToolResult{
			IsError: true,
			Content: []mcp.Content{&mcp.TextContent{Text: fmt.Sprintf("Error: hot-reloaded MCP backend for %q is not connected\nRetryable: true\nNext step: Retry the tool call.", toolName)}},
		}, nil
	}
	defer b.release(r.removeDraining)

	var args any
	if req != nil && req.Params != nil && len(req.Params.Arguments) > 0 {
		var decoded map[string]any
		if err := json.Unmarshal(req.Params.Arguments, &decoded); err == nil {
			args = decoded
		} else {
			args = req.Params.Arguments
		}
	}
	return cs.CallTool(ctx, &mcp.CallToolParams{
		Name:      toolName,
		Arguments: args,
	})
}

// Close shuts down the active and any draining hot-reloaded child MCP backends cleanly.
func (r *BinaryHotReloader) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.closed = true
	active := r.activeBackend
	r.activeBackend = nil
	draining := make([]*hotReloadBackend, 0, len(r.draining))
	for b := range r.draining {
		draining = append(draining, b)
	}
	r.draining = nil
	r.mu.Unlock()

	if active != nil {
		active.forceClose()
	}
	for _, b := range draining {
		if b != nil {
			b.forceClose()
		}
	}
	r.closeWg.Wait()
}

func resolveWatchedExecutablePath() string {
	if override := strings.TrimSpace(os.Getenv(envMCPWatchBinary)); override != "" {
		return override
	}
	if len(os.Args) > 0 {
		arg0 := strings.TrimSpace(os.Args[0])
		if arg0 != "" {
			if filepath.IsAbs(arg0) {
				return filepath.Clean(arg0)
			}
			if strings.Contains(arg0, string(filepath.Separator)) {
				if abs, err := filepath.Abs(arg0); err == nil {
					return abs
				}
			} else if looked, err := exec.LookPath(arg0); err == nil {
				if abs, aErr := filepath.Abs(looked); aErr == nil {
					return abs
				}
				return looked
			}
		}
	}
	if exe, err := os.Executable(); err == nil && strings.TrimSpace(exe) != "" {
		return strings.TrimSuffix(exe, " (deleted)")
	}
	return ""
}
