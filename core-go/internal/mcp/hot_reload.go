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

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	envMCPChildBackend = "LAP_MCP_CHILD_BACKEND"
	envMCPWatchBinary  = "LAP_MCP_WATCH_BINARY"
)

// BinaryHotReloader watches the on-disk `agents` executable path and, whenever a newer binary
// is installed (atomic replace / upgrade), starts an internal child MCP backend over stdio pipe,
// updates all registered tools on the live `*mcp.Server` (emitting `notifications/tools/list_changed`),
// and transparently proxies tool calls to the upgraded binary without disconnecting the host client
// or interrupting active SQLite watch_subscriptions.
type BinaryHotReloader struct {
	srv             *mcp.Server
	watchedPath     string
	includeAllTools bool
	minCheckGap     time.Duration

	mu              sync.Mutex
	activeInfo      os.FileInfo
	lastCheck       time.Time
	clientImpl      *mcp.Implementation
	activeClient    *mcp.ClientSession
	retiredClients  []*mcp.ClientSession
	registeredTools map[string]struct{}
	reloading       bool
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

	// Low-frequency background check so idle long-lived Desktop/IDE stdio servers proactively emit
	// notifications/tools/list_changed shortly after an on-disk binary upgrade.
	bgCtx, cancelBg := context.WithCancel(ctx)
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-bgCtx.Done():
				return
			case <-ticker.C:
				r.CheckAndReload(bgCtx, false)
			}
		}
	}()

	return r, func() {
		cancelBg()
		r.Close()
	}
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

	r.mu.Lock()
	oldClient := r.activeClient
	oldTools := r.registeredTools
	r.activeClient = cs
	if oldClient != nil {
		r.retiredClients = append(r.retiredClients, oldClient)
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
	return true
}

func (r *BinaryHotReloader) proxyCallTool(ctx context.Context, toolName string, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	r.mu.Lock()
	cs := r.activeClient
	r.mu.Unlock()
	if cs == nil {
		return &mcp.CallToolResult{
			IsError: true,
			Content: []mcp.Content{&mcp.TextContent{Text: fmt.Sprintf("Error: hot-reloaded MCP backend for %q is not connected\nRetryable: true\nNext step: Retry the tool call.", toolName)}},
		}, nil
	}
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

// Close shuts down the active and any superseded hot-reloaded child MCP backends cleanly.
func (r *BinaryHotReloader) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	cs := r.activeClient
	r.activeClient = nil
	retired := r.retiredClients
	r.retiredClients = nil
	r.mu.Unlock()
	if cs != nil {
		_ = cs.Close()
	}
	for _, rc := range retired {
		if rc != nil {
			_ = rc.Close()
		}
	}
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
