package store

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
)

type brokerStartupSocketCtxKey struct{}

// WithBrokerStartupSocket tags ctx with the Unix Domain Socket path that the current
// ServeBroker process is about to bind. During store.Open, probeSingleBrokerSocket skips
// the startup-lock (<sockPath>.lock) check for that specific socket so a newly spawned
// v9-capable broker does not misidentify its own parent shim's startup lock as a legacy
// broker (and never waits on the parent shim while holding migrate.lock).
func WithBrokerStartupSocket(ctx context.Context, sockPath string) context.Context {
	p := strings.TrimSpace(sockPath)
	if p == "" {
		return ctx
	}
	return context.WithValue(ctx, brokerStartupSocketCtxKey{}, filepath.Clean(p))
}

func brokerStartupSocketFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(brokerStartupSocketCtxKey{}).(string); ok {
		return v
	}
	return ""
}

type activeMCPBrokerInfo struct {
	SocketPath    string
	Version       string
	PID           int
	SchemaVersion int64
}

func (b *activeMCPBrokerInfo) describe() string {
	if b == nil {
		return ""
	}
	ver := strings.TrimSpace(b.Version)
	if ver == "" {
		ver = "unknown"
	}
	if b.PID > 0 {
		return fmt.Sprintf("pid=%d, version=%s, socket=%s", b.PID, ver, b.SocketPath)
	}
	return fmt.Sprintf("version=%s, socket=%s", ver, b.SocketPath)
}

var (
	probeActiveMCPBrokerFn       = probeActiveMCPBrokerDefault
	afterStartupLockCheckTestHook func(sockPath string)
)

// probeActiveMCPBroker checks whether another LAP MCP broker process is actively
// serving (or starting to serve) dbPath by performing a short non-blocking UDS handshake
// and startup-lock check against dbPath-scoped candidate sockets. Returns nil if no live
// or starting broker is detected (or if dbPath is in-memory).
func probeActiveMCPBroker(ctx context.Context, dbPath string) *activeMCPBrokerInfo {
	if isInMemoryDBPath(dbPath) {
		return nil
	}
	return probeActiveMCPBrokerFn(ctx, dbPath)
}

// probeActiveLegacyMCPBroker returns broker metadata if an active or starting MCP broker
// serving dbPath does not advertise support for CurrentReaderSchemaVersion (including all
// v0.1.19..v0.1.21 brokers whose brokerAck omits schemaVersion, as well as a legacy broker
// caught in the startup window between store.Open and net.Listen while its parent shim
// holds <sockPath>.lock).
func probeActiveLegacyMCPBroker(ctx context.Context, dbPath string) *activeMCPBrokerInfo {
	info := probeActiveMCPBroker(ctx, dbPath)
	if info == nil {
		return nil
	}
	if info.SchemaVersion >= CurrentReaderSchemaVersion {
		return nil
	}
	return info
}

func probeActiveMCPBrokerDefault(ctx context.Context, dbPath string) *activeMCPBrokerInfo {
	candidates := paths.MCPBrokerSocketCandidatesForDB(dbPath)
	selfPID := os.Getpid()
	ownStartupSock := brokerStartupSocketFromContext(ctx)
	for _, sockPath := range candidates {
		if ctx != nil && ctx.Err() != nil {
			return nil
		}
		if info := probeSingleBrokerSocket(ctx, sockPath, selfPID, ownStartupSock); info != nil {
			return info
		}
	}
	return nil
}

// isBrokerStartupLockHeld performs a strictly non-blocking check on <sockPath>.lock
// (acquired exclusively by ServeStdioOrBroker's parent shim while spawning and waiting
// for the broker to bind sockPath, and also held briefly during idle shutdown).
// Never creates the lock file if absent and never blocks.
func isBrokerStartupLockHeld(sockPath string) bool {
	lockPath := sockPath + ".lock"
	f, err := os.OpenFile(lockPath, os.O_RDWR, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false
		}
		// Ambiguous permission/I/O error on an existing startup lock: fail safe.
		_, statErr := os.Stat(lockPath)
		return statErr == nil
	}
	defer f.Close()
	acquired, lockErr := tryLockFile(f)
	if lockErr != nil || !acquired {
		return true
	}
	_ = unlockFile(f)
	return false
}

func isAmbiguousDialError(sockPath string, dialErr error) bool {
	if dialErr == nil {
		return false
	}
	var netErr net.Error
	if errors.As(dialErr, &netErr) && netErr.Timeout() {
		return true
	}
	if errors.Is(dialErr, context.DeadlineExceeded) {
		return true
	}
	if isDialDefiniteNoListener(dialErr) {
		return false
	}
	// If the socket path exists on disk and dial failed with an unexpected/ambiguous error,
	// fail safe and treat it as a busy/unknown broker.
	_, statErr := os.Stat(sockPath)
	return statErr == nil
}

func probeSingleBrokerSocket(ctx context.Context, sockPath string, selfPID int, ownStartupSock string) *activeMCPBrokerInfo {
	if strings.TrimSpace(sockPath) == "" {
		return nil
	}
	cleanSock := filepath.Clean(sockPath)

	// CRITICAL ORDERING: check the parent shim's startup lock (<sockPath>.lock) BEFORE
	// dialing sockPath. Because the spawning shim acquires <sockPath>.lock before launching
	// the broker and only releases it AFTER net.Listen + dial succeed:
	//   - If we check before release -> startup lock is observed held (detected).
	//   - If we check after release  -> net.Listen already happened-before release, so the
	//     subsequent Dial connects to the live broker (detected).
	// Checking dial-first would allow a TOCTOU miss across the listen/unlock handoff.
	if ownStartupSock == "" || cleanSock != ownStartupSock {
		if isBrokerStartupLockHeld(cleanSock) {
			return &activeMCPBrokerInfo{SocketPath: cleanSock, Version: "starting"}
		}
	}
	if afterStartupLockCheckTestHook != nil {
		afterStartupLockCheckTestHook(cleanSock)
	}

	dialer := &net.Dialer{Timeout: 120 * time.Millisecond}
	dialCtx := ctx
	if dialCtx == nil {
		dialCtx = context.Background()
	}
	conn, err := dialer.DialContext(dialCtx, "unix", cleanSock)
	if err != nil {
		if isAmbiguousDialError(cleanSock, err) {
			return &activeMCPBrokerInfo{SocketPath: cleanSock, Version: "busy"}
		}
		return nil
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(250 * time.Millisecond))
	// Send a standard v1 brokerHello with probe=true:
	// - New brokers recognize probe=true, reply with schemaVersion, and close cleanly without creating an MCP session.
	// - Legacy v0.1.19..v0.1.21 brokers ignore the unknown probe field, reply with version+pid (schemaVersion=0), and exit on EOF.
	if _, err := conn.Write([]byte("{\"v\":1,\"version\":\"probe\",\"probe\":true}\n")); err != nil {
		return &activeMCPBrokerInfo{SocketPath: cleanSock}
	}
	br := bufio.NewReaderSize(conn, 4096)
	line, err := br.ReadBytes('\n')
	if err != nil {
		return &activeMCPBrokerInfo{SocketPath: cleanSock}
	}
	var ack struct {
		OK            bool   `json:"ok"`
		Version       string `json:"version"`
		PID           int    `json:"pid"`
		SchemaVersion int64  `json:"schemaVersion"`
	}
	if err := json.Unmarshal(line, &ack); err != nil {
		return &activeMCPBrokerInfo{SocketPath: cleanSock}
	}
	if ack.PID > 0 && ack.PID == selfPID {
		return nil
	}
	return &activeMCPBrokerInfo{
		SocketPath:    cleanSock,
		Version:       ack.Version,
		PID:           ack.PID,
		SchemaVersion: ack.SchemaVersion,
	}
}
