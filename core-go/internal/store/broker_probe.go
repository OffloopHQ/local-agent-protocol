package store

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
)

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

var probeActiveMCPBrokerFn = probeActiveMCPBrokerDefault

// probeActiveMCPBroker checks whether another LAP MCP broker process is actively
// serving dbPath by performing a short non-blocking UDS handshake against dbPath-scoped
// candidate sockets. Returns nil if no live broker responds (or if dbPath is in-memory).
func probeActiveMCPBroker(ctx context.Context, dbPath string) *activeMCPBrokerInfo {
	if isInMemoryDBPath(dbPath) {
		return nil
	}
	return probeActiveMCPBrokerFn(ctx, dbPath)
}

// probeActiveLegacyMCPBroker returns broker metadata if an active MCP broker serving
// dbPath does not advertise support for CurrentReaderSchemaVersion (including all
// v0.1.15..v0.1.21 brokers whose brokerAck omits schemaVersion).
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
	for _, sockPath := range candidates {
		if ctx != nil && ctx.Err() != nil {
			return nil
		}
		if info := probeSingleBrokerSocket(ctx, sockPath, selfPID); info != nil {
			return info
		}
	}
	return nil
}

func probeSingleBrokerSocket(ctx context.Context, sockPath string, selfPID int) *activeMCPBrokerInfo {
	if strings.TrimSpace(sockPath) == "" {
		return nil
	}
	dialer := &net.Dialer{Timeout: 120 * time.Millisecond}
	dialCtx := ctx
	if dialCtx == nil {
		dialCtx = context.Background()
	}
	conn, err := dialer.DialContext(dialCtx, "unix", sockPath)
	if err != nil {
		return nil
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(250 * time.Millisecond))
	// Send a standard v1 brokerHello with probe=true:
	// - New brokers recognize probe=true, reply with schemaVersion, and close cleanly without creating an MCP session.
	// - Legacy v0.1.15..v0.1.21 brokers ignore the unknown probe field, reply with version+pid (schemaVersion=0), and exit on EOF.
	if _, err := conn.Write([]byte("{\"v\":1,\"version\":\"probe\",\"probe\":true}\n")); err != nil {
		// Socket accepted connections, so a broker is alive even if it closed/timed out mid-handshake.
		return &activeMCPBrokerInfo{SocketPath: sockPath}
	}
	br := bufio.NewReaderSize(conn, 4096)
	line, err := br.ReadBytes('\n')
	if err != nil {
		return &activeMCPBrokerInfo{SocketPath: sockPath}
	}
	var ack struct {
		OK            bool   `json:"ok"`
		Version       string `json:"version"`
		PID           int    `json:"pid"`
		SchemaVersion int64  `json:"schemaVersion"`
	}
	if err := json.Unmarshal(line, &ack); err != nil {
		return &activeMCPBrokerInfo{SocketPath: sockPath}
	}
	if ack.PID > 0 && ack.PID == selfPID {
		return nil
	}
	return &activeMCPBrokerInfo{
		SocketPath:    sockPath,
		Version:       ack.Version,
		PID:           ack.PID,
		SchemaVersion: ack.SchemaVersion,
	}
}
