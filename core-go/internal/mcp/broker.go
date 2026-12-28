package mcpserver

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

const (
	envMCPDirect           = "LAP_MCP_DIRECT"
	envMCPBrokerIdleSec    = "LAP_MCP_BROKER_IDLE_SEC"
	defaultBrokerIdleGrace = 15 * time.Second
	brokerHandshakeTimeout = 2 * time.Second
	brokerSpawnWaitTimeout = 3 * time.Second
	brokerPruneInterval    = 6 * time.Hour
)

var forwardedCallerEnvKeys = []string{
	"LAP_CALLER_SESSION_URI",
	"LAP_MCP_CLAUDE_CHANNEL",
	"ANTIGRAVITY_CONVERSATION_ID",
	"CLAUDE_SESSION_ID",
	"CLAUDE_CODE_SESSION_ID",
	"CODEX_THREAD_ID",
	"OPENCODE_SESSION_ID",
}

// BrokerOptions configures the on-demand shared UDS MCP broker.
type BrokerOptions struct {
	SocketPath  string
	IdleTimeout time.Duration
	// DisableHotReload disables BinaryHotReloader (useful in unit tests).
	DisableHotReload bool
	// DisableBackgroundPrune disables periodic retention pruning (useful in unit tests).
	DisableBackgroundPrune bool
	// Ready, when non-nil, is closed once the UDS listener is bound and accepting.
	Ready chan struct{}
}

type brokerClientMeta struct {
	CallerEnv map[string]string `json:"callerEnv,omitempty"`
	PPID      int               `json:"ppid,omitempty"`
}

type brokerClientMetaCtxKey struct{}

var brokerSessionMeta sync.Map // map[*mcp.ServerSession]brokerClientMeta

func registerBrokerSessionMeta(ss *mcp.ServerSession, meta brokerClientMeta) {
	if ss == nil {
		return
	}
	brokerSessionMeta.Store(ss, meta)
}

func unregisterBrokerSessionMeta(ss *mcp.ServerSession) {
	if ss == nil {
		return
	}
	brokerSessionMeta.Delete(ss)
}

func withBrokerClientMeta(ctx context.Context, ss *mcp.ServerSession) context.Context {
	if ss == nil {
		return ctx
	}
	if v, ok := brokerSessionMeta.Load(ss); ok {
		if meta, ok := v.(brokerClientMeta); ok {
			return context.WithValue(ctx, brokerClientMetaCtxKey{}, meta)
		}
	}
	return ctx
}

func callerEnvLookupFromContext(ctx context.Context) func(string) string {
	if ctx != nil {
		if meta, ok := ctx.Value(brokerClientMetaCtxKey{}).(brokerClientMeta); ok && len(meta.CallerEnv) > 0 {
			return func(k string) string {
				if v, exists := meta.CallerEnv[k]; exists {
					return v
				}
				return ""
			}
		}
	}
	return os.Getenv
}

func callerPPIDFromContext(ctx context.Context) int {
	if ctx != nil {
		if meta, ok := ctx.Value(brokerClientMetaCtxKey{}).(brokerClientMeta); ok && meta.PPID > 0 {
			return meta.PPID
		}
	}
	return 0
}

type brokerHello struct {
	V         int               `json:"v"`
	Version   string            `json:"version,omitempty"`
	AllTools  bool              `json:"allTools,omitempty"`
	Probe     bool              `json:"probe,omitempty"`
	PPID      int               `json:"ppid,omitempty"`
	CallerEnv map[string]string `json:"callerEnv,omitempty"`
}

type brokerAck struct {
	OK            bool   `json:"ok"`
	Version       string `json:"version,omitempty"`
	PID           int    `json:"pid,omitempty"`
	SchemaVersion int64  `json:"schemaVersion,omitempty"`
	Error         string `json:"error,omitempty"`
}

func collectCallerEnv() map[string]string {
	out := make(map[string]string, len(forwardedCallerEnvKeys))
	for _, k := range forwardedCallerEnvKeys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func effectiveBrokerIdleTimeout(opt time.Duration) time.Duration {
	if opt > 0 {
		return opt
	}
	if raw := strings.TrimSpace(os.Getenv(envMCPBrokerIdleSec)); raw != "" {
		if sec, err := strconv.Atoi(raw); err == nil && sec > 0 {
			return time.Duration(sec) * time.Second
		}
	}
	return defaultBrokerIdleGrace
}

// ServeStdioOrBroker connects to an existing on-demand UDS MCP broker (or spawns one
// automatically if none is running) and acts as an ultra-thin stdio↔UDS bridge without
// opening SQLite or running pollers. Falls back transparently to direct stdio when
// LAP_MCP_DIRECT=1, LAP_MCP_CHILD_BACKEND=1, on Windows, or if broker startup fails.
func ServeStdioOrBroker(ctx context.Context, version string, includeAllTools bool) error {
	if !brokerSupportedOS() || os.Getenv(envMCPDirect) == "1" || os.Getenv(envMCPChildBackend) == "1" {
		return ServeStdioDirect(ctx, version, includeAllTools)
	}
	sockPath, err := paths.MCPBrokerSocketPath()
	if err != nil || sockPath == "" || len(sockPath) > 96 {
		return ServeStdioDirect(ctx, version, includeAllTools)
	}
	conn, err := dialOrSpawnBroker(ctx, sockPath)
	if err != nil {
		return ServeStdioDirect(ctx, version, includeAllTools)
	}
	defer conn.Close()

	hello := brokerHello{
		V:         1,
		Version:   version,
		AllTools:  includeAllTools,
		PPID:      os.Getppid(),
		CallerEnv: collectCallerEnv(),
	}
	bufReader, _, err := performShimHandshake(conn, hello)
	if err != nil {
		_ = conn.Close()
		return ServeStdioDirect(ctx, version, includeAllTools)
	}
	return bridgeStdioToConn(ctx, os.Stdin, os.Stdout, bufReader, conn)
}

func dialOrSpawnBroker(ctx context.Context, sockPath string) (net.Conn, error) {
	if conn, err := net.DialTimeout("unix", sockPath, 300*time.Millisecond); err == nil {
		return conn, nil
	}
	lockPath := sockPath + ".lock"
	lockFile, err := acquireBrokerLock(lockPath)
	if err != nil {
		return nil, err
	}
	defer releaseBrokerLock(lockFile)

	// Double-check after acquiring lock: another shim may have just started the broker.
	if conn, err := net.DialTimeout("unix", sockPath, 300*time.Millisecond); err == nil {
		return conn, nil
	}

	// Remove stale socket file if present.
	_ = os.Remove(sockPath)
	exePath, err := os.Executable()
	if err != nil {
		return nil, err
	}
	if err := spawnDetachedBrokerProcess(exePath, sockPath); err != nil {
		return nil, err
	}

	deadline := time.Now().Add(brokerSpawnWaitTimeout)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if conn, err := net.DialTimeout("unix", sockPath, 150*time.Millisecond); err == nil {
			return conn, nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	return nil, fmt.Errorf("timed out waiting for mcp broker on %s", sockPath)
}

func performShimHandshake(conn net.Conn, hello brokerHello) (*bufio.Reader, brokerAck, error) {
	_ = conn.SetDeadline(time.Now().Add(brokerHandshakeTimeout))
	defer func() { _ = conn.SetDeadline(time.Time{}) }()

	raw, err := json.Marshal(hello)
	if err != nil {
		return nil, brokerAck{}, err
	}
	raw = append(raw, '\n')
	if _, err := conn.Write(raw); err != nil {
		return nil, brokerAck{}, err
	}
	br := bufio.NewReaderSize(conn, 64*1024)
	line, err := br.ReadBytes('\n')
	if err != nil {
		return nil, brokerAck{}, err
	}
	var ack brokerAck
	if err := json.Unmarshal(line, &ack); err != nil {
		return nil, brokerAck{}, err
	}
	if !ack.OK {
		return nil, ack, fmt.Errorf("broker rejected handshake: %s", ack.Error)
	}
	return br, ack, nil
}

func bridgeStdioToConn(ctx context.Context, stdin io.Reader, stdout io.Writer, connReader io.Reader, conn net.Conn) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	go func() {
		<-ctx.Done()
		_ = conn.Close()
	}()

	errCh := make(chan error, 2)
	go func() {
		_, err := io.Copy(conn, stdin)
		// Half-close write side when host closes stdin so broker finishes draining cleanly.
		if uc, ok := conn.(*net.UnixConn); ok {
			_ = uc.CloseWrite()
		}
		errCh <- err
	}()
	go func() {
		_, err := io.Copy(stdout, connReader)
		errCh <- err
	}()

	err := <-errCh
	cancel()
	_ = conn.Close()
	if err == nil || errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
		return nil
	}
	return err
}

// ServeBroker runs the on-demand shared UDS MCP broker. It serves multiple concurrent
// stdio shims over a single SQLite store, NotificationHub, and syncCoordinator, and
// exits automatically after IdleTimeout with zero connected clients.
func ServeBroker(ctx context.Context, version string, opts BrokerOptions) error {
	if !brokerSupportedOS() {
		return errors.New("mcp broker is not supported on this OS")
	}
	sockPath := strings.TrimSpace(opts.SocketPath)
	if sockPath == "" {
		var err error
		sockPath, err = paths.MCPBrokerSocketPath()
		if err != nil {
			return err
		}
	}
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
		return err
	}

	dbPath, err := paths.StateDBPath()
	if err != nil {
		return err
	}
	st, err := store.Open(store.WithBrokerStartupSocket(ctx, sockPath), dbPath)
	if err != nil {
		return err
	}
	defer func() {
		_ = st.CheckpointTruncate(context.Background())
		_ = st.Close()
	}()

	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	hub := newNotificationHub(st, version)
	sc := newSyncCoordinator()
	defer sc.drainMaintenance(400 * time.Millisecond)
	srvCompact := newServerWithSharedHub(st, mgr, hub, sc, version, false)
	srvAll := newServerWithSharedHub(st, mgr, hub, sc, version, true)

	if err := hub.InitWatermarks(ctx, st); err != nil {
		return err
	}
	stopPoller := hub.StartPoller(ctx, srvCompact, st, time.Second)
	defer stopPoller()

	if !opts.DisableHotReload {
		_, closeReloader := AttachBinaryHotReloader(ctx, srvCompact, false)
		defer closeReloader()
	}

	brokerCtx, cancelBroker := context.WithCancel(ctx)
	defer cancelBroker()

	if !opts.DisableBackgroundPrune {
		go func() {
			ticker := time.NewTicker(brokerPruneInterval)
			defer ticker.Stop()
			for {
				select {
				case <-brokerCtx.Done():
					return
				case <-ticker.C:
					pruneCtx, cancel := context.WithTimeout(brokerCtx, 30*time.Second)
					_, _ = st.PruneTranscriptRetention(pruneCtx, store.DefaultRetentionOpts())
					if st.NormalizedTranscriptSchema() {
						_, _, _ = st.MaybeAutoCompactTranscripts(pruneCtx, store.AutoCompactOpts{
							Budget:                 2 * time.Second,
							Cooldown:               0,
							BatchSize:              200,
							IncrementalVacuumPages: 1024,
						})
					}
					cancel()
				}
			}
		}()
	}

	// Remove any stale socket file before binding.
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return fmt.Errorf("listen unix %s: %w", sockPath, err)
	}
	_ = os.Chmod(sockPath, 0o600)
	defer func() {
		_ = ln.Close()
		_ = os.Remove(sockPath)
	}()

	if opts.Ready != nil {
		close(opts.Ready)
	}

	idleTimeout := effectiveBrokerIdleTimeout(opts.IdleTimeout)
	lockPath := sockPath + ".lock"

	var (
		activeClients atomic.Int64
		idleMu        sync.Mutex
		idleTimer     *time.Timer
		closed        atomic.Bool
	)

	stopIdleTimer := func() {
		idleMu.Lock()
		if idleTimer != nil {
			idleTimer.Stop()
			idleTimer = nil
		}
		idleMu.Unlock()
	}

	var startIdleTimer func()
	startIdleTimer = func() {
		idleMu.Lock()
		defer idleMu.Unlock()
		if idleTimer != nil {
			idleTimer.Stop()
		}
		idleTimer = time.AfterFunc(idleTimeout, func() {
			if activeClients.Load() > 0 {
				return
			}
			// Acquire lock so we don't race with a new shim dialing right as we exit.
			lf, _ := acquireBrokerLock(lockPath)
			defer releaseBrokerLock(lf)
			if activeClients.Load() > 0 {
				return
			}
			closed.Store(true)
			_ = ln.Close()
			_ = os.Remove(sockPath)
			cancelBroker()
		})
	}

	// Start idle timer on startup in case the spawning shim dies before connecting.
	startIdleTimer()

	go func() {
		<-brokerCtx.Done()
		closed.Store(true)
		_ = ln.Close()
	}()

	brokerSchemaVersion := store.LegacyWritableReaderSchemaVersion
	if st.NormalizedTranscriptSchema() {
		brokerSchemaVersion = store.CurrentReaderSchemaVersion
	}

	var wg sync.WaitGroup
	for {
		conn, err := ln.Accept()
		if err != nil {
			if closed.Load() || brokerCtx.Err() != nil {
				break
			}
			continue
		}
		activeClients.Add(1)
		stopIdleTimer()
		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			defer func() {
				_ = c.Close()
				if activeClients.Add(-1) == 0 && !closed.Load() {
					startIdleTimer()
				}
			}()
			serveBrokerConn(brokerCtx, c, version, brokerSchemaVersion, srvCompact, srvAll, hub)
		}(conn)
	}

	stopIdleTimer()
	wg.Wait()
	return nil
}

type bufferedConnReadWriteCloser struct {
	r     *bufio.Reader
	c     net.Conn
	ready <-chan struct{}
}

func (b *bufferedConnReadWriteCloser) Read(p []byte) (int, error) {
	if b.ready != nil {
		<-b.ready
		b.ready = nil
	}
	return b.r.Read(p)
}
func (b *bufferedConnReadWriteCloser) Write(p []byte) (int, error) { return b.c.Write(p) }
func (b *bufferedConnReadWriteCloser) Close() error                { return b.c.Close() }

func serveBrokerConn(ctx context.Context, conn net.Conn, version string, schemaVersion int64, srvCompact, srvAll *mcp.Server, hub *NotificationHub) {
	_ = conn.SetReadDeadline(time.Now().Add(brokerHandshakeTimeout))
	br := bufio.NewReaderSize(conn, 64*1024)
	line, err := br.ReadBytes('\n')
	_ = conn.SetReadDeadline(time.Time{})
	if err != nil {
		return
	}
	var hello brokerHello
	if err := json.Unmarshal(line, &hello); err != nil || hello.V != 1 {
		ack, _ := json.Marshal(brokerAck{OK: false, Error: "invalid broker hello"})
		_, _ = conn.Write(append(ack, '\n'))
		return
	}
	ack, _ := json.Marshal(brokerAck{
		OK:            true,
		Version:       version,
		PID:           os.Getpid(),
		SchemaVersion: schemaVersion,
	})
	if _, err := conn.Write(append(ack, '\n')); err != nil {
		return
	}
	if hello.Probe {
		return
	}

	srv := srvCompact
	if hello.AllTools {
		srv = srvAll
	}
	meta := brokerClientMeta{CallerEnv: hello.CallerEnv, PPID: hello.PPID}
	rwc := &bufferedConnReadWriteCloser{r: br, c: conn}
	transport := hub.WrapTransportWithMeta(&mcp.IOTransport{Reader: rwc, Writer: rwc}, meta)

	ss, err := srv.Connect(ctx, transport, nil)
	if err != nil {
		return
	}
	registerBrokerSessionMeta(ss, meta)
	defer unregisterBrokerSessionMeta(ss)

	_ = ss.Wait()
}
