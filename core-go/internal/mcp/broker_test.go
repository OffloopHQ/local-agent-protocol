//go:build !windows

package mcpserver

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func connectBrokerTestClient(t *testing.T, sockPath string, hello brokerHello) (*mcp.ClientSession, brokerAck, func()) {
	t.Helper()
	conn, err := net.DialTimeout("unix", sockPath, time.Second)
	if err != nil {
		t.Fatalf("dial broker %s: %v", sockPath, err)
	}
	br, ack, err := performShimHandshake(conn, hello)
	if err != nil {
		_ = conn.Close()
		t.Fatalf("handshake: %v", err)
	}
	rwc := &bufferedConnReadWriteCloser{r: br, c: conn}
	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "1.0.0"}, nil)
	cs, err := client.Connect(t.Context(), &mcp.IOTransport{Reader: rwc, Writer: rwc}, nil)
	if err != nil {
		_ = conn.Close()
		t.Fatalf("mcp connect: %v", err)
	}
	return cs, ack, func() {
		_ = cs.Close()
		_ = conn.Close()
	}
}

func TestOnDemandBrokerSharedReuseAndIdleAutoExit(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("LAP_HOME", tmp)
	// Keep sock path short (<104 bytes on macOS).
	sockDir, err := os.MkdirTemp("/tmp", "lap-btest-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "mcp.sock")

	ready := make(chan struct{})
	brokerDone := make(chan error, 1)
	brokerCtx, cancelBroker := context.WithCancel(context.Background())
	defer cancelBroker()

	go func() {
		brokerDone <- ServeBroker(brokerCtx, "test-ver", BrokerOptions{
			SocketPath:             sockPath,
			IdleTimeout:            250 * time.Millisecond,
			DisableHotReload:       true,
			DisableBackgroundPrune: true,
			Ready:                  ready,
		})
	}()

	select {
	case <-ready:
	case err := <-brokerDone:
		t.Fatalf("broker exited early: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for broker ready")
	}

	// Connect 2 concurrent clients to the same broker.
	cs1, ack1, close1 := connectBrokerTestClient(t, sockPath, brokerHello{
		V:         1,
		Version:   "test-ver",
		AllTools:  false,
		PPID:      1111,
		CallerEnv: map[string]string{"CLAUDE_SESSION_ID": "sess-1"},
	})
	cs2, ack2, close2 := connectBrokerTestClient(t, sockPath, brokerHello{
		V:         1,
		Version:   "test-ver",
		AllTools:  true,
		PPID:      2222,
		CallerEnv: map[string]string{"CODEX_THREAD_ID": "sess-2"},
	})

	if ack1.PID == 0 || ack1.PID != ack2.PID {
		t.Fatalf("expected both clients to share 1 broker PID, got %d and %d", ack1.PID, ack2.PID)
	}

	// Client 1 gets compact tool set (7 tools); client 2 gets --all-tools (>7 tools).
	tools1, err := cs1.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	tools2, err := cs2.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(tools1.Tools) != 7 {
		t.Fatalf("client 1 compact tools = %d, want 7", len(tools1.Tools))
	}
	if len(tools2.Tools) <= 7 {
		t.Fatalf("client 2 all-tools = %d, want >7", len(tools2.Tools))
	}

	// Disconnect client 1; client 2 must remain healthy past IdleTimeout!
	close1()
	time.Sleep(350 * time.Millisecond)
	if _, err := cs2.ListTools(t.Context(), nil); err != nil {
		t.Fatalf("client 2 broke after client 1 disconnected: %v", err)
	}

	// Disconnect last client (client 2): broker MUST auto-exit after IdleTimeout and unlink mcp.sock.
	close2()
	select {
	case err := <-brokerDone:
		if err != nil {
			t.Fatalf("broker exited with error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("broker did not auto-exit after last client disconnected")
	}

	if _, err := os.Stat(sockPath); !os.IsNotExist(err) {
		t.Fatalf("expected %s to be removed on idle exit, stat err=%v", sockPath, err)
	}
}
