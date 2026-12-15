package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestSharedHubTargetedClaudeChannelIsolationAcrossBrokerClients(t *testing.T) {
	tmp := isolateNotificationTestEnv(t)
	ctx := context.Background()

	claudeHome := filepath.Join(tmp, "claude")
	sessionsDir := filepath.Join(claudeHome, "sessions")
	if err := os.MkdirAll(sessionsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Map fake PPID 424242 -> lap://claude-code/tab-b via ~/.claude/sessions/424242.json.
	if err := os.WriteFile(
		filepath.Join(sessionsDir, "424242.json"),
		[]byte(`{"pid":424242,"sessionId":"tab-b","name":"tab-b-peer"}`),
		0o644,
	); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	mgr := runtime.NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })

	hub := newNotificationHub(st, "test-v1")
	sc := newSyncCoordinator()
	srvCompact := newServerWithSharedHub(st, mgr, hub, sc, "test-v1", false)
	srvAll := newServerWithSharedHub(st, mgr, hub, sc, "test-v1", true)
	if err := hub.InitWatermarks(ctx, st); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	framesByClient := map[string][]*jsonrpc.Request{}
	connectSimClient := func(label, clientName string, srv *mcp.Server, meta brokerClientMeta) *mcp.ClientSession {
		tSrv, tCli := mcp.NewInMemoryTransports()
		rec := &recordingTransport{
			inner: tSrv,
			onSend: func(msg jsonrpc.Message) {
				if req, ok := msg.(*jsonrpc.Request); ok && req.Method == claudeChannelNotificationMethod {
					mu.Lock()
					framesByClient[label] = append(framesByClient[label], req)
					mu.Unlock()
				}
			},
		}
		ss, err := srv.Connect(ctx, hub.WrapTransportWithMeta(rec, meta), nil)
		if err != nil {
			t.Fatalf("server connect %s: %v", label, err)
		}
		t.Cleanup(func() { _ = ss.Close() })

		cli := mcp.NewClient(&mcp.Implementation{Name: clientName, Version: "1.0.0"}, nil)
		cs, err := cli.Connect(ctx, tCli, nil)
		if err != nil {
			t.Fatalf("client connect %s: %v", label, err)
		}
		t.Cleanup(func() { _ = cs.Close() })
		return cs
	}

	// Client 1: Claude Tab A (identified via CallerEnv CLAUDE_SESSION_ID=tab-a on srvCompact)
	_ = connectSimClient("claude-tab-a", "claude-ai", srvCompact, brokerClientMeta{
		CallerEnv: map[string]string{"CLAUDE_SESSION_ID": "tab-a"},
		PPID:      414141,
	})
	// Client 2: Claude Tab B (identified via PPID 424242 -> ~/.claude/sessions/424242.json on srvAll)
	_ = connectSimClient("claude-tab-b", "claude-code", srvAll, brokerClientMeta{
		PPID: 424242,
	})
	// Client 3: Codex CLI (connected to the same shared hub; MUST NEVER receive notifications/claude/channel)
	_ = connectSimClient("codex-worker", "codex-mcp-client", srvCompact, brokerClientMeta{
		CallerEnv: map[string]string{"CODEX_THREAD_ID": "worker-1"},
		PPID:      434343,
	})

	waitForCondition(t, 2*time.Second, func() bool {
		return len(hub.eligibleClaudeConns(srvCompact)) == 2
	}, "2 eligible claude connections on shared hub")

	// Send message addressed specifically to lap://claude-code/tab-b.
	if err := st.SendMessage(ctx, &store.Message{
		ID:        "msg-for-tab-b",
		FromURI:   "lap://codex/worker-1",
		ToURI:     "lap://claude-code/tab-b",
		Channel:   "direct",
		Body:      "only tab B should receive this channel push",
		CreatedAt: time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	hub.PollOnce(ctx, srvCompact, st)

	waitForCondition(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(framesByClient["claude-tab-b"]) == 1
	}, "tab B channel frame")

	time.Sleep(40 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if got := len(framesByClient["claude-tab-a"]); got != 0 {
		t.Fatalf("expected 0 channel frames leaked to claude-tab-a, got %d", got)
	}
	if got := len(framesByClient["codex-worker"]); got != 0 {
		t.Fatalf("expected 0 channel frames leaked to non-Claude codex-worker, got %d", got)
	}
	var params claudeChannelParams
	if err := json.Unmarshal(framesByClient["claude-tab-b"][0].Params, &params); err != nil {
		t.Fatal(err)
	}
	if params.Content != "only tab B should receive this channel push" {
		t.Fatalf("unexpected tab-b frame content: %+v", fmt.Sprint(params))
	}
}
