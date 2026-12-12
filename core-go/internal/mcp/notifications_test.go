package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

type recordingTransport struct {
	inner  mcp.Transport
	onSend func(jsonrpc.Message)
}

func (t *recordingTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &recordingConn{inner: conn, onSend: t.onSend}, nil
}

type recordingConn struct {
	inner  mcp.Connection
	onSend func(jsonrpc.Message)
}

func (c *recordingConn) Read(ctx context.Context) (jsonrpc.Message, error) {
	return c.inner.Read(ctx)
}

func (c *recordingConn) Write(ctx context.Context, msg jsonrpc.Message) error {
	if c.onSend != nil {
		c.onSend(msg)
	}
	return c.inner.Write(ctx, msg)
}

func (c *recordingConn) Close() error {
	return c.inner.Close()
}

func (c *recordingConn) SessionID() string {
	return c.inner.SessionID()
}

func isolateNotificationTestEnv(t *testing.T) string {
	t.Helper()
	tmp := t.TempDir()
	t.Setenv("CODEX_HOME", filepath.Join(tmp, "codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-as"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(tmp, "gemini"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(tmp, "agy"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(tmp, "opencode"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("LAP_CALLER_SESSION_URI", "")
	t.Setenv("CLAUDE_SESSION_ID", "")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv("CODEX_THREAD_ID", "")
	t.Setenv("OPENCODE_SESSION_ID", "")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("LAP_MCP_CLAUDE_CHANNEL", "")
	return tmp
}

func waitForCondition(t *testing.T, timeout time.Duration, fn func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestMCPNotificationCapabilities(t *testing.T) {
	tmp := isolateNotificationTestEnv(t)
	ctx := context.Background()

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	mgr := runtime.NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })

	srv, hub := newServerWithHub(st, mgr, "test-v1", false)
	t1, t2 := mcp.NewInMemoryTransports()

	srvCtx, cancelSrv := context.WithCancel(ctx)
	t.Cleanup(cancelSrv)
	go func() {
		_ = srv.Run(srvCtx, hub.WrapTransport(t1))
	}()

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0.1.0"}, nil)
	cs, err := client.Connect(ctx, t2, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })

	initRes := cs.InitializeResult()
	if initRes == nil || initRes.Capabilities == nil {
		t.Fatalf("expected non-nil InitializeResult.Capabilities")
	}
	caps := initRes.Capabilities
	if caps.Resources == nil || !caps.Resources.Subscribe {
		t.Fatalf("expected capabilities.resources.subscribe == true, got %+v", caps.Resources)
	}
	if caps.Logging == nil {
		t.Fatalf("expected capabilities.logging != nil")
	}
	if caps.Experimental == nil || caps.Experimental["claude/channel"] == nil {
		t.Fatalf("expected capabilities.experimental[\"claude/channel\"] != nil, got %+v", caps.Experimental)
	}
	if caps.Tools == nil {
		t.Fatalf("expected capabilities.tools != nil")
	}
	if caps.Prompts == nil {
		t.Fatalf("expected capabilities.prompts != nil")
	}
}

func TestMCPResourceSubscribeAndUnsubscribe(t *testing.T) {
	tmp := isolateNotificationTestEnv(t)
	ctx := context.Background()

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	mgr := runtime.NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })

	srv, hub := newServerWithHub(st, mgr, "test-v1", false)
	hub.InitWatermarks(ctx, st)

	t1, t2 := mcp.NewInMemoryTransports()
	srvCtx, cancelSrv := context.WithCancel(ctx)
	t.Cleanup(cancelSrv)
	go func() {
		_ = srv.Run(srvCtx, hub.WrapTransport(t1))
	}()

	var mu sync.Mutex
	var updatedURIs []string

	client := mcp.NewClient(&mcp.Implementation{Name: "observer", Version: "0.1.0"}, &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) {
			mu.Lock()
			updatedURIs = append(updatedURIs, req.Params.URI)
			mu.Unlock()
		},
	})
	cs, err := client.Connect(ctx, t2, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })

	// Invalid URIs must be rejected by OnSubscribe.
	if err := hub.OnSubscribe(ctx, &mcp.SubscribeRequest{Params: &mcp.SubscribeParams{URI: "http://example.com"}}); err == nil {
		t.Fatalf("expected error subscribing to non-lap:// URI")
	}
	if err := hub.OnSubscribe(ctx, &mcp.SubscribeRequest{Params: &mcp.SubscribeParams{URI: ""}}); err == nil {
		t.Fatalf("expected error subscribing to empty URI")
	}

	hasSub := func(uri string) bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		for _, subs := range hub.subscriptions {
			if _, ok := subs[uri]; ok {
				return true
			}
		}
		return false
	}

	// Subscribe to unread inbox and a specific session URI.
	if err := cs.Subscribe(ctx, &mcp.SubscribeParams{URI: "lap://inbox/unread"}); err != nil {
		t.Fatalf("subscribe lap://inbox/unread: %v", err)
	}
	if err := cs.Subscribe(ctx, &mcp.SubscribeParams{URI: "lap://codex/s1"}); err != nil {
		t.Fatalf("subscribe lap://codex/s1: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return hasSub("lap://inbox/unread") && hasSub("lap://codex/s1")
	}, "subscriptions registered on server")

	now := time.Now().UnixMilli()
	if err := st.SendMessage(ctx, &store.Message{
		ID:        "msg-sub-1",
		FromURI:   "lap://claude-code/sender",
		ToURI:     "lap://codex/s1",
		Channel:   "direct",
		Body:      "hello subscriber",
		CreatedAt: now,
	}); err != nil {
		t.Fatalf("send message: %v", err)
	}
	if _, _, err := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID:    "ev-sub-1",
		SessionURI: "lap://codex/s1",
		Method:     "turn.completed",
		Kind:       "final",
		Status:     "idle",
		CreatedAt:  now,
	}); err != nil {
		t.Fatalf("append lifecycle event: %v", err)
	}

	hub.PollOnce(ctx, srv, st)

	waitForCondition(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		hasInbox := false
		hasSession := false
		for _, u := range updatedURIs {
			if u == "lap://inbox/unread" {
				hasInbox = true
			}
			if u == "lap://codex/s1" {
				hasSession = true
			}
		}
		return hasInbox && hasSession
	}, "resource updated notifications for lap://inbox/unread and lap://codex/s1")

	// Unsubscribe from lap://inbox/unread and verify it is no longer notified while lap://codex/s1 still is.
	if err := cs.Unsubscribe(ctx, &mcp.UnsubscribeParams{URI: "lap://inbox/unread"}); err != nil {
		t.Fatalf("unsubscribe lap://inbox/unread: %v", err)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return !hasSub("lap://inbox/unread")
	}, "unsubscribe processed on server")
	// Allow go-sdk's server.unsubscribe to finish removing the URI from s.resourceSubscriptions
	// immediately after UnsubscribeHandler returns.
	time.Sleep(25 * time.Millisecond)
	mu.Lock()
	updatedURIs = nil
	mu.Unlock()

	if err := st.SendMessage(ctx, &store.Message{
		ID:        "msg-sub-2",
		FromURI:   "lap://claude-code/sender",
		ToURI:     "lap://codex/s1",
		Channel:   "direct",
		Body:      "second message",
		CreatedAt: now + 10,
	}); err != nil {
		t.Fatalf("send second message: %v", err)
	}

	hub.PollOnce(ctx, srv, st)

	waitForCondition(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, u := range updatedURIs {
			if u == "lap://codex/s1" {
				return true
			}
		}
		return false
	}, "resource updated notification for lap://codex/s1 after unsubscribe")

	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	for _, u := range updatedURIs {
		if u == "lap://inbox/unread" {
			mu.Unlock()
			t.Fatalf("unexpected notification for unsubscribed URI lap://inbox/unread")
		}
	}
	mu.Unlock()
}

func TestMCPLoggingNotifications(t *testing.T) {
	tmp := isolateNotificationTestEnv(t)
	ctx := context.Background()

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	mgr := runtime.NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })

	srv, hub := newServerWithHub(st, mgr, "test-v1", false)
	hub.InitWatermarks(ctx, st)

	// Connect Client A (no logging/setLevel) and Client B (logging/setLevel = "info") to the same server.
	var muA, muB sync.Mutex
	var logsA, logsB []*mcp.LoggingMessageParams

	t1A, t2A := mcp.NewInMemoryTransports()
	t1B, t2B := mcp.NewInMemoryTransports()

	ssA, err := srv.Connect(ctx, hub.WrapTransport(t1A), nil)
	if err != nil {
		t.Fatalf("server connect A: %v", err)
	}
	t.Cleanup(func() { _ = ssA.Close() })

	ssB, err := srv.Connect(ctx, hub.WrapTransport(t1B), nil)
	if err != nil {
		t.Fatalf("server connect B: %v", err)
	}
	t.Cleanup(func() { _ = ssB.Close() })

	clientA := mcp.NewClient(&mcp.Implementation{Name: "silent-client", Version: "0.1.0"}, &mcp.ClientOptions{
		LoggingMessageHandler: func(_ context.Context, req *mcp.LoggingMessageRequest) {
			muA.Lock()
			logsA = append(logsA, req.Params)
			muA.Unlock()
		},
	})
	csA, err := clientA.Connect(ctx, t2A, nil)
	if err != nil {
		t.Fatalf("client A connect: %v", err)
	}
	t.Cleanup(func() { _ = csA.Close() })

	clientB := mcp.NewClient(&mcp.Implementation{Name: "logging-client", Version: "0.1.0"}, &mcp.ClientOptions{
		LoggingMessageHandler: func(_ context.Context, req *mcp.LoggingMessageRequest) {
			muB.Lock()
			logsB = append(logsB, req.Params)
			muB.Unlock()
		},
	})
	csB, err := clientB.Connect(ctx, t2B, nil)
	if err != nil {
		t.Fatalf("client B connect: %v", err)
	}
	t.Cleanup(func() { _ = csB.Close() })

	if err := csB.SetLoggingLevel(ctx, &mcp.SetLoggingLevelParams{Level: "info"}); err != nil {
		t.Fatalf("set logging level: %v", err)
	}

	now := time.Now().UnixMilli()
	if err := st.SendMessage(ctx, &store.Message{
		ID:        "msg-log-1",
		FromURI:   "lap://codex/a",
		ToURI:     "lap://codex/b",
		Channel:   "direct",
		Body:      "log test message",
		CreatedAt: now,
	}); err != nil {
		t.Fatalf("send message: %v", err)
	}
	if _, _, err := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID:    "ev-log-1",
		SessionURI: "lap://codex/a",
		Method:     "turn.completed",
		Kind:       "final",
		Status:     "idle",
		CreatedAt:  now,
	}); err != nil {
		t.Fatalf("append lifecycle event: %v", err)
	}

	hub.PollOnce(ctx, srv, st)

	waitForCondition(t, 2*time.Second, func() bool {
		muB.Lock()
		defer muB.Unlock()
		hasMailbox := false
		hasLifecycle := false
		for _, p := range logsB {
			if p.Logger == "lap.mailbox" {
				hasMailbox = true
			}
			if p.Logger == "lap.lifecycle" {
				hasLifecycle = true
			}
		}
		return hasMailbox && hasLifecycle
	}, "logging notifications for lap.mailbox and lap.lifecycle on client B")

	time.Sleep(50 * time.Millisecond)
	muA.Lock()
	if len(logsA) != 0 {
		t.Fatalf("expected 0 log notifications for client A without logging/setLevel, got %d", len(logsA))
	}
	muA.Unlock()
}

func TestMCPClaudeChannelNotification(t *testing.T) {
	metaKeyRe := regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

	t.Run("claude client receives channel notification without mutating delivery state", func(t *testing.T) {
		tmp := isolateNotificationTestEnv(t)
		ctx := context.Background()

		st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })

		// Pre-existing unread message BEFORE InitWatermarks must NOT be replayed.
		baseTime := time.Now().UnixMilli()
		if err := st.SendMessage(ctx, &store.Message{
			ID:        "msg-historical",
			FromURI:   "lap://codex/old",
			ToURI:     "lap://claude-code/c1",
			Channel:   "direct",
			Body:      "historical message should not replay",
			CreatedAt: baseTime - 1000,
		}); err != nil {
			t.Fatalf("send historical message: %v", err)
		}

		mgr := runtime.NewManager(st)
		t.Cleanup(func() { mgr.CloseAll(context.Background()) })

		srv, hub := newServerWithHub(st, mgr, "test-v1", false)
		hub.InitWatermarks(ctx, st)

		var mu sync.Mutex
		var channelFrames []*jsonrpc.Request

		t1, t2 := mcp.NewInMemoryTransports()
		recTransport := &recordingTransport{
			inner: t1,
			onSend: func(msg jsonrpc.Message) {
				if req, ok := msg.(*jsonrpc.Request); ok && req.Method == claudeChannelNotificationMethod {
					mu.Lock()
					channelFrames = append(channelFrames, req)
					mu.Unlock()
				}
			},
		}

		srvCtx, cancelSrv := context.WithCancel(ctx)
		t.Cleanup(cancelSrv)
		go func() {
			_ = srv.Run(srvCtx, hub.WrapTransport(recTransport))
		}()

		client := mcp.NewClient(&mcp.Implementation{Name: "claude-code", Version: "2.1.332"}, nil)
		cs, err := client.Connect(ctx, t2, nil)
		if err != nil {
			t.Fatalf("client connect: %v", err)
		}
		t.Cleanup(func() { _ = cs.Close() })

		// Wait until OnInitialized has been recorded by the server.
		waitForCondition(t, 2*time.Second, func() bool {
			return hub.claudeChannelEligible(srv)
		}, "claude client initialized")

		// Poll before any new message: historical message must NOT be emitted.
		hub.PollOnce(ctx, srv, st)
		mu.Lock()
		if len(channelFrames) != 0 {
			mu.Unlock()
			t.Fatalf("expected 0 channel frames for pre-existing message, got %d", len(channelFrames))
		}
		mu.Unlock()

		// Insert a new unread message and poll via StartPoller to also verify poller lifecycle.
		if err := st.SendMessage(ctx, &store.Message{
			ID:        "msg-live-1",
			FromURI:   "lap://codex/worker",
			ToURI:     "lap://claude-code/c1",
			Channel:   "watch",
			ThreadID:  "th-1",
			Body:      "build finished cleanly",
			CreatedAt: baseTime + 50,
		}); err != nil {
			t.Fatalf("send live message: %v", err)
		}

		stopPoller := hub.StartPoller(ctx, srv, st, 20*time.Millisecond)
		defer stopPoller()

		waitForCondition(t, 2*time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(channelFrames) == 1
		}, "notifications/claude/channel frame")
		stopPoller()

		mu.Lock()
		frame := channelFrames[0]
		mu.Unlock()

		if frame.ID.IsValid() {
			t.Fatalf("expected JSON-RPC notification with empty ID, got ID=%v", frame.ID)
		}
		var params claudeChannelParams
		if err := json.Unmarshal(frame.Params, &params); err != nil {
			t.Fatalf("unmarshal channel params: %v", err)
		}
		if params.Content != "build finished cleanly" {
			t.Fatalf("expected content %q, got %q", "build finished cleanly", params.Content)
		}
		for k := range params.Meta {
			if !metaKeyRe.MatchString(k) {
				t.Fatalf("meta key %q violates ^[a-zA-Z_][a-zA-Z0-9_]*$", k)
			}
		}
		if params.Meta["source"] != "lap" || params.Meta["event_kind"] != "message" || params.Meta["message_id"] != "msg-live-1" {
			t.Fatalf("unexpected channel meta: %+v", params.Meta)
		}

		// Verify read-only guarantee: delivered_at and acked_at remain NULL in SQLite.
		msgs, err := st.ListMessages(ctx, "lap://claude-code/c1", true, "msg-live-1", 10)
		if err != nil {
			t.Fatalf("list messages: %v", err)
		}
		if len(msgs) != 1 {
			t.Fatalf("expected 1 message row, got %d", len(msgs))
		}
		if msgs[0].DeliveredAt != nil || msgs[0].AckedAt != nil {
			t.Fatalf("expected DeliveredAt==nil && AckedAt==nil, got delivered=%v acked=%v", msgs[0].DeliveredAt, msgs[0].AckedAt)
		}
	})

	t.Run("non-claude client receives zero channel frames", func(t *testing.T) {
		tmp := isolateNotificationTestEnv(t)
		ctx := context.Background()

		st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
		if err != nil {
			t.Fatalf("open store: %v", err)
		}
		t.Cleanup(func() { _ = st.Close() })

		mgr := runtime.NewManager(st)
		t.Cleanup(func() { mgr.CloseAll(context.Background()) })

		srv, hub := newServerWithHub(st, mgr, "test-v1", false)
		hub.InitWatermarks(ctx, st)

		var mu sync.Mutex
		var channelFrames []*jsonrpc.Request

		t1, t2 := mcp.NewInMemoryTransports()
		recTransport := &recordingTransport{
			inner: t1,
			onSend: func(msg jsonrpc.Message) {
				if req, ok := msg.(*jsonrpc.Request); ok && req.Method == claudeChannelNotificationMethod {
					mu.Lock()
					channelFrames = append(channelFrames, req)
					mu.Unlock()
				}
			},
		}

		srvCtx, cancelSrv := context.WithCancel(ctx)
		t.Cleanup(cancelSrv)
		go func() {
			_ = srv.Run(srvCtx, hub.WrapTransport(recTransport))
		}()

		client := mcp.NewClient(&mcp.Implementation{Name: "codex", Version: "0.1.0"}, nil)
		cs, err := client.Connect(ctx, t2, nil)
		if err != nil {
			t.Fatalf("client connect: %v", err)
		}
		t.Cleanup(func() { _ = cs.Close() })

		if err := st.SendMessage(ctx, &store.Message{
			ID:        "msg-codex-1",
			FromURI:   "lap://claude-code/a",
			ToURI:     "lap://codex/b",
			Channel:   "direct",
			Body:      "hello codex",
			CreatedAt: time.Now().UnixMilli(),
		}); err != nil {
			t.Fatalf("send message: %v", err)
		}

		hub.PollOnce(ctx, srv, st)
		time.Sleep(50 * time.Millisecond)

		mu.Lock()
		defer mu.Unlock()
		if len(channelFrames) != 0 {
			t.Fatalf("expected 0 channel frames for codex client, got %d", len(channelFrames))
		}
	})
}

func TestNotificationCursorNoReplayAndConcurrentPolls(t *testing.T) {
	dir := isolateNotificationTestEnv(t)
	ctx := t.Context()
	st, err := store.Open(ctx, filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(ctx)
	srv, hub := newServerWithHub(st, mgr, "test", false)
	for i := range 205 {
		if _, _, err := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{EventID: fmt.Sprint(i), SessionURI: "lap://codex/test", Kind: "final", Method: "turn.completed", Status: "idle"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.SendMessage(ctx, &store.Message{ID: "historic", FromURI: "src", CreatedAt: 20}); err != nil {
		t.Fatal(err)
	}
	if err := hub.InitWatermarks(ctx, st); err != nil {
		t.Fatal(err)
	}
	if hub.mailSeq != 1 || hub.evWatermarkSeq != 205 {
		t.Fatal(hub.mailSeq, hub.evWatermarkSeq)
	}
	for i := range 215 {
		if err := st.SendMessage(ctx, &store.Message{ID: fmt.Sprint(i), FromURI: "src", CreatedAt: 19}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() { hub.PollOnce(ctx, srv, st) })
	}
	wg.Wait()
	if hub.mailSeq != 216 {
		t.Fatal(hub.mailSeq)
	}
	if n, err := st.ListAllUnreadMessages(ctx, 300); err != nil || len(n) != 216 {
		t.Fatalf("poll changed receipts: count=%d err=%v", len(n), err)
	}
}
