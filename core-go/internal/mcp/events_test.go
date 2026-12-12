package mcpserver

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func postJSONRPC(t *testing.T, client *http.Client, endpoint, authHeader string, payload any, extraHeaders ...map[string]string) (*http.Response, []byte) {
	t.Helper()
	b, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(b))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	for _, hdrs := range extraHeaders {
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp, body
}

func TestMCPEventsHTTP_EndToEndWebhookLifecycle(t *testing.T) {
	tmp := isolateNotificationTestEnv(t)
	ctx := context.Background()

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	mgr := runtime.NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })

	srv, hub := newServerWithHub(st, mgr, "0.1.13-test", false)
	hub.events.setAllowLoopbackHTTP(true)
	hub.InitWatermarks(ctx, st)

	const bearerToken = "test-secret-token"
	mcpHTTP := httptest.NewServer(NewHTTPHandler(srv, hub, "0.1.13-test", bearerToken))
	t.Cleanup(mcpHTTP.Close)

	httpClient := mcpHTTP.Client()

	// 1. Bearer auth enforcement: missing/wrong token -> 401.
	resp, _ := postJSONRPC(t, httpClient, mcpHTTP.URL, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "events/list", "params": map[string]any{},
	})
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without auth token, got %d", resp.StatusCode)
	}
	resp, _ = postJSONRPC(t, httpClient, mcpHTTP.URL, "Bearer wrong", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "events/list", "params": map[string]any{},
	})
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong auth token, got %d", resp.StatusCode)
	}

	authHeader := "Bearer " + bearerToken

	// 2. Legacy initialize advertises BOTH capabilities.events and capabilities.extensions["io.modelcontextprotocol/events"].
	resp, body := postJSONRPC(t, httpClient, mcpHTTP.URL, authHeader, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2025-11-25",
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]any{"name": "chatgpt-test", "version": "1.0"},
		},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("initialize status=%d body=%s", resp.StatusCode, string(body))
	}
	var initResp struct {
		Result struct {
			Capabilities struct {
				Events     map[string]any `json:"events"`
				Extensions map[string]any `json:"extensions"`
			} `json:"capabilities"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &initResp); err != nil {
		t.Fatalf("unmarshal initialize response: %v (body=%s)", err, string(body))
	}
	if initResp.Result.Capabilities.Events == nil {
		t.Fatalf("expected capabilities.events in initialize response, got %s", string(body))
	}
	if initResp.Result.Capabilities.Extensions[mcpEventsExtensionKey] == nil {
		t.Fatalf("expected capabilities.extensions[%q] in initialize response, got %s", mcpEventsExtensionKey, string(body))
	}

	// 3. MCP 2026-07-28 server/discover also advertises capabilities.events and extensions.
	resp, body = postJSONRPC(t, httpClient, mcpHTTP.URL, authHeader, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "server/discover",
		"params": map[string]any{
			"_meta": map[string]any{
				"io.modelcontextprotocol/protocolVersion":    "2026-07-28",
				"io.modelcontextprotocol/clientCapabilities": map[string]any{},
				"io.modelcontextprotocol/clientInfo":         map[string]any{"name": "chatgpt-2026", "version": "2.0"},
			},
		},
	}, map[string]string{"Mcp-Protocol-Version": "2026-07-28", "Mcp-Method": "server/discover"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("server/discover status=%d body=%s", resp.StatusCode, string(body))
	}
	var discResp struct {
		Result struct {
			Capabilities struct {
				Events     map[string]any `json:"events"`
				Extensions map[string]any `json:"extensions"`
			} `json:"capabilities"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &discResp); err != nil {
		t.Fatalf("unmarshal server/discover: %v (body=%s)", err, string(body))
	}
	if discResp.Result.Capabilities.Events == nil || discResp.Result.Capabilities.Extensions[mcpEventsExtensionKey] == nil {
		t.Fatalf("expected capabilities.events and extension in server/discover, got %s", string(body))
	}

	// 4. events/list (2026-07-28 mode) returns both lap.lifecycle.event and lap.mailbox.message.
	resp, body = postJSONRPC(t, httpClient, mcpHTTP.URL, authHeader, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "events/list",
		"params": map[string]any{
			"_meta": map[string]any{
				"io.modelcontextprotocol/protocolVersion": "2026-07-28",
			},
		},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("events/list status=%d body=%s", resp.StatusCode, string(body))
	}
	var listResp struct {
		Result struct {
			ResultType string            `json:"resultType"`
			Events     []EventDefinition `json:"events"`
		} `json:"result"`
	}
	if err := json.Unmarshal(body, &listResp); err != nil {
		t.Fatalf("unmarshal events/list: %v", err)
	}
	if listResp.Result.ResultType != "complete" || len(listResp.Result.Events) != 2 {
		t.Fatalf("expected resultType=complete and 2 events, got %+v", listResp.Result)
	}

	// 5. Mock webhook receiver: supports bad challenge, valid challenge, signature check, and 410 Gone toggle.
	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	type receivedHook struct {
		Headers http.Header
		Body    []byte
	}
	var (
		mu             sync.Mutex
		failChallenge  bool
		returnGone     bool
		deliveredHooks []receivedHook
	)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		whID := r.Header.Get("webhook-id")
		whTS := r.Header.Get("webhook-timestamp")
		whSig := r.Header.Get("webhook-signature")
		subHeader := r.Header.Get("X-MCP-Subscription-Id")
		tsInt, _ := strconv.ParseInt(whTS, 10, 64)
		wantSig, err := SignStandardWebhook(secret, whID, tsInt, raw)
		if err != nil || whSig != wantSig || subHeader == "" {
			http.Error(w, "invalid signature or headers", http.StatusForbidden)
			return
		}

		var probe struct {
			Type      string `json:"type"`
			Challenge string `json:"challenge"`
		}
		if json.Unmarshal(raw, &probe) == nil && probe.Type == "verification" {
			mu.Lock()
			bad := failChallenge
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			if bad {
				_, _ = w.Write([]byte(`{"challenge":"wrong-challenge"}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"challenge": probe.Challenge})
			return
		}

		mu.Lock()
		gone := returnGone
		if !gone {
			deliveredHooks = append(deliveredHooks, receivedHook{
				Headers: r.Header.Clone(),
				Body:    append([]byte(nil), raw...),
			})
		}
		mu.Unlock()
		if gone {
			w.WriteHeader(http.StatusGone)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(receiver.Close)

	// 5a. Bad challenge must fail and NOT persist subscription.
	mu.Lock()
	failChallenge = true
	mu.Unlock()
	resp, body = postJSONRPC(t, httpClient, mcpHTTP.URL, authHeader, map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "events/subscribe",
		"params": map[string]any{
			"name": EventNameMailbox,
			"delivery": map[string]any{
				"mode":   "webhook",
				"url":    receiver.URL,
				"secret": secret,
			},
		},
	})
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "challenge mismatch") {
		t.Fatalf("expected challenge mismatch JSON-RPC error, got status=%d body=%s", resp.StatusCode, string(body))
	}
	activeSubs, _ := st.ListActiveMCPEventSubscriptions(ctx, "", time.Now().UnixMilli())
	if len(activeSubs) != 0 {
		t.Fatalf("expected 0 persisted subs after failed challenge, got %d", len(activeSubs))
	}

	// 5b. Valid challenge subscribes to lap.mailbox.message (channel=watch) and lap.lifecycle.event (events=[final]).
	mu.Lock()
	failChallenge = false
	mu.Unlock()

	subscribe := func(id int, name string, args map[string]any) string {
		_, b := postJSONRPC(t, httpClient, mcpHTTP.URL, authHeader, map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"method":  "events/subscribe",
			"params": map[string]any{
				"name":      name,
				"arguments": args,
				"delivery": map[string]any{
					"mode":   "webhook",
					"url":    receiver.URL,
					"secret": secret,
				},
			},
		})
		var subResp struct {
			Result struct {
				SubscriptionID string `json:"subscriptionId"`
				RefreshBefore  string `json:"refreshBefore"`
			} `json:"result"`
			Error *jsonrpc.Error `json:"error"`
		}
		if err := json.Unmarshal(b, &subResp); err != nil || subResp.Error != nil || subResp.Result.SubscriptionID == "" {
			t.Fatalf("subscribe %s failed: %s", name, string(b))
		}
		return subResp.Result.SubscriptionID
	}

	mailboxSubID := subscribe(5, EventNameMailbox, map[string]any{"channel": "watch"})
	lifecycleSubID := subscribe(6, EventNameLifecycle, map[string]any{
		"sessionUri": "lap://codex/worker-1",
		"events":     []string{"final"},
	})

	// 6. Start poller (fsnotify-backed) and trigger both matching & non-matching events.
	stopPoller := hub.StartPoller(ctx, srv, st, 5*time.Second)
	defer stopPoller()

	now := time.Now().UnixMilli()
	// Non-matching message (channel=direct) should NOT be delivered.
	if err := st.SendMessage(ctx, &store.Message{
		ID: "msg-ignore", FromURI: "lap://codex/w", ToURI: "lap://chatgpt/c", Channel: "direct", Body: "ignore me", CreatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	// StartPoller registers fsnotify asynchronously. Use the non-matching
	// message as a readiness barrier before emitting either measured event.
	// Re-signal the store only if the initial write preceded registration.
	waitForCondition(t, 3*time.Second, func() bool {
		hub.mu.Lock()
		_, seen := hub.seenMsgIDs["msg-ignore"]
		hub.mu.Unlock()
		if !seen {
			st.NotifyStoreChanged()
		}
		return seen
	}, "fsnotify poller to observe the non-matching message")
	// Matching watch message.
	if err := st.SendMessage(ctx, &store.Message{
		ID: "msg-watch-1", FromURI: "lap://codex/worker-1", ToURI: "lap://chatgpt/c", Channel: "watch", Body: "task completed", CreatedAt: now + 1,
	}); err != nil {
		t.Fatal(err)
	}
	// Non-matching lifecycle event (kind=milestone).
	if _, _, err := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID: "ev-ignore", SessionURI: "lap://codex/worker-1", Method: "turn.progress", Kind: "milestone", Status: "running", CreatedAt: now + 2,
	}); err != nil {
		t.Fatal(err)
	}
	// Matching lifecycle event (kind=final).
	if _, _, err := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID: "ev-final-1", SessionURI: "lap://codex/worker-1", Method: "turn.completed", Kind: "final", Status: "idle", OutputSnippet: "all tests green", CreatedAt: now + 3,
	}); err != nil {
		t.Fatal(err)
	}

	waitForCondition(t, 3*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(deliveredHooks) == 2
	}, "2 signed webhook deliveries (1 mailbox + 1 lifecycle)")

	mu.Lock()
	hooksCopy := append([]receivedHook(nil), deliveredHooks...)
	mu.Unlock()

	seenEvents := map[string]bool{}
	for _, h := range hooksCopy {
		var env struct {
			EventID string         `json:"eventId"`
			Name    string         `json:"name"`
			Data    map[string]any `json:"data"`
		}
		if err := json.Unmarshal(h.Body, &env); err != nil {
			t.Fatalf("unmarshal webhook body: %v", err)
		}
		seenEvents[env.Name] = true
		if env.Name == EventNameMailbox {
			if h.Headers.Get("X-MCP-Subscription-Id") != mailboxSubID || env.Data["messageId"] != "msg-watch-1" {
				t.Fatalf("unexpected mailbox webhook: sub=%s data=%+v", h.Headers.Get("X-MCP-Subscription-Id"), env.Data)
			}
		}
		if env.Name == EventNameLifecycle {
			if h.Headers.Get("X-MCP-Subscription-Id") != lifecycleSubID || env.Data["eventId"] != "ev-final-1" {
				t.Fatalf("unexpected lifecycle webhook: sub=%s data=%+v", h.Headers.Get("X-MCP-Subscription-Id"), env.Data)
			}
		}
	}
	if !seenEvents[EventNameMailbox] || !seenEvents[EventNameLifecycle] {
		t.Fatalf("expected both mailbox and lifecycle webhooks, got %+v", seenEvents)
	}

	// Read-only guarantee: messages.delivered_at and acked_at remain NULL.
	msgs, err := st.ListMessages(ctx, "lap://chatgpt/c", true, "msg-watch-1", 5)
	if err != nil || len(msgs) != 1 || msgs[0].DeliveredAt != nil || msgs[0].AckedAt != nil {
		t.Fatalf("expected unread message delivery state untouched, got %+v err=%v", msgs, err)
	}

	// 7. 410 Gone auto-deletes dead subscription (lifecycleSubID).
	mu.Lock()
	returnGone = true
	mu.Unlock()
	if _, _, err := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID: "ev-final-gone", SessionURI: "lap://codex/worker-1", Method: "turn.completed", Kind: "final", Status: "idle", CreatedAt: now + 50,
	}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		sub, _ := st.GetMCPEventSubscription(ctx, lifecycleSubID)
		return sub == nil
	}, "410 Gone auto-deletion of lifecycle subscription")

	// 8. events/unsubscribe deletes mailboxSubID cleanly from SQLite.
	resp, body = postJSONRPC(t, httpClient, mcpHTTP.URL, authHeader, map[string]any{
		"jsonrpc": "2.0",
		"id":      7,
		"method":  "events/unsubscribe",
		"params":  map[string]any{"subscriptionId": mailboxSubID},
	})
	if resp.StatusCode != http.StatusOK || strings.Contains(string(body), `"error"`) {
		t.Fatalf("unsubscribe failed: status=%d body=%s", resp.StatusCode, string(body))
	}
	if sub, _ := st.GetMCPEventSubscription(ctx, mailboxSubID); sub != nil {
		t.Fatalf("expected mailboxSubID deleted after unsubscribe, got %+v", sub)
	}
}

func TestMCPEventsSSRFAndLoopbackValidation(t *testing.T) {
	// Loopback HTTP listen address checks.
	for _, okAddr := range []string{"127.0.0.1:8787", "localhost:8787", "[::1]:8787"} {
		if err := ValidateHTTPListenAddr(okAddr, false); err != nil {
			t.Fatalf("expected loopback addr %q allowed, got %v", okAddr, err)
		}
	}
	for _, badAddr := range []string{"0.0.0.0:8787", ":8787", "192.168.1.10:8787", "[::]:8787"} {
		if err := ValidateHTTPListenAddr(badAddr, false); err == nil {
			t.Fatalf("expected non-loopback addr %q rejected by default", badAddr)
		}
		if err := ValidateHTTPListenAddr(badAddr, true); err != nil {
			t.Fatalf("expected non-loopback addr %q allowed when allowNonLoopback=true, got %v", badAddr, err)
		}
	}

	// Callback URL SSRF checks.
	if _, err := ValidateCallbackURL("https://connectors.api.openai.com/hooks/mcp", false); err != nil {
		t.Fatalf("expected public https webhook URL allowed, got %v", err)
	}
	badURLs := []string{
		"http://169.254.169.254/latest/meta-data",
		"http://127.0.0.1:9999/hook",
		"https://127.0.0.1:9999/hook",
		"https://10.0.0.1/hook",
		"https://192.168.0.5/hook",
		"https://user:pass@connectors.api.openai.com/hooks/mcp",
		"file:///etc/passwd",
		"http://connectors.api.openai.com/hooks/mcp",
	}
	for _, raw := range badURLs {
		if _, err := ValidateCallbackURL(raw, false); err == nil {
			t.Fatalf("expected callback URL %q rejected by SSRF validation", raw)
		}
	}
	if _, err := ValidateCallbackURL("http://127.0.0.1:9999/hook", true); err != nil {
		t.Fatalf("expected loopback http allowed when allowLoopbackHTTP=true, got %v", err)
	}
}

func TestMCPEventsStdio_TunnelCommandCompatibility(t *testing.T) {
	tmp := isolateNotificationTestEnv(t)
	ctx := context.Background()

	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	mgr := runtime.NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })

	srv, hub := newServerWithHub(st, mgr, "0.1.13-test", false)
	t1, t2 := mcp.NewInMemoryTransports()

	srvCtx, cancelSrv := context.WithCancel(ctx)
	t.Cleanup(cancelSrv)
	go func() {
		_ = srv.Run(srvCtx, hub.WrapTransport(t1))
	}()

	// Act as a raw JSON-RPC client (e.g. openai/tunnel-client --mcp-command "agents mcp").
	conn, err := t2.Connect(ctx)
	if err != nil {
		t.Fatalf("connect raw client: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	initID, err := jsonrpc.MakeID("1")
	if err != nil {
		t.Fatalf("make init id: %v", err)
	}
	if err := conn.Write(ctx, &jsonrpc.Request{
		ID:     initID,
		Method: "initialize",
		Params: json.RawMessage(`{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"tunnel-client","version":"1.0"}}`),
	}); err != nil {
		t.Fatalf("write initialize: %v", err)
	}
	msg, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read initialize response: %v", err)
	}
	resp, ok := msg.(*jsonrpc.Response)
	if !ok || resp.Error != nil {
		t.Fatalf("unexpected initialize response: %#v", msg)
	}
	if !strings.Contains(string(resp.Result), `"events":{}`) {
		t.Fatalf("expected capabilities.events in stdio initialize response, got %s", string(resp.Result))
	}

	// Send events/list over the same stdio connection.
	listID, err := jsonrpc.MakeID("2")
	if err != nil {
		t.Fatalf("make list id: %v", err)
	}
	if err := conn.Write(ctx, &jsonrpc.Request{
		ID:     listID,
		Method: "events/list",
		Params: json.RawMessage(`{}`),
	}); err != nil {
		t.Fatalf("write events/list: %v", err)
	}
	msg, err = conn.Read(ctx)
	if err != nil {
		t.Fatalf("read events/list response: %v", err)
	}
	resp, ok = msg.(*jsonrpc.Response)
	if !ok || resp.Error != nil || !strings.Contains(string(resp.Result), EventNameLifecycle) || !strings.Contains(string(resp.Result), EventNameMailbox) {
		t.Fatalf("unexpected stdio events/list response: %#v", msg)
	}
}
