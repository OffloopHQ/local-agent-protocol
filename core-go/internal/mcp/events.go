package mcpserver

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

const (
	// EventNameLifecycle is emitted when a LAP session produces a lifecycle transition.
	EventNameLifecycle = "lap.lifecycle.event"
	// EventNameMailbox is emitted when a new unread LAP mailbox/watch message is created.
	EventNameMailbox = "lap.mailbox.message"

	mcpEventsExtensionKey  = "io.modelcontextprotocol/events"
	mcpProtocolVersion2026 = "2026-07-28"
	maxWebhookPayloadBytes = 256 * 1024
	defaultEventSubTTL     = 24 * time.Hour
	minEventSubTTL         = 60 * time.Second
	maxEventSubTTL         = 7 * 24 * time.Hour
)

// EventDefinition describes an MCP Events (SEP-3415) trigger type returned by events/list.
type EventDefinition struct {
	Name          string         `json:"name"`
	Description   string         `json:"description"`
	InputSchema   map[string]any `json:"inputSchema"`
	PayloadSchema map[string]any `json:"payloadSchema"`
	DeliveryModes []string       `json:"deliveryModes"`
}

// EventManager implements OpenAI ChatGPT / SEP-3415 MCP Events (events/list, events/subscribe,
// events/unsubscribe) and Standard Webhooks HMAC-SHA256 outbound delivery.
type EventManager struct {
	st                *store.Store
	allowLoopbackHTTP bool
	client            *http.Client
}

func newEventManager(st *store.Store) *EventManager {
	allowLoopback := os.Getenv("LAP_MCP_EVENTS_ALLOW_INSECURE_LOCALHOST") == "1"
	em := &EventManager{
		st:                st,
		allowLoopbackHTTP: allowLoopback,
	}
	em.client = newSSRFProtectedHTTPClient(allowLoopback)
	return em
}

func (em *EventManager) setAllowLoopbackHTTP(allow bool) {
	if em == nil {
		return
	}
	em.allowLoopbackHTTP = allow
	em.client = newSSRFProtectedHTTPClient(allow)
}

func newSSRFProtectedHTTPClient(allowLoopbackHTTP bool) *http.Client {
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	transport := &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, fmt.Errorf("invalid dial address %q: %w", addr, err)
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, fmt.Errorf("resolve webhook host %q: %w", host, err)
			}
			if len(ips) == 0 {
				return nil, fmt.Errorf("no IP addresses resolved for webhook host %q", host)
			}
			for _, ipAddr := range ips {
				if !isAllowedCallbackIP(ipAddr.IP, allowLoopbackHTTP) {
					return nil, fmt.Errorf("webhook callback IP %s is disallowed by SSRF policy", ipAddr.IP.String())
				}
			}
			var lastErr error
			for _, ipAddr := range ips {
				target := net.JoinHostPort(ipAddr.IP.String(), port)
				conn, err := dialer.DialContext(ctx, network, target)
				if err == nil {
					return conn, nil
				}
				lastErr = err
			}
			return nil, lastErr
		},
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
		MaxIdleConns:          16,
		IdleConnTimeout:       60 * time.Second,
	}
	return &http.Client{
		Timeout:   10 * time.Second,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func isLoopbackHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

func isAllowedCallbackIP(ip net.IP, allowLoopbackHTTP bool) bool {
	if ip == nil {
		return false
	}
	if ip.IsUnspecified() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() {
		return false
	}
	if ip.IsLoopback() {
		return allowLoopbackHTTP
	}
	if ip.IsPrivate() {
		return false
	}
	return true
}

// ValidateCallbackURL enforces HTTPS and SSRF protections on MCP Events webhook URLs.
func ValidateCallbackURL(rawURL string, allowLoopbackHTTP bool) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, fmt.Errorf("delivery.url is required")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid delivery.url: %w", err)
	}
	if u.User != nil {
		return nil, fmt.Errorf("delivery.url must not contain user credentials")
	}
	host := u.Hostname()
	if host == "" {
		return nil, fmt.Errorf("delivery.url must include a host")
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "https":
		// allowed unless host resolves to disallowed IP
	case "http":
		if !allowLoopbackHTTP || !isLoopbackHost(host) {
			return nil, fmt.Errorf("delivery.url must use https (got %q)", scheme)
		}
	default:
		return nil, fmt.Errorf("delivery.url must use https (got %q)", scheme)
	}
	if ip := net.ParseIP(host); ip != nil {
		if !isAllowedCallbackIP(ip, allowLoopbackHTTP) {
			return nil, fmt.Errorf("delivery.url host %q is disallowed by SSRF policy", host)
		}
	} else if strings.EqualFold(host, "localhost") && !allowLoopbackHTTP {
		return nil, fmt.Errorf("delivery.url host %q is disallowed by SSRF policy", host)
	}
	return u, nil
}

// DecodeWebhookSecret decodes a Standard Webhooks signing secret (whsec_<base64> or raw UTF-8).
func DecodeWebhookSecret(secret string) ([]byte, error) {
	s := strings.TrimSpace(secret)
	if s == "" {
		return nil, fmt.Errorf("delivery.secret is required")
	}
	if strings.HasPrefix(s, "whsec_") {
		raw := strings.TrimPrefix(s, "whsec_")
		if raw == "" {
			return nil, fmt.Errorf("delivery.secret has empty whsec_ payload")
		}
		key, err := base64.StdEncoding.DecodeString(raw)
		if err != nil {
			key, err = base64.RawStdEncoding.DecodeString(raw)
		}
		if err != nil || len(key) == 0 {
			return nil, fmt.Errorf("invalid base64 in whsec_ delivery.secret")
		}
		return key, nil
	}
	return []byte(s), nil
}

// SignStandardWebhook computes the Standard Webhooks v1 HMAC-SHA256 signature header value.
func SignStandardWebhook(secret, webhookID string, ts int64, body []byte) (string, error) {
	key, err := DecodeWebhookSecret(secret)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(webhookID))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write([]byte(strconv.FormatInt(ts, 10)))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(body)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil)), nil
}

// EventDefinitions returns the catalog of LAP MCP Events supported by events/list.
func EventDefinitions() []EventDefinition {
	return []EventDefinition{
		{
			Name:        EventNameLifecycle,
			Description: "Triggered when a local or watched coding agent session emits a lifecycle transition (final, blocker, milestone, turn_started, turn_paused, stall_detected, peer_reply, timed_out).",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"sessionUri": map[string]any{
						"type":        "string",
						"description": "Optional canonical session URI (lap://<driver>/<id>) or session ID to filter.",
					},
					"events": map[string]any{
						"type":        "array",
						"items":       map[string]any{"type": "string"},
						"description": "Optional lifecycle event kinds to match (e.g. ['final', 'blocker']). Empty matches all kinds.",
					},
					"driver": map[string]any{
						"type":        "string",
						"description": "Optional driver filter (codex, claude-code, claude-cowork, opencode, antigravity, gemini-cli).",
					},
				},
			},
			PayloadSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"seq":           map[string]any{"type": "integer"},
					"eventId":       map[string]any{"type": "string"},
					"sessionUri":    map[string]any{"type": "string"},
					"turnId":        map[string]any{"type": "string"},
					"turnSeq":       map[string]any{"type": "integer"},
					"method":        map[string]any{"type": "string"},
					"kind":          map[string]any{"type": "string"},
					"status":        map[string]any{"type": "string"},
					"endReason":     map[string]any{"type": "string"},
					"workPending":   map[string]any{"type": "boolean"},
					"outputSnippet": map[string]any{"type": "string"},
					"createdAt":     map[string]any{"type": "integer"},
				},
			},
			DeliveryModes: []string{"webhook"},
		},
		{
			Name:        EventNameMailbox,
			Description: "Triggered when a new unread peer mailbox or watch notification message is recorded in LAP.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"toUri": map[string]any{
						"type":        "string",
						"description": "Optional recipient session URI filter (matches coalesced identity aliases).",
					},
					"fromUri": map[string]any{
						"type":        "string",
						"description": "Optional sender session URI filter.",
					},
					"channel": map[string]any{
						"type":        "string",
						"description": "Optional message channel filter (e.g. 'watch', 'direct').",
					},
					"threadId": map[string]any{
						"type":        "string",
						"description": "Optional thread ID filter.",
					},
				},
			},
			PayloadSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"messageId": map[string]any{"type": "string"},
					"threadId":  map[string]any{"type": "string"},
					"replyTo":   map[string]any{"type": "string"},
					"fromUri":   map[string]any{"type": "string"},
					"toUri":     map[string]any{"type": "string"},
					"channel":   map[string]any{"type": "string"},
					"body":      map[string]any{"type": "string"},
					"createdAt": map[string]any{"type": "integer"},
				},
			},
			DeliveryModes: []string{"webhook"},
		},
	}
}

func isEventsMethod(method string) bool {
	switch method {
	case "events/list", "events/subscribe", "events/unsubscribe":
		return true
	default:
		return false
	}
}

func requestUses2026Protocol(rawParams json.RawMessage) bool {
	if len(rawParams) == 0 {
		return false
	}
	var envelope struct {
		Meta map[string]any `json:"_meta"`
	}
	if err := json.Unmarshal(rawParams, &envelope); err != nil || envelope.Meta == nil {
		return false
	}
	v, _ := envelope.Meta["io.modelcontextprotocol/protocolVersion"].(string)
	return v >= mcpProtocolVersion2026
}

func wrapEventResult(result map[string]any, newProto bool, version string) (json.RawMessage, error) {
	if newProto {
		result["resultType"] = "complete"
		result["_meta"] = map[string]any{
			"io.modelcontextprotocol/serverInfo": map[string]any{
				"name":    "lap",
				"title":   "Local Agent Protocol",
				"version": version,
			},
		}
	}
	return json.Marshal(result)
}

func jsonrpcErrResponse(id jsonrpc.ID, code int64, msg string) *jsonrpc.Response {
	return &jsonrpc.Response{
		ID: id,
		Error: &jsonrpc.Error{
			Code:    code,
			Message: msg,
		},
	}
}

// HandleJSONRPC handles events/list, events/subscribe, and events/unsubscribe JSON-RPC requests.
// Returns (response, true) when handled, or (nil, false) for all other methods.
func (em *EventManager) HandleJSONRPC(ctx context.Context, req *jsonrpc.Request, version string) (*jsonrpc.Response, bool) {
	if req == nil || !isEventsMethod(req.Method) {
		return nil, false
	}
	if em == nil || em.st == nil {
		return jsonrpcErrResponse(req.ID, jsonrpc.CodeInternalError, "event manager not initialized"), true
	}
	newProto := requestUses2026Protocol(req.Params)
	var (
		res map[string]any
		err error
	)
	switch req.Method {
	case "events/list":
		res, err = em.handleEventsList()
	case "events/subscribe":
		res, err = em.handleEventsSubscribe(ctx, req.Params)
	case "events/unsubscribe":
		res, err = em.handleEventsUnsubscribe(ctx, req.Params)
	}
	if err != nil {
		code := int64(jsonrpc.CodeInvalidParams)
		var rpcErr *jsonrpc.Error
		if errors.As(err, &rpcErr) {
			return &jsonrpc.Response{ID: req.ID, Error: rpcErr}, true
		}
		return jsonrpcErrResponse(req.ID, code, err.Error()), true
	}
	raw, mErr := wrapEventResult(res, newProto, version)
	if mErr != nil {
		return jsonrpcErrResponse(req.ID, jsonrpc.CodeInternalError, fmt.Sprintf("marshal event result: %v", mErr)), true
	}
	return &jsonrpc.Response{ID: req.ID, Result: raw}, true
}

func (em *EventManager) handleEventsList() (map[string]any, error) {
	return map[string]any{
		"events": EventDefinitions(),
	}, nil
}

type eventsSubscribeParams struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments,omitempty"`
	Delivery  struct {
		Mode   string `json:"mode"`
		URL    string `json:"url"`
		Secret string `json:"secret"`
	} `json:"delivery"`
	TTLMs int64 `json:"ttlMs,omitempty"`
}

func (em *EventManager) handleEventsSubscribe(ctx context.Context, rawParams json.RawMessage) (map[string]any, error) {
	var p eventsSubscribeParams
	if len(rawParams) > 0 {
		if err := json.Unmarshal(rawParams, &p); err != nil {
			return nil, fmt.Errorf("invalid events/subscribe params: %w", err)
		}
	}
	name := strings.TrimSpace(p.Name)
	if name != EventNameLifecycle && name != EventNameMailbox {
		return nil, fmt.Errorf("unknown event name %q: expected %q or %q", name, EventNameLifecycle, EventNameMailbox)
	}
	mode := strings.ToLower(strings.TrimSpace(p.Delivery.Mode))
	if mode == "" {
		mode = "webhook"
	}
	if mode != "webhook" {
		return nil, fmt.Errorf("unsupported delivery.mode %q: only \"webhook\" is supported", p.Delivery.Mode)
	}
	if _, err := ValidateCallbackURL(p.Delivery.URL, em.allowLoopbackHTTP); err != nil {
		return nil, err
	}
	if _, err := DecodeWebhookSecret(p.Delivery.Secret); err != nil {
		return nil, err
	}

	ttl := defaultEventSubTTL
	if p.TTLMs > 0 {
		ttl = time.Duration(p.TTLMs) * time.Millisecond
		if ttl < minEventSubTTL {
			ttl = minEventSubTTL
		}
		if ttl > maxEventSubTTL {
			ttl = maxEventSubTTL
		}
	}

	subID := "sub_" + randomHex(12)
	if err := em.verifyWebhookCallback(ctx, subID, p.Delivery.URL, p.Delivery.Secret); err != nil {
		return nil, fmt.Errorf("webhook verification challenge failed: %w", err)
	}

	argsJSON := "{}"
	if len(p.Arguments) > 0 {
		b, err := json.Marshal(p.Arguments)
		if err != nil {
			return nil, fmt.Errorf("marshal arguments: %w", err)
		}
		argsJSON = string(b)
	}

	now := time.Now().UTC()
	expiresAt := now.Add(ttl)
	refreshBefore := now.Add(time.Duration(float64(ttl) * 0.85))
	cursor := em.currentCursor(ctx, name)

	sub := &store.MCPEventSubscription{
		ID:            subID,
		EventName:     name,
		ArgumentsJSON: argsJSON,
		DeliveryMode:  "webhook",
		CallbackURL:   strings.TrimSpace(p.Delivery.URL),
		SigningSecret: strings.TrimSpace(p.Delivery.Secret),
		Status:        "active",
		Cursor:        cursor,
		ExpiresAtMs:   expiresAt.UnixMilli(),
		CreatedAt:     now.UnixMilli(),
		UpdatedAt:     now.UnixMilli(),
	}
	if err := em.st.UpsertMCPEventSubscription(ctx, sub); err != nil {
		return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: fmt.Sprintf("persist subscription: %v", err)}
	}

	return map[string]any{
		"subscriptionId": subID,
		"refreshBefore":  refreshBefore.Format(time.RFC3339),
		"cursor":         cursor,
		"truncated":      false,
	}, nil
}

func (em *EventManager) currentCursor(ctx context.Context, eventName string) string {
	if em == nil || em.st == nil {
		return "init:0"
	}
	if eventName == EventNameLifecycle {
		var seq int64
		for {
			batch, err := em.st.ListLifecycleEvents(ctx, "", seq, 200)
			if err != nil || len(batch) == 0 {
				break
			}
			seq = batch[len(batch)-1].Seq
			if len(batch) < 200 {
				break
			}
		}
		return fmt.Sprintf("ev:%d", seq)
	}
	msgs, err := em.st.ListAllUnreadMessages(ctx, 1)
	if err == nil && len(msgs) > 0 {
		return fmt.Sprintf("msg:%d:%s", msgs[0].CreatedAt, msgs[0].ID)
	}
	return "msg:0"
}

type eventsUnsubscribeParams struct {
	SubscriptionID string `json:"subscriptionId"`
}

func (em *EventManager) handleEventsUnsubscribe(ctx context.Context, rawParams json.RawMessage) (map[string]any, error) {
	var p eventsUnsubscribeParams
	if len(rawParams) > 0 {
		if err := json.Unmarshal(rawParams, &p); err != nil {
			return nil, fmt.Errorf("invalid events/unsubscribe params: %w", err)
		}
	}
	subID := strings.TrimSpace(p.SubscriptionID)
	if subID == "" {
		return nil, fmt.Errorf("subscriptionId is required")
	}
	if _, err := em.st.DeleteMCPEventSubscription(ctx, subID); err != nil {
		return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: fmt.Sprintf("delete subscription: %v", err)}
	}
	return map[string]any{}, nil
}

func (em *EventManager) verifyWebhookCallback(ctx context.Context, subID, callbackURL, secret string) error {
	challenge := "chal_" + randomHex(16)
	body, err := json.Marshal(map[string]string{
		"type":      "verification",
		"challenge": challenge,
	})
	if err != nil {
		return err
	}
	webhookID := "msg_verify_" + randomHex(8)
	ts := time.Now().Unix()
	sig, err := SignStandardWebhook(secret, webhookID, ts, body)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, callbackURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("webhook-id", webhookID)
	req.Header.Set("webhook-timestamp", strconv.FormatInt(ts, 10))
	req.Header.Set("webhook-signature", sig)
	req.Header.Set("X-MCP-Subscription-Id", subID)

	resp, err := em.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("callback returned HTTP %d", resp.StatusCode)
	}
	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 16*1024))
	if err != nil {
		return fmt.Errorf("read challenge response: %w", err)
	}
	var out struct {
		Challenge string `json:"challenge"`
	}
	if err := json.Unmarshal(respBytes, &out); err != nil {
		return fmt.Errorf("decode challenge response JSON: %w", err)
	}
	if subtle.ConstantTimeCompare([]byte(out.Challenge), []byte(challenge)) != 1 {
		return fmt.Errorf("challenge mismatch")
	}
	return nil
}

type mailboxFilterArgs struct {
	ToURI    string `json:"toUri"`
	FromURI  string `json:"fromUri"`
	Channel  string `json:"channel"`
	ThreadID string `json:"threadId"`
}

type lifecycleFilterArgs struct {
	SessionURI string   `json:"sessionUri"`
	Events     []string `json:"events"`
	Driver     string   `json:"driver"`
}

func uriMatchesFilter(ctx context.Context, st *store.Store, filterURI, actualURI string) bool {
	f := strings.TrimSpace(filterURI)
	if f == "" {
		return true
	}
	if strings.TrimSpace(actualURI) == f {
		return true
	}
	if st == nil {
		return false
	}
	canonical, aliases := st.SessionIdentityAliases(ctx, f)
	if actualURI == canonical {
		return true
	}
	for _, a := range aliases {
		if a == actualURI {
			return true
		}
	}
	return false
}

// DispatchMessage fans out a new unread mailbox message to all matching active MCP Event webhook subscriptions.
// Strictly read-only on the messages table (never mutates delivered_at or acked_at).
func (em *EventManager) DispatchMessage(ctx context.Context, st *store.Store, msg store.Message) {
	if em == nil || st == nil {
		return
	}
	nowMs := time.Now().UnixMilli()
	subs, err := st.ListActiveMCPEventSubscriptions(ctx, EventNameMailbox, nowMs)
	if err != nil || len(subs) == 0 {
		return
	}

	eventID := "evt_msg_" + msg.ID
	cursor := fmt.Sprintf("msg:%d:%s", msg.CreatedAt, msg.ID)
	tsISO := time.UnixMilli(msg.CreatedAt).UTC().Format(time.RFC3339)
	if msg.CreatedAt == 0 {
		tsISO = time.Now().UTC().Format(time.RFC3339)
	}

	for _, sub := range subs {
		var f mailboxFilterArgs
		if sub.ArgumentsJSON != "" {
			_ = json.Unmarshal([]byte(sub.ArgumentsJSON), &f)
		}
		if !uriMatchesFilter(ctx, st, f.ToURI, msg.ToURI) {
			continue
		}
		if !uriMatchesFilter(ctx, st, f.FromURI, msg.FromURI) {
			continue
		}
		if c := strings.TrimSpace(f.Channel); c != "" && !strings.EqualFold(c, strings.TrimSpace(msg.Channel)) {
			continue
		}
		if tid := strings.TrimSpace(f.ThreadID); tid != "" && tid != strings.TrimSpace(msg.ThreadID) {
			continue
		}

		data := map[string]any{
			"messageId": msg.ID,
			"threadId":  msg.ThreadID,
			"replyTo":   msg.ReplyTo,
			"fromUri":   msg.FromURI,
			"toUri":     msg.ToURI,
			"channel":   msg.Channel,
			"body":      msg.Body,
			"createdAt": msg.CreatedAt,
		}
		payload := buildCappedWebhookPayload(eventID, EventNameMailbox, tsISO, cursor, data, "body")
		em.deliverWebhook(ctx, st, sub, eventID, cursor, payload)
	}
}

// DispatchLifecycleEvent fans out a new lifecycle event to all matching active MCP Event webhook subscriptions.
func (em *EventManager) DispatchLifecycleEvent(ctx context.Context, st *store.Store, ev store.LifecycleEvent) {
	if em == nil || st == nil {
		return
	}
	nowMs := time.Now().UnixMilli()
	subs, err := st.ListActiveMCPEventSubscriptions(ctx, EventNameLifecycle, nowMs)
	if err != nil || len(subs) == 0 {
		return
	}

	eventID := ev.EventID
	if eventID == "" {
		eventID = fmt.Sprintf("evt_lc_%d", ev.Seq)
	}
	cursor := fmt.Sprintf("ev:%d", ev.Seq)
	tsISO := time.UnixMilli(ev.CreatedAt).UTC().Format(time.RFC3339)
	if ev.CreatedAt == 0 {
		tsISO = time.Now().UTC().Format(time.RFC3339)
	}
	evDriver, _ := runtime.ParseSessionURI(ev.SessionURI)

	for _, sub := range subs {
		var f lifecycleFilterArgs
		if sub.ArgumentsJSON != "" {
			_ = json.Unmarshal([]byte(sub.ArgumentsJSON), &f)
		}
		if !uriMatchesFilter(ctx, st, f.SessionURI, ev.SessionURI) {
			continue
		}
		if d := strings.TrimSpace(f.Driver); d != "" && !strings.EqualFold(d, evDriver) {
			continue
		}
		if len(f.Events) > 0 {
			matched := false
			for _, want := range f.Events {
				if strings.EqualFold(strings.TrimSpace(want), strings.TrimSpace(ev.Kind)) {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}

		data := map[string]any{
			"seq":           ev.Seq,
			"eventId":       ev.EventID,
			"sessionUri":    ev.SessionURI,
			"turnId":        ev.TurnID,
			"turnSeq":       ev.TurnSeq,
			"method":        ev.Method,
			"kind":          ev.Kind,
			"status":        ev.Status,
			"endReason":     ev.EndReason,
			"workPending":   ev.WorkPending,
			"outputSnippet": ev.OutputSnippet,
			"createdAt":     ev.CreatedAt,
		}
		payload := buildCappedWebhookPayload(eventID, EventNameLifecycle, tsISO, cursor, data, "outputSnippet")
		em.deliverWebhook(ctx, st, sub, eventID, cursor, payload)
	}
}

func buildCappedWebhookPayload(eventID, name, tsISO, cursor string, data map[string]any, truncField string) []byte {
	envelope := map[string]any{
		"eventId":   eventID,
		"name":      name,
		"timestamp": tsISO,
		"cursor":    cursor,
		"data":      data,
	}
	b, err := json.Marshal(envelope)
	if err == nil && len(b) <= maxWebhookPayloadBytes {
		return b
	}
	if s, ok := data[truncField].(string); ok && len(s) > 256 {
		const suffix = "...[truncated]"
		excess := len(b) - maxWebhookPayloadBytes + len(suffix) + 64
		keep := len(s) - excess
		if keep < 128 {
			keep = 128
		}
		if keep < len(s) {
			data[truncField] = s[:keep] + suffix
		}
	}
	b, _ = json.Marshal(envelope)
	return b
}

func (em *EventManager) deliverWebhook(ctx context.Context, st *store.Store, sub store.MCPEventSubscription, eventID, cursor string, payload []byte) {
	if _, err := ValidateCallbackURL(sub.CallbackURL, em.allowLoopbackHTTP); err != nil {
		_ = st.RecordMCPEventDelivery(ctx, sub.ID, "", "", err.Error(), 0)
		return
	}

	backoffs := []time.Duration{0, 200 * time.Millisecond, 600 * time.Millisecond}
	var lastErr string
	for attempt, wait := range backoffs {
		if wait > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
		}
		webhookID := eventID
		if attempt > 0 {
			webhookID = fmt.Sprintf("%s_r%d", eventID, attempt)
		}
		ts := time.Now().Unix()
		sig, err := SignStandardWebhook(sub.SigningSecret, webhookID, ts, payload)
		if err != nil {
			_ = st.RecordMCPEventDelivery(ctx, sub.ID, "", "", err.Error(), 0)
			return
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, sub.CallbackURL, bytes.NewReader(payload))
		if err != nil {
			_ = st.RecordMCPEventDelivery(ctx, sub.ID, "", "", err.Error(), 0)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("webhook-id", webhookID)
		req.Header.Set("webhook-timestamp", strconv.FormatInt(ts, 10))
		req.Header.Set("webhook-signature", sig)
		req.Header.Set("X-MCP-Subscription-Id", sub.ID)

		resp, err := em.client.Do(req)
		if err != nil {
			lastErr = err.Error()
			continue
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			_ = st.RecordMCPEventDelivery(ctx, sub.ID, eventID, cursor, "", time.Now().UnixMilli())
			return
		}
		lastErr = fmt.Sprintf("HTTP %d", resp.StatusCode)
		if resp.StatusCode == http.StatusGone {
			_, _ = st.DeleteMCPEventSubscription(ctx, sub.ID)
			return
		}
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			// 4xx (e.g. 400, 401, 403, 413) is non-retryable per SEP-3415.
			_ = st.RecordMCPEventDelivery(ctx, sub.ID, "", "", lastErr, 0)
			return
		}
	}
	_ = st.RecordMCPEventDelivery(ctx, sub.ID, "", "", lastErr, 0)
}

// augmentCapabilitiesWithEvents injects top-level capabilities.events = {} into initialize
// and server/discover result payloads so both OpenAI ChatGPT (capabilities.events) and
// SEP-3415 extension clients (capabilities.extensions["io.modelcontextprotocol/events"])
// discover event support.
func augmentCapabilitiesWithEvents(rawResult json.RawMessage) (json.RawMessage, bool) {
	if len(rawResult) == 0 {
		return rawResult, false
	}
	var obj map[string]any
	if err := json.Unmarshal(rawResult, &obj); err != nil || obj == nil {
		return rawResult, false
	}
	caps, ok := obj["capabilities"].(map[string]any)
	if !ok || caps == nil {
		return rawResult, false
	}
	if _, exists := caps["events"]; exists {
		return rawResult, false
	}
	caps["events"] = map[string]any{}
	obj["capabilities"] = caps
	updated, err := json.Marshal(obj)
	if err != nil {
		return rawResult, false
	}
	return updated, true
}

func randomHex(numBytes int) string {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}
