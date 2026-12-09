package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/engine"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

const (
	claudeChannelNotificationMethod = "notifications/claude/channel"
	maxSeenMessageIDs               = 1000
	defaultNotificationPollInterval = time.Second
)

var claudeChannelMetaKeyRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// NotificationHub coordinates optional MCP server notifications:
//   - resources/subscribe + resources/unsubscribe -> notifications/resources/updated
//   - logging/setLevel -> notifications/message
//   - experimental["claude/channel"] -> notifications/claude/channel
//
// All store reads are strictly read-only and never mutate delivered_at or acked_at.
type NotificationHub struct {
	mu             sync.Mutex
	conns          map[mcp.Connection]struct{}
	initialized    map[*mcp.ServerSession]bool
	subscriptions  map[*mcp.ServerSession]map[string]struct{}
	msgWatermarkMs int64
	seenMsgIDs     map[string]struct{}
	seenMsgOrder   []string
	evWatermarkSeq int64
	events         *EventManager
	version        string
}

func newNotificationHub(st *store.Store, version string) *NotificationHub {
	return &NotificationHub{
		conns:         make(map[mcp.Connection]struct{}),
		initialized:   make(map[*mcp.ServerSession]bool),
		subscriptions: make(map[*mcp.ServerSession]map[string]struct{}),
		seenMsgIDs:    make(map[string]struct{}),
		events:        newEventManager(st),
		version:       version,
	}
}

// OnInitialized records that a client session completed the MCP initialization handshake.
func (h *NotificationHub) OnInitialized(_ context.Context, req *mcp.InitializedRequest) {
	if h == nil || req == nil || req.Session == nil {
		return
	}
	h.mu.Lock()
	h.initialized[req.Session] = true
	h.mu.Unlock()
}

// OnSubscribe handles MCP resources/subscribe requests for lap:// URIs.
func (h *NotificationHub) OnSubscribe(_ context.Context, req *mcp.SubscribeRequest) error {
	if req == nil || req.Params == nil {
		return fmt.Errorf("invalid resource URI \"\": must start with lap://")
	}
	uri := strings.TrimSpace(req.Params.URI)
	if uri == "" || !strings.HasPrefix(uri, "lap://") {
		return fmt.Errorf("invalid resource URI %q: must start with lap://", uri)
	}
	if h == nil || req.Session == nil {
		return nil
	}
	h.mu.Lock()
	subs := h.subscriptions[req.Session]
	if subs == nil {
		subs = make(map[string]struct{})
		h.subscriptions[req.Session] = subs
	}
	subs[uri] = struct{}{}
	h.mu.Unlock()
	return nil
}

// OnUnsubscribe handles MCP resources/unsubscribe requests.
func (h *NotificationHub) OnUnsubscribe(_ context.Context, req *mcp.UnsubscribeRequest) error {
	if h == nil || req == nil || req.Params == nil || req.Session == nil {
		return nil
	}
	uri := strings.TrimSpace(req.Params.URI)
	h.mu.Lock()
	if subs := h.subscriptions[req.Session]; subs != nil {
		delete(subs, uri)
		if len(subs) == 0 {
			delete(h.subscriptions, req.Session)
		}
	}
	h.mu.Unlock()
	return nil
}

// WrapTransport wraps an mcp.Transport so active JSON-RPC connections are tracked for
// emitting custom notifications/claude/channel frames safely.
func (h *NotificationHub) WrapTransport(inner mcp.Transport) mcp.Transport {
	if h == nil || inner == nil {
		return inner
	}
	return &notificationTransport{inner: inner, hub: h}
}

type notificationTransport struct {
	inner mcp.Transport
	hub   *NotificationHub
}

func (t *notificationTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	conn, err := t.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	t.hub.addConn(conn)
	return &notificationConn{inner: conn, hub: t.hub}, nil
}

type notificationConn struct {
	inner mcp.Connection
	hub   *NotificationHub
}

func (c *notificationConn) Read(ctx context.Context) (jsonrpc.Message, error) {
	for {
		msg, err := c.inner.Read(ctx)
		if err != nil {
			return nil, err
		}
		if req, ok := msg.(*jsonrpc.Request); ok && c.hub != nil && c.hub.events != nil {
			if resp, handled := c.hub.events.HandleJSONRPC(ctx, req, c.hub.version); handled {
				_ = c.inner.Write(ctx, resp)
				continue
			}
		}
		return msg, nil
	}
}

func (c *notificationConn) Write(ctx context.Context, msg jsonrpc.Message) error {
	if resp, ok := msg.(*jsonrpc.Response); ok && resp != nil && resp.Error == nil && len(resp.Result) > 0 {
		if updated, changed := augmentCapabilitiesWithEvents(resp.Result); changed {
			cp := *resp
			cp.Result = updated
			return c.inner.Write(ctx, &cp)
		}
	}
	return c.inner.Write(ctx, msg)
}

func (c *notificationConn) Close() error {
	c.hub.removeConn(c.inner)
	return c.inner.Close()
}

func (c *notificationConn) SessionID() string {
	return c.inner.SessionID()
}

func (h *NotificationHub) addConn(conn mcp.Connection) {
	if h == nil || conn == nil {
		return
	}
	h.mu.Lock()
	h.conns[conn] = struct{}{}
	h.mu.Unlock()
}

func (h *NotificationHub) removeConn(conn mcp.Connection) {
	if h == nil || conn == nil {
		return
	}
	h.mu.Lock()
	delete(h.conns, conn)
	h.mu.Unlock()
}

// NotifyResourceUpdated emits notifications/resources/updated for uri to subscribed sessions.
func (h *NotificationHub) NotifyResourceUpdated(ctx context.Context, srv *mcp.Server, uri string) {
	if srv == nil || strings.TrimSpace(uri) == "" {
		return
	}
	_ = srv.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: uri})
}

// NotifyLog emits notifications/message to sessions that have opted in via logging/setLevel.
func (h *NotificationHub) NotifyLog(ctx context.Context, srv *mcp.Server, level mcp.LoggingLevel, logger string, data any) {
	if srv == nil {
		return
	}
	params := &mcp.LoggingMessageParams{
		Level:  level,
		Logger: logger,
		Data:   data,
	}
	for ss := range srv.Sessions() {
		_ = ss.Log(ctx, params)
	}
}

type claudeChannelParams struct {
	Content string            `json:"content"`
	Meta    map[string]string `json:"meta,omitempty"`
}

func sanitizeClaudeChannelMeta(meta map[string]string) map[string]string {
	if len(meta) == 0 {
		return nil
	}
	out := make(map[string]string, len(meta))
	for k, v := range meta {
		if v == "" || !claudeChannelMetaKeyRe.MatchString(k) {
			continue
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (h *NotificationHub) claudeChannelEligible(srv *mcp.Server) bool {
	if h == nil || srv == nil {
		return false
	}
	forceEnv := os.Getenv("LAP_MCP_CLAUDE_CHANNEL") == "1"
	h.mu.Lock()
	defer h.mu.Unlock()
	for ss := range srv.Sessions() {
		initParams := ss.InitializeParams()
		isReady := h.initialized[ss] || (initParams != nil && initParams.ProtocolVersion >= "2026-07-28")
		if !isReady {
			continue
		}
		if forceEnv {
			return true
		}
		if initParams != nil && initParams.ClientInfo != nil {
			if strings.Contains(strings.ToLower(initParams.ClientInfo.Name), "claude") {
				return true
			}
		}
	}
	return false
}

// NotifyClaudeChannel emits notifications/claude/channel when an initialized Claude MCP
// client is connected (or LAP_MCP_CLAUDE_CHANNEL=1 is explicitly enabled).
func (h *NotificationHub) NotifyClaudeChannel(ctx context.Context, srv *mcp.Server, content string, meta map[string]string) {
	if !h.claudeChannelEligible(srv) {
		return
	}
	rawParams, err := json.Marshal(claudeChannelParams{
		Content: content,
		Meta:    sanitizeClaudeChannelMeta(meta),
	})
	if err != nil {
		return
	}
	notif := &jsonrpc.Request{
		Method: claudeChannelNotificationMethod,
		Params: rawParams,
	}

	h.mu.Lock()
	conns := make([]mcp.Connection, 0, len(h.conns))
	for conn := range h.conns {
		conns = append(conns, conn)
	}
	h.mu.Unlock()

	for _, conn := range conns {
		_ = conn.Write(ctx, notif)
	}
}

// InitWatermarks seeds message and lifecycle event watermarks from current store state
// so historical rows are never replayed when polling begins.
func (h *NotificationHub) InitWatermarks(ctx context.Context, st *store.Store) {
	if h == nil || st == nil {
		return
	}
	msgs, err := st.ListAllUnreadMessages(ctx, 200)
	if err == nil {
		h.mu.Lock()
		for _, m := range msgs {
			h.recordSeenMsgLocked(m.ID)
			if m.CreatedAt > h.msgWatermarkMs {
				h.msgWatermarkMs = m.CreatedAt
			}
		}
		h.mu.Unlock()
	}

	var seq int64
	for {
		batch, err := st.ListLifecycleEvents(ctx, "", seq, 200)
		if err != nil || len(batch) == 0 {
			break
		}
		seq = batch[len(batch)-1].Seq
		if len(batch) < 200 {
			break
		}
	}
	h.mu.Lock()
	if seq > h.evWatermarkSeq {
		h.evWatermarkSeq = seq
	}
	h.mu.Unlock()
}

func (h *NotificationHub) recordSeenMsgLocked(id string) {
	if id == "" {
		return
	}
	if _, exists := h.seenMsgIDs[id]; exists {
		return
	}
	h.seenMsgIDs[id] = struct{}{}
	h.seenMsgOrder = append(h.seenMsgOrder, id)
	for len(h.seenMsgOrder) > maxSeenMessageIDs {
		oldest := h.seenMsgOrder[0]
		h.seenMsgOrder = h.seenMsgOrder[1:]
		delete(h.seenMsgIDs, oldest)
	}
}

func matchesCallerRecipient(ctx context.Context, st *store.Store, callerURI, toURI string) bool {
	if callerURI == "" || toURI == "" {
		return true
	}
	if toURI == callerURI {
		return true
	}
	canonical, aliases := st.SessionIdentityAliases(ctx, callerURI)
	if toURI == canonical {
		return true
	}
	for _, a := range aliases {
		if a == toURI {
			return true
		}
	}
	return false
}

// PollOnce performs a single read-only poll of new unread mailbox messages and lifecycle
// events since the last watermark and dispatches matching MCP notifications.
func (h *NotificationHub) PollOnce(ctx context.Context, srv *mcp.Server, st *store.Store) {
	if h == nil || srv == nil || st == nil {
		return
	}

	// 1. New unread mailbox messages (read-only; never touches delivered_at or acked_at).
	if msgs, err := st.ListAllUnreadMessages(ctx, 100); err == nil && len(msgs) > 0 {
		h.mu.Lock()
		var fresh []store.Message
		for _, m := range msgs {
			if _, seen := h.seenMsgIDs[m.ID]; seen {
				continue
			}
			if h.msgWatermarkMs > 0 && m.CreatedAt < h.msgWatermarkMs {
				continue
			}
			fresh = append(fresh, m)
		}
		sort.Slice(fresh, func(i, j int) bool {
			if fresh[i].CreatedAt != fresh[j].CreatedAt {
				return fresh[i].CreatedAt < fresh[j].CreatedAt
			}
			return fresh[i].ID < fresh[j].ID
		})
		for _, m := range fresh {
			h.recordSeenMsgLocked(m.ID)
			if m.CreatedAt > h.msgWatermarkMs {
				h.msgWatermarkMs = m.CreatedAt
			}
		}
		h.mu.Unlock()

		if len(fresh) > 0 {
			callerURI := engine.InferCallerSessionURIFromEnv(ctx, st, "")
			for _, m := range fresh {
				h.NotifyResourceUpdated(ctx, srv, "lap://inbox/unread")
				if strings.HasPrefix(m.ToURI, "lap://") {
					h.NotifyResourceUpdated(ctx, srv, m.ToURI)
				}
				h.NotifyLog(ctx, srv, "info", "lap.mailbox", map[string]any{
					"event":     "message",
					"messageId": m.ID,
					"fromUri":   m.FromURI,
					"toUri":     m.ToURI,
					"channel":   m.Channel,
					"threadId":  m.ThreadID,
					"createdAt": m.CreatedAt,
				})
				if matchesCallerRecipient(ctx, st, callerURI, m.ToURI) {
					h.NotifyClaudeChannel(ctx, srv, m.Body, map[string]string{
						"source":     "lap",
						"event_kind": "message",
						"message_id": m.ID,
						"from_uri":   m.FromURI,
						"to_uri":     m.ToURI,
						"channel":    m.Channel,
						"thread_id":  m.ThreadID,
					})
				}
				if h.events != nil {
					h.events.DispatchMessage(ctx, st, m)
				}
			}
		}
	}

	// 2. New lifecycle events (read-only).
	h.mu.Lock()
	afterSeq := h.evWatermarkSeq
	h.mu.Unlock()

	if events, err := st.ListLifecycleEvents(ctx, "", afterSeq, 100); err == nil && len(events) > 0 {
		lastSeq := events[len(events)-1].Seq
		h.mu.Lock()
		if lastSeq > h.evWatermarkSeq {
			h.evWatermarkSeq = lastSeq
		}
		h.mu.Unlock()

		for _, ev := range events {
			if strings.HasPrefix(ev.SessionURI, "lap://") {
				h.NotifyResourceUpdated(ctx, srv, ev.SessionURI)
			}
			h.NotifyLog(ctx, srv, "info", "lap.lifecycle", map[string]any{
				"event":      "lifecycle",
				"seq":        ev.Seq,
				"eventId":    ev.EventID,
				"sessionUri": ev.SessionURI,
				"kind":       ev.Kind,
				"status":     ev.Status,
				"endReason":  ev.EndReason,
				"turnId":     ev.TurnID,
				"turnSeq":    ev.TurnSeq,
			})
			if h.events != nil {
				h.events.DispatchLifecycleEvent(ctx, st, ev)
			}
		}
	}
}

// StartPoller starts a background read-only poller that wakes immediately on state.db-notify
// fsnotify events (when available) and falls back to interval ticks.
// The returned stop function cancels the poller and waits for clean goroutine exit.
func (h *NotificationHub) StartPoller(ctx context.Context, srv *mcp.Server, st *store.Store, interval time.Duration) (stop func()) {
	if interval <= 0 {
		interval = defaultNotificationPollInterval
	}
	pollCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		var watcher *fsnotify.Watcher
		var watchEvents <-chan fsnotify.Event
		var watchErrors <-chan error
		if st != nil {
			if sigPath, err := st.EnsureNotifySignalFile(); err == nil && sigPath != "" {
				if w, err := fsnotify.NewWatcher(); err == nil {
					if err := w.Add(sigPath); err == nil {
						watcher = w
						watchEvents = w.Events
						watchErrors = w.Errors
						defer watcher.Close()
					} else {
						_ = w.Close()
					}
				}
			}
		}

		for {
			select {
			case <-pollCtx.Done():
				return
			case <-ticker.C:
				h.PollOnce(pollCtx, srv, st)
			case _, ok := <-watchEvents:
				if !ok {
					watchEvents = nil
					continue
				}
				h.PollOnce(pollCtx, srv, st)
			case _, ok := <-watchErrors:
				if !ok {
					watchErrors = nil
				}
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
}
