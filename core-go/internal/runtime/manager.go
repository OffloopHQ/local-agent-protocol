package runtime

import (
	"context"
	"crypto/sha1"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/substrate"
)

const defaultMaxDepth = 5

// Manager coordinates hosted PeerHosts, remote Peer UDS forwarding, direct driver runs,
// message routing, and legacy/desktop session adoption.
type Manager struct {
	st *store.Store

	mu       sync.RWMutex
	hosts    map[string]*PeerHost
	backends map[string]DriverBackend
}

// NewManager initializes a Manager with the built-in runtime backends.
func NewManager(st *store.Store) *Manager {
	m := &Manager{
		st:       st,
		hosts:    make(map[string]*PeerHost),
		backends: make(map[string]DriverBackend),
	}
	m.RegisterBackend("mock", MockBackend{})
	m.RegisterBackend("codex", CodexBackend{})
	m.RegisterBackend("claude-code", ClaudeBackend{})
	m.RegisterBackend("claude", ClaudeBackend{})
	m.RegisterBackend("opencode", OpenCodeBackend{})
	m.RegisterBackend("antigravity", AntigravityBackend{})
	m.RegisterBackend("agy", AntigravityBackend{})
	m.RegisterBackend("deepseek-harness", DeepSeekHarnessBackend{})
	m.RegisterBackend("dsh", DeepSeekHarnessBackend{})
	m.RegisterBackend("deepseek", DeepSeekHarnessBackend{})
	m.RegisterBackend("acp-generic", ACPBackend{})
	return m
}

func (m *Manager) RegisterBackend(name string, b DriverBackend) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.backends[strings.ToLower(strings.TrimSpace(name))] = b
}

func (m *Manager) getBackend(name string) (DriverBackend, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, ok := m.backends[strings.ToLower(strings.TrimSpace(name))]
	return b, ok
}

func (m *Manager) getHost(uri string) (*PeerHost, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	h, ok := m.hosts[uri]
	return h, ok
}

// StartHostedSession creates a managed PeerHost session, enforcing maxDepth and callStack cycle guards.
func (m *Manager) StartHostedSession(ctx context.Context, req SpawnRequest) (*SpawnResult, error) {
	maxDepth := req.MaxDepth
	if maxDepth <= 0 {
		maxDepth = defaultMaxDepth
	}

	path := strings.TrimSpace(req.Path)
	if path == "" {
		path = strings.TrimSpace(req.Role)
	}
	if path == "" {
		path = strings.TrimSpace(req.Driver)
	}

	if len(req.CallStack) >= maxDepth {
		return nil, &rpc.Error{
			Code:    rpc.ErrMaxDepthExceeded,
			Message: fmt.Sprintf("spawn depth %d reaches maxDepth %d", len(req.CallStack), maxDepth),
		}
	}
	if path != "" {
		for _, frame := range req.CallStack {
			if frame == path {
				return nil, &rpc.Error{
					Code:    rpc.ErrMaxDepthExceeded,
					Message: fmt.Sprintf("callStack cycle detected for %q", path),
				}
			}
		}
	}

	driverName := strings.TrimSpace(req.Driver)
	if driverName == "" {
		return nil, errors.New("driver is required")
	}
	backend, ok := m.getBackend(driverName)
	if !ok {
		return nil, &rpc.Error{
			Code:    rpc.ErrCapabilityUnsupported,
			Message: fmt.Sprintf("unknown driver %q", driverName),
		}
	}

	// Apply per-request model/surface overrides for configurable CLI drivers.
	if strings.TrimSpace(req.Model) != "" || strings.TrimSpace(req.Surface) != "" {
		switch b := backend.(type) {
		case CodexBackend:
			if strings.TrimSpace(req.Model) != "" {
				b.Model = req.Model
			}
			backend = b
		case ClaudeBackend:
			if strings.TrimSpace(req.Model) != "" {
				b.Model = req.Model
			}
			if strings.TrimSpace(req.Surface) != "" {
				b.Surface = req.Surface
			}
			backend = b
		case OpenCodeBackend:
			if strings.TrimSpace(req.Model) != "" {
				b.Model = req.Model
			}
			backend = b
		case AntigravityBackend:
			if strings.TrimSpace(req.Model) != "" {
				b.Model = req.Model
			}
			backend = b
		case DeepSeekHarnessBackend:
			if strings.TrimSpace(req.Model) != "" {
				b.Model = req.Model
			}
			backend = b
		}
	}

	sessionID := newID("sess")
	uri := fmt.Sprintf("lap://%s/%s", backend.Name(), sessionID)
	sub := substrate.Detect()

	sess := &store.Session{
		SessionURI:   uri,
		Driver:       backend.Name(),
		Path:         path,
		Ownership:    "managed",
		Cwd:          req.Cwd,
		SubstrateRef: sub.Active,
		Status:       "idle",
	}
	if surf := strings.ToLower(strings.TrimSpace(req.Surface)); surf != "" {
		if b, mErr := json.Marshal(map[string]any{"surface": surf, "requestedSurface": surf}); mErr == nil {
			sess.CapabilitiesJSON = string(b)
		}
	}

	host, err := NewPeerHost(ctx, m.st, sess, backend, req.EmitOSC7501)
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	m.hosts[uri] = host
	m.mu.Unlock()

	res := &SpawnResult{
		SessionURI:   uri,
		Path:         path,
		Driver:       backend.Name(),
		Ownership:    "managed",
		WorkspaceDir: req.Cwd,
		SocketPath:   host.SocketPath(),
	}

	if strings.TrimSpace(req.Prompt) != "" {
		turnRes, err := host.SendTurn(ctx, TurnRequest{
			SessionURI:   uri,
			Prompt:       req.Prompt,
			OutputSchema: req.OutputSchema,
		})
		if err != nil {
			return res, err
		}
		res.TurnID = turnRes.TurnID
		res.Output = turnRes.Output
		res.StructuredOutput = turnRes.StructuredOutput
	}

	return res, nil
}

// SendTurn routes a turn to an in-process PeerHost, a remote Peer UDS, or direct driver execution.
func (m *Manager) SendTurn(ctx context.Context, req TurnRequest) (*TurnResult, error) {
	if host, ok := m.getHost(req.SessionURI); ok {
		return host.SendTurn(ctx, req)
	}

	sess, err := m.st.GetSession(ctx, req.SessionURI)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, &rpc.Error{Code: rpc.ErrSessionNotFound, Message: fmt.Sprintf("session %q not found", req.SessionURI)}
		}
		return nil, err
	}

	if host, ok := m.getHost(sess.SessionURI); ok {
		return host.SendTurn(ctx, req)
	}

	hadDeadSocket := false
	if sess.SocketPath != "" {
		if isManagedPeerSocketLive(ctx, sess) {
			callCtx := ctx
			if req.Timeout > 0 {
				var cancel context.CancelFunc
				callCtx, cancel = context.WithTimeout(ctx, req.Timeout+time.Second)
				defer cancel()
			}
			raw, err := rpc.CallUnix(callCtx, sess.SocketPath, "turn.send", req)
			if err != nil {
				return nil, err
			}
			var res TurnResult
			if err := json.Unmarshal(raw, &res); err != nil {
				return nil, err
			}
			return &res, nil
		}
		// A probe cut short by the caller's own cancellation proves nothing about the host.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// PeerHost socket is dead/crashed/stopped: clear stale SocketPath so we never
		// repeatedly dial a dead socket, then either resume via native CLI or reject cleanly.
		hadDeadSocket = true
		_ = os.Remove(sess.SocketPath)
		sess.SocketPath = ""
		if sess.Status == "running" || sess.Status == "starting" {
			sess.Status = "crashed"
		}
		sess.UpdatedAt = time.Now().UnixMilli()
		_ = m.st.UpsertSession(ctx, sess)
	}

	if sess.Ownership == "managed" {
		if ok, rErr := canResumeDeadManagedViaDirectTurn(sess, hadDeadSocket); !ok {
			return nil, rErr
		}
	} else if err := validateDirectTurnSupported(sess); err != nil {
		return nil, err
	}

	backend, ok := m.getBackend(sess.Driver)
	if !ok {
		return nil, &rpc.Error{Code: rpc.ErrCapabilityUnsupported, Message: fmt.Sprintf("unsupported driver %q", sess.Driver)}
	}

	isManagedDirect := sess.Ownership == "managed"
	var turnID string
	var nextTurnSeq int64
	if isManagedDirect {
		turnID = newID("turn")
		nextTurnSeq = 1
		if evs, eErr := m.st.ListLifecycleEvents(ctx, sess.SessionURI, 0, 200); eErr == nil {
			for _, ev := range evs {
				if ev.TurnSeq >= nextTurnSeq {
					nextTurnSeq = ev.TurnSeq + 1
				}
			}
		}
		sess.Status = "running"
		sess.SocketPath = ""
		sess.PID = os.Getpid()
		sess.UpdatedAt = time.Now().UnixMilli()
		_ = m.st.UpsertSession(ctx, sess)
		_, _, _ = m.st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
			EventID:    fmt.Sprintf("ev-%s-start", turnID),
			SessionURI: sess.SessionURI,
			TurnID:     turnID,
			TurnSeq:    nextTurnSeq,
			Method:     "event.turn",
			Kind:       "turn_started",
			Status:     "running",
			EndReason:  "turn_running",
			CreatedAt:  time.Now().UnixMilli(),
		})
	}

	prevCaps := sess.CapabilitiesJSON
	res, err := backend.RunTurn(ctx, sess, req.Prompt, req.OutputSchema, nil)
	if sess.CapabilitiesJSON != prevCaps {
		sess.UpdatedAt = time.Now().UnixMilli()
		_ = m.st.UpsertSession(context.Background(), sess)
	}
	if err != nil {
		if isManagedDirect {
			sess.Status = "idle"
			sess.PID = 0
			sess.UpdatedAt = time.Now().UnixMilli()
			_ = m.st.UpsertSession(context.Background(), sess)
			snippet := strings.TrimSpace(err.Error())
			if len(snippet) > 512 {
				snippet = snippet[:512]
			}
			_, _, _ = m.st.AppendLifecycleEvent(context.Background(), &store.LifecycleEvent{
				EventID:       fmt.Sprintf("ev-%s-end", turnID),
				SessionURI:    sess.SessionURI,
				TurnID:        turnID,
				TurnSeq:       nextTurnSeq,
				Method:        "event.turn",
				Kind:          "turn_failed",
				Status:        "failed",
				EndReason:     "turn_error",
				OutputSnippet: snippet,
				CreatedAt:     time.Now().UnixMilli(),
			})
		}
		return res, err
	}
	if res == nil {
		res = &TurnResult{}
	}
	if res.TurnID == "" {
		if turnID != "" {
			res.TurnID = turnID
		} else {
			res.TurnID = newID("turn")
		}
	}
	if res.Status == "" {
		res.Status = "completed"
	}
	if isManagedDirect {
		if strings.TrimSpace(res.Output) != "" {
			if nextSeq, seqErr := m.st.NextTranscriptSeq(context.Background(), sess.SessionURI); seqErr == nil {
				_ = m.st.InsertTranscriptEvent(context.Background(), &store.TranscriptEvent{
					SessionURI:  sess.SessionURI,
					TurnID:      res.TurnID,
					Seq:         nextSeq,
					Role:        "assistant",
					Kind:        "message",
					TextSnippet: res.Output,
					CreatedAt:   time.Now().UnixMilli(),
				})
			}
		}
		sess.Status = "idle"
		sess.PID = 0
		sess.UpdatedAt = time.Now().UnixMilli()
		_ = m.st.UpsertSession(context.Background(), sess)
		snippet := strings.TrimSpace(res.Output)
		if len(snippet) > 512 {
			snippet = snippet[:512]
		}
		_, _, _ = m.st.AppendLifecycleEvent(context.Background(), &store.LifecycleEvent{
			EventID:       fmt.Sprintf("ev-%s-end", res.TurnID),
			SessionURI:    sess.SessionURI,
			TurnID:        res.TurnID,
			TurnSeq:       nextTurnSeq,
			Method:        "event.turn",
			Kind:          "turn_completed",
			Status:        res.Status,
			EndReason:     res.Status,
			OutputSnippet: snippet,
			CreatedAt:     time.Now().UnixMilli(),
		})
	}
	return res, nil
}

// Steer routes a mid-turn steer to a hosted PeerHost, remote Peer UDS, or the owning Codex app-server.
func (m *Manager) Steer(ctx context.Context, req SteerRequest) (*SteerReceipt, error) {
	strategy, err := NormalizeSteerStrategy(req.Strategy)
	if err != nil {
		return nil, err
	}
	req.Strategy = strategy

	if host, ok := m.getHost(req.SessionURI); ok {
		return host.Steer(ctx, req)
	}

	sess, err := m.st.GetSession(ctx, req.SessionURI)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}

	if sess != nil {
		req.SessionURI = sess.SessionURI
		if host, ok := m.getHost(sess.SessionURI); ok {
			return host.Steer(ctx, req)
		}
		if sess.SocketPath != "" {
			raw, err := rpc.CallUnix(ctx, sess.SocketPath, "turn.steer", req)
			if err != nil {
				return nil, err
			}
			var receipt SteerReceipt
			if err := json.Unmarshal(raw, &receipt); err != nil {
				return nil, err
			}
			return &receipt, nil
		}
	}

	driverName, threadID := ParseSessionURI(req.SessionURI)
	if sess != nil && sess.Driver != "" {
		driverName = sess.Driver
	}

	if driverName == "codex" && threadID != "" && strategy == "inject" {
		r, err := steerCodex(ctx, threadID, req.ExpectedTurnID, req.Message)
		if errors.Is(err, errCodexIdle) {
			return nil, &rpc.Error{Code: rpc.ErrTurnMismatchOrEnded, Message: err.Error()}
		}
		if err != nil && r == nil {
			var e *rpc.Error
			if !errors.As(err, &e) {
				return nil, &rpc.Error{Code: rpc.ErrCapabilityUnsupported, Message: err.Error()}
			}
		}
		return r, err
	}
	if driverName == "codex" && threadID != "" && strategy == "queue_next" {
		if err := CodexQueue(ctx, threadID, req.Message, false); err != nil {
			return nil, err
		}
		return &SteerReceipt{
			TurnID:            req.ExpectedTurnID,
			DeliveryStatus:    "queued_for_next_turn",
			EffectiveStrategy: "queue_next",
		}, nil
	}

	if (driverName == "claude-code" || driverName == "claude") && threadID != "" && (strategy == "inject" || strategy == "queue_next") {
		if sess != nil && (sess.Status == "running" || sess.Status == "starting") && IsClaudePeerPushAvailable(sess, threadID) {
			if _, sErr := ClaudePeerSend(ctx, sess, threadID, req.Message); sErr == nil {
				eff := "queue_next"
				status := "queued_for_next_turn"
				if strategy == "inject" {
					eff = "inject"
					status = "accepted_in_turn"
				}
				return &SteerReceipt{
					TurnID:            req.ExpectedTurnID,
					DeliveryStatus:    status,
					EffectiveStrategy: eff,
				}, nil
			}
		}
	}

	if sess == nil {
		return nil, &rpc.Error{Code: rpc.ErrSessionNotFound, Message: fmt.Sprintf("session %q not found", req.SessionURI)}
	}
	return nil, &rpc.Error{
		Code:    rpc.ErrCapabilityUnsupported,
		Message: fmt.Sprintf("session %q (driver %s) does not expose a live peer socket for steering", sess.SessionURI, driverName),
	}
}

// Interrupt cancels the active turn on a local or remote hosted peer.
func (m *Manager) Interrupt(ctx context.Context, sessionURI, turnID string) error {
	if host, ok := m.getHost(sessionURI); ok {
		return host.Interrupt(ctx, turnID)
	}
	sess, err := m.st.GetSession(ctx, sessionURI)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return &rpc.Error{Code: rpc.ErrSessionNotFound, Message: fmt.Sprintf("session %q not found", sessionURI)}
		}
		return err
	}
	if host, ok := m.getHost(sess.SessionURI); ok {
		return host.Interrupt(ctx, turnID)
	}
	if sess.SocketPath == "" {
		return &rpc.Error{Code: rpc.ErrCapabilityUnsupported, Message: fmt.Sprintf("session %q has no active peer socket", sess.SessionURI)}
	}
	_, err = rpc.CallUnix(ctx, sess.SocketPath, "turn.interrupt", map[string]any{"turnId": turnID})
	return err
}

// Stop stops a local or remote hosted peer session.
func (m *Manager) Stop(ctx context.Context, sessionURI string) error {
	if host, ok := m.getHost(sessionURI); ok {
		err := host.Stop(ctx)
		m.mu.Lock()
		delete(m.hosts, sessionURI)
		m.mu.Unlock()
		return err
	}
	sess, err := m.st.GetSession(ctx, sessionURI)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return &rpc.Error{Code: rpc.ErrSessionNotFound, Message: fmt.Sprintf("session %q not found", sessionURI)}
		}
		return err
	}
	if host, ok := m.getHost(sess.SessionURI); ok {
		err := host.Stop(ctx)
		m.mu.Lock()
		delete(m.hosts, sess.SessionURI)
		m.mu.Unlock()
		return err
	}
	if sess.SocketPath == "" {
		sess.Status = "stopped"
		sess.UpdatedAt = time.Now().UnixMilli()
		return m.st.UpsertSession(ctx, sess)
	}
	_, err = rpc.CallUnix(ctx, sess.SocketPath, "session.stop", nil)
	return err
}

// RouteMessage delivers a message via Peer UDS (pushed_live), Antigravity App Sidecar
// (antigravity_sidecar_push when user-enabled), Codex turn/steer with queue fallback,
// or falls back honestly to persisting in SQLite state.db (queued_mailbox).
func (m *Manager) RouteMessage(ctx context.Context, req RouteMessageRequest) (*RouteMessageResult, error) {
	if strings.TrimSpace(req.Body) == "" {
		return nil, &rpc.Error{Code: errInvalidParams, Message: "message body is required"}
	}
	delivery, err := NormalizeMessageDelivery(req.Delivery)
	if err != nil {
		return nil, err
	}
	req.Delivery = delivery

	if req.FromURI == "" {
		req.FromURI = "lap://local/caller"
	}

	// Look up target session in store to resolve canonical URI, driver, surface, and Peer UDS.
	var sess *store.Session
	if req.ToURI != "" {
		if found, err := m.st.GetSession(ctx, req.ToURI); err == nil {
			sess = found
			req.ToURI = sess.SessionURI
		}
	}

	// Deterministic idempotency key: if a prior send with the same (fromUri, toUri, idempotencyKey)
	// already exists in durable SQLite storage, return its truthful delivery/read state without re-pushing.
	msgID := strings.TrimSpace(req.MessageID)
	if idem := strings.TrimSpace(req.IdempotencyKey); idem != "" {
		sum := sha1.Sum([]byte(req.FromURI + "|" + req.ToURI + "|" + idem))
		msgID = "msg-idem-" + hex.EncodeToString(sum[:8])
		req.MessageID = msgID
		if existing, lErr := m.st.ListMessages(ctx, req.ToURI, true, msgID, 1); lErr == nil && len(existing) == 1 {
			m0 := existing[0]
			if m0.SteeredTurnID != "" || m0.CodexQueued {
				return codexReceipt(m0, true), nil
			}
			actual := "queued_mailbox"
			if m0.DeliveredAt != nil {
				actual = "pushed_live"
				if sess != nil {
					sSum := store.SummarizeSession(*sess)
					switch sSum.WakeupCapability {
					case "antigravity_sidecar_push":
						actual = "antigravity_sidecar_push"
					case "claude_peer_push":
						actual = "claude_peer_push"
					case "codex_queue_resume":
						actual = "codex_queue_resume"
					}
				}
			}
			return &RouteMessageResult{
				MessageID:       m0.ID,
				DeliveryActual:  actual,
				WakeupTriggered: m0.DeliveredAt != nil,
				RecipientRead:   m0.AckedAt != nil,
				Deduplicated:    true,
			}, nil
		}
	}
	if msgID == "" {
		msgID = newID("msg")
		req.MessageID = msgID
	}

	var deliveryWarn string
	driverName, threadID := ParseSessionURI(req.ToURI)
	if sess != nil && sess.Driver != "" {
		driverName = sess.Driver
	}

	if req.Delivery != "queue" {
		// 1. In-process hosted PeerHost.
		if host, ok := m.getHost(req.ToURI); ok {
			res, hErr := host.PushMessage(ctx, req)
			if hErr == nil && res != nil {
				res.WakeupTriggered = res.DeliveryActual == "pushed_live"
				res.RecipientRead = false
				return res, nil
			}
		}

		// 2. Remote Peer UDS (.sock).
		if sess != nil && sess.SocketPath != "" {
			raw, err := rpc.CallUnix(ctx, sess.SocketPath, "message.push", req)
			if err == nil {
				var res RouteMessageResult
				if json.Unmarshal(raw, &res) == nil && res.MessageID != "" {
					if res.DeliveryActual == "" {
						res.DeliveryActual = "pushed_live"
					}
					res.WakeupTriggered = res.DeliveryActual == "pushed_live"
					res.RecipientRead = false
					return &res, nil
				}
			}
		}

		// 3. Opt-in Antigravity App Sidecar Bridge (`agentapi send-message <conversationId> <prompt>`).
		// Only applies to Antigravity App (`surface == "app"`), never IDE (`surface == "ide"`).
		if (driverName == "antigravity" || driverName == "agy") && threadID != "" &&
			sess != nil && antigravitySurface(sess) == "app" && IsAntigravitySidecarAlive(ctx) {
			formatted := fmt.Sprintf("[LAP Peer Message %s from %s]\n%s\n\n(After handling, acknowledge via agent_send({sessionUri: %q, mode: \"ack\", messageIds: [%q]}))",
				msgID, req.FromURI, req.Body, req.ToURI, msgID)
			if err := CallAntigravitySidecarSend(ctx, threadID, formatted); err == nil {
				now := time.Now().UnixMilli()
				_, _ = m.st.SendMessageIdempotent(ctx, &store.Message{
					ID:          msgID,
					FromURI:     req.FromURI,
					ToURI:       req.ToURI,
					Channel:     req.Channel,
					Body:        req.Body,
					DeliveredAt: &now,
					CreatedAt:   now,
				})
				return &RouteMessageResult{
					MessageID:       msgID,
					DeliveryActual:  "antigravity_sidecar_push",
					WakeupTriggered: true,
					RecipientRead:   false,
				}, nil
			} else {
				deliveryWarn = err.Error()
			}
		}

		// 4. Prefer the current Codex turn for both peer and watch messages.
		if driverName == "codex" && threadID != "" && (req.Delivery == "push" || shouldAutoNegotiateCodexPush() || len(codexControlPaths()) > 0) {
			return DeliverCodexMessage(ctx, m.st, sess, threadID, &store.Message{ID: msgID, FromURI: req.FromURI, ToURI: req.ToURI, Channel: req.Channel, Body: req.Body})
		}

		// 4.5. Live Claude Desktop Code Tab & Claude Code CLI cross-session peer delivery via official `claude mcp serve` (`SendMessage`).
		if (driverName == "claude-code" || driverName == "claude") && threadID != "" && IsClaudePeerPushAvailable(sess, threadID) {
			return DeliverClaudePeerMessage(ctx, m.st, sess, threadID, &store.Message{
				ID:        msgID,
				FromURI:   req.FromURI,
				ToURI:     req.ToURI,
				Channel:   req.Channel,
				Body:      req.Body,
				CreatedAt: time.Now().UnixMilli(),
			})
		}
	}

	// 5. Fallback: durable SQLite mailbox (queued_mailbox; never claims woken or read!).
	msg := &store.Message{
		ID:        msgID,
		FromURI:   req.FromURI,
		ToURI:     req.ToURI,
		Channel:   req.Channel,
		Body:      req.Body,
		CreatedAt: time.Now().UnixMilli(),
	}
	if _, err := m.st.SendMessageIdempotent(ctx, msg); err != nil {
		return nil, err
	}
	return &RouteMessageResult{
		MessageID:       msgID,
		DeliveryActual:  "queued_mailbox",
		WakeupTriggered: false,
		RecipientRead:   false,
		DeliveryWarning: deliveryWarn,
		RecoveryHint:    buildDeliveryRecoveryHint(driverName, sess, req.ToURI),
	}, nil
}

func shouldAutoNegotiateCodexPush() bool {
	if strings.TrimSpace(os.Getenv("LAP_CODEX_BIN")) != "" || strings.TrimSpace(os.Getenv("CODEX_HOME")) != "" {
		return true
	}
	// In isolated test environments setting LAP_HOME without LAP_CODEX_BIN/CODEX_HOME, avoid
	// shelling out to the developer's host codex CLI.
	if strings.TrimSpace(os.Getenv("LAP_HOME")) != "" {
		return false
	}
	return ResolveCodexBinary() != ""
}

func buildDeliveryRecoveryHint(driverName string, sess *store.Session, targetURI string) string {
	drv := strings.ToLower(strings.TrimSpace(driverName))
	surf := ""
	if sess != nil {
		surf = strings.ToLower(strings.TrimSpace(store.SummarizeSession(*sess).Surface))
	}
	switch drv {
	case "antigravity", "agy":
		if surf == "ide" {
			return "Antigravity IDE does not support Sidecars and cannot be woken externally from idle. Run `agents setup --antigravity` for hooks.json next-turn/pre-stop injection, or use `session_read(view='handoff')` + `agent_spawn(driver='antigravity')` for a live-push managed CLI session."
		}
		if surf == "app" {
			return "Antigravity App message queued in LAP mailbox. For idle App wakeup, run `agents setup --antigravity` and enable 'LAP Peer Wakeup Bridge' once in Antigravity App -> Automations/Sidecars (run `agents doctor` to verify readiness)."
		}
		return "Message queued in LAP mailbox. For Antigravity CLI, send a turn directly via `agent_send(mode='turn')` or inspect via `session_read(view='inbox')`."
	case "codex":
		return "Codex message queued in LAP mailbox. Ensure `codex` CLI is on PATH for automatic `codex queue --resume` wakeup, or send a turn via `agent_send(mode='turn')`."
	case "claude-code", "claude":
		return "Claude Code message queued in LAP mailbox. Set `\"crossSessionInbound\": \"accept\"` in `~/.claude/settings.json` for instant live wakeup of open Claude Desktop & CLI sessions, run `agents setup --claude` for SessionStart/UserPromptSubmit/PreToolUse/Stop hook injection, or use `agent_send(mode='turn')`."
	case "opencode", "gemini-cli", "gemini":
		return fmt.Sprintf("Message queued in LAP mailbox for %s. Observed sessions cannot be woken from idle; use `agent_send(mode='turn')` or spawn a managed PeerHost session (`agents spawn --driver %s --bg`) for live `.sock` push.", targetURI, drv)
	case "grok-bot":
		return "Grok Bot sessions are observed-only (remote box + desktop client replica) and cannot be woken externally; Grok Bot can invoke `agents` CLI via its local-exec-daemon to read inbox or coordinate peers."
	case "deepseek-harness", "dsh", "deepseek":
		return fmt.Sprintf("Message queued in LAP mailbox for %s. Observed DeepSeek Harness sessions cannot be woken from idle; use `agent_send(mode='turn')` (headless `--session-id` resume) or spawn a managed PeerHost session (`agents spawn --driver deepseek-harness --bg`) for live `.sock` push.", targetURI)
	default:
		return "Message queued in durable LAP mailbox; recipient can read via `session_read(view='inbox')` and acknowledge via `agent_send(mode='ack')`."
	}
}

// LatestOutput returns the last assistant output captured by an in-process PeerHost if present.
func (m *Manager) LatestOutput(sessionURI string) string {
	if host, ok := m.getHost(sessionURI); ok {
		return host.LastOutput()
	}
	return ""
}

// ActiveTurnID returns the active turn ID for an in-process PeerHost if running.
func (m *Manager) ActiveTurnID(sessionURI string) string {
	if host, ok := m.getHost(sessionURI); ok {
		return host.ActiveTurnID()
	}
	return ""
}

// Adopt dispatches session adoption to the driver owning req.SessionURI.
func (m *Manager) Adopt(ctx context.Context, req AdoptRequest) (*AdoptResult, error) {
	onConflict, err := NormalizeOnConflict(req.OnConflict)
	if err != nil {
		return nil, err
	}
	req.OnConflict = onConflict

	driverName, _ := ParseSessionURI(req.SessionURI)
	var sess *store.Session
	if found, err := m.st.GetSession(ctx, req.SessionURI); err == nil && found != nil {
		sess = found
		if driverName == "" {
			driverName = sess.Driver
		}
		req.SessionURI = sess.SessionURI
	}

	// Honor onConflict == "error" when the target session is currently active.
	if strings.EqualFold(strings.TrimSpace(req.OnConflict), "error") {
		if host, ok := m.getHost(req.SessionURI); ok && host.ActiveTurnID() != "" {
			return nil, &rpc.Error{
				Code:    rpc.ErrActiveWriterConflict,
				Message: fmt.Sprintf("session %q has an active writer (onConflict=error)", req.SessionURI),
			}
		}
		if sess != nil && (sess.Status == "running" || sess.Status == "starting") {
			return nil, &rpc.Error{
				Code:    rpc.ErrActiveWriterConflict,
				Message: fmt.Sprintf("session %q is currently %s (onConflict=error)", req.SessionURI, sess.Status),
			}
		}
	}

	if sess != nil {
		if err := validateDirectTurnSupported(sess); err != nil {
			return nil, err
		}
	} else if strings.EqualFold(driverName, "antigravity") || strings.EqualFold(driverName, "agy") {
		_, convID := ParseSessionURI(req.SessionURI)
		if diskSurf := detectAntigravitySurfaceOnDisk(convID); diskSurf == "app" || diskSurf == "ide" {
			return nil, antigravitySurfaceUnsupportedError(req.SessionURI, diskSurf)
		}
	}

	switch strings.ToLower(driverName) {
	case "codex":
		return CodexAdopt(ctx, req)
	case "claude-code", "claude":
		return ClaudeAdopt(ctx, req)
	case "opencode":
		return OpenCodeAdopt(ctx, req)
	case "antigravity", "agy":
		nativeConvID := antigravityNativeConversationID(sess)
		return antigravityAdoptWithConvID(ctx, req, nativeConvID)
	case "deepseek-harness", "dsh", "deepseek":
		return DeepSeekHarnessAdopt(ctx, req)
	default:
		return nil, &rpc.Error{
			Code:    rpc.ErrCapabilityUnsupported,
			Message: fmt.Sprintf("adopt is not supported for driver %q", driverName),
		}
	}
}

// ValidateSendTurn checks upfront whether sessionURI supports direct turn execution
// (rejecting observed Antigravity App/IDE and Claude Cowork GUI sessions before spawning
// background workers or creating auto-subscriptions).
func (m *Manager) ValidateSendTurn(ctx context.Context, sessionURI string) error {
	if host, ok := m.getHost(sessionURI); ok && host != nil {
		return nil
	}
	sess, err := m.st.GetSession(ctx, sessionURI)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			drv, convID := ParseSessionURI(sessionURI)
			if strings.EqualFold(drv, "antigravity") || strings.EqualFold(drv, "agy") {
				if diskSurf := detectAntigravitySurfaceOnDisk(convID); diskSurf == "app" || diskSurf == "ide" {
					return antigravitySurfaceUnsupportedError(sessionURI, diskSurf)
				}
			}
			return &rpc.Error{Code: rpc.ErrSessionNotFound, Message: fmt.Sprintf("session %q not found", sessionURI)}
		}
		return err
	}
	if _, ok := m.getHost(sess.SessionURI); ok {
		return nil
	}
	if sess.Ownership == "managed" || strings.TrimSpace(sess.SocketPath) != "" {
		if isManagedPeerSocketLive(ctx, sess) {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		hadDeadSocket := sess.SocketPath != ""
		if hadDeadSocket {
			_ = os.Remove(sess.SocketPath)
			sess.SocketPath = ""
			if sess.Status == "running" || sess.Status == "starting" {
				sess.Status = "crashed"
			}
			sess.UpdatedAt = time.Now().UnixMilli()
			_ = m.st.UpsertSession(ctx, sess)
		}
		if ok, rErr := canResumeDeadManagedViaDirectTurn(sess, hadDeadSocket); !ok {
			return rErr
		}
		return nil
	}
	return validateDirectTurnSupported(sess)
}

func isManagedPeerSocketLive(ctx context.Context, sess *store.Session) bool {
	if sess == nil || strings.TrimSpace(sess.SocketPath) == "" {
		return false
	}
	if sess.Status == "crashed" || sess.Status == "stopped" {
		return false
	}
	if sess.PID > 0 && !store.IsPIDAlive(sess.PID) {
		return false
	}
	if _, err := os.Stat(sess.SocketPath); err != nil {
		return false
	}
	probeCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	_, err := rpc.CallUnix(probeCtx, sess.SocketPath, "status.get", nil)
	if err == nil {
		return true
	}
	// A loaded host can miss the 150 ms status.get round trip; with its PID alive that is busy, not gone.
	return sess.PID > 0 && ctx.Err() == nil && store.ProbeTimedOut(err, probeCtx.Err() != nil)
}

func canResumeDeadManagedViaDirectTurn(sess *store.Session, hadDeadSocket bool) (bool, error) {
	if sess == nil {
		return false, &rpc.Error{Code: rpc.ErrSessionNotFound, Message: "session not found"}
	}
	s := *sess
	s.SocketPath = ""
	if err := validateDirectTurnSupported(&s); err != nil {
		return false, err
	}
	switch strings.ToLower(strings.TrimSpace(s.Driver)) {
	case "antigravity", "agy":
		if id := antigravityNativeConversationID(&s); id != "" && antigravitySurface(&s) != "app" && antigravitySurface(&s) != "ide" {
			return true, nil
		}
	case "codex":
		if codexNativeThreadID(&s) != "" {
			return true, nil
		}
	case "claude-code", "claude":
		if claudeNativeSessionID(&s) != "" {
			return true, nil
		}
	case "opencode":
		if openCodeNativeSessionID(&s) != "" {
			return true, nil
		}
	case "deepseek-harness", "dsh", "deepseek":
		if deepSeekHarnessNativeSessionID(&s) != "" {
			return true, nil
		}
	case "mock":
		// Cleanly stopped one-shot mock sessions (used by SDK multi-turn `agents run --session`)
		// can continue directly; crashed or dead-socket mock PeerHosts are rejected upfront.
		if !hadDeadSocket && s.Status != "crashed" {
			return true, nil
		}
	}
	return false, &rpc.Error{
		Code: rpc.ErrSessionNotFound,
		Message: fmt.Sprintf("managed session %q PeerHost is %s and has no resumable native CLI session; recoveryHint: spawn a new session in %q or run `agents handoff %s`",
			sess.SessionURI, sess.Status, sess.Cwd, sess.SessionURI),
	}
}

// SessionDone returns a channel that closes when the in-process hosted PeerHost stops.
// If the session is not hosted in this Manager, returns an already-closed channel.
func (m *Manager) SessionDone(sessionURI string) <-chan struct{} {
	m.mu.Lock()
	h := m.hosts[sessionURI]
	m.mu.Unlock()
	if h == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return h.Done()
}

// WaitForActiveTurn waits event-driven on the hosted PeerHost until an active turn starts,
// the host stops, ctx cancels, or timeout elapses.
func (m *Manager) WaitForActiveTurn(ctx context.Context, sessionURI string, timeout time.Duration) string {
	m.mu.Lock()
	h := m.hosts[sessionURI]
	m.mu.Unlock()
	if h == nil {
		return ""
	}
	deadline := time.Now().Add(timeout)
	info := h.StatusInfo()
	for info.ActiveTurnID == "" && info.Status != "stopped" {
		rem := time.Until(deadline)
		if rem <= 0 || ctx.Err() != nil {
			break
		}
		info = h.WaitForStateChange(ctx, info.StateVersion, rem)
	}
	return info.ActiveTurnID
}

// CloseAll stops all in-process hosted peers and cached peer bridges cleanly.
func (m *Manager) CloseAll(ctx context.Context) {
	m.mu.Lock()
	hosts := make([]*PeerHost, 0, len(m.hosts))
	for _, h := range m.hosts {
		hosts = append(hosts, h)
	}
	m.hosts = make(map[string]*PeerHost)
	m.mu.Unlock()

	for _, h := range hosts {
		_ = h.Stop(ctx)
	}
	CloseAllClaudeStreamSessions()
	CloseClaudePeerBridges()
}

func validateDirectTurnSupported(sess *store.Session) error {
	if sess == nil || sess.SocketPath != "" {
		return nil
	}
	driver := strings.ToLower(strings.TrimSpace(sess.Driver))
	if driver == "claude-cowork" {
		return &rpc.Error{
			Code:    rpc.ErrCapabilityUnsupported,
			Message: fmt.Sprintf("session %q is an observed Claude Cowork desktop session and does not support headless turn execution; use agent_send(mode='message') to queue a mailbox message or session_handoff + agent_spawn", sess.SessionURI),
		}
	}
	if driver == "grok-bot" {
		return &rpc.Error{
			Code:    rpc.ErrCapabilityUnsupported,
			Message: fmt.Sprintf("session %q is an observed Grok Bot desktop session and does not support headless turn execution; use agent_send(mode='message') to queue a mailbox message or session_handoff + agent_spawn (Grok Bot agents can call `agents` CLI via local-exec-daemon)", sess.SessionURI),
		}
	}
	if driver == "antigravity" || driver == "agy" {
		surface := antigravitySurface(sess)
		nativeID := antigravityNativeConversationID(sess)
		if surface == "" && nativeID == "" {
			_, convID := ParseSessionURI(sess.SessionURI)
			surface = detectAntigravitySurfaceOnDisk(convID)
		}
		if (surface == "app" || surface == "ide") && nativeID == "" {
			return antigravitySurfaceUnsupportedError(sess.SessionURI, surface)
		}
	}
	return nil
}
