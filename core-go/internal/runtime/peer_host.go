package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/osc7501"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// PeerHost hosts a managed LAP session on a peer-owned Unix Domain Socket (0600),
// tracks optimistic-locked active turn state, and serves Peer JSON-RPC methods.
type PeerHost struct {
	st          *store.Store
	backend     DriverBackend
	emitOSC7501 bool
	stderr      io.Writer

	mu           sync.Mutex
	session      store.Session
	listener     net.Listener
	socketPath   string
	activeTurnID string
	steerCh      chan string
	cancelTurn   context.CancelFunc
	stopped      bool
}

// NewPeerHost creates and starts a PeerHost listening on paths.SocketPath(sessionID).
func NewPeerHost(ctx context.Context, st *store.Store, sess *store.Session, backend DriverBackend, emitOSC7501 bool) (*PeerHost, error) {
	if st == nil {
		return nil, errors.New("store is required")
	}
	if sess == nil || sess.SessionURI == "" {
		return nil, errors.New("session with non-empty SessionURI is required")
	}
	if backend == nil {
		return nil, errors.New("driver backend is required")
	}

	_, sessionID := ParseSessionURI(sess.SessionURI)
	if sessionID == "" {
		sessionID = sess.SessionURI
	}
	sockPath := paths.SocketPath(sessionID)

	h := &PeerHost{
		st:          st,
		backend:     backend,
		emitOSC7501: emitOSC7501,
		stderr:      os.Stderr,
		session:     *sess,
		socketPath:  sockPath,
	}

	ln, err := rpc.ListenUnix(sockPath, h.handleRPC)
	if err != nil {
		return nil, fmt.Errorf("listen peer socket %s: %w", sockPath, err)
	}
	h.listener = ln

	now := time.Now().UnixMilli()
	h.session.Ownership = "managed"
	if h.session.Driver == "" {
		h.session.Driver = backend.Name()
	}
	h.session.PID = os.Getpid()
	if h.session.ProcStartMs == 0 {
		h.session.ProcStartMs = now
	}
	h.session.SocketPath = sockPath
	if h.session.Status == "" || h.session.Status == "starting" {
		h.session.Status = "idle"
	}
	h.session.UpdatedAt = now

	if err := st.UpsertSession(ctx, &h.session); err != nil {
		_ = ln.Close()
		_ = os.Remove(sockPath)
		return nil, fmt.Errorf("upsert managed session: %w", err)
	}

	h.emitStatus("idle", "session ready")
	return h, nil
}

// SetStderr overrides the OSC 7501 output writer (primarily for testing).
func (h *PeerHost) SetStderr(w io.Writer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if w != nil {
		h.stderr = w
	}
}

func (h *PeerHost) SocketPath() string {
	return h.socketPath
}

func (h *PeerHost) Session() store.Session {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.session
}

func (h *PeerHost) ActiveTurnID() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.activeTurnID
}

func (h *PeerHost) emitStatus(state, msg string) {
	if !h.emitOSC7501 {
		return
	}
	h.mu.Lock()
	w := h.stderr
	id := h.session.SessionURI
	driver := h.session.Driver
	h.mu.Unlock()
	if w == nil {
		return
	}
	_, safeID := ParseSessionURI(id)
	if safeID == "" {
		safeID = id
	}
	safeID = strings.ReplaceAll(safeID, ":", "_")
	seq := osc7501.Encode(osc7501.Status{
		State:   state,
		App:     "lap-" + driver,
		ID:      safeID,
		Message: msg,
	})
	_, _ = io.WriteString(w, seq+"\n")
}

// SendTurn executes a single turn on the hosted backend with single-active-writer protection.
func (h *PeerHost) SendTurn(ctx context.Context, req TurnRequest) (*TurnResult, error) {
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return nil, &rpc.Error{Code: rpc.ErrSessionNotFound, Message: "peer host is stopped"}
	}
	if h.activeTurnID != "" {
		h.mu.Unlock()
		return nil, &rpc.Error{Code: rpc.ErrActiveWriterConflict, Message: "session already has an active turn"}
	}

	turnID := newID("turn")
	steerCh := make(chan string, 16)
	var turnCtx context.Context
	var cancel context.CancelFunc
	if req.Timeout > 0 {
		turnCtx, cancel = context.WithTimeout(ctx, req.Timeout)
	} else {
		turnCtx, cancel = context.WithCancel(ctx)
	}

	h.activeTurnID = turnID
	h.steerCh = steerCh
	h.cancelTurn = cancel
	h.session.Status = "running"
	h.session.UpdatedAt = time.Now().UnixMilli()
	sessCopy := h.session
	h.mu.Unlock()

	_ = h.st.UpsertSession(ctx, &sessCopy)
	h.emitStatus("working", "turn "+turnID)

	defer func() {
		cancel()
		h.mu.Lock()
		h.activeTurnID = ""
		h.steerCh = nil
		h.cancelTurn = nil
		if sessCopy.CapabilitiesJSON != "" && sessCopy.CapabilitiesJSON != h.session.CapabilitiesJSON {
			h.session.CapabilitiesJSON = sessCopy.CapabilitiesJSON
		}
		if !h.stopped {
			h.session.Status = "idle"
			h.session.UpdatedAt = time.Now().UnixMilli()
			idleCopy := h.session
			h.mu.Unlock()
			_ = h.st.UpsertSession(context.Background(), &idleCopy)
			h.emitStatus("idle", "turn finished")
		} else {
			h.mu.Unlock()
		}
	}()

	res, err := h.backend.RunTurn(turnCtx, &sessCopy, req.Prompt, req.OutputSchema, steerCh)
	if res == nil {
		res = &TurnResult{}
	}
	if res.TurnID == "" {
		res.TurnID = turnID
	}
	if err != nil {
		if res.Status == "" {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				res.Status = "interrupted"
			} else {
				res.Status = "failed"
			}
		}
		return res, err
	}
	if res.Status == "" {
		res.Status = "completed"
	}
	return res, nil
}

// Steer performs optimistic-locked mid-turn steering against expectedTurnId.
func (h *PeerHost) Steer(_ context.Context, req SteerRequest) (*SteerReceipt, error) {
	strategy := req.Strategy
	if strategy == "" {
		strategy = "in_turn"
	}

	h.mu.Lock()
	active := h.activeTurnID
	ch := h.steerCh
	h.mu.Unlock()

	if active == "" || (req.ExpectedTurnID != "" && req.ExpectedTurnID != active) {
		return &SteerReceipt{
			TurnID:            req.ExpectedTurnID,
			DeliveryStatus:    "rejected_turn_ended",
			EffectiveStrategy: strategy,
		}, nil
	}

	if !supportsInTurnSteer(h.backend) || ch == nil {
		return &SteerReceipt{
			TurnID:            active,
			DeliveryStatus:    "unsupported",
			EffectiveStrategy: strategy,
		}, &rpc.Error{Code: rpc.ErrCapabilityUnsupported, Message: fmt.Sprintf("driver %s does not support in-turn steering", h.backend.Name())}
	}

	select {
	case ch <- req.Message:
		return &SteerReceipt{
			TurnID:            active,
			DeliveryStatus:    "accepted_in_turn",
			EffectiveStrategy: "in_turn",
		}, nil
	case <-time.After(200 * time.Millisecond):
		return &SteerReceipt{
			TurnID:            active,
			DeliveryStatus:    "rejected_turn_ended",
			EffectiveStrategy: strategy,
		}, nil
	}
}

// Interrupt cancels the currently active turn if it matches turnID (or any active turn when turnID is empty).
func (h *PeerHost) Interrupt(_ context.Context, turnID string) error {
	h.mu.Lock()
	active := h.activeTurnID
	cancel := h.cancelTurn
	h.mu.Unlock()

	if active == "" {
		if turnID != "" {
			return &rpc.Error{Code: rpc.ErrTurnMismatchOrEnded, Message: "no active turn to interrupt"}
		}
		return nil
	}
	if turnID != "" && turnID != active {
		return &rpc.Error{Code: rpc.ErrTurnMismatchOrEnded, Message: fmt.Sprintf("expected turn %q does not match active turn %q", turnID, active)}
	}
	if cancel != nil {
		cancel()
	}
	return nil
}

// PushMessage persists an incoming peer message to store and marks it delivered immediately.
func (h *PeerHost) PushMessage(ctx context.Context, req RouteMessageRequest) (*RouteMessageResult, error) {
	now := time.Now().UnixMilli()
	msgID := newID("msg")

	h.mu.Lock()
	toURI := req.ToURI
	if toURI == "" {
		toURI = h.session.SessionURI
	}
	h.mu.Unlock()

	fromURI := req.FromURI
	if fromURI == "" {
		fromURI = "lap://local/peer"
	}

	msg := &store.Message{
		ID:          msgID,
		FromURI:     fromURI,
		ToURI:       toURI,
		Channel:     req.Channel,
		Body:        req.Body,
		DeliveredAt: &now,
		CreatedAt:   now,
	}
	if err := h.st.SendMessage(ctx, msg); err != nil {
		return nil, err
	}
	return &RouteMessageResult{
		MessageID:      msgID,
		DeliveryActual: "pushed_live",
	}, nil
}

// Status returns a live status snapshot for the hosted session.
func (h *PeerHost) Status() map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	return map[string]any{
		"sessionUri":   h.session.SessionURI,
		"driver":       h.session.Driver,
		"ownership":    h.session.Ownership,
		"status":       h.session.Status,
		"activeTurnId": h.activeTurnID,
		"pid":          h.session.PID,
		"socketPath":   h.socketPath,
	}
}

// Stop shuts down the PeerHost listener, cancels any active turn, removes the socket, and marks the session stopped.
func (h *PeerHost) Stop(ctx context.Context) error {
	h.mu.Lock()
	if h.stopped {
		h.mu.Unlock()
		return nil
	}
	h.stopped = true
	cancel := h.cancelTurn
	ln := h.listener
	sock := h.socketPath
	h.session.Status = "stopped"
	h.session.SocketPath = ""
	h.session.UpdatedAt = time.Now().UnixMilli()
	sessCopy := h.session
	h.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	if sock != "" {
		_ = os.Remove(sock)
	}
	h.emitStatus("done", "session stopped")
	if cur, err := h.st.GetSession(ctx, sessCopy.SessionURI); err == nil && cur != nil && cur.CapabilitiesJSON != "" {
		sessCopy.CapabilitiesJSON = cur.CapabilitiesJSON
	}
	return h.st.UpsertSession(ctx, &sessCopy)
}

func (h *PeerHost) handleRPC(ctx context.Context, req rpc.Request) (any, *rpc.Error) {
	switch req.Method {
	case "turn.send":
		var params TurnRequest
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &params); err != nil {
				return nil, &rpc.Error{Code: -32602, Message: "invalid params: " + err.Error()}
			}
		}
		res, err := h.SendTurn(ctx, params)
		if err != nil {
			return nil, toRPCError(err)
		}
		return res, nil

	case "turn.steer":
		var params SteerRequest
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &params); err != nil {
				return nil, &rpc.Error{Code: -32602, Message: "invalid params: " + err.Error()}
			}
		}
		receipt, err := h.Steer(ctx, params)
		if err != nil {
			return nil, toRPCError(err)
		}
		return receipt, nil

	case "turn.interrupt":
		var params struct {
			TurnID string `json:"turnId"`
		}
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &params); err != nil {
				return nil, &rpc.Error{Code: -32602, Message: "invalid params: " + err.Error()}
			}
		}
		if err := h.Interrupt(ctx, params.TurnID); err != nil {
			return nil, toRPCError(err)
		}
		return map[string]any{"interrupted": true}, nil

	case "session.stop":
		if err := h.Stop(ctx); err != nil {
			return nil, toRPCError(err)
		}
		return map[string]any{"stopped": true}, nil

	case "message.push":
		var params RouteMessageRequest
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &params); err != nil {
				return nil, &rpc.Error{Code: -32602, Message: "invalid params: " + err.Error()}
			}
		}
		res, err := h.PushMessage(ctx, params)
		if err != nil {
			return nil, toRPCError(err)
		}
		return res, nil

	case "status.get":
		return h.Status(), nil

	default:
		return nil, &rpc.Error{Code: -32601, Message: "method not found: " + req.Method}
	}
}

func toRPCError(err error) *rpc.Error {
	if err == nil {
		return nil
	}
	var rpcErr *rpc.Error
	if errors.As(err, &rpcErr) {
		return rpcErr
	}
	return &rpc.Error{Code: -32000, Message: err.Error()}
}
