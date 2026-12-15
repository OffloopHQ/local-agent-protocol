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

	mu             sync.Mutex
	session        store.Session
	listener       net.Listener
	socketPath     string
	activeTurnID   string
	lastTurnID     string
	lastTurnStatus string
	turnSeq        int64
	steerCh        chan string
	cancelTurn     context.CancelFunc
	queuedTurns          []string
	replacePrompt        string
	lastOutput           string
	nativeSessionURI     string
	nativeConversationID string
	transcriptPath       string
	stateVersion         uint64
	stateChanged         chan struct{}
	stoppedCh            chan struct{}
	stopped              bool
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
		st:           st,
		backend:      backend,
		emitOSC7501:  emitOSC7501,
		stderr:       os.Stderr,
		session:      *sess,
		socketPath:   sockPath,
		stateVersion: 1,
		stateChanged: make(chan struct{}),
		stoppedCh:    make(chan struct{}),
	}
	if strings.TrimSpace(sess.CapabilitiesJSON) != "" {
		var caps map[string]any
		if json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps) == nil && caps != nil {
			if v, ok := caps["nativeSessionUri"].(string); ok {
				h.nativeSessionURI = strings.TrimSpace(v)
			}
			for _, k := range []string{"nativeConversationId", "nativeThreadId", "nativeSessionId"} {
				if v, ok := caps[k].(string); ok && strings.TrimSpace(v) != "" {
					h.nativeConversationID = strings.TrimSpace(v)
					break
				}
			}
			for _, k := range []string{"transcriptPath", "rolloutPath"} {
				if v, ok := caps[k].(string); ok && strings.TrimSpace(v) != "" {
					h.transcriptPath = strings.TrimSpace(v)
					break
				}
			}
		}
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

// LastOutput returns the output of the most recently completed turn on this PeerHost.
func (h *PeerHost) LastOutput() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lastOutput
}

// BindNativeSession records the underlying native runtime conversation/transcript
// discovered mid-turn (or on turn completion) and merges it into CapabilitiesJSON.
func (h *PeerHost) BindNativeSession(b NativeSessionBinding) {
	nativeID := strings.TrimSpace(b.NativeID)
	nativeURI := strings.TrimSpace(b.NativeURI)
	surface := strings.TrimSpace(b.Surface)
	transcriptPath := strings.TrimSpace(b.TranscriptPath)
	if nativeID == "" && nativeURI == "" && transcriptPath == "" && surface == "" {
		return
	}

	h.mu.Lock()
	if nativeID != "" {
		h.nativeConversationID = nativeID
	}
	if nativeURI != "" {
		h.nativeSessionURI = nativeURI
	}
	if transcriptPath != "" {
		h.transcriptPath = transcriptPath
	}

	caps := map[string]any{}
	if strings.TrimSpace(h.session.CapabilitiesJSON) != "" {
		_ = json.Unmarshal([]byte(h.session.CapabilitiesJSON), &caps)
	}
	if h.nativeSessionURI != "" {
		caps["nativeSessionUri"] = h.nativeSessionURI
	}
	if h.nativeConversationID != "" {
		caps["nativeConversationId"] = h.nativeConversationID
		switch strings.ToLower(strings.TrimSpace(h.session.Driver)) {
		case "codex":
			caps["nativeThreadId"] = h.nativeConversationID
		case "claude-code", "claude", "opencode", "gemini-cli", "acp-generic":
			caps["nativeSessionId"] = h.nativeConversationID
		}
	}
	if h.transcriptPath != "" {
		caps["transcriptPath"] = h.transcriptPath
		if strings.EqualFold(strings.TrimSpace(h.session.Driver), "codex") {
			caps["rolloutPath"] = h.transcriptPath
		}
	}
	if surface != "" {
		caps["nativeSurface"] = surface
	}
	if encoded, err := json.Marshal(caps); err == nil {
		h.session.CapabilitiesJSON = string(encoded)
	}
	h.session.UpdatedAt = time.Now().UnixMilli()
	h.notifyStateChangedLocked()
	sessCopy := h.session
	h.mu.Unlock()

	if h.st != nil {
		_ = h.st.UpsertSession(context.Background(), &sessCopy)
	}
}

func mergeCapabilitiesJSON(existingJSON, incomingJSON string) string {
	merged := map[string]any{}
	if strings.TrimSpace(existingJSON) != "" {
		_ = json.Unmarshal([]byte(existingJSON), &merged)
	}
	incoming := map[string]any{}
	if strings.TrimSpace(incomingJSON) != "" {
		_ = json.Unmarshal([]byte(incomingJSON), &incoming)
	}
	for k, v := range incoming {
		if _, exists := merged[k]; !exists {
			merged[k] = v
		}
	}
	if len(merged) == 0 {
		return existingJSON
	}
	b, err := json.Marshal(merged)
	if err != nil {
		return existingJSON
	}
	return string(b)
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
	return h.runTurnLocked(ctx, turnID, req)
}

func (h *PeerHost) runTurnLocked(ctx context.Context, turnID string, req TurnRequest) (*TurnResult, error) {
	steerCh := make(chan string, 16)
	var turnCtx context.Context
	var cancel context.CancelFunc
	if req.Timeout > 0 {
		turnCtx, cancel = context.WithTimeout(ctx, req.Timeout)
	} else {
		turnCtx, cancel = context.WithCancel(ctx)
	}

	h.turnSeq++
	turnSeq := h.turnSeq
	h.activeTurnID = turnID
	h.steerCh = steerCh
	h.cancelTurn = cancel
	h.session.Status = "running"
	h.session.UpdatedAt = time.Now().UnixMilli()
	h.notifyStateChangedLocked()
	sessCopy := h.session
	h.mu.Unlock()

	h.persistSessionPreservingCaps(context.Background(), &sessCopy)
	_, _, _ = h.st.AppendLifecycleEvent(context.Background(), &store.LifecycleEvent{
		EventID:    fmt.Sprintf("ev-%s-start", turnID),
		SessionURI: sessCopy.SessionURI,
		TurnID:     turnID,
		TurnSeq:    turnSeq,
		Method:     "event.turn",
		Kind:       "turn_started",
		Status:     "running",
		CreatedAt:  time.Now().UnixMilli(),
	})
	h.emitStatus("working", "turn "+turnID)

	turnCtx = WithNativeSessionBinder(turnCtx, h.BindNativeSession)
	res, err := h.backend.RunTurn(turnCtx, &sessCopy, req.Prompt, req.OutputSchema, steerCh)
	cancel()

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
	} else if res.Status == "" {
		res.Status = "completed"
	}

	// Record assistant output in transcript_events so session_read & agent_wait can inspect it.
	if strings.TrimSpace(res.Output) != "" {
		if nextSeq, seqErr := h.st.NextTranscriptSeq(context.Background(), sessCopy.SessionURI); seqErr == nil {
			_ = h.st.InsertTranscriptEvent(context.Background(), &store.TranscriptEvent{
				SessionURI:  sessCopy.SessionURI,
				TurnID:      res.TurnID,
				Seq:         nextSeq,
				Role:        "assistant",
				Kind:        "message",
				TextSnippet: res.Output,
				CreatedAt:   time.Now().UnixMilli(),
			})
		}
	}

	endKind := "turn_completed"
	switch res.Status {
	case "failed":
		endKind = "turn_failed"
	case "interrupted":
		endKind = "turn_interrupted"
	}
	snippet := strings.TrimSpace(res.Output)
	if snippet == "" && err != nil {
		snippet = strings.TrimSpace(err.Error())
	}
	if len(snippet) > 512 {
		snippet = snippet[:512]
	}

	h.mu.Lock()
	if sessCopy.CapabilitiesJSON != "" && sessCopy.CapabilitiesJSON != h.session.CapabilitiesJSON {
		h.session.CapabilitiesJSON = mergeCapabilitiesJSON(h.session.CapabilitiesJSON, sessCopy.CapabilitiesJSON)
	}
	if strings.TrimSpace(res.Output) != "" {
		h.lastOutput = res.Output
	} else if err != nil {
		h.lastOutput = err.Error()
	}
	h.lastTurnID = res.TurnID
	h.lastTurnStatus = res.Status

	// Check if a replacement (interrupt_and_replace) or queued (queue_next) turn is waiting.
	var nextPrompt string
	if !h.stopped {
		if h.replacePrompt != "" {
			nextPrompt = h.replacePrompt
			h.replacePrompt = ""
		} else if len(h.queuedTurns) > 0 {
			nextPrompt = h.queuedTurns[0]
			h.queuedTurns = h.queuedTurns[1:]
		}
	}

	if nextPrompt != "" {
		nextTurnID := newID("turn")
		h.activeTurnID = nextTurnID
		h.steerCh = nil
		h.cancelTurn = nil
		h.notifyStateChangedLocked()
		h.mu.Unlock()
		_, _, _ = h.st.AppendLifecycleEvent(context.Background(), &store.LifecycleEvent{
			EventID:       fmt.Sprintf("ev-%s-end", res.TurnID),
			SessionURI:    sessCopy.SessionURI,
			TurnID:        res.TurnID,
			TurnSeq:       turnSeq,
			Method:        "event.turn",
			Kind:          endKind,
			Status:        res.Status,
			EndReason:     res.Status,
			WorkPending:   true,
			OutputSnippet: snippet,
			CreatedAt:     time.Now().UnixMilli(),
		})
		// Keep session status "running" seamlessly across the transition to the follow-up turn.
		go func(tid, prompt string) {
			h.mu.Lock()
			if h.stopped {
				h.activeTurnID = ""
				h.mu.Unlock()
				return
			}
			_, _ = h.runTurnLocked(context.Background(), tid, TurnRequest{
				SessionURI: sessCopy.SessionURI,
				Prompt:     prompt,
			})
		}(nextTurnID, nextPrompt)
		return res, err
	}

	h.activeTurnID = ""
	h.steerCh = nil
	h.cancelTurn = nil
	if !h.stopped {
		h.session.Status = "idle"
		h.session.UpdatedAt = time.Now().UnixMilli()
		h.notifyStateChangedLocked()
		idleCopy := h.session
		h.mu.Unlock()
		h.persistSessionPreservingCaps(context.Background(), &idleCopy)
		h.emitStatus("idle", "turn finished")
	} else {
		h.notifyStateChangedLocked()
		h.mu.Unlock()
	}

	_, _, _ = h.st.AppendLifecycleEvent(context.Background(), &store.LifecycleEvent{
		EventID:       fmt.Sprintf("ev-%s-end", res.TurnID),
		SessionURI:    sessCopy.SessionURI,
		TurnID:        res.TurnID,
		TurnSeq:       turnSeq,
		Method:        "event.turn",
		Kind:          endKind,
		Status:        res.Status,
		EndReason:     res.Status,
		WorkPending:   false,
		OutputSnippet: snippet,
		CreatedAt:     time.Now().UnixMilli(),
	})

	return res, err
}

// Steer performs optimistic-locked mid-turn steering against expectedTurnId.
// Supports inject (alias: in_turn; auto-degrading to queue_next on one-shot CLI backends),
// queue_next, and interrupt_and_replace.
func (h *PeerHost) Steer(_ context.Context, req SteerRequest) (*SteerReceipt, error) {
	strategy, err := NormalizeSteerStrategy(req.Strategy)
	if err != nil {
		return nil, err
	}

	h.mu.Lock()
	active := h.activeTurnID
	ch := h.steerCh
	cancel := h.cancelTurn

	if active == "" {
		h.mu.Unlock()
		return &SteerReceipt{
			TurnID:            req.ExpectedTurnID,
			DeliveryStatus:    "rejected_turn_ended",
			EffectiveStrategy: strategy,
		}, nil
	}
	if req.ExpectedTurnID != "" && req.ExpectedTurnID != active {
		h.mu.Unlock()
		return &SteerReceipt{
			TurnID:            active,
			DeliveryStatus:    "rejected_turn_ended",
			EffectiveStrategy: strategy,
		}, &rpc.Error{Code: rpc.ErrTurnMismatchOrEnded, Message: fmt.Sprintf("expected turn %q does not match active turn %q", req.ExpectedTurnID, active)}
	}

	switch strategy {
	case "interrupt_and_replace":
		h.replacePrompt = req.Message
		h.notifyStateChangedLocked()
		h.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		return &SteerReceipt{
			TurnID:            active,
			DeliveryStatus:    "degraded_interrupt",
			EffectiveStrategy: "interrupt_and_replace",
		}, nil

	case "queue_next":
		h.queuedTurns = append(h.queuedTurns, req.Message)
		h.notifyStateChangedLocked()
		h.mu.Unlock()
		return &SteerReceipt{
			TurnID:            active,
			DeliveryStatus:    "queued_for_next_turn",
			EffectiveStrategy: "queue_next",
		}, nil

	case "inject":
		// Auto-degrade inject -> queue_next for one-shot CLI backends that cannot inject mid-turn.
		if !supportsInTurnSteer(h.backend) || ch == nil {
			h.queuedTurns = append(h.queuedTurns, req.Message)
			h.mu.Unlock()
			return &SteerReceipt{
				TurnID:            active,
				DeliveryStatus:    "queued_for_next_turn",
				EffectiveStrategy: "queue_next",
			}, nil
		}
		h.mu.Unlock()
		select {
		case ch <- req.Message:
			return &SteerReceipt{
				TurnID:            active,
				DeliveryStatus:    "accepted_in_turn",
				EffectiveStrategy: "inject",
			}, nil
		case <-time.After(200 * time.Millisecond):
			return &SteerReceipt{
				TurnID:            active,
				DeliveryStatus:    "rejected_turn_ended",
				EffectiveStrategy: strategy,
			}, nil
		}
	}
	h.mu.Unlock()
	return nil, &rpc.Error{
		Code:    errInvalidParams,
		Message: fmt.Sprintf("invalid steer strategy %q (expected inject|queue_next|interrupt_and_replace)", req.Strategy),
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
// If req.MessageID is provided, persistence is idempotent on that message ID.
func (h *PeerHost) PushMessage(ctx context.Context, req RouteMessageRequest) (*RouteMessageResult, error) {
	now := time.Now().UnixMilli()
	msgID := strings.TrimSpace(req.MessageID)
	idempotent := msgID != ""
	if msgID == "" {
		msgID = newID("msg")
	}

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
	if idempotent {
		if _, err := h.st.SendMessageIdempotent(ctx, msg); err != nil {
			return nil, err
		}
	} else {
		if err := h.st.SendMessage(ctx, msg); err != nil {
			return nil, err
		}
	}
	h.mu.Lock()
	h.notifyStateChangedLocked()
	h.mu.Unlock()
	return &RouteMessageResult{
		MessageID:       msgID,
		DeliveryActual:  "pushed_live",
		WakeupTriggered: true,
		RecipientRead:   false,
	}, nil
}

func (h *PeerHost) notifyStateChangedLocked() {
	h.stateVersion++
	if h.stateChanged != nil {
		close(h.stateChanged)
		h.stateChanged = make(chan struct{})
	}
}

// Done returns a channel that is closed when PeerHost.Stop completes its state transition.
func (h *PeerHost) Done() <-chan struct{} {
	return h.stoppedCh
}

// WaitForStateChange blocks until PeerHost's monotonic stateVersion exceeds afterVersion,
// the host stops, ctx is cancelled, or timeout elapses, then returns the latest PeerStatusInfo.
func (h *PeerHost) WaitForStateChange(ctx context.Context, afterVersion uint64, timeout time.Duration) PeerStatusInfo {
	h.mu.Lock()
	if h.stopped || h.stateVersion > afterVersion {
		info := h.statusInfoLocked()
		h.mu.Unlock()
		return info
	}
	ch := h.stateChanged
	h.mu.Unlock()

	var timerC <-chan time.Time
	if timeout > 0 {
		t := time.NewTimer(timeout)
		defer t.Stop()
		timerC = t.C
	}
	select {
	case <-ch:
	case <-ctx.Done():
	case <-timerC:
	}
	return h.StatusInfo()
}

func (h *PeerHost) statusInfoLocked() PeerStatusInfo {
	queued := len(h.queuedTurns)
	if h.replacePrompt != "" {
		queued++
	}
	return PeerStatusInfo{
		SessionURI:           h.session.SessionURI,
		Status:               h.session.Status,
		ActiveTurnID:         h.activeTurnID,
		LastTurnID:           h.lastTurnID,
		LastTurnStatus:       h.lastTurnStatus,
		TurnSeq:              h.turnSeq,
		QueuedTurnCount:      queued,
		LastOutput:           h.lastOutput,
		NativeSessionURI:     h.nativeSessionURI,
		NativeConversationID: h.nativeConversationID,
		TranscriptPath:       h.transcriptPath,
		StateVersion:         h.stateVersion,
	}
}

// StatusInfo returns a structured live status snapshot for the hosted session.
func (h *PeerHost) StatusInfo() PeerStatusInfo {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.statusInfoLocked()
}

// Status returns a live status snapshot for the hosted session.
func (h *PeerHost) Status() map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	queued := len(h.queuedTurns)
	if h.replacePrompt != "" {
		queued++
	}
	out := map[string]any{
		"sessionUri":      h.session.SessionURI,
		"driver":          h.session.Driver,
		"ownership":       h.session.Ownership,
		"status":          h.session.Status,
		"activeTurnId":    h.activeTurnID,
		"lastTurnId":      h.lastTurnID,
		"lastTurnStatus":  h.lastTurnStatus,
		"turnSeq":         h.turnSeq,
		"queuedTurnCount": queued,
		"lastOutput":      h.lastOutput,
		"pid":             h.session.PID,
		"socketPath":      h.socketPath,
	}
	if h.nativeSessionURI != "" {
		out["nativeSessionUri"] = h.nativeSessionURI
	}
	if h.nativeConversationID != "" {
		out["nativeConversationId"] = h.nativeConversationID
	}
	if h.transcriptPath != "" {
		out["transcriptPath"] = h.transcriptPath
	}
	return out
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
	h.notifyStateChangedLocked()
	if h.stoppedCh != nil {
		close(h.stoppedCh)
	}
	sessCopy := h.session
	h.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	CloseClaudeStreamSession(sessCopy.SessionURI)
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
				return nil, &rpc.Error{Code: errInvalidParams, Message: "invalid params: " + err.Error()}
			}
		}
		if strings.TrimSpace(params.Prompt) == "" {
			return nil, &rpc.Error{Code: errInvalidParams, Message: "invalid params: prompt is required"}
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

	case "message.push", "message.deliver":
		var params RouteMessageRequest
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &params); err != nil {
				return nil, &rpc.Error{Code: errInvalidParams, Message: "invalid params: " + err.Error()}
			}
		}
		if strings.TrimSpace(params.Body) == "" {
			return nil, &rpc.Error{Code: errInvalidParams, Message: "invalid params: body is required"}
		}
		res, err := h.PushMessage(ctx, params)
		if err != nil {
			return nil, toRPCError(err)
		}
		return res, nil

	case "status.get":
		return h.StatusInfo(), nil

	case "status.wait":
		var params struct {
			AfterVersion uint64 `json:"afterVersion"`
			TimeoutMs    int64  `json:"timeoutMs"`
		}
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &params); err != nil {
				return nil, &rpc.Error{Code: errInvalidParams, Message: "invalid params: " + err.Error()}
			}
		}
		timeout := 30 * time.Second
		if params.TimeoutMs > 0 {
			timeout = time.Duration(params.TimeoutMs) * time.Millisecond
			if timeout > 60*time.Second {
				timeout = 60 * time.Second
			}
		}
		return h.WaitForStateChange(ctx, params.AfterVersion, timeout), nil

	default:
		return nil, &rpc.Error{Code: -32601, Message: "method not found: " + req.Method}
	}
}

func (h *PeerHost) persistSessionPreservingCaps(ctx context.Context, sess *store.Session) {
	if h == nil || h.st == nil || sess == nil {
		return
	}
	if existing, err := h.st.GetSession(ctx, sess.SessionURI); err == nil && existing != nil && existing.CapabilitiesJSON != "" && existing.CapabilitiesJSON != "{}" {
		merged := mergeCapabilitiesJSON(existing.CapabilitiesJSON, sess.CapabilitiesJSON)
		sess.CapabilitiesJSON = merged
		h.mu.Lock()
		h.session.CapabilitiesJSON = mergeCapabilitiesJSON(h.session.CapabilitiesJSON, merged)
		h.mu.Unlock()
	}
	_ = h.st.UpsertSession(ctx, sess)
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
