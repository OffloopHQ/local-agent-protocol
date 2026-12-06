package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/worktree"
)

// WatchOptions configures waiting for a managed or external session turn or quiescent state.
type WatchOptions struct {
	SessionURI      string
	TurnID          string
	TurnScope       string // "auto" (default) | "current" | "next"
	WaitUntil       string // "quiescent" (default) | "turn" | "stopped"
	BaselineTurnSeq int64  // optional pre-captured baseline for background workers
	Timeout         time.Duration
	PollInterval    time.Duration
	RefreshInterval time.Duration
	OnHeartbeat     func(beat int, sessionURI string)
}

// WatchResult summarizes the final, quiescent, or timed-out state of a watched session.
type WatchResult struct {
	Session            store.SessionSummary     `json:"session"`
	TimedOut           bool                     `json:"timedOut"`
	LatestOutput       string                   `json:"latestOutput,omitempty"`
	Worktree           *worktree.InspectSummary `json:"worktree,omitempty"`
	WatchingBackground bool                     `json:"watchingInBackground,omitempty"`
	NotifySessionURI   string                   `json:"notifySessionUri,omitempty"`
	NotifyDelivery     string                   `json:"notifyDelivery,omitempty"`
	NotifyNote         string                   `json:"notifyNote,omitempty"`

	SubscriptionID    string               `json:"subscriptionId,omitempty"`
	Continuous        bool                 `json:"continuous,omitempty"`
	ObservedTurnID    string               `json:"observedTurnId,omitempty"`
	TurnSeq           int64                `json:"turnSeq,omitempty"`
	TurnStatus        string               `json:"turnStatus,omitempty"`
	EventKind         string               `json:"eventKind,omitempty"`
	EndReason         string               `json:"endReason,omitempty"`
	WorkPending       bool                 `json:"workPending,omitempty"`
	ActiveChildren    []string             `json:"activeChildren,omitempty"`
	AlreadyTerminal   bool                 `json:"alreadyTerminal,omitempty"`
	EvidenceFreshness string               `json:"evidenceFreshness,omitempty"`
	RefreshError      string               `json:"refreshError,omitempty"`
	Evidence          *ObservationEvidence `json:"evidence,omitempty"`
	WakeupCapability  string               `json:"wakeupCapability,omitempty"`
	WakeupTriggered   bool                 `json:"wakeupTriggered,omitempty"`
	DeliveryState     string               `json:"deliveryState,omitempty"`
	RecipientAcked    bool                 `json:"recipientAcked,omitempty"`
	LastEventSeq      int64                `json:"lastEventSeq,omitempty"`
}

// DeliveryReport describes the exact, honest delivery outcome of a lifecycle notification.
type DeliveryReport struct {
	DeliveryChannel string
	DeliveryState   string // queued_unread | transport_delivered | read_acked
	WakeupTriggered bool
	MessageID       string
	Warning         string
}

func normalizeTurnScope(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "current", "next", "auto":
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return "auto"
	}
}

func normalizeWaitUntil(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "quiescent", "turn", "stopped":
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		return "quiescent"
	}
}

// WaitForCompletion polls authoritative live session state via ProbeSessionTurnState until the
// requested turn/quiescent/stopped condition is satisfied or opts.Timeout elapses.
// It NEVER declares completion from stale or unreadable sources.
func WaitForCompletion(ctx context.Context, st *store.Store, mgr *runtime.Manager, opts WatchOptions) (*WatchResult, error) {
	pollInterval := opts.PollInterval
	if pollInterval <= 0 {
		pollInterval = 150 * time.Millisecond
	}
	opts.TurnScope = normalizeTurnScope(opts.TurnScope)
	opts.WaitUntil = normalizeWaitUntil(opts.WaitUntil)

	// Initial authoritative probe.
	snap, err := ProbeSessionTurnState(ctx, st, mgr, opts.SessionURI)
	if err != nil {
		return nil, err
	}
	canonicalURI := snap.Session.SessionURI

	var deadline time.Time
	hasDeadline := opts.Timeout > 0
	if hasDeadline {
		deadline = time.Now().Add(opts.Timeout)
	}
	lastBeat := time.Now()
	beatCount := 0

	// Capture initial binding / baseline on first fresh observation.
	baselineTurnSeq := opts.BaselineTurnSeq
	boundTurnID := strings.TrimSpace(opts.TurnID)
	var boundTurnSeq int64
	boundInitialized := false

	initBinding := func(s *TurnProbeSnapshot) {
		if boundInitialized || s == nil || s.Freshness != "fresh" {
			return
		}
		boundInitialized = true
		if opts.TurnScope == "next" && baselineTurnSeq == 0 {
			baselineTurnSeq = s.TurnSeq
		}
		if boundTurnID == "" && (opts.TurnScope == "auto" || opts.TurnScope == "current") {
			if s.TurnState == "running" || s.WorkPending || len(s.ActiveChildren) > 0 {
				boundTurnID = s.ActiveTurnID
				boundTurnSeq = s.TurnSeq
				if boundTurnSeq == 0 && len(s.Turns) > 0 {
					boundTurnSeq = s.Turns[len(s.Turns)-1].TurnSeq
				}
			}
		}
	}

	initBinding(snap)
	initialPoll := true

	for {
		matched, alreadyTerminal, matchedTurn := evaluateWatchMatch(snap, opts, boundTurnID, boundTurnSeq, baselineTurnSeq, initialPoll)
		if matched {
			return buildWatchResultFromProbe(ctx, st, mgr, snap, matchedTurn, false, alreadyTerminal), nil
		}
		initialPoll = false

		if hasDeadline && time.Now().After(deadline) {
			return buildWatchResultFromProbe(ctx, st, mgr, snap, nil, true, false), nil
		}
		if opts.OnHeartbeat != nil && time.Since(lastBeat) >= 3*time.Second {
			beatCount++
			lastBeat = time.Now()
			opts.OnHeartbeat(beatCount, canonicalURI)
		}

		waitDur := pollInterval
		if hasDeadline {
			rem := time.Until(deadline)
			if rem <= 0 {
				return buildWatchResultFromProbe(ctx, st, mgr, snap, nil, true, false), nil
			}
			if rem < waitDur {
				waitDur = rem
			}
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(waitDur):
		}

		nextSnap, pErr := ProbeSessionTurnState(ctx, st, mgr, canonicalURI)
		if pErr != nil {
			// If session row itself disappeared, propagate error.
			if _, gErr := st.GetSession(ctx, canonicalURI); gErr != nil {
				return nil, pErr
			}
			snap.Freshness = "refresh_failed"
			snap.RefreshError = pErr.Error()
			snap.TurnState = "unknown"
			snap.Evidence.Freshness = "refresh_failed"
			snap.Evidence.RefreshError = pErr.Error()
			continue
		}
		snap = nextSnap
		initBinding(snap)
	}
}

func evaluateWatchMatch(
	snap *TurnProbeSnapshot,
	opts WatchOptions,
	boundTurnID string,
	boundTurnSeq int64,
	baselineTurnSeq int64,
	initialPoll bool,
) (matched bool, alreadyTerminal bool, matchedTurn *TurnRecord) {
	// Strict freshness rule: NEVER declare completion from stale/unreadable/unknown state.
	if snap == nil || snap.Freshness != "fresh" || snap.TurnState == "unknown" {
		return false, false, nil
	}

	// 1. WaitUntil == "stopped": only matches when session itself terminates.
	if opts.WaitUntil == "stopped" {
		if snap.TurnState == "stopped" || snap.TurnState == "crashed" || (snap.Session != nil && (snap.Session.Status == "stopped" || snap.Session.Status == "crashed")) {
			return true, initialPoll, nil
		}
		return false, false, nil
	}

	// 2. Explicit TurnID targeting: match that exact turn's terminal state even if Turn N+1 is running.
	if strings.TrimSpace(opts.TurnID) != "" {
		if t := findTurnByID(snap.Turns, opts.TurnID); t != nil {
			if isTurnTerminalOrBlocked(t.Status) {
				if opts.WaitUntil == "quiescent" && t.Status == "completed" {
					if t.TurnSeq == snap.TurnSeq && (t.WorkPending || snap.WorkPending || len(snap.ActiveChildren) > 0) {
						return false, false, nil
					}
				}
				return true, initialPoll, t
			}
		}
		if snap.TurnState == "stopped" || snap.TurnState == "crashed" {
			return true, initialPoll, nil
		}
		return false, false, nil
	}

	// 3. TurnScope == "next": wait for any turn with TurnSeq > baselineTurnSeq to reach terminal.
	if opts.TurnScope == "next" {
		for i := range snap.Turns {
			t := &snap.Turns[i]
			if t.TurnSeq <= baselineTurnSeq {
				continue
			}
			if !isTurnTerminalOrBlocked(t.Status) {
				continue
			}
			if opts.WaitUntil == "quiescent" && t.Status == "completed" {
				// If this turn is the latest turn and still has pending work or active children, wait.
				if t.TurnSeq == snap.TurnSeq && (t.WorkPending || snap.WorkPending || len(snap.ActiveChildren) > 0) {
					continue
				}
			}
			return true, false, t
		}
		// Never fire a duplicate completion notification when an already-notified turn's session
		// merely ages from idle -> stopped with no new turn (TurnSeq <= baselineTurnSeq).
		// Only unexpected crash or mid-turn stop on a new turn (> baselineTurnSeq) matches here.
		if snap.TurnState == "crashed" || (snap.TurnState == "stopped" && snap.TurnSeq > baselineTurnSeq) {
			return true, false, nil
		}
		return false, false, nil
	}

	// 4. TurnScope == "current" or "auto":
	// If we are NOT bound to an active turn / pending work, check if already terminal/quiescent.
	if boundTurnID == "" && boundTurnSeq == 0 {
		if snap.TurnState == "running" || snap.WorkPending || len(snap.ActiveChildren) > 0 {
			return false, false, nil
		}
		if snap.TurnState == "stopped" || snap.TurnState == "crashed" {
			return true, initialPoll, nil
		}
		// Already quiescent / idle / completed / failed / interrupted / blocked.
		return true, initialPoll, lastCompletedOrLastTurn(snap.Turns)
	}

	// Bound to an active turn or pending work:
	// Check the bound turn FIRST so a cleanly completed turn is reported as turn_quiescent
	// rather than being masked if the observed session also transitioned to stopped.
	var bt *TurnRecord
	if boundTurnID != "" {
		bt = findTurnByID(snap.Turns, boundTurnID)
	}
	if bt == nil && boundTurnSeq > 0 {
		bt = findTurnBySeq(snap.Turns, boundTurnSeq)
	}

	if bt != nil {
		if opts.WaitUntil == "turn" {
			if isTurnTerminalOrBlocked(bt.Status) {
				return true, false, bt
			}
			return false, false, nil
		}
		// WaitUntil == "quiescent":
		if bt.Status == "failed" || bt.Status == "interrupted" || bt.Status == "crashed" || bt.Status == "blocked" {
			return true, false, bt
		}
		if bt.Status == "completed" && !bt.WorkPending && len(snap.ActiveChildren) == 0 {
			// Bound turn completed cleanly with no pending work of its own — return it immediately
			// even if a consecutive Turn N+1 has already started!
			return true, false, bt
		}
		// Bound turn had WorkPending (e.g. invoke_subagent, exit_plan_mode handoff, or background task):
		// Wait until a subsequent turn (or this turn) resolves with !WorkPending && no active children.
		if snap.TurnSeq > bt.TurnSeq && snap.TurnState != "running" && !snap.WorkPending && len(snap.ActiveChildren) == 0 {
			if snap.TurnState == "stopped" || snap.TurnState == "crashed" {
				return true, false, nil
			}
			return true, false, lastCompletedOrLastTurn(snap.Turns)
		}
		if snap.TurnState == "stopped" || snap.TurnState == "crashed" {
			return true, false, nil
		}
		return false, false, nil
	}

	// Session terminated mid-turn without completing a TurnRecord.
	if snap.TurnState == "stopped" || snap.TurnState == "crashed" {
		return true, false, nil
	}

	// Fallback when no Turns slice was recorded (e.g. managed/mock session without transcript turns).
	if snap.TurnState != "running" && !snap.WorkPending && len(snap.ActiveChildren) == 0 {
		return true, false, lastTurnPtr(snap.Turns)
	}
	return false, false, nil
}

func isTurnTerminalOrBlocked(status string) bool {
	switch status {
	case "completed", "failed", "interrupted", "crashed", "blocked":
		return true
	default:
		return false
	}
}

func findTurnByID(turns []TurnRecord, id string) *TurnRecord {
	for i := len(turns) - 1; i >= 0; i-- {
		if turns[i].TurnID == id {
			return &turns[i]
		}
	}
	return nil
}

func findTurnBySeq(turns []TurnRecord, seq int64) *TurnRecord {
	for i := len(turns) - 1; i >= 0; i-- {
		if turns[i].TurnSeq == seq {
			return &turns[i]
		}
	}
	return nil
}

func lastTurnPtr(turns []TurnRecord) *TurnRecord {
	if len(turns) == 0 {
		return nil
	}
	return &turns[len(turns)-1]
}

func lastCompletedOrLastTurn(turns []TurnRecord) *TurnRecord {
	for i := len(turns) - 1; i >= 0; i-- {
		if turns[i].Status != "running" {
			return &turns[i]
		}
	}
	return lastTurnPtr(turns)
}

func buildWatchResultFromProbe(
	ctx context.Context,
	st *store.Store,
	mgr *runtime.Manager,
	snap *TurnProbeSnapshot,
	matchedTurn *TurnRecord,
	timedOut bool,
	alreadyTerminal bool,
) *WatchResult {
	sess := snap.Session
	summary := store.SummarizeSession(*sess)
	if unread, err := st.InboxMessages(ctx, sess.SessionURI, 100); err == nil {
		summary.UnreadInbox = len(unread)
	}

	latestOut := ""
	observedTurnID := snap.ActiveTurnID
	if observedTurnID == "" {
		observedTurnID = snap.LastCompletedTurnID
	}
	turnSeq := snap.TurnSeq
	turnStatus := snap.TurnState
	endReason := snap.EndReason
	workPending := snap.WorkPending

	if matchedTurn != nil {
		observedTurnID = matchedTurn.TurnID
		turnSeq = matchedTurn.TurnSeq
		turnStatus = matchedTurn.Status
		if matchedTurn.EndReason != "" {
			endReason = matchedTurn.EndReason
		}
		workPending = matchedTurn.WorkPending || len(snap.ActiveChildren) > 0
		if strings.TrimSpace(matchedTurn.Output) != "" {
			latestOut = truncateOutput(matchedTurn.Output, 2000)
		}
	} else if sess.Status == "stopped" && turnStatus != "crashed" {
		// Session-level termination match (WaitUntil=="stopped" or mid-turn stop):
		// keep status/endReason strictly consistent with session_stopped lifecycle event.
		turnStatus = "stopped"
		endReason = "session_stopped"
		workPending = false
		if lt := lastTurnPtr(snap.Turns); lt != nil {
			if observedTurnID == "" {
				observedTurnID = lt.TurnID
			}
			if turnSeq == 0 {
				turnSeq = lt.TurnSeq
			}
		}
	} else if sess.Status == "crashed" {
		turnStatus = "crashed"
		endReason = "process_crashed"
		workPending = false
	}
	if latestOut == "" {
		latestOut = snap.LastTurnOutput
	}
	if latestOut == "" {
		latestOut = LatestSessionOutput(ctx, st, mgr, sess.SessionURI)
	}

	var wtSummary *worktree.InspectSummary
	if wt := ExtractWorktreeMeta(sess); wt != nil {
		wtSummary, _ = worktree.Inspect(ctx, wt)
	}

	evCopy := snap.Evidence
	evCopy.TurnID = observedTurnID
	evCopy.TurnSeq = turnSeq
	evCopy.EndReason = endReason
	evCopy.WorkPending = workPending

	eventKind := deriveWatchEventKind(turnStatus, workPending, snap.ActiveChildren)
	var lastEventSeq int64
	if eventKind == "session_stopped" || eventKind == "session_crashed" || eventKind == "session_blocked" {
		lastEventSeq = snap.LastRecordedSessionEventSeq
	} else {
		lastEventSeq = snap.LastRecordedTurnEventSeq
	}
	if lastEventSeq <= 0 {
		lastEventSeq, _ = st.LatestLifecycleEventSeq(ctx, sess.SessionURI)
	}

	return &WatchResult{
		Session:           summary,
		TimedOut:          timedOut,
		LatestOutput:      latestOut,
		Worktree:          wtSummary,
		ObservedTurnID:    observedTurnID,
		TurnSeq:           turnSeq,
		TurnStatus:        turnStatus,
		EventKind:         eventKind,
		EndReason:         endReason,
		WorkPending:       workPending,
		ActiveChildren:    snap.ActiveChildren,
		AlreadyTerminal:   alreadyTerminal,
		EvidenceFreshness: snap.Freshness,
		RefreshError:      snap.RefreshError,
		Evidence:          &evCopy,
		WakeupCapability:  summary.WakeupCapability,
		LastEventSeq:      lastEventSeq,
	}
}

func deriveWatchEventKind(turnStatus string, workPending bool, activeChildren []string) string {
	switch turnStatus {
	case "stopped":
		return "session_stopped"
	case "crashed":
		return "session_crashed"
	case "blocked":
		return "session_blocked"
	case "failed":
		return "turn_failed"
	case "interrupted":
		return "turn_interrupted"
	case "completed":
		if workPending || len(activeChildren) > 0 {
			return "turn_paused"
		}
		return "turn_quiescent"
	case "running":
		if workPending || len(activeChildren) > 0 {
			return "turn_paused"
		}
		return "turn_started"
	case "idle":
		if workPending || len(activeChildren) > 0 {
			return "turn_paused"
		}
		return "turn_quiescent"
	default:
		return ""
	}
}

// LatestSessionOutput returns the most recent assistant output from an in-process PeerHost
// or from the indexed transcript events in state.db.
func LatestSessionOutput(ctx context.Context, st *store.Store, mgr *runtime.Manager, sessionURI string) string {
	if mgr != nil {
		if out := strings.TrimSpace(mgr.LatestOutput(sessionURI)); out != "" {
			return truncateOutput(out, 2000)
		}
	}
	_ = indexer.EnsureSessionIndexed(ctx, st, sessionURI)
	events, err := st.ListTranscriptEvents(ctx, sessionURI)
	if err != nil {
		return ""
	}
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].Role == "assistant" && strings.TrimSpace(events[i].TextSnippet) != "" {
			return truncateOutput(events[i].TextSnippet, 2000)
		}
	}
	return ""
}

// DeliverWatchNotification delivers a watched session's lifecycle summary back to recipientURI
// using the highest-fidelity channel supported by the recipient harness.
func DeliverWatchNotification(ctx context.Context, st *store.Store, mgr *runtime.Manager, res *WatchResult, recipientURI string) (deliveryActual string, msgID string, err error) {
	rep, err := DeliverWatchNotificationForSub(ctx, st, mgr, res, recipientURI, nil, 0)
	if err != nil || rep == nil {
		return "", "", err
	}
	return rep.DeliveryChannel, rep.MessageID, nil
}

// DeliverWatchNotificationForSub delivers a lifecycle notification idempotently and returns an
// honest DeliveryReport distinguishing transport delivery/wakeup from unread mailbox queuing.
func DeliverWatchNotificationForSub(
	ctx context.Context,
	st *store.Store,
	mgr *runtime.Manager,
	res *WatchResult,
	recipientURI string,
	sub *store.WatchSubscription,
	eventSeq int64,
) (*DeliveryReport, error) {
	recipientURI = strings.TrimSpace(recipientURI)
	if recipientURI == "" || res == nil {
		return &DeliveryReport{}, nil
	}

	var recipientSess *store.Session
	if found, gErr := st.GetSession(ctx, recipientURI); gErr == nil && found != nil {
		recipientSess = found
		recipientURI = found.SessionURI
	}

	body := formatWatchNotificationBody(res, sub)
	fromURI := res.Session.SessionURI
	if fromURI == "" {
		fromURI = "lap://watch/notifier"
	}

	now := time.Now().UnixMilli()
	var msgID string
	if sub != nil {
		if eventSeq <= 0 {
			eventSeq = res.TurnSeq
		}
		msgID = fmt.Sprintf("msg-sub-%s-ev%d", sub.ID, eventSeq)
		// Idempotency guard: if this exact subscription notification was already sent, skip duplicates!
		if existing, lErr := st.ListMessages(ctx, recipientURI, true, msgID, 1); lErr == nil && len(existing) > 0 {
			state := "queued_unread"
			if existing[0].AckedAt != nil {
				state = "read_acked"
			} else if existing[0].DeliveredAt != nil {
				state = "transport_delivered"
			}
			ch := sub.DeliveryChannel
			if ch == "" {
				ch = "queued_mailbox"
			}
			return &DeliveryReport{
				DeliveryChannel: ch,
				DeliveryState:   state,
				WakeupTriggered: sub.WakeupTriggered,
				MessageID:       msgID,
			}, nil
		}
	} else {
		msgID = fmt.Sprintf("msg-watch-%d", time.Now().UnixNano())
	}

	// 1. Live managed .sock PeerHost push.
	if recipientSess != nil && strings.TrimSpace(recipientSess.SocketPath) != "" {
		if sub == nil && mgr != nil {
			if rRes, rErr := mgr.RouteMessage(ctx, runtime.RouteMessageRequest{
				FromURI:  fromURI,
				ToURI:    recipientURI,
				Channel:  "watch",
				Body:     body,
				Delivery: "push",
			}); rErr == nil && rRes != nil {
				return &DeliveryReport{
					DeliveryChannel: rRes.DeliveryActual,
					DeliveryState:   "transport_delivered",
					WakeupTriggered: rRes.DeliveryActual == "pushed_live",
					MessageID:       rRes.MessageID,
				}, nil
			}
		} else {
			pushCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, pErr := rpc.CallUnix(pushCtx, recipientSess.SocketPath, "message.deliver", map[string]any{
				"messageId": msgID,
				"fromUri":   fromURI,
				"toUri":     recipientURI,
				"channel":   "watch",
				"body":      body,
			})
			cancel()
			if pErr == nil {
				_, _ = st.SendMessageIdempotent(ctx, &store.Message{
					ID:          msgID,
					FromURI:     fromURI,
					ToURI:       recipientURI,
					Channel:     "watch",
					Body:        body,
					DeliveredAt: &now,
					CreatedAt:   now,
				})
				return &DeliveryReport{
					DeliveryChannel: "pushed_live",
					DeliveryState:   "transport_delivered",
					WakeupTriggered: true,
					MessageID:       msgID,
				}, nil
			}
		}
	}

	// 2. OpenAI Codex thread: queue + resume via `codex queue --resume` with honest receipt inspection.
	drv, threadID := runtime.ParseSessionURI(recipientURI)
	if recipientSess != nil && recipientSess.Driver != "" {
		drv = recipientSess.Driver
	}
	if strings.EqualFold(drv, "codex") && threadID != "" {
		receipt, qErr := runtime.CodexQueueDetailed(ctx, threadID, body, true)
		if qErr == nil && receipt != nil {
			if receipt.Resumed {
				_, _ = st.SendMessageIdempotent(ctx, &store.Message{
					ID:          msgID,
					FromURI:     fromURI,
					ToURI:       recipientURI,
					Channel:     "watch",
					Body:        body,
					DeliveredAt: &now,
					CreatedAt:   now,
				})
				return &DeliveryReport{
					DeliveryChannel: "codex_queue_resume",
					DeliveryState:   "transport_delivered",
					WakeupTriggered: true,
					MessageID:       msgID,
				}, nil
			}
			// Queued without confirmed resume: report honestly!
			_, _ = st.SendMessageIdempotent(ctx, &store.Message{
				ID:        msgID,
				FromURI:   fromURI,
				ToURI:     recipientURI,
				Channel:   "watch",
				Body:      body,
				CreatedAt: now,
			})
			return &DeliveryReport{
				DeliveryChannel: "codex_queued_only",
				DeliveryState:   "queued_unread",
				WakeupTriggered: false,
				MessageID:       msgID,
				Warning:         receipt.Warning,
			}, nil
		}
	}

	// 3. Fallback: durable SQLite mailbox (never claims woken or received!).
	if sub == nil && mgr != nil {
		rRes, rErr := mgr.RouteMessage(ctx, runtime.RouteMessageRequest{
			FromURI:  fromURI,
			ToURI:    recipientURI,
			Channel:  "watch",
			Body:     body,
			Delivery: "queue",
		})
		if rErr != nil {
			return nil, rErr
		}
		return &DeliveryReport{
			DeliveryChannel: rRes.DeliveryActual,
			DeliveryState:   "queued_unread",
			WakeupTriggered: false,
			MessageID:       rRes.MessageID,
		}, nil
	}

	if _, err := st.SendMessageIdempotent(ctx, &store.Message{
		ID:        msgID,
		FromURI:   fromURI,
		ToURI:     recipientURI,
		Channel:   "watch",
		Body:      body,
		CreatedAt: now,
	}); err != nil {
		return nil, err
	}
	return &DeliveryReport{
		DeliveryChannel: "queued_mailbox",
		DeliveryState:   "queued_unread",
		WakeupTriggered: false,
		MessageID:       msgID,
	}, nil
}

func formatWatchNotificationBody(res *WatchResult, sub *store.WatchSubscription) string {
	var b strings.Builder
	turnID := res.ObservedTurnID
	if turnID == "" {
		turnID = "unknown"
	}
	turnStatus := res.TurnStatus
	if turnStatus == "" {
		turnStatus = res.Session.Status
	}
	endReason := res.EndReason
	if endReason == "" {
		endReason = turnStatus
	}

	switch {
	case res.EventKind == "session_stopped" || res.EventKind == "session_crashed" || turnStatus == "stopped" || turnStatus == "crashed":
		fmt.Fprintf(&b, "[LAP Lifecycle] Session %s terminated (event=%s, status=%s, reason=%s, lastTurn=%s#%d)",
			res.Session.SessionURI, res.EventKind, turnStatus, endReason, turnID, res.TurnSeq)
	case res.WorkPending:
		fmt.Fprintf(&b, "[LAP Lifecycle] Turn %s (#%d) paused on %s (event=%s, workPending=true, reason=%s, activeChildren=%d; NOT final completion)",
			turnID, res.TurnSeq, res.Session.SessionURI, res.EventKind, endReason, len(res.ActiveChildren))
	case res.EventKind == "turn_quiescent":
		fmt.Fprintf(&b, "[LAP Lifecycle] Turn %s (#%d) observed quiescent on %s (event=turn_quiescent, turnStatus=%s, reason=%s, sessionStatus=%s, workPending=false — observed turn quiescence, not guaranteed overall task completion)",
			turnID, res.TurnSeq, res.Session.SessionURI, turnStatus, endReason, res.Session.Status)
	default:
		fmt.Fprintf(&b, "[LAP Lifecycle] Turn %s (#%d) reached %s on %s (event=%s, reason=%s, sessionStatus=%s, workPending=false)",
			turnID, res.TurnSeq, turnStatus, res.Session.SessionURI, res.EventKind, endReason, res.Session.Status)
	}

	if res.Session.Title != "" {
		fmt.Fprintf(&b, " — %s", res.Session.Title)
	}
	if res.Worktree != nil {
		fmt.Fprintf(&b, "\nWorktree: %s (dirty=%t, commitsAhead=%d, changedFiles=%d)",
			res.Worktree.Branch, res.Worktree.Dirty, res.Worktree.CommitsAhead, len(res.Worktree.ChangedFiles))
	}

	freshness := res.EvidenceFreshness
	sourceKind := ""
	var rawOffset int64
	if res.Evidence != nil {
		if freshness == "" {
			freshness = res.Evidence.Freshness
		}
		sourceKind = res.Evidence.SourceKind
		rawOffset = res.Evidence.RawOffset
	}
	if freshness == "" {
		freshness = "fresh"
	}
	fmt.Fprintf(&b, "\nEvidence: freshness=%s source=%s offset=%d", freshness, sourceKind, rawOffset)

	if sub != nil && !sub.Once {
		fmt.Fprintf(&b, "\nSubscription: %s (status=active, continuous=true — continues watching subsequent turns; cancel via agents wait --cancel %s)",
			sub.ID, sub.ID)
	}

	if strings.TrimSpace(res.LatestOutput) != "" {
		out := strings.TrimSpace(res.LatestOutput)
		if len(out) > 1600 {
			out = out[:1597] + "..."
		}
		fmt.Fprintf(&b, "\n\nLatest Output:\n%s", out)
	}
	return b.String()
}

// DescribeNotifyChannel returns a concise human/agent-readable description of how a completion
// pushback will be delivered to recipientURI.
func DescribeNotifyChannel(ctx context.Context, st *store.Store, recipientURI string) (channel string, note string) {
	sess, _ := st.GetSession(ctx, recipientURI)
	drv, _ := runtime.ParseSessionURI(recipientURI)
	var surf string
	if sess != nil {
		sum := store.SummarizeSession(*sess)
		drv = sum.Driver
		surf = sum.Surface
		if strings.TrimSpace(sess.SocketPath) != "" {
			return "pushed_live", "Will push live over the recipient's Peer UDS (.sock) immediately upon completion."
		}
	}
	switch strings.ToLower(strings.TrimSpace(drv)) {
	case "codex":
		return "codex_queue_resume", "Will deliver via `codex queue --thread <id> --resume` (waking the Codex thread automatically) with SQLite mailbox fallback."
	case "claude-code", "claude":
		return "hook_or_mailbox", "Will write to LAP mailbox; injected automatically if Claude hooks (`agents hook-check`) are enabled, or readable via session_read(view='inbox')."
	case "antigravity":
		if surf == "app" || surf == "ide" {
			return "queued_mailbox", "Will write to LAP mailbox (`session_read(view='inbox')`). Note: Antigravity App GUI cannot be woken externally from idle; for instant OS-level wakeup while idle, run `agents wait <target-uri>` as a background shell command."
		}
		return "queued_mailbox", "Will write to LAP mailbox (`session_read(view='inbox')`)."
	default:
		return "queued_mailbox", "Will write to LAP mailbox (`session_read(view='inbox')`)."
	}
}

// NewSubscriptionID returns a unique durable watch subscription identifier.
func NewSubscriptionID() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err == nil {
		return "sub-" + hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("sub-%d", time.Now().UnixNano())
}

// SubscriptionDedupKey computes a stable deduplication key for an active watch subscription.
func SubscriptionDedupKey(targetURI, subscriberURI, turnScope, waitUntil, targetTurnID string, once bool) string {
	return fmt.Sprintf("%s|%s|%s|%s|%s|%t",
		strings.TrimSpace(targetURI),
		strings.TrimSpace(subscriberURI),
		normalizeTurnScope(turnScope),
		normalizeWaitUntil(waitUntil),
		strings.TrimSpace(targetTurnID),
		once,
	)
}

// RunSubscriptionWorker executes a durable SQLite-backed watch subscription with lease renewal,
// cancellation checks, continuous multi-turn watching, and idempotent notification delivery.
func RunSubscriptionWorker(ctx context.Context, st *store.Store, mgr *runtime.Manager, subID string) error {
	pid := os.Getpid()
	acquired, err := st.TryAcquireSubscriptionLease(ctx, subID, pid, 10*time.Second)
	if err != nil {
		return err
	}
	if !acquired {
		return nil
	}

	leaseCtx, cancelLease := context.WithCancel(ctx)
	defer cancelLease()
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-leaseCtx.Done():
				return
			case <-ticker.C:
				ok, rErr := st.RenewSubscriptionLease(leaseCtx, subID, pid, 10*time.Second)
				if rErr != nil || !ok {
					return
				}
			}
		}
	}()

	sub, err := st.GetSubscription(ctx, subID)
	if err != nil {
		return err
	}
	currentScope := normalizeTurnScope(sub.TurnScope)
	currentBaseline := sub.BaselineTurnSeq
	targetTurnID := sub.TargetTurnID
	waitUntil := normalizeWaitUntil(sub.WaitUntil)

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		sub, err = st.GetSubscription(ctx, subID)
		if err != nil {
			return err
		}
		if sub.Status != "active" {
			return nil
		}

		now := time.Now().UnixMilli()
		expired := sub.ExpiresAtMs > 0 && now >= sub.ExpiresAtMs

		sliceTimeout := 1 * time.Second
		if expired {
			sliceTimeout = 10 * time.Millisecond
		} else if sub.ExpiresAtMs > 0 {
			rem := time.Duration(sub.ExpiresAtMs-now) * time.Millisecond
			if rem < sliceTimeout {
				sliceTimeout = rem
			}
		}

		res, wErr := WaitForCompletion(ctx, st, mgr, WatchOptions{
			SessionURI:      sub.TargetURI,
			TurnID:          targetTurnID,
			TurnScope:       currentScope,
			WaitUntil:       waitUntil,
			BaselineTurnSeq: currentBaseline,
			Timeout:         sliceTimeout,
			PollInterval:    100 * time.Millisecond,
			RefreshInterval: 250 * time.Millisecond,
		})
		if wErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if expired {
				_ = st.MarkSubscriptionTimedOut(ctx, subID, wErr.Error())
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
			continue
		}

		if res == nil || res.TimedOut {
			if expired {
				lastErr := "subscription expired before matching turn completed"
				if res != nil && res.RefreshError != "" {
					lastErr = res.RefreshError
				}
				_ = st.MarkSubscriptionTimedOut(ctx, subID, lastErr)
				return nil
			}
			continue
		}

		// Re-check cancellation right before delivering notification.
		latestSub, gErr := st.GetSubscription(ctx, subID)
		if gErr != nil || latestSub == nil || latestSub.Status != "active" {
			return nil
		}
		sub = latestSub

		evSeq := res.LastEventSeq
		if evSeq <= 0 {
			evSeq, _ = st.LatestLifecycleEventSeq(ctx, sub.TargetURI)
		}
		if evSeq <= 0 {
			evSeq = res.TurnSeq
		}
		// Avoid duplicate delivery for the exact same already-recorded event.
		if evSeq > 0 && evSeq <= sub.LastEventSeq && res.TurnSeq <= currentBaseline && res.TurnStatus != "crashed" && waitUntil != "stopped" {
			if sub.Once {
				return nil
			}
			currentScope = "next"
			targetTurnID = ""
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(150 * time.Millisecond):
			}
			continue
		}

		rep, dErr := DeliverWatchNotificationForSub(ctx, st, mgr, res, sub.SubscriberURI, sub, evSeq)
		if dErr != nil {
			// Leave active so next iteration or reconcile can retry.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}

		isManagedStop := res.Session.Ownership == "managed" && res.TurnStatus == "stopped"
		markDelivered := sub.Once || res.TurnStatus == "crashed" || waitUntil == "stopped" || isManagedStop
		_ = st.RecordSubscriptionNotification(
			ctx,
			sub.ID,
			evSeq,
			res.TurnSeq,
			res.ObservedTurnID,
			res.TurnStatus,
			res.EndReason,
			rep.DeliveryChannel,
			rep.DeliveryState,
			rep.WakeupTriggered,
			rep.MessageID,
			markDelivered,
		)

		if markDelivered {
			return nil
		}

		// Continuous mode: advance baseline and keep watching subsequent turns!
		if res.TurnSeq > currentBaseline {
			currentBaseline = res.TurnSeq
		} else {
			currentBaseline++
		}
		currentScope = "next"
		targetTurnID = ""
	}
}

// ReconcileSubscriptions performs a fast (<1ms indexed) sweep for orphaned or expired watch
// subscriptions: delivers missed completions idempotently, marks expired subscriptions timed_out,
// and optionally respawns a single replacement worker for still-active orphaned subscriptions.
func ReconcileSubscriptions(ctx context.Context, st *store.Store, mgr *runtime.Manager, spawnWorker func(subID string)) int {
	if st == nil {
		return 0
	}
	now := time.Now().UnixMilli()
	subs, err := st.ListOrphanedOrExpiredSubscriptions(ctx, now, 20)
	if err != nil || len(subs) == 0 {
		return 0
	}

	reconciled := 0
	for i := range subs {
		sub := subs[i]
		if sub.Status != "active" {
			continue
		}

		// One fast fresh probe to catch any completion that happened while watcher was offline.
		res, wErr := WaitForCompletion(ctx, st, mgr, WatchOptions{
			SessionURI:      sub.TargetURI,
			TurnID:          sub.TargetTurnID,
			TurnScope:       normalizeTurnScope(sub.TurnScope),
			WaitUntil:       normalizeWaitUntil(sub.WaitUntil),
			BaselineTurnSeq: sub.BaselineTurnSeq,
			Timeout:         10 * time.Millisecond,
			PollInterval:    10 * time.Millisecond,
		})
		if wErr == nil && res != nil && !res.TimedOut {
			evSeq, _ := st.LatestLifecycleEventSeq(ctx, sub.TargetURI)
			if evSeq <= 0 {
				evSeq = res.TurnSeq
			}
			alreadyNotified := sub.LastEventSeq > 0 && evSeq <= sub.LastEventSeq && res.TurnSeq <= sub.BaselineTurnSeq
			if !alreadyNotified {
				rep, dErr := DeliverWatchNotificationForSub(ctx, st, mgr, res, sub.SubscriberURI, &sub, evSeq)
				if dErr == nil && rep != nil {
					markDelivered := sub.Once || res.TurnStatus == "stopped" || res.TurnStatus == "crashed"
					_ = st.RecordSubscriptionNotification(
						ctx,
						sub.ID,
						evSeq,
						res.TurnSeq,
						res.ObservedTurnID,
						res.TurnStatus,
						res.EndReason,
						rep.DeliveryChannel,
						rep.DeliveryState,
						rep.WakeupTriggered,
						rep.MessageID,
						markDelivered,
					)
					reconciled++
					if markDelivered {
						continue
					}
				}
			}
		}

		if sub.ExpiresAtMs > 0 && now >= sub.ExpiresAtMs {
			_ = st.MarkSubscriptionTimedOut(ctx, sub.ID, "subscription expired while watcher was offline")
			reconciled++
			continue
		}

		if spawnWorker != nil {
			spawnWorker(sub.ID)
			reconciled++
		}
	}
	return reconciled
}
