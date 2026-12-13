package engine

import (
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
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
	SessionURI       string
	TurnID           string
	TurnScope        string // "auto" (default) | "current" | "next"
	WaitUntil        string // "quiescent" (default) | "turn" | "stopped"
	BaselineTurnSeq  int64  // optional pre-captured baseline for background workers
	BaselineCaptured bool   // true when BaselineTurnSeq was already captured (including 0 before Turn 1)
	Timeout          time.Duration
	PollInterval     time.Duration
	RefreshInterval  time.Duration
	OnHeartbeat      func(beat int, sessionURI string)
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

	SubscriptionID      string               `json:"subscriptionId,omitempty"`
	Continuous          bool                 `json:"continuous,omitempty"`
	ObservedTurnID      string               `json:"observedTurnId,omitempty"`
	TurnSeq             int64                `json:"turnSeq,omitempty"`
	TurnStatus          string               `json:"turnStatus,omitempty"`
	EventKind           string               `json:"eventKind,omitempty"`
	TaskOutcome         string               `json:"taskOutcome,omitempty"`
	EndReason           string               `json:"endReason,omitempty"`
	WorkPending         bool                 `json:"workPending,omitempty"`
	ActiveChildren      []string             `json:"activeChildren,omitempty"`
	AlreadyTerminal     bool                 `json:"alreadyTerminal,omitempty"`
	InitialSnapshot     bool                 `json:"initialSnapshot,omitempty"`
	InitialSnapshotNote string               `json:"initialSnapshotNote,omitempty"`
	EvidenceFreshness   string               `json:"evidenceFreshness,omitempty"`
	ObservationMode     string               `json:"observationMode,omitempty"`
	MilestoneSummary    string               `json:"milestoneSummary,omitempty"`
	StalledForMs        int64                `json:"stalledForMs,omitempty"`
	BlockerDetail       string               `json:"blockerDetail,omitempty"`
	ReplyMessageID      string               `json:"replyMessageId,omitempty"`
	RefreshError        string               `json:"refreshError,omitempty"`
	Evidence            *ObservationEvidence `json:"evidence,omitempty"`
	WakeupCapability    string               `json:"wakeupCapability,omitempty"`
	WakeupTriggered     bool                 `json:"wakeupTriggered,omitempty"`
	DeliveryState       string               `json:"deliveryState,omitempty"`
	RecipientAcked      bool                 `json:"recipientAcked,omitempty"`
	LastEventSeq        int64                `json:"lastEventSeq,omitempty"`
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

// ComputeSubscriptionBaseline derives truthful initial subscription scope, turn/event baselines,
// and initial-snapshot metadata so:
//   - A currently in-flight running turn (#N) uses baselineTurnSeq = N-1 and IS notified when it completes.
//   - An already-quiescent or stopped historical session at turn #N (eventSeq=E) arms continuous "auto"
//     subscriptions with effectiveScope="next" and initialAlreadyTerminal=true, never re-delivering
//     pre-baseline historical events (<= E) as false new completions.
func ComputeSubscriptionBaseline(
	snap *TurnProbeSnapshot,
	lastEvSeq int64,
	requestedScope string,
	continuous bool,
) (effectiveScope string, baselineTurnSeq int64, baselineEventSeq int64, initialAlreadyTerminal bool, initialNote string) {
	normScope := normalizeTurnScope(requestedScope)
	baselineEventSeq = lastEvSeq
	if snap == nil {
		return normScope, 0, baselineEventSeq, false, ""
	}
	baselineTurnSeq = snap.TurnSeq
	for _, t := range snap.Turns {
		if t.TurnSeq > baselineTurnSeq {
			baselineTurnSeq = t.TurnSeq
		}
	}
	inFlight := snap.TurnState == "running" || snap.WorkPending || len(snap.ActiveChildren) > 0
	if inFlight {
		// Explicit --scope next MUST strictly wait for turns AFTER the current in-flight turn
		// (never decrementing baselineTurnSeq to include the current turn!).
		if normScope != "next" && snap.TurnState == "running" && baselineTurnSeq > 0 {
			baselineTurnSeq--
		}
		return normScope, baselineTurnSeq, baselineEventSeq, false, ""
	}
	initialAlreadyTerminal = snap.Freshness == "fresh"
	effectiveScope = normScope
	if continuous && normScope == "auto" {
		effectiveScope = "next"
	}
	if initialAlreadyTerminal {
		status := "idle"
		if snap.Session != nil && strings.TrimSpace(snap.Session.Status) != "" {
			status = snap.Session.Status
		}
		turnID := snap.LastCompletedTurnID
		if turnID == "" && len(snap.Turns) > 0 {
			turnID = snap.Turns[len(snap.Turns)-1].TurnID
		}
		if turnID != "" {
			initialNote = fmt.Sprintf("Target session is already %s at turn %s (#%d, eventSeq=%d); historical events <= baseline will not trigger false completion notifications — watching for new turns > #%d.",
				status, turnID, baselineTurnSeq, baselineEventSeq, baselineTurnSeq)
		} else {
			initialNote = fmt.Sprintf("Target session is already %s (eventSeq=%d); historical events <= baseline will not trigger false completion notifications — watching for new turns > #%d.",
				status, baselineEventSeq, baselineTurnSeq)
		}
	}
	return effectiveScope, baselineTurnSeq, baselineEventSeq, initialAlreadyTerminal, initialNote
}

// WaitForCompletion observes authoritative live session state via ProbeSessionTurnState using
// OS-kernel filesystem notifications (kqueue/inotify/ReadDirectoryChangesW) and PeerHost UDS
// `status.wait` push until the requested turn/quiescent/stopped condition is satisfied or
// opts.Timeout elapses. It NEVER declares completion from stale or unreadable sources.
func WaitForCompletion(ctx context.Context, st *store.Store, mgr *runtime.Manager, opts WatchOptions) (*WatchResult, error) {
	res, _, err := waitForCompletionWithSnapshot(ctx, st, mgr, opts)
	return res, err
}

func waitForCompletionWithSnapshot(ctx context.Context, st *store.Store, mgr *runtime.Manager, opts WatchOptions) (*WatchResult, *TurnProbeSnapshot, error) {
	opts.TurnScope = normalizeTurnScope(opts.TurnScope)
	opts.WaitUntil = normalizeWaitUntil(opts.WaitUntil)

	// Arm event watcher BEFORE initial probe so no event between probe and watch-arm is missed.
	watcher := newSessionEventWatcher(ctx, st, opts.PollInterval)
	defer watcher.Close()

	// Initial authoritative probe.
	snap, err := ProbeSessionTurnState(ctx, st, mgr, opts.SessionURI)
	if err != nil {
		return nil, nil, err
	}
	canonicalURI := snap.Session.SessionURI
	if watcher.UpdateTargets(snap) {
		// Re-probe once after attaching newly discovered file/UDS targets to close any startup race.
		if freshSnap, pErr := ProbeSessionTurnState(ctx, st, mgr, canonicalURI); pErr == nil && freshSnap != nil {
			snap = freshSnap
			watcher.UpdateTargets(snap)
		}
	}

	var deadlineTimer *time.Timer
	var deadlineCh <-chan time.Time
	hasDeadline := opts.Timeout > 0
	if hasDeadline {
		deadlineTimer = time.NewTimer(opts.Timeout)
		defer deadlineTimer.Stop()
		deadlineCh = deadlineTimer.C
	}

	var heartbeatTicker *time.Ticker
	var heartbeatCh <-chan time.Time
	beatCount := 0
	if opts.OnHeartbeat != nil {
		heartbeatTicker = time.NewTicker(3 * time.Second)
		defer heartbeatTicker.Stop()
		heartbeatCh = heartbeatTicker.C
	}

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
		if opts.TurnScope == "next" && !opts.BaselineCaptured && baselineTurnSeq == 0 {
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
	initialWasCrashed := snap != nil && snap.Freshness == "fresh" && (snap.TurnState == "crashed" || (snap.Session != nil && snap.Session.Status == "crashed"))
	lastSentinel, _ := st.WatchStoreSentinel(ctx, canonicalURI, "", false)

	for {
		matched, alreadyTerminal, matchedTurn := evaluateWatchMatch(snap, opts, boundTurnID, boundTurnSeq, baselineTurnSeq, initialPoll, initialWasCrashed)
		if matched {
			return buildWatchResultFromProbe(ctx, st, mgr, snap, matchedTurn, false, alreadyTerminal), snap, nil
		}
		initialPoll = false

		select {
		case <-ctx.Done():
			return nil, snap, ctx.Err()
		case <-deadlineCh:
			return buildWatchResultFromProbe(ctx, st, mgr, snap, nil, true, false), snap, nil
		case <-heartbeatCh:
			beatCount++
			opts.OnHeartbeat(beatCount, canonicalURI)
			continue
		case <-watcher.TargetWake():
		case <-watcher.StoreWake():
			curSentinel, sErr := st.WatchStoreSentinel(ctx, canonicalURI, "", false)
			if sErr == nil && curSentinel == lastSentinel {
				continue
			}
			if sErr == nil {
				lastSentinel = curSentinel
			}
		case <-watcher.FallbackTick():
		}

		nextSnap, pErr := ProbeSessionTurnState(ctx, st, mgr, canonicalURI)
		if pErr != nil {
			// If session row itself disappeared, propagate error.
			if _, gErr := st.GetSession(ctx, canonicalURI); gErr != nil {
				return nil, snap, pErr
			}
			snap.Freshness = "refresh_failed"
			snap.RefreshError = pErr.Error()
			snap.TurnState = "unknown"
			snap.Evidence.Freshness = "refresh_failed"
			snap.Evidence.RefreshError = pErr.Error()
			continue
		}
		snap = nextSnap
		watcher.UpdateTargets(snap)
		if curSentinel, sErr := st.WatchStoreSentinel(ctx, canonicalURI, "", false); sErr == nil {
			lastSentinel = curSentinel
		}
		initBinding(snap)
	}
}

func isTurnActivelyRunningOnSnap(snap *TurnProbeSnapshot, t *TurnRecord) bool {
	if snap == nil || t == nil {
		return false
	}
	if t.Status == "running" {
		return true
	}
	if snap.TurnState == "running" && snap.ActiveTurnID != "" && t.TurnID == snap.ActiveTurnID {
		return true
	}
	return false
}

func evaluateWatchMatch(
	snap *TurnProbeSnapshot,
	opts WatchOptions,
	boundTurnID string,
	boundTurnSeq int64,
	baselineTurnSeq int64,
	initialPoll bool,
	initialWasCrashed bool,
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
			if !isTurnActivelyRunningOnSnap(snap, t) && isTurnTerminalOrBlocked(t.Status) {
				if opts.WaitUntil == "quiescent" && t.Status == "completed" {
					if t.WorkPending || ((t.TurnSeq == snap.TurnSeq || (snap.ActiveTurnID != "" && t.TurnID == snap.ActiveTurnID)) && (snap.WorkPending || len(snap.ActiveChildren) > 0 || snap.TurnState == "running")) {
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
			if isTurnActivelyRunningOnSnap(snap, t) || !isTurnTerminalOrBlocked(t.Status) {
				continue
			}
			if opts.WaitUntil == "quiescent" && t.Status == "completed" {
				// If this turn is the latest/active turn and still has pending work or active children, wait.
				if t.WorkPending || ((t.TurnSeq == snap.TurnSeq || (snap.ActiveTurnID != "" && t.TurnID == snap.ActiveTurnID)) && (snap.WorkPending || len(snap.ActiveChildren) > 0 || snap.TurnState == "running")) {
					continue
				}
			}
			return true, false, t
		}
		// Never fire a duplicate completion notification when an already-notified turn's session
		// merely ages from idle -> stopped with no new turn (TurnSeq <= baselineTurnSeq), or when
		// the session was ALREADY crashed prior to subscribing (`initialWasCrashed` with no newer turn).
		if (snap.TurnState == "crashed" && (!initialWasCrashed || snap.TurnSeq > baselineTurnSeq)) || (snap.TurnState == "stopped" && snap.TurnSeq > baselineTurnSeq) {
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
		if !isTurnActivelyRunningOnSnap(snap, bt) {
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
			if bt.Status == "completed" && !bt.WorkPending && len(snap.ActiveChildren) == 0 && !(snap.TurnState == "running" && snap.ActiveTurnID == bt.TurnID) {
				// Bound turn completed cleanly with no pending work of its own — return it immediately
				// even if a consecutive Turn N+1 has already started!
				return true, false, bt
			}
		} else if opts.WaitUntil == "turn" {
			return false, false, nil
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
	} else if snap.Freshness == "fresh" && sess.Status == "stopped" && turnStatus != "crashed" {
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
	} else if snap.Freshness == "fresh" && sess.Status == "crashed" {
		turnStatus = "crashed"
		endReason = "process_crashed"
		workPending = false
	}
	if latestOut == "" {
		if matchedTurn == nil ||
			((snap.LastCompletedTurnID == "" || matchedTurn.TurnID == "" || snap.LastCompletedTurnID == matchedTurn.TurnID) &&
				(snap.TurnSeq == 0 || matchedTurn.TurnSeq == 0 || snap.TurnSeq == matchedTurn.TurnSeq)) {
			latestOut = snap.LastTurnOutput
		}
	}
	if latestOut == "" {
		if matchedTurn != nil && matchedTurn.TurnID != "" {
			latestOut = latestTurnScopedOutput(ctx, st, mgr, sess.SessionURI, matchedTurn.TurnID, false)
		} else {
			latestOut = LatestSessionOutput(ctx, st, mgr, sess.SessionURI)
		}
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

	out := &WatchResult{
		Session:           summary,
		TimedOut:          timedOut,
		LatestOutput:      latestOut,
		Worktree:          wtSummary,
		ObservedTurnID:    observedTurnID,
		TurnSeq:           turnSeq,
		TurnStatus:        turnStatus,
		EventKind:         eventKind,
		TaskOutcome:       DeriveTaskOutcome(eventKind, turnStatus, timedOut),
		EndReason:         endReason,
		WorkPending:       workPending,
		ActiveChildren:    snap.ActiveChildren,
		AlreadyTerminal:   alreadyTerminal,
		InitialSnapshot:   alreadyTerminal,
		EvidenceFreshness: snap.Freshness,
		ObservationMode:   snap.ObservationMode,
		MilestoneSummary:  snap.MilestoneSummary,
		BlockerDetail:     snap.BlockerDetail,
		RefreshError:      snap.RefreshError,
		Evidence:          &evCopy,
		WakeupCapability:  summary.WakeupCapability,
		LastEventSeq:      lastEventSeq,
	}
	if !timedOut && out.EventKind != "" && snap.Freshness == "fresh" {
		EnsureWatchResultLifecycleEvent(ctx, st, sess.SessionURI, out, &evCopy)
	}
	return out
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

// latestTurnScopedOutput returns the assistant output for a specific turnID when transcript
// events carry explicit turnIDs, preventing Turn #(N-1)'s output from leaking into Turn #N.
// When transcript events are unscoped (e.g. external observed transcripts with empty TurnID)
// or allowUnscoped is true, it falls back to LatestSessionOutput.
func latestTurnScopedOutput(ctx context.Context, st *store.Store, mgr *runtime.Manager, sessionURI, turnID string, allowUnscoped bool) string {
	turnID = strings.TrimSpace(turnID)
	if turnID == "" {
		return LatestSessionOutput(ctx, st, mgr, sessionURI)
	}
	_ = indexer.EnsureSessionIndexed(ctx, st, sessionURI)
	events, err := st.ListTranscriptEvents(ctx, sessionURI)
	if err != nil {
		return ""
	}
	sawScopedAssistant := false
	for i := len(events) - 1; i >= 0; i-- {
		if !strings.EqualFold(strings.TrimSpace(events[i].Role), "assistant") || strings.TrimSpace(events[i].TextSnippet) == "" {
			continue
		}
		evTID := strings.TrimSpace(events[i].TurnID)
		if evTID != "" {
			sawScopedAssistant = true
			if evTID == turnID {
				return truncateOutput(events[i].TextSnippet, 2000)
			}
		}
	}
	if sawScopedAssistant && !allowUnscoped {
		return ""
	}
	return LatestSessionOutput(ctx, st, mgr, sessionURI)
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
			if existing[0].SteeredTurnID != "" {
				ch = "pushed_live"
			} else if existing[0].CodexQueued && existing[0].DeliveredAt == nil {
				ch = "codex_queued_only"
			}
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
				MessageID: msgID,
				FromURI:   fromURI,
				ToURI:     recipientURI,
				Channel:   "watch",
				Body:      body,
				Delivery:  "push",
			}); rErr == nil && rRes != nil {
				delivState := "queued_unread"
				if rRes.WakeupTriggered {
					delivState = "transport_delivered"
				}
				return &DeliveryReport{
					DeliveryChannel: rRes.DeliveryActual,
					DeliveryState:   delivState,
					WakeupTriggered: rRes.WakeupTriggered,
					MessageID:       rRes.MessageID,
					Warning:         rRes.DeliveryWarning,
				}, nil
			}
		} else {
			pushCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, pErr := rpc.CallUnix(pushCtx, recipientSess.SocketPath, "message.push", map[string]any{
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

	// 2. Opt-in Antigravity App Sidecar Bridge (`agentapi send-message <conversationId> <body>`).
	drv, threadID := runtime.ParseSessionURI(recipientURI)
	var recipientSum *store.SessionSummary
	if recipientSess != nil {
		sum := store.SummarizeSession(*recipientSess)
		recipientSum = &sum
		if recipientSess.Driver != "" {
			drv = recipientSess.Driver
		}
	}
	if (strings.EqualFold(drv, "antigravity") || strings.EqualFold(drv, "agy")) && threadID != "" &&
		recipientSum != nil && strings.EqualFold(recipientSum.Surface, "app") && runtime.IsAntigravitySidecarAlive(ctx) {
		if sErr := runtime.CallAntigravitySidecarSend(ctx, threadID, body); sErr == nil {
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
				DeliveryChannel: "antigravity_sidecar_push",
				DeliveryState:   "transport_delivered",
				WakeupTriggered: true,
				MessageID:       msgID,
			}, nil
		}
	}

	// 3. Use the same owner-aware route as direct peer messages.
	if strings.EqualFold(drv, "codex") && threadID != "" {
		r, err := runtime.DeliverCodexMessage(ctx, st, recipientSess, threadID, &store.Message{
			ID: msgID, FromURI: fromURI, ToURI: recipientURI, Channel: "watch", Body: body, CreatedAt: now})
		if err != nil {
			return nil, err
		}
		channel, state := r.DeliveryActual, "queued_unread"
		if r.SteeredTurnID != "" || r.WakeupTriggered {
			state = "transport_delivered"
		} else if r.CodexQueued {
			channel = "codex_queued_only"
		}
		return &DeliveryReport{DeliveryChannel: channel, DeliveryState: state, WakeupTriggered: r.WakeupTriggered, MessageID: msgID, Warning: r.DeliveryWarning}, nil
	}

	// 4. Fallback: durable SQLite mailbox (never claims woken or received!).
	fallbackChannel := "queued_mailbox"
	if recipientSum != nil {
		switch recipientSum.WakeupCapability {
		case "claude_hook_next_turn":
			if recipientSess != nil && (recipientSess.Ownership == "attached" || strings.Contains(recipientSess.CapabilitiesJSON, `"hookAttached":true`)) {
				fallbackChannel = "claude_hook_pending"
			}
		case "antigravity_hook_next_turn":
			fallbackChannel = "antigravity_hook_pending"
		}
	}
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
		ch := rRes.DeliveryActual
		if ch == "queued_mailbox" && fallbackChannel != "queued_mailbox" {
			ch = fallbackChannel
		}
		return &DeliveryReport{
			DeliveryChannel: ch,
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
		DeliveryChannel: fallbackChannel,
		DeliveryState:   "queued_unread",
		WakeupTriggered: false,
		MessageID:       msgID,
	}, nil
}

// DeriveTaskOutcome maps a lifecycle event kind / turn status / timeout flag into the canonical
// LAP TaskOutcome enum ("succeeded", "failed", "cancelled", "timed_out", "blocked").
func DeriveTaskOutcome(eventKind, status string, timedOut bool) string {
	if timedOut || eventKind == "timed_out" || status == "timed_out" {
		return "timed_out"
	}
	if eventKind == "session_blocked" || status == "blocked" {
		return "blocked"
	}
	if eventKind == "turn_failed" || eventKind == "session_crashed" || status == "failed" || status == "crashed" || status == "error" {
		return "failed"
	}
	if eventKind == "turn_interrupted" || eventKind == "session_stopped" || status == "interrupted" || status == "cancelled" || status == "stopped" {
		return "cancelled"
	}
	return "succeeded"
}

func scopeMilestoneFP(turnSeq int64, fp string) string {
	fp = strings.TrimSpace(fp)
	if fp == "" || turnSeq <= 0 {
		return fp
	}
	prefix := fmt.Sprintf("t%d:", turnSeq)
	if strings.HasPrefix(fp, prefix) {
		return fp
	}
	return prefix + fp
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
	outcome := strings.TrimSpace(res.TaskOutcome)
	if outcome == "" {
		outcome = DeriveTaskOutcome(res.EventKind, turnStatus, res.TimedOut)
	}

	obsMode := res.ObservationMode
	if obsMode == "" && res.Evidence != nil {
		obsMode = res.Evidence.ObservationMode
	}
	if obsMode == "" {
		obsMode = "polled_degraded"
	}

	prefix := "[LAP Lifecycle]"
	if res.InitialSnapshot || res.AlreadyTerminal {
		prefix = "[LAP Lifecycle | Initial Snapshot — pre-existing state before watch; no new turn executed]"
	}
	switch {
	case res.EventKind == "timed_out":
		fmt.Fprintf(&b, "%s Delegated task timed out on %s (event=timed_out, outcome=timed_out, lastStatus=%s, lastTurn=%s#%d)",
			prefix, res.Session.SessionURI, turnStatus, turnID, res.TurnSeq)
	case res.EventKind == "turn_started":
		fmt.Fprintf(&b, "%s Turn %s (#%d) started on %s (event=turn_started, observationMode=%s)",
			prefix, turnID, res.TurnSeq, res.Session.SessionURI, obsMode)
	case res.EventKind == "peer_reply":
		fmt.Fprintf(&b, "%s Peer reply from %s (event=peer_reply, replyMessageId=%s)",
			prefix, res.Session.SessionURI, res.ReplyMessageID)
	case res.EventKind == "session_blocked":
		detail := strings.TrimSpace(res.BlockerDetail)
		if detail != "" {
			fmt.Fprintf(&b, "%s Session %s BLOCKED (event=session_blocked, outcome=blocked, reason=%s, detail=%s)",
				prefix, res.Session.SessionURI, endReason, detail)
		} else {
			fmt.Fprintf(&b, "%s Session %s BLOCKED (event=session_blocked, outcome=blocked, reason=%s)",
				prefix, res.Session.SessionURI, endReason)
		}
	case res.EventKind == "turn_progress":
		fmt.Fprintf(&b, "%s Milestone progress on %s (event=turn_progress, turn=%s#%d, observationMode=%s, milestone=%s)",
			prefix, res.Session.SessionURI, turnID, res.TurnSeq, obsMode, res.MilestoneSummary)
	case res.EventKind == "stall_detected":
		var rawOff int64
		if res.Evidence != nil {
			rawOff = res.Evidence.RawOffset
		}
		fmt.Fprintf(&b, "%s No-progress patrol alert on %s (event=stall_detected, turn=%s#%d, stalledFor=%s, observationMode=%s, rawOffset=%d)",
			prefix, res.Session.SessionURI, turnID, res.TurnSeq, (time.Duration(res.StalledForMs) * time.Millisecond).Round(time.Millisecond), obsMode, rawOff)
	case res.EventKind == "session_stopped" || res.EventKind == "session_crashed" || turnStatus == "stopped" || turnStatus == "crashed":
		fmt.Fprintf(&b, "%s Session %s terminated (event=%s, status=%s, reason=%s, outcome=%s, lastTurn=%s#%d)",
			prefix, res.Session.SessionURI, res.EventKind, turnStatus, endReason, outcome, turnID, res.TurnSeq)
	case res.WorkPending:
		fmt.Fprintf(&b, "%s Turn %s (#%d) paused on %s (event=%s, workPending=true, reason=%s, activeChildren=%d; NOT final completion)",
			prefix, turnID, res.TurnSeq, res.Session.SessionURI, res.EventKind, endReason, len(res.ActiveChildren))
	case res.EventKind == "turn_quiescent":
		fmt.Fprintf(&b, "%s Turn %s (#%d) observed quiescent on %s (event=turn_quiescent, outcome=%s, turnStatus=%s, reason=%s, sessionStatus=%s, workPending=false — observed turn quiescence, not guaranteed overall task completion)",
			prefix, turnID, res.TurnSeq, res.Session.SessionURI, outcome, turnStatus, endReason, res.Session.Status)
	default:
		fmt.Fprintf(&b, "%s Turn %s (#%d) reached %s on %s (event=%s, outcome=%s, reason=%s, sessionStatus=%s, workPending=false)",
			prefix, turnID, res.TurnSeq, turnStatus, res.Session.SessionURI, res.EventKind, outcome, endReason, res.Session.Status)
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
	fmt.Fprintf(&b, "\nEvidence: freshness=%s source=%s observationMode=%s offset=%d", freshness, sourceKind, obsMode, rawOffset)
	if res.Evidence != nil && res.Evidence.ProgressObservable != nil && !*res.Evidence.ProgressObservable {
		fmt.Fprintf(&b, " progressObservable=false")
	}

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
		return "codex_queue_resume", "Will try turn/steer on the owning Codex app-server first, with queue or mailbox fallback when unavailable."
	case "claude-code", "claude":
		return "hook_or_mailbox", "Will write to LAP mailbox; injected automatically if Claude hooks (`agents hook-check`) are enabled, or readable via session_read(view='inbox')."
	case "antigravity", "agy":
		if sess != nil {
			sum := store.SummarizeSession(*sess)
			if sum.WakeupCapability == "antigravity_sidecar_push" {
				return "antigravity_sidecar_push", "Will deliver via the user-enabled Antigravity App Sidecar (`agentapi send-message`), waking the App conversation from idle (recipientRead stays false until acknowledged)."
			}
			if sum.WakeupCapability == "antigravity_hook_next_turn" {
				return "antigravity_hook_pending", "Will write to LAP mailbox; injected on the next Antigravity invocation or pre-stop via `hooks.json` (`agents hook-check`), or enable the `LAP Peer Wakeup Bridge` Sidecar in Antigravity App for idle wakeup."
			}
		}
		if surf == "app" {
			return "queued_mailbox", "Will write to LAP mailbox (`session_read(view='inbox')`). Note: Antigravity App GUI cannot be woken externally from idle unless you enable the optional `LAP Peer Wakeup Bridge` Sidecar (`agents setup --antigravity`); alternatively run `agents wait <target-uri>` as a background shell command."
		}
		if surf == "ide" {
			return "queued_mailbox", "Will write to LAP mailbox (`session_read(view='inbox')`). Antigravity IDE does not support Sidecars and cannot be woken externally from idle; install `hooks.json` (`agents setup --antigravity`) for next-invocation injection, or run `agents wait <target-uri>` as a background command."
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
	return SubscriptionDedupKeyWithFilter(targetURI, subscriberURI, turnScope, waitUntil, targetTurnID, once, "", 0)
}

// SubscriptionDedupKeyWithFilter computes a filter- and task-baseline-aware deduplication key so
// subscriptions with different event filters (e.g. default final,blocker vs explicit patrol) or
// different task baselines never hijack or overwrite one another.
func SubscriptionDedupKeyWithFilter(targetURI, subscriberURI, turnScope, waitUntil, targetTurnID string, once bool, eventFilter string, baselineTurnSeq int64) string {
	filter := strings.TrimSpace(eventFilter)
	if filter == "" {
		filter = store.DefaultWatchEventFilter
	}
	if once {
		return fmt.Sprintf("%s|%s|%s|%s|%s|once|%s|base:%d",
			strings.TrimSpace(targetURI),
			strings.TrimSpace(subscriberURI),
			normalizeTurnScope(turnScope),
			normalizeWaitUntil(waitUntil),
			strings.TrimSpace(targetTurnID),
			filter,
			baselineTurnSeq,
		)
	}
	return fmt.Sprintf("%s|%s|%s|%s|%s|continuous|%s",
		strings.TrimSpace(targetURI),
		strings.TrimSpace(subscriberURI),
		normalizeTurnScope(turnScope),
		normalizeWaitUntil(waitUntil),
		strings.TrimSpace(targetTurnID),
		filter,
	)
}

func nextSubscriptionPatrolDelay(sub *store.WatchSubscription, snap *TurnProbeSnapshot, state *subscriptionPatrolState, currentBaseline int64) (time.Duration, bool) {
	if sub == nil || snap == nil || snap.Freshness != "fresh" || state == nil {
		return 0, false
	}
	_, cats := store.EffectiveEventCategories(sub)
	now := time.Now().UnixMilli()
	var earliest int64

	if cats["milestone"] && sub.ProgressIntervalMs > 0 && shouldEmitTurnProgress(snap, currentBaseline) &&
		snap.MilestoneFP != "" && snap.MilestoneFP != sub.LastMilestoneFP {
		lastRef := sub.LastProgressAtMs
		if sub.CreatedAt > lastRef {
			lastRef = sub.CreatedAt
		}
		due := lastRef + sub.ProgressIntervalMs
		if earliest == 0 || due < earliest {
			earliest = due
		}
	}

	if cats["stall"] && sub.StallTimeoutMs > 0 && shouldPatrolForStall(snap, currentBaseline) && sub.StallAlertCount < 3 {
		window := sub.StallTimeoutMs << uint(sub.StallAlertCount)
		due := state.lastActivityAtMs + window
		if sub.LastStallAtMs > 0 {
			minGap := sub.LastStallAtMs + sub.StallTimeoutMs
			if minGap > due {
				due = minGap
			}
		}
		if earliest == 0 || due < earliest {
			earliest = due
		}
	}

	if earliest == 0 {
		return 0, false
	}
	remMs := earliest - now
	if remMs < 5 {
		remMs = 5
	}
	return time.Duration(remMs) * time.Millisecond, true
}

const subscriberEndedReason = "subscriber session ended"

// subscriberEnded reports whether the session that receives this subscription's notifications has
// ended, judged from its stored row and the driver's process liveness. Unknown subscribers count as live.
func subscriberEnded(ctx context.Context, st *store.Store, subscriberURI string) bool {
	uri := strings.TrimSpace(subscriberURI)
	if uri == "" {
		return false
	}
	sess, err := st.GetSession(ctx, uri)
	return err == nil && indexer.SessionEnded(sess)
}

// RunSubscriptionWorker executes a durable SQLite-backed watch subscription using event-driven
// OS filesystem notifications (fsnotify) and PeerHost UDS `status.wait` push, with zero periodic
// polling loops and zero periodic SQLite lease heartbeat writes.
func RunSubscriptionWorker(ctx context.Context, st *store.Store, mgr *runtime.Manager, subID string) error {
	pid := os.Getpid()
	sub, err := st.GetSubscription(ctx, subID)
	if err != nil {
		return err
	}
	if sub.Status != "active" {
		return nil
	}

	leaseTTL := 24 * time.Hour
	if sub.ExpiresAtMs > 0 {
		rem := time.Until(time.UnixMilli(sub.ExpiresAtMs)) + 5*time.Minute
		if rem < 1*time.Minute {
			rem = 1 * time.Minute
		}
		if rem > 48*time.Hour {
			rem = 48 * time.Hour
		}
		leaseTTL = rem
	}

	var acquired bool
	for attempt := 0; attempt < 4; attempt++ {
		acquired, err = st.TryAcquireSubscriptionLease(ctx, subID, pid, leaseTTL)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt < 3 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(30 * time.Millisecond):
			}
		}
	}
	if err != nil {
		return err
	}
	if !acquired {
		return nil
	}
	defer func() {
		_ = st.ReleaseSubscriptionLease(context.Background(), subID, pid)
	}()

	sub, err = st.GetSubscription(ctx, subID)
	if err != nil {
		return err
	}
	if sub.Status != "active" {
		return nil
	}

	currentScope := normalizeTurnScope(sub.TurnScope)
	currentBaseline := sub.BaselineTurnSeq
	targetTurnID := sub.TargetTurnID
	waitUntil := normalizeWaitUntil(sub.WaitUntil)
	_, initCats := store.EffectiveEventCategories(sub)
	includeReply := initCats["reply"]

	patrolState := subscriptionPatrolState{
		lastActivityAtMs:        time.Now().UnixMilli(),
		lastObservedOffset:      -1,
		lastObservedBgLogBytes:  -1,
		lastObservedTurnSeq:     currentBaseline,
		lastObservedMilestoneFP: sub.LastMilestoneFP,
		lastChildCount:          -1,
	}

	// Arm event watcher BEFORE initial probe so no filesystem/UDS/store event is missed.
	watcher := newSessionEventWatcher(ctx, st, 0)
	defer watcher.Close()

	var boundTurnID string
	var boundTurnSeq int64
	boundInitialized := false
	initialPoll := true
	initialWasCrashed := false
	initialCrashChecked := false

	initBinding := func(s *TurnProbeSnapshot) {
		if !initialCrashChecked && s != nil && s.Freshness == "fresh" {
			initialCrashChecked = true
			initialWasCrashed = s.TurnState == "crashed" || (s.Session != nil && s.Session.Status == "crashed")
		}
		if boundInitialized || s == nil || s.Freshness != "fresh" {
			return
		}
		boundInitialized = true
		if boundTurnID == "" && targetTurnID == "" && (currentScope == "auto" || currentScope == "current") {
			if s.TurnState == "running" || s.WorkPending || len(s.ActiveChildren) > 0 {
				boundTurnID = s.ActiveTurnID
				boundTurnSeq = s.TurnSeq
				if boundTurnSeq == 0 && len(s.Turns) > 0 {
					boundTurnSeq = s.Turns[len(s.Turns)-1].TurnSeq
				}
			}
		}
	}

	var lastSnap *TurnProbeSnapshot
	lastSentinel := ""

	probeAndSyncTargets := func() (*TurnProbeSnapshot, error) {
		snap, pErr := ProbeSessionTurnState(ctx, st, mgr, sub.TargetURI)
		if pErr != nil {
			return nil, pErr
		}
		if watcher.UpdateTargets(snap) {
			if freshSnap, pErr2 := ProbeSessionTurnState(ctx, st, mgr, snap.Session.SessionURI); pErr2 == nil && freshSnap != nil {
				snap = freshSnap
				watcher.UpdateTargets(snap)
			}
		}
		lastSnap = snap
		if s, sErr := st.WatchStoreSentinel(ctx, snap.Session.SessionURI, subID, includeReply); sErr == nil {
			lastSentinel = s
		}
		initBinding(snap)
		return snap, nil
	}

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
		if sub.BaselineTurnSeq > currentBaseline {
			currentBaseline = sub.BaselineTurnSeq
			if normalizeTurnScope(sub.TurnScope) == "next" {
				currentScope = "next"
			}
			boundInitialized = false
			boundTurnID = ""
			boundTurnSeq = 0
		}

		now := time.Now().UnixMilli()
		expired := sub.ExpiresAtMs > 0 && now >= sub.ExpiresAtMs

		snap, pErr := probeAndSyncTargets()
		if pErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if expired {
				handleSubscriptionTimeout(ctx, st, mgr, sub, nil, pErr.Error())
				return nil
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}

		evalOpts := WatchOptions{
			SessionURI:       sub.TargetURI,
			TurnID:           targetTurnID,
			TurnScope:        currentScope,
			WaitUntil:        waitUntil,
			BaselineTurnSeq:  currentBaseline,
			BaselineCaptured: true,
		}
		matched, alreadyTerminal, matchedTurn := evaluateWatchMatch(snap, evalOpts, boundTurnID, boundTurnSeq, currentBaseline, initialPoll, initialWasCrashed)
		initialPoll = false

		if matched {
			res := buildWatchResultFromProbe(ctx, st, mgr, snap, matchedTurn, false, alreadyTerminal)

			// Re-check cancellation right before delivering notification.
			latestSub, gErr := st.GetSubscription(ctx, subID)
			if gErr != nil || latestSub == nil || latestSub.Status != "active" {
				return nil
			}
			sub = latestSub
			_, subCats := store.EffectiveEventCategories(sub)

			// Check any pending direct peer replies before delivering turn completion/blocker (opt-in "reply").
			if subCats["reply"] && snap.Freshness == "fresh" {
				deliverDirectPeerReplies(ctx, st, mgr, sub, snap)
			}

			skipDeliver := false
			if res.EventKind == "session_blocked" {
				if !subCats["blocker"] {
					skipDeliver = true
				} else {
					blockerKey := fmt.Sprintf("%d:%s:%s", res.TurnSeq, res.EndReason, res.BlockerDetail)
					if blockerKey == patrolState.lastBlockedKey {
						if res.TurnSeq > currentBaseline {
							currentBaseline = res.TurnSeq
						}
						currentScope = "next"
						targetTurnID = ""
						boundInitialized = false
						boundTurnID = ""
						boundTurnSeq = 0
						skipDeliver = true
					} else {
						patrolState.lastBlockedKey = blockerKey
					}
				}
			}

			evSeq := res.LastEventSeq
			if evSeq <= 0 {
				evSeq, _ = st.LatestLifecycleEventSeq(ctx, sub.TargetURI)
			}
			if evSeq <= 0 {
				evSeq = res.TurnSeq
			}

			// Guard 0: Strict next-scope baseline enforcement — never re-deliver turns <= currentBaseline
			// or pre-baseline historical events <= BaselineEventSeq (including pre-baseline crashes).
			if !skipDeliver && currentScope == "next" && waitUntil != "stopped" {
				preBaselineEv := sub.BaselineEventSeq > 0 && evSeq > 0 && evSeq <= sub.BaselineEventSeq
				if (res.TurnStatus != "crashed" && (res.TurnSeq <= currentBaseline || preBaselineEv)) ||
					(res.TurnStatus == "crashed" && preBaselineEv && res.TurnSeq <= currentBaseline) {
					targetTurnID = ""
					skipDeliver = true
				}
			}

			// Guard 1: Never fire a false async completion wakeup for a pre-baseline historical event
			// when arming a continuous/auto subscription on an already-quiescent or stopped session.
			if !skipDeliver {
				preBaselineHistorical := sub.LastEventSeq == 0 &&
					(res.AlreadyTerminal || (sub.BaselineEventSeq > 0 && evSeq > 0 && evSeq <= sub.BaselineEventSeq)) &&
					res.TurnSeq <= currentBaseline &&
					res.TurnStatus != "crashed" &&
					waitUntil != "stopped" &&
					!sub.Once &&
					normalizeTurnScope(sub.TurnScope) != "current"
				if preBaselineHistorical {
					currentScope = "next"
					targetTurnID = ""
					boundInitialized = false
					boundTurnID = ""
					boundTurnSeq = 0
					skipDeliver = true
				}
			}

			// Guard 2: Avoid duplicate delivery for the exact same already-recorded event.
			if !skipDeliver && evSeq > 0 && evSeq <= sub.LastEventSeq && res.TurnSeq <= currentBaseline && res.TurnStatus != "crashed" && waitUntil != "stopped" {
				if sub.Once {
					return nil
				}
				currentScope = "next"
				targetTurnID = ""
				boundInitialized = false
				boundTurnID = ""
				boundTurnSeq = 0
				skipDeliver = true
			}

			if !skipDeliver {
				rep, dErr := DeliverWatchNotificationForSub(ctx, st, mgr, res, sub.SubscriberURI, sub, evSeq)
				if dErr != nil {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(250 * time.Millisecond):
					}
					continue
				}

				isManagedStop := res.Session.Ownership == "managed" && res.TurnStatus == "stopped"
				markDelivered := (sub.Once && res.EventKind != "session_blocked") || res.TurnStatus == "crashed" || waitUntil == "stopped" || isManagedStop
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
				_ = st.SetSubscriptionTaskOutcome(ctx, sub.ID, DeriveTaskOutcome(res.EventKind, res.TurnStatus, res.TimedOut))

				if markDelivered {
					return nil
				}

				// Continuous mode (or resumed after session_blocked): advance baseline and keep watching subsequent turns!
				if res.TurnSeq > currentBaseline {
					currentBaseline = res.TurnSeq
				} else {
					currentBaseline++
				}
				currentScope = "next"
				targetTurnID = ""
				boundInitialized = false
				boundTurnID = ""
				boundTurnSeq = 0
				// Nobody is left to wake for later turns: this notification stays in the mailbox, the watch ends.
				if subscriberEnded(ctx, st, sub.SubscriberURI) {
					_ = st.CloseSubscription(ctx, sub.ID, "delivered", subscriberEndedReason)
					return nil
				}
				patrolState.lastActivityAtMs = time.Now().UnixMilli()
				if sub.StallAlertCount != 0 {
					sub.StallAlertCount = 0
					_ = st.UpdateSubscriptionPatrolState(ctx, sub.ID, sub.LastProgressAtMs, sub.LastStallAtMs, 0, sub.LastMilestoneFP, sub.LastReplyMsgID)
				}
				if s, sErr := st.WatchStoreSentinel(ctx, snap.Session.SessionURI, subID, includeReply); sErr == nil {
					lastSentinel = s
				}
				// Re-evaluate immediately in case Turn N+1 already completed before we sleep.
				continue
			}
		}

		// Not matched (or skipped by Guard 0/1/2): handle expiry, managed-stop closure, and mid-flight patrol.
		if expired {
			res := buildWatchResultFromProbe(ctx, st, mgr, snap, nil, true, false)
			lastErr := "subscription expired before matching turn completed"
			if res != nil && res.RefreshError != "" {
				lastErr = res.RefreshError
			}
			handleSubscriptionTimeout(ctx, st, mgr, sub, res, lastErr)
			return nil
		}

		if subscriberEnded(ctx, st, sub.SubscriberURI) {
			finalStatus := "cancelled"
			if sub.LastEventSeq > 0 || sub.ResultStatus != "" {
				finalStatus = "delivered"
			}
			_ = st.CloseSubscription(ctx, subID, finalStatus, subscriberEndedReason)
			return nil
		}

		if snap.Freshness == "fresh" {
			if snap.Session != nil && snap.Session.Ownership == "managed" &&
				(snap.Session.Status == "stopped" || snap.TurnState == "stopped") &&
				currentScope == "next" && snap.TurnSeq <= currentBaseline {
				finalStatus := "cancelled"
				if sub.LastEventSeq > 0 || sub.ResultStatus != "" {
					finalStatus = "delivered"
				}
				_ = st.CloseSubscription(ctx, subID, finalStatus, "")
				return nil
			}
			patrolSubscriptionMidFlight(ctx, st, mgr, sub, snap, &patrolState, currentBaseline)
			if s, sErr := st.WatchStoreSentinel(ctx, snap.Session.SessionURI, subID, includeReply); sErr == nil {
				lastSentinel = s
			}
		}

		// Block in the OS kernel until a real target event, relevant store change, exact patrol due time,
		// or exact subscription expiry occurs (0% CPU while sleeping!).
		var expireTimer *time.Timer
		var expireCh <-chan time.Time
		if sub.ExpiresAtMs > 0 {
			rem := time.Until(time.UnixMilli(sub.ExpiresAtMs))
			if rem <= 0 {
				rem = 1 * time.Millisecond
			}
			expireTimer = time.NewTimer(rem)
			expireCh = expireTimer.C
		}

		var patrolTimer *time.Timer
		var patrolCh <-chan time.Time
		if d, ok := nextSubscriptionPatrolDelay(sub, lastSnap, &patrolState, currentBaseline); ok {
			patrolTimer = time.NewTimer(d)
			patrolCh = patrolTimer.C
		}

		stopTimers := func() {
			if expireTimer != nil {
				expireTimer.Stop()
			}
			if patrolTimer != nil {
				patrolTimer.Stop()
			}
		}

		canonicalURI := sub.TargetURI
		if lastSnap != nil && lastSnap.Session != nil && lastSnap.Session.SessionURI != "" {
			canonicalURI = lastSnap.Session.SessionURI
		}

		// Inner wait loop ignores unrelated state.db-wal writes without re-probing or resetting timers.
		for {
			select {
			case <-ctx.Done():
				stopTimers()
				return ctx.Err()
			case <-expireCh:
				stopTimers()
				goto nextCycle
			case <-patrolCh:
				stopTimers()
				goto nextCycle
			case <-watcher.TargetWake():
				stopTimers()
				goto nextCycle
			case <-watcher.StoreWake():
				curSentinel, sErr := st.WatchStoreSentinel(ctx, canonicalURI, subID, includeReply)
				if sErr == nil && curSentinel == lastSentinel {
					continue
				}
				if sErr == nil {
					lastSentinel = curSentinel
				}
				stopTimers()
				goto nextCycle
			case <-watcher.FallbackTick():
				stopTimers()
				goto nextCycle
			}
		}
	nextCycle:
	}
}

type subscriptionPatrolState struct {
	lastActivityAtMs        int64
	lastObservedOffset      int64
	lastObservedBgLogBytes  int64
	lastObservedTurnSeq     int64
	lastObservedMilestoneFP string
	lastChildCount          int
	lastBlockedKey          string
	lastStartedTurnSeq      int64
	lastPausedTurnSeq       int64
}

func handleSubscriptionTimeout(
	ctx context.Context,
	st *store.Store,
	mgr *runtime.Manager,
	sub *store.WatchSubscription,
	lastRes *WatchResult,
	lastErr string,
) {
	if st == nil || sub == nil {
		return
	}
	now := time.Now().UnixMilli()
	var sum store.SessionSummary
	if lastRes != nil && lastRes.Session.SessionURI != "" {
		sum = lastRes.Session
	} else if sess, err := st.GetSession(ctx, sub.TargetURI); err == nil && sess != nil {
		sum = store.SummarizeSession(*sess)
	} else {
		sum = store.SessionSummary{SessionURI: sub.TargetURI, Status: "unknown"}
	}
	turnID := sub.ResultTurnID
	turnSeq := sub.BaselineTurnSeq
	lastStatus := sum.Status
	if lastRes != nil {
		if lastRes.ObservedTurnID != "" {
			turnID = lastRes.ObservedTurnID
		}
		if lastRes.TurnSeq > 0 {
			turnSeq = lastRes.TurnSeq
		}
		if lastRes.TurnStatus != "" {
			lastStatus = lastRes.TurnStatus
		}
	}
	evID := fmt.Sprintf("ev-%s-timed_out", sub.ID)
	_, evSeq, _ := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID:       evID,
		SessionURI:    sub.TargetURI,
		TurnID:        turnID,
		TurnSeq:       turnSeq,
		Method:        "event.status",
		Kind:          "timed_out",
		Status:        "timed_out",
		EndReason:     "timed_out",
		OutputSnippet: truncateOutput(lastErr, 500),
		CreatedAt:     now,
	})
	_, cats := store.EffectiveEventCategories(sub)
	if strings.TrimSpace(sub.SubscriberURI) != "" && cats["final"] {
		timeoutRes := &WatchResult{
			Session:           sum,
			TimedOut:          true,
			ObservedTurnID:    turnID,
			TurnSeq:           turnSeq,
			TurnStatus:        lastStatus,
			EventKind:         "timed_out",
			TaskOutcome:       "timed_out",
			EndReason:         "timed_out",
			LatestOutput:      lastErr,
			EvidenceFreshness: "fresh",
			ObservationMode:   "polled_degraded",
			LastEventSeq:      evSeq,
		}
		if rep, dErr := DeliverWatchNotificationForSub(ctx, st, mgr, timeoutRes, sub.SubscriberURI, sub, evSeq); dErr == nil && rep != nil {
			_ = st.RecordSubscriptionNotification(ctx, sub.ID, evSeq, turnSeq, turnID, "timed_out", "timed_out", rep.DeliveryChannel, rep.DeliveryState, rep.WakeupTriggered, rep.MessageID, false)
		}
	}
	_ = st.MarkSubscriptionTimedOut(ctx, sub.ID, lastErr)
}

func isSessionTerminalForPatrol(snap *TurnProbeSnapshot) bool {
	if snap == nil || snap.Session == nil {
		return true
	}
	return snap.Session.Status == "stopped" ||
		snap.Session.Status == "crashed" ||
		snap.TurnState == "stopped" ||
		snap.TurnState == "crashed"
}

func shouldEmitTurnProgress(snap *TurnProbeSnapshot, currentBaseline int64) bool {
	if snap == nil || snap.Freshness != "fresh" || isSessionTerminalForPatrol(snap) {
		return false
	}
	return snap.TurnState == "running" || (snap.WorkPending && snap.TurnSeq > currentBaseline)
}

// shouldPatrolForStall returns true ONLY when the target session is in genuine active turn
// execution (not stopped/crashed/completed/idle/blocked, not an already-baseline turn, and not
// intentionally waiting on a known external CI watcher, timer, or active child subagent).
func shouldPatrolForStall(snap *TurnProbeSnapshot, currentBaseline int64) bool {
	if snap == nil || snap.Freshness != "fresh" || isSessionTerminalForPatrol(snap) {
		return false
	}
	if !snap.ProgressObservable {
		return false
	}
	if snap.TurnState != "running" {
		return false
	}
	if snap.Session.Status != "running" && snap.Session.Status != "starting" {
		return false
	}
	if currentBaseline > 0 && snap.TurnSeq <= currentBaseline {
		return false
	}
	if snap.KnownIdleWait || len(snap.ActiveChildren) > 0 {
		return false
	}
	return true
}

func patrolSubscriptionMidFlight(
	ctx context.Context,
	st *store.Store,
	mgr *runtime.Manager,
	sub *store.WatchSubscription,
	snap *TurnProbeSnapshot,
	state *subscriptionPatrolState,
	currentBaseline int64,
) {
	if st == nil || sub == nil || snap == nil || snap.Session == nil || state == nil {
		return
	}
	now := time.Now().UnixMilli()

	// 1. Activity tracking: reset stall timer & alert counter whenever forward progress is observed.
	if state.lastObservedOffset < 0 {
		state.lastObservedOffset = snap.Evidence.RawOffset
		state.lastObservedBgLogBytes = snap.Evidence.BgLogBytes
		state.lastObservedTurnSeq = snap.TurnSeq
		state.lastChildCount = len(snap.ActiveChildren)
		if snap.MilestoneFP != "" && state.lastObservedMilestoneFP == "" {
			state.lastObservedMilestoneFP = snap.MilestoneFP
		}
	} else if snap.Evidence.RawOffset != state.lastObservedOffset ||
		snap.Evidence.BgLogBytes != state.lastObservedBgLogBytes ||
		snap.TurnSeq != state.lastObservedTurnSeq ||
		snap.MilestoneFP != state.lastObservedMilestoneFP ||
		len(snap.ActiveChildren) != state.lastChildCount {
		state.lastActivityAtMs = now
		state.lastObservedOffset = snap.Evidence.RawOffset
		state.lastObservedBgLogBytes = snap.Evidence.BgLogBytes
		state.lastObservedTurnSeq = snap.TurnSeq
		state.lastObservedMilestoneFP = snap.MilestoneFP
		state.lastChildCount = len(snap.ActiveChildren)
		if sub.StallAlertCount != 0 {
			sub.StallAlertCount = 0
			_ = st.UpdateSubscriptionPatrolState(ctx, sub.ID, sub.LastProgressAtMs, sub.LastStallAtMs, 0, sub.LastMilestoneFP, sub.LastReplyMsgID)
		}
	}

	// If not currently in patrollable active work (terminal/idle/completed/blocked/known CI wait),
	// keep lastActivityAtMs fresh so idle/waiting time never accumulates toward future stall checks.
	patrollableForStall := shouldPatrolForStall(snap, currentBaseline)
	if !patrollableForStall {
		state.lastActivityAtMs = now
		if (isSessionTerminalForPatrol(snap) || !snap.WorkPending) && sub.StallAlertCount != 0 {
			sub.StallAlertCount = 0
			_ = st.UpdateSubscriptionPatrolState(ctx, sub.ID, sub.LastProgressAtMs, sub.LastStallAtMs, 0, sub.LastMilestoneFP, sub.LastReplyMsgID)
		}
	}

	_, cats := store.EffectiveEventCategories(sub)

	// 2. Immediate loop-safe direct peer_reply correlation (opt-in "reply" only).
	if cats["reply"] {
		deliverDirectPeerReplies(ctx, st, mgr, sub, snap)
	}

	summary := store.SummarizeSession(*snap.Session)
	turnID := snap.ActiveTurnID
	if turnID == "" {
		turnID = snap.LastCompletedTurnID
	}
	evBytes, _ := json.Marshal(snap.Evidence)
	sum := sha1.Sum([]byte(sub.TargetURI))

	// 2b. Opt-in lifecycle turn_started notification (only when "lifecycle" is requested).
	if cats["lifecycle"] && snap.TurnState == "running" && snap.TurnSeq > currentBaseline && snap.TurnSeq > state.lastStartedTurnSeq {
		state.lastStartedTurnSeq = snap.TurnSeq
		evID := fmt.Sprintf("ev-%x-t%d-turn_started", sum[:6], snap.TurnSeq)
		_, evSeq, _ := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
			EventID:      evID,
			SessionURI:   sub.TargetURI,
			TurnID:       turnID,
			TurnSeq:      snap.TurnSeq,
			Method:       "event.turn",
			Kind:         "turn_started",
			Status:       "running",
			EndReason:    "running",
			EvidenceJSON: string(evBytes),
			CreatedAt:    now,
		})
		evCopy := snap.Evidence
		startRes := &WatchResult{
			Session:           summary,
			ObservedTurnID:    turnID,
			TurnSeq:           snap.TurnSeq,
			TurnStatus:        "running",
			EventKind:         "turn_started",
			EndReason:         "running",
			EvidenceFreshness: snap.Freshness,
			ObservationMode:   snap.ObservationMode,
			Evidence:          &evCopy,
			LastEventSeq:      evSeq,
		}
		_, _ = DeliverWatchNotificationForSub(ctx, st, mgr, startRes, sub.SubscriberURI, sub, evSeq)
	}

	// 2c. Opt-in intermediate per-turn checkpoint when workPending=true (only when "turn" is requested).
	if cats["turn"] && snap.WorkPending && snap.TurnState != "running" && snap.TurnSeq > currentBaseline && snap.TurnSeq > state.lastPausedTurnSeq {
		state.lastPausedTurnSeq = snap.TurnSeq
		evID := fmt.Sprintf("ev-%x-t%d-turn_paused", sum[:6], snap.TurnSeq)
		_, evSeq, _ := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
			EventID:       evID,
			SessionURI:    sub.TargetURI,
			TurnID:        turnID,
			TurnSeq:       snap.TurnSeq,
			Method:        "event.turn",
			Kind:          "turn_paused",
			Status:        snap.TurnState,
			EndReason:     snap.EndReason,
			WorkPending:   true,
			OutputSnippet: truncateOutput(snap.LastTurnOutput, 500),
			EvidenceJSON:  string(evBytes),
			CreatedAt:     now,
		})
		evCopy := snap.Evidence
		pauseRes := &WatchResult{
			Session:           summary,
			ObservedTurnID:    turnID,
			TurnSeq:           snap.TurnSeq,
			TurnStatus:        snap.TurnState,
			EventKind:         "turn_paused",
			EndReason:         snap.EndReason,
			WorkPending:       true,
			ActiveChildren:    snap.ActiveChildren,
			LatestOutput:      snap.LastTurnOutput,
			EvidenceFreshness: snap.Freshness,
			ObservationMode:   snap.ObservationMode,
			Evidence:          &evCopy,
			LastEventSeq:      evSeq,
		}
		_, _ = DeliverWatchNotificationForSub(ctx, st, mgr, pauseRes, sub.SubscriberURI, sub, evSeq)
	}

	// 3. Immediate session_blocked (deduplicated per blockerKey; keeps subscription active; enabled by default in "final,blocker").
	if cats["blocker"] && snap.TurnState == "blocked" {
		blockerKey := fmt.Sprintf("%d:%s:%s", snap.TurnSeq, snap.EndReason, snap.BlockerDetail)
		if blockerKey != state.lastBlockedKey {
			state.lastBlockedKey = blockerKey
			evSeq := snap.LastRecordedSessionEventSeq
			if evSeq <= 0 {
				evSeq, _ = st.LatestLifecycleEventSeq(ctx, sub.TargetURI)
			}
			evCopy := snap.Evidence
			blockedRes := &WatchResult{
				Session:           summary,
				ObservedTurnID:    turnID,
				TurnSeq:           snap.TurnSeq,
				TurnStatus:        "blocked",
				EventKind:         "session_blocked",
				TaskOutcome:       "blocked",
				EndReason:         snap.EndReason,
				BlockerDetail:     snap.BlockerDetail,
				LatestOutput:      snap.LastTurnOutput,
				EvidenceFreshness: snap.Freshness,
				ObservationMode:   snap.ObservationMode,
				Evidence:          &evCopy,
				LastEventSeq:      evSeq,
			}
			if rep, dErr := DeliverWatchNotificationForSub(ctx, st, mgr, blockedRes, sub.SubscriberURI, sub, evSeq); dErr == nil && rep != nil {
				_ = st.RecordSubscriptionNotification(ctx, sub.ID, evSeq, snap.TurnSeq, turnID, "blocked", snap.EndReason, rep.DeliveryChannel, rep.DeliveryState, rep.WakeupTriggered, rep.MessageID, false)
				_ = st.SetSubscriptionTaskOutcome(ctx, sub.ID, "blocked")
			}
		}
	}

	// 4. Throttled semantic turn_progress milestones (opt-in "milestone" only).
	lastProgressRef := sub.LastProgressAtMs
	if sub.CreatedAt > lastProgressRef {
		lastProgressRef = sub.CreatedAt
	}
	if cats["milestone"] && sub.ProgressIntervalMs > 0 &&
		shouldEmitTurnProgress(snap, currentBaseline) &&
		snap.MilestoneFP != "" && snap.MilestoneFP != sub.LastMilestoneFP &&
		now-lastProgressRef >= sub.ProgressIntervalMs {
		evID := fmt.Sprintf("ev-%x-t%d-turn_progress-%s", sum[:6], snap.TurnSeq, snap.MilestoneFP)
		_, evSeq, _ := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
			EventID:       evID,
			SessionURI:    sub.TargetURI,
			TurnID:        turnID,
			TurnSeq:       snap.TurnSeq,
			Method:        "event.turn",
			Kind:          "turn_progress",
			Status:        snap.TurnState,
			EndReason:     snap.EndReason,
			WorkPending:   snap.WorkPending,
			OutputSnippet: truncateOutput(snap.MilestoneSummary, 500),
			EvidenceJSON:  string(evBytes),
			CreatedAt:     now,
		})
		sub.LastProgressAtMs = now
		sub.LastMilestoneFP = snap.MilestoneFP
		_ = st.UpdateSubscriptionPatrolState(ctx, sub.ID, sub.LastProgressAtMs, sub.LastStallAtMs, sub.StallAlertCount, sub.LastMilestoneFP, sub.LastReplyMsgID)
		evCopy := snap.Evidence
		progRes := &WatchResult{
			Session:           summary,
			ObservedTurnID:    turnID,
			TurnSeq:           snap.TurnSeq,
			TurnStatus:        snap.TurnState,
			EventKind:         "turn_progress",
			EndReason:         snap.EndReason,
			WorkPending:       snap.WorkPending,
			MilestoneSummary:  snap.MilestoneSummary,
			LatestOutput:      snap.MilestoneSummary,
			EvidenceFreshness: snap.Freshness,
			ObservationMode:   snap.ObservationMode,
			Evidence:          &evCopy,
			LastEventSeq:      evSeq,
		}
		_, _ = DeliverWatchNotificationForSub(ctx, st, mgr, progRes, sub.SubscriberURI, sub, evSeq)
	}

	// 5. No-progress stall patrol with exponential backoff (1x, 2x, 4x; max 3 alerts per stall; opt-in "stall" only).
	// Strictly gated on genuine active turn execution (never on stopped/completed/idle sessions or known CI/timer waits).
	if cats["stall"] && sub.StallTimeoutMs > 0 && patrollableForStall && sub.StallAlertCount < 3 {
		window := sub.StallTimeoutMs << uint(sub.StallAlertCount)
		stalledFor := now - state.lastActivityAtMs
		if stalledFor >= window && (sub.LastStallAtMs == 0 || now-sub.LastStallAtMs >= sub.StallTimeoutMs) {
			nextCount := sub.StallAlertCount + 1
			evID := fmt.Sprintf("ev-%x-t%d-stall-o%d-n%d", sum[:6], snap.TurnSeq, snap.Evidence.RawOffset, nextCount)
			_, evSeq, _ := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
				EventID:       evID,
				SessionURI:    sub.TargetURI,
				TurnID:        turnID,
				TurnSeq:       snap.TurnSeq,
				Method:        "event.status",
				Kind:          "stall_detected",
				Status:        snap.TurnState,
				EndReason:     "stall_detected",
				WorkPending:   snap.WorkPending,
				OutputSnippet: fmt.Sprintf("stalled for %dms at offset %d", stalledFor, snap.Evidence.RawOffset),
				EvidenceJSON:  string(evBytes),
				CreatedAt:     now,
			})
			sub.StallAlertCount = nextCount
			sub.LastStallAtMs = now
			_ = st.UpdateSubscriptionPatrolState(ctx, sub.ID, sub.LastProgressAtMs, sub.LastStallAtMs, sub.StallAlertCount, sub.LastMilestoneFP, sub.LastReplyMsgID)
			evCopy := snap.Evidence
			stallRes := &WatchResult{
				Session:           summary,
				ObservedTurnID:    turnID,
				TurnSeq:           snap.TurnSeq,
				TurnStatus:        snap.TurnState,
				EventKind:         "stall_detected",
				EndReason:         "stall_detected",
				WorkPending:       snap.WorkPending,
				StalledForMs:      stalledFor,
				EvidenceFreshness: snap.Freshness,
				ObservationMode:   snap.ObservationMode,
				Evidence:          &evCopy,
				LastEventSeq:      evSeq,
			}
			_, _ = DeliverWatchNotificationForSub(ctx, st, mgr, stallRes, sub.SubscriberURI, sub, evSeq)
		}
	}
}

func deliverDirectPeerReplies(
	ctx context.Context,
	st *store.Store,
	mgr *runtime.Manager,
	sub *store.WatchSubscription,
	snap *TurnProbeSnapshot,
) {
	if st == nil || sub == nil || snap == nil || snap.Session == nil || strings.TrimSpace(sub.SubscriberURI) == "" {
		return
	}
	replies, rErr := st.ListDirectRepliesSince(ctx, sub.TargetURI, sub.SubscriberURI, sub.CreatedAt, sub.LastReplyMsgID, 5)
	if rErr != nil || len(replies) == 0 {
		return
	}
	now := time.Now().UnixMilli()
	summary := store.SummarizeSession(*snap.Session)
	turnID := snap.ActiveTurnID
	if turnID == "" {
		turnID = snap.LastCompletedTurnID
	}
	evBytes, _ := json.Marshal(snap.Evidence)
	sum := sha1.Sum([]byte(sub.TargetURI))

	for _, msg := range replies {
		evID := fmt.Sprintf("ev-%x-peer_reply-%s", sum[:6], msg.ID)
		_, evSeq, _ := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
			EventID:       evID,
			SessionURI:    sub.TargetURI,
			TurnID:        turnID,
			TurnSeq:       snap.TurnSeq,
			Method:        "event.message",
			Kind:          "peer_reply",
			Status:        snap.TurnState,
			EndReason:     "peer_reply",
			OutputSnippet: truncateOutput(msg.Body, 500),
			EvidenceJSON:  string(evBytes),
			CreatedAt:     now,
		})
		sub.LastReplyMsgID = msg.ID
		_ = st.UpdateSubscriptionPatrolState(ctx, sub.ID, sub.LastProgressAtMs, sub.LastStallAtMs, sub.StallAlertCount, sub.LastMilestoneFP, sub.LastReplyMsgID)
		if msg.DeliveredAt == nil {
			evCopy := snap.Evidence
			replyRes := &WatchResult{
				Session:           summary,
				ObservedTurnID:    turnID,
				TurnSeq:           snap.TurnSeq,
				TurnStatus:        snap.TurnState,
				EventKind:         "peer_reply",
				EndReason:         "peer_reply",
				ReplyMessageID:    msg.ID,
				LatestOutput:      truncateOutput(msg.Body, 1600),
				EvidenceFreshness: snap.Freshness,
				ObservationMode:   snap.ObservationMode,
				Evidence:          &evCopy,
				LastEventSeq:      evSeq,
			}
			_, _ = DeliverWatchNotificationForSub(ctx, st, mgr, replyRes, sub.SubscriberURI, sub, evSeq)
		}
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
			SessionURI:       sub.TargetURI,
			TurnID:           sub.TargetTurnID,
			TurnScope:        normalizeTurnScope(sub.TurnScope),
			WaitUntil:        normalizeWaitUntil(sub.WaitUntil),
			BaselineTurnSeq:  sub.BaselineTurnSeq,
			BaselineCaptured: true,
			Timeout:          10 * time.Millisecond,
			PollInterval:     10 * time.Millisecond,
		})
		if wErr == nil && res != nil && !res.TimedOut {
			evSeq := res.LastEventSeq
			if evSeq <= 0 {
				evSeq, _ = st.LatestLifecycleEventSeq(ctx, sub.TargetURI)
			}
			if evSeq <= 0 {
				evSeq = res.TurnSeq
			}
			preBaselineHistorical := sub.LastEventSeq == 0 &&
				(res.AlreadyTerminal || (sub.BaselineEventSeq > 0 && evSeq > 0 && evSeq <= sub.BaselineEventSeq)) &&
				res.TurnSeq <= sub.BaselineTurnSeq &&
				res.TurnStatus != "crashed" &&
				normalizeWaitUntil(sub.WaitUntil) != "stopped" &&
				!sub.Once &&
				normalizeTurnScope(sub.TurnScope) != "current"
			alreadyNotified := sub.LastEventSeq > 0 && evSeq <= sub.LastEventSeq && res.TurnSeq <= sub.BaselineTurnSeq
			_, subCats := store.EffectiveEventCategories(&sub)
			if !alreadyNotified && !preBaselineHistorical && (res.EventKind != "session_blocked" || subCats["blocker"]) {
				rep, dErr := DeliverWatchNotificationForSub(ctx, st, mgr, res, sub.SubscriberURI, &sub, evSeq)
				if dErr == nil && rep != nil {
					isManagedStop := res.Session.Ownership == "managed" && res.TurnStatus == "stopped"
					markDelivered := (sub.Once && res.EventKind != "session_blocked") || res.TurnStatus == "crashed" || normalizeWaitUntil(sub.WaitUntil) == "stopped" || isManagedStop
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
					_ = st.SetSubscriptionTaskOutcome(ctx, sub.ID, DeriveTaskOutcome(res.EventKind, res.TurnStatus, res.TimedOut))
					reconciled++
					if markDelivered {
						continue
					}
				}
			}
		}

		if wErr == nil && res != nil && res.TimedOut &&
			res.Session.Ownership == "managed" && res.Session.Status == "stopped" &&
			normalizeTurnScope(sub.TurnScope) == "next" && res.TurnSeq <= sub.BaselineTurnSeq {
			finalStatus := "cancelled"
			if sub.LastEventSeq > 0 || sub.ResultStatus != "" {
				finalStatus = "delivered"
			}
			_ = st.CloseSubscription(ctx, sub.ID, finalStatus, "")
			reconciled++
			continue
		}

		if sub.ExpiresAtMs > 0 && now >= sub.ExpiresAtMs {
			handleSubscriptionTimeout(ctx, st, mgr, &sub, res, "subscription expired while watcher was offline")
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
