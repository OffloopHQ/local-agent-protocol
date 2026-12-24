package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// DelegationMeta persists the durable association between an originating caller session and a
// delegated target session/turn inside the target session's capabilities_json.
type DelegationMeta struct {
	DelegatedBy     string `json:"delegatedBy,omitempty"`
	DelegatedAt     int64  `json:"delegatedAt,omitempty"`
	DelegatedTurnID string `json:"delegatedTurnId,omitempty"`
	SubscriptionID  string `json:"delegationSubscriptionId,omitempty"`
}

// AutoWatchRequest configures protocol-owner automatic watch subscription for delegated tasks
// (agent_spawn / agent_send(mode="turn") / CLI spawn / CLI run --session).
type AutoWatchRequest struct {
	TargetURI              string
	SubscriberURI          string
	TargetTurnID           string
	TurnStatus             string // running | completed | idle | failed | stopped | crashed
	TurnSeq                int64  // optional pre-captured or post-completed turnSeq
	AlreadyCompletedInline bool   // true when the delegated turn already finished and returned inline
	SessionTerminal        bool   // true when the target session is already stopped (e.g. one-shot CLI run)
	AutoSubscribe          bool     // default true; false = explicit opt-out
	SkipReason             string   // optional reason when SubscriberURI is empty
	Continuous             *bool    // default false (task-bound once=true)
	Events                 []string // default ["final", "blocker"]
	IncludeProgress        *bool    // legacy alias; default false
	ProgressIntervalMs     int64    // default -1 unless milestone opted in (then 60000)
	StallTimeoutMs         int64    // default -1 unless stall opted in (then 180000)
	TTL                    time.Duration
	StartWorker            func(subID string)
}

// AutoWatchReceipt reports the real, durable auto-subscription and notification delivery state
// returned by delegated task launchers across MCP, CLI, and SDKs.
type AutoWatchReceipt struct {
	AutoSubscribed          bool     `json:"autoSubscribed"`
	AutoSubscribeOptedOut   bool     `json:"autoSubscribeOptedOut,omitempty"`
	AutoSubscribeSkipReason string   `json:"autoSubscribeSkipReason,omitempty"`
	SubscriptionID          string   `json:"subscriptionId,omitempty"`
	SubscriptionReused      bool     `json:"subscriptionReused,omitempty"`
	SubscriptionStatus      string   `json:"subscriptionStatus,omitempty"` // active | delivered | idle_awaiting_task | opted_out | skipped
	Continuous              bool     `json:"continuous,omitempty"`
	TaskBound               bool     `json:"taskBound,omitempty"`
	EventFilter             string   `json:"eventFilter,omitempty"`
	Events                  []string `json:"events,omitempty"`
	TaskOutcome             string   `json:"taskOutcome,omitempty"`
	NotifySessionURI        string   `json:"notifySessionUri,omitempty"`
	NotifyDelivery          string   `json:"notifyDelivery,omitempty"`
	NotifyNote              string   `json:"notifyNote,omitempty"`
	WakeupCapability        string   `json:"wakeupCapability,omitempty"`
	DeliveryState           string   `json:"deliveryState,omitempty"`
	DelegatedBy             string   `json:"delegatedBy,omitempty"`
	NativeSessionURI        string   `json:"nativeSessionUri,omitempty"`
}

// IsSyntheticCallerURI returns true for generic placeholder sender URIs that do not represent
// a real originating agent session.
func IsSyntheticCallerURI(uri string) bool {
	switch strings.ToLower(strings.TrimSpace(uri)) {
	case "", "lap://mcp/client", "lap://cli/user", "lap://watch/notifier":
		return true
	default:
		return false
	}
}

// InferCallerSessionURIFromEnv resolves the originating caller session URI deterministically
// from standard LAP and host-harness environment variables.
func InferCallerSessionURIFromEnv(ctx context.Context, st *store.Store, excludeTargetURI string) string {
	return InferCallerSessionURIFromEnvLookup(ctx, st, excludeTargetURI, os.Getenv)
}

// InferCallerSessionURIFromEnvLookup resolves the caller session URI using the provided
// environment lookup function (e.g. a per-client env map forwarded to a shared MCP broker).
func InferCallerSessionURIFromEnvLookup(ctx context.Context, st *store.Store, excludeTargetURI string, getenv func(string) string) string {
	if getenv == nil {
		getenv = os.Getenv
	}
	excludeCanonical := strings.TrimSpace(excludeTargetURI)
	var excludeAliases []string
	if st != nil && excludeCanonical != "" {
		excludeCanonical, excludeAliases = st.SessionIdentityAliases(ctx, excludeCanonical)
	}
	isExcluded := func(candidate string) bool {
		c := strings.TrimSpace(candidate)
		if c == "" {
			return true
		}
		if c == excludeCanonical {
			return true
		}
		for _, a := range excludeAliases {
			if c == a {
				return true
			}
		}
		return false
	}

	resolve := func(raw string) string {
		raw = strings.TrimSpace(raw)
		if raw == "" || IsSyntheticCallerURI(raw) {
			return ""
		}
		if st != nil {
			if canonical, _ := st.SessionIdentityAliases(ctx, raw); canonical != "" {
				raw = canonical
			}
		}
		if isExcluded(raw) {
			return ""
		}
		return raw
	}

	if v := strings.TrimSpace(getenv("LAP_CALLER_SESSION_URI")); v != "" {
		if r := resolve(v); r != "" {
			return r
		}
	}
	if v := strings.TrimSpace(getenv("ANTIGRAVITY_CONVERSATION_ID")); v != "" {
		if r := resolve("lap://antigravity/" + v); r != "" {
			return r
		}
	}
	if v := strings.TrimSpace(getenv("CLAUDE_SESSION_ID")); v != "" {
		if r := resolve("lap://claude-code/" + v); r != "" {
			return r
		}
	}
	if v := strings.TrimSpace(getenv("CLAUDE_CODE_SESSION_ID")); v != "" {
		if r := resolve("lap://claude-code/" + v); r != "" {
			return r
		}
	}
	if v := strings.TrimSpace(getenv("CODEX_THREAD_ID")); v != "" {
		if r := resolve("lap://codex/" + v); r != "" {
			return r
		}
	}
	if v := strings.TrimSpace(getenv("OPENCODE_SESSION_ID")); v != "" {
		if r := resolve("lap://opencode/" + v); r != "" {
			return r
		}
	}
	if v := strings.TrimSpace(getenv("DSH_SESSION_ID")); v != "" {
		if r := resolve("lap://deepseek-harness/" + v); r != "" {
			return r
		}
	}
	return ""
}

// PersistDelegationMeta durably merges caller->target delegation fields into the target
// session's capabilities_json without clobbering existing metadata (worktree, nativeSessionUri, etc.).
func PersistDelegationMeta(ctx context.Context, st *store.Store, targetURI string, meta DelegationMeta) error {
	if st == nil || strings.TrimSpace(targetURI) == "" {
		return nil
	}
	sess, err := st.GetSession(ctx, targetURI)
	if err != nil || sess == nil {
		return err
	}
	caps := map[string]any{}
	if strings.TrimSpace(sess.CapabilitiesJSON) != "" && sess.CapabilitiesJSON != "{}" {
		_ = json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps)
	}
	if strings.TrimSpace(meta.DelegatedBy) != "" {
		caps["delegatedBy"] = strings.TrimSpace(meta.DelegatedBy)
	}
	if meta.DelegatedAt > 0 {
		caps["delegatedAt"] = meta.DelegatedAt
	} else if _, exists := caps["delegatedAt"]; !exists {
		caps["delegatedAt"] = time.Now().UnixMilli()
	}
	if strings.TrimSpace(meta.DelegatedTurnID) != "" {
		caps["delegatedTurnId"] = strings.TrimSpace(meta.DelegatedTurnID)
	}
	if strings.TrimSpace(meta.SubscriptionID) != "" {
		caps["delegationSubscriptionId"] = strings.TrimSpace(meta.SubscriptionID)
	}
	b, err := json.Marshal(caps)
	if err != nil {
		return err
	}
	sess.CapabilitiesJSON = string(b)
	sess.UpdatedAt = time.Now().UnixMilli()
	return st.UpsertSession(ctx, sess)
}

// EnsureDelegatedAutoWatch is the single protocol owner that persists the caller-to-target
// delegation association, creates or reuses a deduplicated durable watch subscription across
// managed/native identity coalescing, launches the watcher worker when active, and returns a
// truthful AutoWatchReceipt.
func EnsureDelegatedAutoWatch(
	ctx context.Context,
	st *store.Store,
	mgr *runtime.Manager,
	req AutoWatchRequest,
) (*AutoWatchReceipt, error) {
	if st == nil || strings.TrimSpace(req.TargetURI) == "" {
		return &AutoWatchReceipt{
			AutoSubscribed:          false,
			SubscriptionStatus:      "skipped",
			AutoSubscribeSkipReason: "missing store or target sessionUri",
		}, nil
	}

	canonicalTarget, targetAliases := st.SessionIdentityAliases(ctx, req.TargetURI)
	if canonicalTarget == "" {
		canonicalTarget = strings.TrimSpace(req.TargetURI)
	}
	var nativeURI string
	var targetSess *store.Session
	if s, err := st.GetSession(ctx, canonicalTarget); err == nil && s != nil {
		targetSess = s
		canonicalTarget = s.SessionURI
		sum := store.SummarizeSession(*s)
		nativeURI = sum.NativeSessionURI
	}

	subscriberURI := strings.TrimSpace(req.SubscriberURI)
	if IsSyntheticCallerURI(subscriberURI) {
		subscriberURI = ""
	}
	if subscriberURI != "" {
		if canonicalSub, _ := st.SessionIdentityAliases(ctx, subscriberURI); canonicalSub != "" {
			subscriberURI = canonicalSub
		}
	}

	now := time.Now().UnixMilli()

	// 1. Explicit opt-out: preserve optional delegation trace on target caps, create 0 watches.
	if !req.AutoSubscribe {
		if subscriberURI != "" {
			_ = PersistDelegationMeta(ctx, st, canonicalTarget, DelegationMeta{
				DelegatedBy:     subscriberURI,
				DelegatedAt:     now,
				DelegatedTurnID: req.TargetTurnID,
			})
		}
		return &AutoWatchReceipt{
			AutoSubscribed:          false,
			AutoSubscribeOptedOut:   true,
			SubscriptionStatus:      "opted_out",
			AutoSubscribeSkipReason: "explicitly disabled (autoSubscribe=false)",
			DelegatedBy:             subscriberURI,
			NativeSessionURI:        nativeURI,
		}, nil
	}

	// 2. No identifiable caller session: never fabricate a subscription or fail the task.
	if subscriberURI == "" {
		reason := strings.TrimSpace(req.SkipReason)
		if reason == "" {
			reason = "caller session could not be inferred; pass notifySessionUri/fromUri or set LAP_CALLER_SESSION_URI to enable automatic pushback"
		}
		return &AutoWatchReceipt{
			AutoSubscribed:          false,
			SubscriptionStatus:      "skipped",
			AutoSubscribeSkipReason: reason,
			NativeSessionURI:        nativeURI,
		}, nil
	}

	// 3. Anti-loop self-subscription guard.
	for _, alias := range targetAliases {
		if subscriberURI == alias {
			return &AutoWatchReceipt{
				AutoSubscribed:          false,
				SubscriptionStatus:      "skipped",
				AutoSubscribeSkipReason: "caller session equals target session; self-subscription prevented",
				DelegatedBy:             subscriberURI,
				NativeSessionURI:        nativeURI,
			}, nil
		}
	}

	// 4. Target session already stopped (e.g. synchronous one-shot CLI run that exited cleanly).
	if req.SessionTerminal || (targetSess != nil && targetSess.Status == "stopped" && req.AlreadyCompletedInline) {
		_ = PersistDelegationMeta(ctx, st, canonicalTarget, DelegationMeta{
			DelegatedBy:     subscriberURI,
			DelegatedAt:     now,
			DelegatedTurnID: req.TargetTurnID,
		})
		return &AutoWatchReceipt{
			AutoSubscribed:          false,
			SubscriptionStatus:      "skipped",
			AutoSubscribeSkipReason: "delegated turn completed inline and one-shot session already stopped",
			DelegatedBy:             subscriberURI,
			NotifySessionURI:        subscriberURI,
			NativeSessionURI:        nativeURI,
		}, nil
	}

	// Default product semantics: task-bound (continuous=false, once=true) and final-only
	// event filter ("final,blocker" — converged final outcome + genuine user/coordinator blockers,
	// with zero turn_started/paused/milestone/stall/peer_reply noise unless explicitly opted in).
	continuous := false
	if req.Continuous != nil {
		continuous = *req.Continuous
	}
	eventFilter, cats, eventList, fErr := store.NormalizeEventFilter(req.Events, req.IncludeProgress)
	if fErr != nil {
		return nil, fErr
	}
	includeProgress := cats["milestone"]
	progressIntervalMs := req.ProgressIntervalMs
	if !cats["milestone"] {
		progressIntervalMs = -1
	} else if progressIntervalMs == 0 {
		progressIntervalMs = 60000
	}
	stallTimeoutMs := req.StallTimeoutMs
	if !cats["stall"] {
		stallTimeoutMs = -1
	} else if stallTimeoutMs == 0 {
		stallTimeoutMs = 180000
	}
	ttl := req.TTL
	if ttl <= 0 {
		ttl = 2 * time.Hour
	}

	// 4b. Idle session spawned without an initial task: for default task-bound subscriptions,
	// persist delegation metadata and wait until a real turn is delegated (unless continuous=true).
	if !continuous && strings.EqualFold(strings.TrimSpace(req.TurnStatus), "idle") &&
		strings.TrimSpace(req.TargetTurnID) == "" && !req.AlreadyCompletedInline {
		_ = PersistDelegationMeta(ctx, st, canonicalTarget, DelegationMeta{
			DelegatedBy: subscriberURI,
			DelegatedAt: now,
		})
		return &AutoWatchReceipt{
			AutoSubscribed:          false,
			SubscriptionStatus:      "idle_awaiting_task",
			TaskBound:               true,
			EventFilter:             eventFilter,
			Events:                  eventList,
			AutoSubscribeSkipReason: "session spawned idle without initial task; task-bound final-only subscription arms automatically when a turn is delegated",
			DelegatedBy:             subscriberURI,
			NotifySessionURI:        subscriberURI,
			NativeSessionURI:        nativeURI,
		}, nil
	}

	// Determine scope & baseline cleanly:
	// - Always use TurnScope="next" with BaselineTurnSeq = preTurnSeq (when running/in-flight) or
	//   postTurnSeq (when AlreadyCompletedInline=true) so:
	//     * Fast turns that finish right before the watcher polls still satisfy TurnSeq > BaselineTurnSeq.
	//     * Inline-completed task-bound turns record a delivered receipt immediately with no lingering
	//       background watcher and zero duplicate notifications.
	// - Filter-aware DedupKey prevents a final-only auto-subscription from ever hijacking or
	//   clobbering an existing explicit patrol subscription (e.g. includeProgress=true).
	baselineTurnSeq := req.TurnSeq
	lastEventSeq, _ := st.LatestLifecycleEventSeq(ctx, canonicalTarget)
	turnScope := "next"
	var initResultTurnID, initResultStatus, initTaskOutcome string
	var initLastEventSeq int64
	initStatus := "active"
	if req.AlreadyCompletedInline {
		if baselineTurnSeq == 0 {
			if snap, pErr := ProbeSessionTurnState(ctx, st, mgr, canonicalTarget); pErr == nil && snap != nil && snap.TurnSeq > 0 {
				baselineTurnSeq = snap.TurnSeq
			}
		}
		initLastEventSeq = lastEventSeq
		initResultTurnID = strings.TrimSpace(req.TargetTurnID)
		initResultStatus = strings.TrimSpace(req.TurnStatus)
		if initResultStatus == "" {
			initResultStatus = "completed"
		}
		initTaskOutcome = DeriveTaskOutcome("", initResultStatus, false)
		if !continuous {
			initStatus = "delivered"
		}
	}

	channel, note := DescribeNotifyChannel(ctx, st, subscriberURI)
	wakeupCap := "none"
	if rs, rErr := st.GetSession(ctx, subscriberURI); rErr == nil && rs != nil {
		wakeupCap = store.SummarizeSession(*rs).WakeupCapability
	}

	var dedupKey string
	if continuous {
		dedupKey = SubscriptionDedupKeyWithFilter(canonicalTarget, subscriberURI, "auto", "quiescent", "", false, eventFilter, 0)
	} else {
		dedupKey = SubscriptionDedupKeyWithFilter(canonicalTarget, subscriberURI, "next", "quiescent", strings.TrimSpace(req.TargetTurnID), true, eventFilter, baselineTurnSeq)
	}
	sub, reused, err := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
		ID:                 NewSubscriptionID(),
		DedupKey:           dedupKey,
		TargetURI:          canonicalTarget,
		SubscriberURI:      subscriberURI,
		TurnScope:          turnScope,
		WaitUntil:          "quiescent",
		TargetTurnID:       "",
		BaselineTurnSeq:    baselineTurnSeq,
		BaselineEventSeq:   lastEventSeq,
		LastEventSeq:       initLastEventSeq,
		ResultTurnID:       initResultTurnID,
		ResultStatus:       initResultStatus,
		TaskOutcome:        initTaskOutcome,
		Once:               !continuous,
		Status:             initStatus,
		DeliveryChannel:    channel,
		DeliveryState:      "pending",
		IncludeProgress:    includeProgress,
		EventFilter:        eventFilter,
		ProgressIntervalMs: progressIntervalMs,
		StallTimeoutMs:     stallTimeoutMs,
		ExpiresAtMs:        time.Now().Add(ttl).UnixMilli(),
	})
	if err != nil {
		return nil, err
	}

	// If an existing active continuous subscription was reused after an inline-completed turn,
	// monotonically advance its baseline so the active worker does not emit a duplicate notification.
	if reused && req.AlreadyCompletedInline && baselineTurnSeq > 0 {
		_ = st.AdvanceSubscriptionBaseline(ctx, sub.ID, baselineTurnSeq, lastEventSeq, initResultTurnID, initResultStatus)
		if refreshed, gErr := st.GetSubscription(ctx, sub.ID); gErr == nil && refreshed != nil {
			sub = refreshed
		}
	}

	_ = PersistDelegationMeta(ctx, st, canonicalTarget, DelegationMeta{
		DelegatedBy:     subscriberURI,
		DelegatedAt:     now,
		DelegatedTurnID: req.TargetTurnID,
		SubscriptionID:  sub.ID,
	})

	if req.StartWorker != nil && sub.Status == "active" {
		// Launch worker if none currently holds a live lease (or always call StartWorker — worker
		// lease acquisition is atomic and idempotent, so a second worker exits immediately).
		needsWorker := sub.WatcherPID <= 0 || sub.LeaseUntilMs < now || !store.IsPIDAlive(sub.WatcherPID)
		if !reused || needsWorker {
			req.StartWorker(sub.ID)
		}
	}

	deliveryChannel := sub.DeliveryChannel
	if deliveryChannel == "" {
		deliveryChannel = channel
	}
	deliveryState := sub.DeliveryState
	if deliveryState == "" {
		deliveryState = "pending"
	}

	effFilter := store.EffectiveEventFilter(sub)
	return &AutoWatchReceipt{
		AutoSubscribed:     true,
		SubscriptionID:     sub.ID,
		SubscriptionReused: reused,
		SubscriptionStatus: sub.Status,
		Continuous:         !sub.Once,
		TaskBound:          sub.Once,
		EventFilter:        effFilter,
		Events:             store.EffectiveEventList(sub),
		TaskOutcome:        sub.TaskOutcome,
		NotifySessionURI:   sub.SubscriberURI,
		NotifyDelivery:     deliveryChannel,
		NotifyNote:         note,
		WakeupCapability:   wakeupCap,
		DeliveryState:      deliveryState,
		DelegatedBy:        sub.SubscriberURI,
		NativeSessionURI:   nativeURI,
	}, nil
}

// NotifyDelegatedTurnFailure records a durable turn_failed lifecycle event and delivers a failure
// notification to any active auto-subscribed watchers when an asynchronous direct/external turn
// fails before a PeerHost or transcript could record the failure.
func NotifyDelegatedTurnFailure(
	ctx context.Context,
	st *store.Store,
	mgr *runtime.Manager,
	targetURI, turnID string,
	turnSeq int64,
	turnErr error,
) {
	if st == nil || strings.TrimSpace(targetURI) == "" || turnErr == nil {
		return
	}
	canonicalTarget, _ := st.SessionIdentityAliases(ctx, targetURI)
	if canonicalTarget == "" {
		canonicalTarget = strings.TrimSpace(targetURI)
	}
	now := time.Now().UnixMilli()
	if turnID == "" {
		turnID = fmt.Sprintf("turn-fail-%d", now)
	}
	if turnSeq <= 0 {
		if snap, pErr := ProbeSessionTurnState(ctx, st, mgr, canonicalTarget); pErr == nil && snap != nil {
			turnSeq = snap.TurnSeq + 1
		} else {
			turnSeq = 1
		}
	}
	errMsg := truncateOutput(turnErr.Error(), 1200)
	_, evSeq, _ := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID:       fmt.Sprintf("ev-%s-delegated-failed", turnID),
		SessionURI:    canonicalTarget,
		TurnID:        turnID,
		TurnSeq:       turnSeq,
		Method:        "event.turn",
		Kind:          "turn_failed",
		Status:        "failed",
		EndReason:     "turn_failed",
		OutputSnippet: errMsg,
		CreatedAt:     now,
	})

	subs, err := st.ListSubscriptions(ctx, canonicalTarget, "", "active", 20)
	if err != nil || len(subs) == 0 {
		return
	}
	var sum store.SessionSummary
	if sess, gErr := st.GetSession(ctx, canonicalTarget); gErr == nil && sess != nil {
		sum = store.SummarizeSession(*sess)
	} else {
		sum = store.SessionSummary{SessionURI: canonicalTarget, Status: "idle"}
	}
	res := &WatchResult{
		Session:           sum,
		ObservedTurnID:    turnID,
		TurnSeq:           turnSeq,
		TurnStatus:        "failed",
		EventKind:         "turn_failed",
		TaskOutcome:       "failed",
		EndReason:         "turn_failed",
		LatestOutput:      errMsg,
		EvidenceFreshness: "fresh",
		ObservationMode:   "native_push",
		LastEventSeq:      evSeq,
	}
	for i := range subs {
		sub := subs[i]
		if sub.Status != "active" || strings.TrimSpace(sub.SubscriberURI) == "" {
			continue
		}
		rep, dErr := DeliverWatchNotificationForSub(ctx, st, mgr, res, sub.SubscriberURI, &sub, evSeq)
		if dErr == nil && rep != nil {
			_ = st.RecordSubscriptionNotification(
				ctx,
				sub.ID,
				evSeq,
				turnSeq,
				turnID,
				"failed",
				"turn_failed",
				rep.DeliveryChannel,
				rep.DeliveryState,
				rep.WakeupTriggered,
				rep.MessageID,
				sub.Once,
			)
			_ = st.SetSubscriptionTaskOutcome(ctx, sub.ID, "failed")
		}
	}
}

// CloseSubscriptionsForStoppedManagedSession cleanly terminates active watch subscriptions
// targeting a managed session that has just been stopped via agent_stop / agents stop:
//   - If a subscription had an un-notified turn (LastEventSeq == 0 && ResultStatus == "") or
//     explicitly waited for WaitUntil == "stopped", it idempotently delivers the final
//     session_stopped notification before closing as "delivered".
//   - If prior turn result(s) were already delivered (continuous watch), it closes cleanly as
//     "delivered" without emitting a duplicate spam notification.
func CloseSubscriptionsForStoppedManagedSession(
	ctx context.Context,
	st *store.Store,
	mgr *runtime.Manager,
	targetURI string,
) int {
	if st == nil || strings.TrimSpace(targetURI) == "" {
		return 0
	}
	canonicalTarget, _ := st.SessionIdentityAliases(ctx, targetURI)
	if canonicalTarget == "" {
		canonicalTarget = strings.TrimSpace(targetURI)
	}
	subs, err := st.ListSubscriptions(ctx, canonicalTarget, "", "active", 50)
	if err != nil || len(subs) == 0 {
		return 0
	}

	var sum store.SessionSummary
	if sess, gErr := st.GetSession(ctx, canonicalTarget); gErr == nil && sess != nil {
		sum = store.SummarizeSession(*sess)
		sum.Status = "stopped"
	} else {
		sum = store.SessionSummary{SessionURI: canonicalTarget, Ownership: "managed", Status: "stopped"}
	}
	now := time.Now().UnixMilli()
	_, stopEvSeq, _ := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID:    fmt.Sprintf("ev-%s-stopped", canonicalTarget),
		SessionURI: canonicalTarget,
		Method:     "event.status",
		Kind:       "session_stopped",
		Status:     "stopped",
		EndReason:  "session_stopped",
		CreatedAt:  now,
	})

	closed := 0
	for i := range subs {
		sub := subs[i]
		if sub.Status != "active" {
			continue
		}
		needsStopNotify := normalizeWaitUntil(sub.WaitUntil) == "stopped" ||
			(sub.LastEventSeq == 0 && strings.TrimSpace(sub.ResultStatus) == "")
		if needsStopNotify && strings.TrimSpace(sub.SubscriberURI) != "" {
			res := &WatchResult{
				Session:           sum,
				TurnSeq:           sub.BaselineTurnSeq,
				TurnStatus:        "stopped",
				EventKind:         "session_stopped",
				TaskOutcome:       "cancelled",
				EndReason:         "session_stopped",
				EvidenceFreshness: "fresh",
				ObservationMode:   "native_push",
				LastEventSeq:      stopEvSeq,
			}
			if rep, dErr := DeliverWatchNotificationForSub(ctx, st, mgr, res, sub.SubscriberURI, &sub, stopEvSeq); dErr == nil && rep != nil {
				_ = st.RecordSubscriptionNotification(
					ctx,
					sub.ID,
					stopEvSeq,
					sub.BaselineTurnSeq,
					sub.ResultTurnID,
					"stopped",
					"session_stopped",
					rep.DeliveryChannel,
					rep.DeliveryState,
					rep.WakeupTriggered,
					rep.MessageID,
					true,
				)
				_ = st.SetSubscriptionTaskOutcome(ctx, sub.ID, "cancelled")
				closed++
				continue
			}
		}

		finalStatus := "cancelled"
		if sub.LastEventSeq > 0 || strings.TrimSpace(sub.ResultStatus) != "" {
			finalStatus = "delivered"
		}
		if err := st.CloseSubscription(ctx, sub.ID, finalStatus, ""); err == nil {
			closed++
		}
	}
	return closed
}

// ApplyAutoWatchReceiptToMap merges canonical auto-subscription receipt fields into a JSON payload map.
func ApplyAutoWatchReceiptToMap(payload map[string]any, receipt *AutoWatchReceipt) {
	if payload == nil || receipt == nil {
		return
	}
	payload["autoSubscribed"] = receipt.AutoSubscribed
	if receipt.AutoSubscribeOptedOut {
		payload["autoSubscribeOptedOut"] = true
	}
	if receipt.AutoSubscribeSkipReason != "" {
		payload["autoSubscribeSkipReason"] = receipt.AutoSubscribeSkipReason
	}
	if receipt.SubscriptionStatus != "" {
		payload["subscriptionStatus"] = receipt.SubscriptionStatus
	}
	if receipt.SubscriptionID != "" {
		payload["subscriptionId"] = receipt.SubscriptionID
		payload["activeSubscriptionId"] = receipt.SubscriptionID
		payload["subscriptionReused"] = receipt.SubscriptionReused
		payload["continuous"] = receipt.Continuous
		payload["taskBound"] = receipt.TaskBound
		payload["watchingInBackground"] = receipt.SubscriptionStatus == "active"
	}
	if receipt.EventFilter != "" {
		payload["eventFilter"] = receipt.EventFilter
	}
	if len(receipt.Events) > 0 {
		payload["events"] = receipt.Events
	}
	if receipt.TaskOutcome != "" {
		payload["taskOutcome"] = receipt.TaskOutcome
	}
	if receipt.NotifySessionURI != "" {
		payload["notifySessionUri"] = receipt.NotifySessionURI
	}
	if receipt.NotifyDelivery != "" {
		payload["notifyDelivery"] = receipt.NotifyDelivery
	}
	if receipt.NotifyNote != "" {
		payload["notifyNote"] = receipt.NotifyNote
	}
	if receipt.WakeupCapability != "" {
		payload["wakeupCapability"] = receipt.WakeupCapability
	}
	if receipt.DeliveryState != "" {
		payload["deliveryState"] = receipt.DeliveryState
	}
	if receipt.DelegatedBy != "" {
		payload["delegatedBy"] = receipt.DelegatedBy
	}
	if receipt.NativeSessionURI != "" {
		payload["nativeSessionUri"] = receipt.NativeSessionURI
	}
}

// FormatAutoWatchMarkdown renders a concise, explicit human/agent-readable receipt line clearly
// stating whether automatic task subscription is active, opted out, or skipped.
func FormatAutoWatchMarkdown(receipt *AutoWatchReceipt) string {
	if receipt == nil {
		return ""
	}
	if receipt.AutoSubscribed && receipt.SubscriptionID != "" {
		reusedTag := ""
		if receipt.SubscriptionReused {
			reusedTag = ", reused=true"
		}
		eventsTag := ""
		if receipt.EventFilter != "" {
			eventsTag = fmt.Sprintf(", events=%s", receipt.EventFilter)
		}
		return fmt.Sprintf("- **Auto-Subscribed:** yes (`%s`, status=%s, continuous=%t%s%s) -> notifies `%s` via `%s` (deliveryState=`%s`, wakeupCapability=`%s`)\n  - _%s_\n",
			receipt.SubscriptionID, receipt.SubscriptionStatus, receipt.Continuous, eventsTag, reusedTag,
			receipt.NotifySessionURI, receipt.NotifyDelivery, receipt.DeliveryState, receipt.WakeupCapability, receipt.NotifyNote)
	}
	if receipt.AutoSubscribeOptedOut {
		return "- **Auto-Subscribed:** no (opted out via `autoSubscribe=false`)\n"
	}
	if receipt.AutoSubscribeSkipReason != "" {
		return fmt.Sprintf("- **Auto-Subscribed:** no (%s)\n", receipt.AutoSubscribeSkipReason)
	}
	return ""
}
