package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/uptrace/bun"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/validate"
)

type LifecycleEvent struct {
	bun.BaseModel `bun:"table:lifecycle_events,alias:le"`
	Seq           int64  `bun:"seq,pk,autoincrement" json:"seq"`
	EventID       string `bun:"event_id,notnull" json:"eventId"`
	SessionURI    string `bun:"session_uri,notnull" json:"sessionUri"`
	TurnID        string `bun:"turn_id" json:"turnId,omitempty"`
	TurnSeq       int64  `bun:"turn_seq,notnull" json:"turnSeq"`
	Method        string `bun:"method,notnull" json:"method"`
	Kind          string `bun:"kind,notnull" json:"kind"`
	Status        string `bun:"status,notnull" json:"status"`
	EndReason     string `bun:"end_reason" json:"endReason,omitempty"`
	WorkPending   bool   `bun:"work_pending,notnull" json:"workPending,omitempty"`
	OutputSnippet string `bun:"output_snippet" json:"outputSnippet,omitempty"`
	EvidenceJSON  string `bun:"evidence_json,notnull" json:"evidenceJson,omitempty"`
	CreatedAt     int64  `bun:"created_at,notnull" json:"createdAt"`
}

type WatchSubscription struct {
	bun.BaseModel     `bun:"table:watch_subscriptions,alias:ws"`
	ID                string `bun:"id,pk" json:"id"`
	DedupKey          string `bun:"dedup_key" json:"dedupKey,omitempty"`
	TargetURI         string `bun:"target_uri,notnull" json:"targetUri"`
	SubscriberURI     string `bun:"subscriber_uri" json:"subscriberUri,omitempty"`
	TurnScope         string `bun:"turn_scope,notnull" json:"turnScope"`
	WaitUntil         string `bun:"wait_until,notnull" json:"waitUntil"`
	TargetTurnID      string `bun:"target_turn_id" json:"targetTurnId,omitempty"`
	BaselineTurnSeq   int64  `bun:"baseline_turn_seq,notnull" json:"baselineTurnSeq"`
	BaselineEventSeq  int64  `bun:"baseline_event_seq,notnull" json:"baselineEventSeq"`
	Once              bool   `bun:"once,notnull" json:"once"`
	Status            string `bun:"status,notnull" json:"status"`
	WatcherPID        int    `bun:"watcher_pid,notnull" json:"watcherPid,omitempty"`
	LeaseUntilMs      int64  `bun:"lease_until_ms,notnull" json:"leaseUntilMs,omitempty"`
	ExpiresAtMs       int64  `bun:"expires_at_ms,notnull" json:"expiresAtMs,omitempty"`
	LastEventSeq      int64  `bun:"last_event_seq,notnull" json:"lastEventSeq"`
	AckedEventSeq     int64  `bun:"acked_event_seq,notnull" json:"ackedEventSeq"`
	ResultTurnID      string `bun:"result_turn_id" json:"resultTurnId,omitempty"`
	ResultStatus      string `bun:"result_status" json:"resultStatus,omitempty"`
	ResultEndReason   string `bun:"result_end_reason" json:"resultEndReason,omitempty"`
	DeliveryChannel   string `bun:"delivery_channel" json:"deliveryChannel,omitempty"`
	DeliveryState     string `bun:"delivery_state" json:"deliveryState,omitempty"`
	WakeupTriggered   bool   `bun:"wakeup_triggered,notnull" json:"wakeupTriggered"`
	NotificationMsgID  string `bun:"notification_msg_id" json:"notificationMsgId,omitempty"`
	LastError          string `bun:"last_error" json:"lastError,omitempty"`
	IncludeProgress    bool   `bun:"include_progress,notnull" json:"includeProgress"`
	EventFilter        string `bun:"event_filter,notnull" json:"eventFilter,omitempty"`
	TaskOutcome        string `bun:"task_outcome,notnull" json:"taskOutcome,omitempty"`
	ProgressIntervalMs int64  `bun:"progress_interval_ms,notnull" json:"progressIntervalMs"`
	StallTimeoutMs     int64  `bun:"stall_timeout_ms,notnull" json:"stallTimeoutMs"`
	LastProgressAtMs   int64  `bun:"last_progress_at_ms,notnull" json:"lastProgressAtMs,omitempty"`
	LastStallAtMs      int64  `bun:"last_stall_at_ms,notnull" json:"lastStallAtMs,omitempty"`
	StallAlertCount    int    `bun:"stall_alert_count,notnull" json:"stallAlertCount,omitempty"`
	LastMilestoneFP    string `bun:"last_milestone_fp,notnull" json:"lastMilestoneFp,omitempty"`
	LastReplyMsgID     string `bun:"last_reply_msg_id,notnull" json:"lastReplyMsgId,omitempty"`
	CreatedAt          int64  `bun:"created_at,notnull" json:"createdAt"`
	UpdatedAt          int64  `bun:"updated_at,notnull" json:"updatedAt"`
}

// AppendLifecycleEvent appends a lifecycle event idempotently on event_id.
// If an event with the same event_id already exists, returns inserted=false and the existing seq.
func (s *Store) AppendLifecycleEvent(ctx context.Context, ev *LifecycleEvent) (inserted bool, seq int64, err error) {
	if ev.EvidenceJSON == "" {
		ev.EvidenceJSON = "{}"
	}
	if ev.CreatedAt == 0 {
		ev.CreatedAt = time.Now().UnixMilli()
	}
	if len(ev.OutputSnippet) > 4096 {
		ev.OutputSnippet = ev.OutputSnippet[:4096]
	}

	// Pre-check existing event_id before INSERT so repeated idempotent polls do not burn
	// SQLite AUTOINCREMENT sequence numbers (keeping lifecycle_events.seq dense).
	var existingSeq int64
	if err := s.sqldb.QueryRowContext(ctx, `SELECT seq FROM lifecycle_events WHERE event_id = ?`, ev.EventID).Scan(&existingSeq); err == nil && existingSeq > 0 {
		ev.Seq = existingSeq
		return false, existingSeq, nil
	}

	workPending := 0
	if ev.WorkPending {
		workPending = 1
	}

	res, err := s.sqldb.ExecContext(ctx, `
		INSERT INTO lifecycle_events (
			event_id, session_uri, turn_id, turn_seq, method, kind, status,
			end_reason, work_pending, output_snippet, evidence_json, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(event_id) DO NOTHING`,
		ev.EventID,
		ev.SessionURI,
		ev.TurnID,
		ev.TurnSeq,
		ev.Method,
		ev.Kind,
		ev.Status,
		ev.EndReason,
		workPending,
		ev.OutputSnippet,
		ev.EvidenceJSON,
		ev.CreatedAt,
	)
	if err != nil {
		return false, 0, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		s.NotifyStoreChanged()
		lastID, idErr := res.LastInsertId()
		if idErr == nil && lastID > 0 {
			ev.Seq = lastID
			return true, lastID, nil
		}
	}

	if err := s.sqldb.QueryRowContext(ctx, `SELECT seq FROM lifecycle_events WHERE event_id = ?`, ev.EventID).Scan(&seq); err != nil {
		return n > 0, 0, err
	}
	ev.Seq = seq
	return n > 0, seq, nil
}

// ListLifecycleEvents returns lifecycle events for a session (including coalesced native/managed
// identity aliases) with seq > afterSeq, ordered by seq ASC. Defaults to limit 50 and caps at 200.
func (s *Store) ListLifecycleEvents(ctx context.Context, sessionURI string, afterSeq int64, limit int) ([]LifecycleEvent, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	var events []LifecycleEvent
	q := s.db.NewSelect().Model(&events).Where("seq > ?", afterSeq)
	if u := strings.TrimSpace(sessionURI); u != "" {
		_, aliases := s.SessionIdentityAliases(ctx, u)
		if len(aliases) > 1 {
			q = q.Where("session_uri IN (?)", bun.In(aliases))
		} else {
			q = q.Where("session_uri = ?", u)
		}
	}
	err := q.Order("seq ASC").Limit(int64(limit)).Scan(ctx)
	if events == nil {
		events = []LifecycleEvent{}
	}
	return events, err
}

// LatestLifecycleEventSeq returns the highest lifecycle_events.seq for sessionURI (or its
// coalesced identity aliases), or 0 if none exist.
func (s *Store) LatestLifecycleEventSeq(ctx context.Context, sessionURI string) (int64, error) {
	_, aliases := s.SessionIdentityAliases(ctx, sessionURI)
	var maxSeq sql.NullInt64
	if len(aliases) > 1 {
		var maxVal sql.NullInt64
		if err := s.db.NewSelect().
			TableExpr("lifecycle_events").
			ColumnExpr("MAX(seq)").
			Where("session_uri IN (?)", bun.In(aliases)).
			Scan(ctx, &maxVal); err != nil {
			return 0, err
		}
		if !maxVal.Valid {
			return 0, nil
		}
		return maxVal.Int64, nil
	}
	err := s.sqldb.QueryRowContext(ctx, `SELECT MAX(seq) FROM lifecycle_events WHERE session_uri = ?`, sessionURI).Scan(&maxSeq)
	if err != nil {
		return 0, err
	}
	if !maxSeq.Valid {
		return 0, nil
	}
	return maxSeq.Int64, nil
}

// CanonicalWatchEventOrder defines the deterministic canonical ordering of watch event categories.
var CanonicalWatchEventOrder = []string{
	"final",
	"blocker",
	"milestone",
	"turn",
	"lifecycle",
	"stall",
	"reply",
}

// DefaultWatchEventFilter is the canonical task-bound default filter: final outcome plus genuine
// action-required user/coordinator blockers, with zero intermediate progress/stall/reply noise.
const DefaultWatchEventFilter = "final,blocker"

// LegacyProgressWatchEventFilter preserves pre-v0.1.4 includeProgress=true patrol semantics for
// upgraded v1-v3 rows and callers that explicitly pass includeProgress=true without events.
const LegacyProgressWatchEventFilter = "final,blocker,milestone,stall,reply"

// NormalizeEventFilter parses, validates, and canonicalizes a list of watch event categories
// (supporting comma-separated entries and the "progress" -> "milestone" alias).
// When events is empty:
//   - legacyIncludeProgress == true  -> "final,blocker,milestone,stall,reply"
//   - otherwise                      -> "final,blocker"
// "final" is always included so every watch subscription delivers terminal task convergence.
func NormalizeEventFilter(events []string, legacyIncludeProgress *bool) (canonicalCSV string, cats map[string]bool, list []string, err error) {
	cats = map[string]bool{}
	tokens := make([]string, 0, len(events))
	for _, raw := range events {
		for _, part := range strings.Split(raw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				tokens = append(tokens, p)
			}
		}
	}
	if len(tokens) == 0 {
		cats["final"] = true
		cats["blocker"] = true
		if legacyIncludeProgress != nil && *legacyIncludeProgress {
			cats["milestone"] = true
			cats["stall"] = true
			cats["reply"] = true
		}
	} else {
		cats["final"] = true
		for _, tok := range tokens {
			norm, vErr := validate.ValidateWatchEventCategory(tok)
			if vErr != nil {
				return "", nil, nil, fmt.Errorf("invalid event filter %q: %w", tok, vErr)
			}
			if norm == "all" {
				for _, c := range CanonicalWatchEventOrder {
					cats[c] = true
				}
				continue
			}
			cats[norm] = true
		}
	}

	list = make([]string, 0, len(cats))
	for _, c := range CanonicalWatchEventOrder {
		if cats[c] {
			list = append(list, c)
		}
	}
	return strings.Join(list, ","), cats, list, nil
}

// EffectiveEventCategories resolves the effective normalized event filter for a subscription row,
// preserving legacy v1-v3 rows (where event_filter == "") via their persisted include_progress flag.
func EffectiveEventCategories(sub *WatchSubscription) (string, map[string]bool) {
	if sub == nil {
		csv, cats, _, _ := NormalizeEventFilter(nil, nil)
		return csv, cats
	}
	if raw := strings.TrimSpace(sub.EventFilter); raw != "" {
		if csv, cats, _, err := NormalizeEventFilter([]string{raw}, nil); err == nil {
			return csv, cats
		}
	}
	legacy := sub.IncludeProgress
	csv, cats, _, _ := NormalizeEventFilter(nil, &legacy)
	return csv, cats
}

// EffectiveEventFilter returns the canonical CSV event filter for a subscription row.
func EffectiveEventFilter(sub *WatchSubscription) string {
	csv, _ := EffectiveEventCategories(sub)
	return csv
}

// EffectiveEventList returns the canonical ordered event category slice for a subscription row.
func EffectiveEventList(sub *WatchSubscription) []string {
	csv, _ := EffectiveEventCategories(sub)
	if csv == "" {
		return []string{"final", "blocker"}
	}
	return strings.Split(csv, ",")
}

// CreateOrReuseSubscription inserts a new WatchSubscription, or reuses an existing active row
// matching sub.DedupKey or the same (target, subscriber, once, waitUntil, eventFilter, baseline)
// owner across coalesced managed/native identity aliases without clobbering different filters.
func (s *Store) CreateOrReuseSubscription(ctx context.Context, sub *WatchSubscription) (*WatchSubscription, bool, error) {
	canonicalTarget, targetAliases := s.SessionIdentityAliases(ctx, sub.TargetURI)
	if canonicalTarget != "" && strings.Contains(sub.TargetURI, "://") {
		// Only canonicalize when an alias resolved cleanly.
		sub.TargetURI = canonicalTarget
	}
	canonicalSub, subAliases := s.SessionIdentityAliases(ctx, sub.SubscriberURI)
	if canonicalSub != "" && strings.Contains(sub.SubscriberURI, "://") {
		sub.SubscriberURI = canonicalSub
	}

	// Normalize event filter before starting transaction so invalid filters fail fast.
	var filterCSV string
	var filterCats map[string]bool
	if strings.TrimSpace(sub.EventFilter) != "" {
		var err error
		filterCSV, filterCats, _, err = NormalizeEventFilter([]string{sub.EventFilter}, nil)
		if err != nil {
			return nil, false, err
		}
	} else {
		legacy := sub.IncludeProgress
		if sub.StallTimeoutMs > 0 && !legacy {
			filterCSV, filterCats, _, _ = NormalizeEventFilter([]string{"final", "blocker", "stall"}, nil)
		} else {
			filterCSV, filterCats, _, _ = NormalizeEventFilter(nil, &legacy)
		}
	}
	sub.EventFilter = filterCSV
	sub.IncludeProgress = filterCats["milestone"]

	var out *WatchSubscription
	var reused bool
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		now := time.Now().UnixMilli()
		if sub.TurnScope == "" {
			sub.TurnScope = "auto"
		}
		if sub.WaitUntil == "" {
			sub.WaitUntil = "quiescent"
		}
		if sub.Status == "" {
			sub.Status = "active"
		}
		if sub.DeliveryState == "" {
			sub.DeliveryState = "pending"
		}
		if filterCats["milestone"] {
			if sub.ProgressIntervalMs == 0 {
				sub.ProgressIntervalMs = 60000
			} else if sub.ProgressIntervalMs < 0 {
				sub.ProgressIntervalMs = 0
				sub.IncludeProgress = false
			}
		} else {
			if sub.ProgressIntervalMs < 0 {
				sub.ProgressIntervalMs = 0
			}
			sub.IncludeProgress = false
		}
		if filterCats["stall"] {
			if sub.StallTimeoutMs == 0 {
				sub.StallTimeoutMs = 180000
			} else if sub.StallTimeoutMs < 0 {
				sub.StallTimeoutMs = 0
			}
		} else if sub.StallTimeoutMs < 0 {
			sub.StallTimeoutMs = 0
		}
		if sub.CreatedAt == 0 {
			sub.CreatedAt = now
		}
		if sub.UpdatedAt == 0 {
			sub.UpdatedAt = now
		}

		matchesSubscriptionContract := func(existing *WatchSubscription) bool {
			if existing == nil || existing.Status != "active" {
				return false
			}
			if existing.Once != sub.Once || existing.WaitUntil != sub.WaitUntil {
				return false
			}
			if EffectiveEventFilter(existing) != filterCSV {
				return false
			}
			if sub.Once && existing.BaselineTurnSeq != sub.BaselineTurnSeq {
				return false
			}
			if strings.TrimSpace(sub.TargetTurnID) != "" && strings.TrimSpace(existing.TargetTurnID) != "" &&
				strings.TrimSpace(sub.TargetTurnID) != strings.TrimSpace(existing.TargetTurnID) {
				return false
			}
			return true
		}

		reuseExisting := func(existing *WatchSubscription) error {
			// Extend expiration if the caller requested a later TTL without disturbing active cursors.
			if sub.ExpiresAtMs > existing.ExpiresAtMs {
				existing.ExpiresAtMs = sub.ExpiresAtMs
				existing.UpdatedAt = now
				_, _ = tx.NewUpdate().
					Model((*WatchSubscription)(nil)).
					Set("expires_at_ms = ?", existing.ExpiresAtMs).
					Set("updated_at = ?", now).
					Where("id = ?", existing.ID).
					Exec(ctx)
			}
			// If canonical target moved from observed native URI to managed URI, re-point TargetURI
			// so the single owner keeps following the coalesced session.
			if canonicalTarget != "" && existing.TargetURI != canonicalTarget {
				existing.TargetURI = canonicalTarget
				existing.UpdatedAt = now
				_, _ = tx.NewUpdate().
					Model((*WatchSubscription)(nil)).
					Set("target_uri = ?", canonicalTarget).
					Set("updated_at = ?", now).
					Where("id = ?", existing.ID).
					Exec(ctx)
			}
			out = existing
			reused = true
			return nil
		}

		if sub.Status == "active" {
			if dk := strings.TrimSpace(sub.DedupKey); dk != "" {
				var existing WatchSubscription
				err := tx.NewSelect().
					Model(&existing).
					Where("dedup_key = ? AND status = 'active'", dk).
					Order("created_at ASC").
					Limit(1).
					Scan(ctx)
				if err == nil && matchesSubscriptionContract(&existing) {
					return reuseExisting(&existing)
				}
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					return err
				}
			}

			// Single-owner deduplication across managed/native identity aliases ONLY when
			// once, wait_until, event_filter, and (for task-bound once=true) baseline_turn_seq match.
			// Never hijack or overwrite an existing subscription with a different event filter!
			if len(targetAliases) > 0 && len(subAliases) > 0 {
				var candidates []WatchSubscription
				err := tx.NewSelect().
					Model(&candidates).
					Where("status = 'active'").
					Where("once = ?", sub.Once).
					Where("wait_until = ?", sub.WaitUntil).
					Where("target_uri IN (?)", bun.In(targetAliases)).
					Where("subscriber_uri IN (?)", bun.In(subAliases)).
					Order("created_at ASC").
					Scan(ctx)
				if err != nil {
					return err
				}
				for i := range candidates {
					if matchesSubscriptionContract(&candidates[i]) {
						return reuseExisting(&candidates[i])
					}
				}
			}
		}

		if _, err := tx.NewInsert().Model(sub).Exec(ctx); err != nil {
			return err
		}
		cp := *sub
		out = &cp
		reused = false
		return nil
	})
	return out, reused, err
}

// GetSubscription fetches a watch subscription by ID.
func (s *Store) GetSubscription(ctx context.Context, id string) (*WatchSubscription, error) {
	var sub WatchSubscription
	err := s.db.NewSelect().Model(&sub).Where("id = ?", id).Scan(ctx)
	if err != nil {
		return nil, err
	}
	return &sub, nil
}

// ListSubscriptions lists watch subscriptions filtered by optional targetURI, subscriberURI, and status,
// matching across coalesced managed/native identity aliases.
func (s *Store) ListSubscriptions(ctx context.Context, targetURI, subscriberURI, status string, limit int) ([]WatchSubscription, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	var subs []WatchSubscription
	q := s.db.NewSelect().Model(&subs)
	if u := strings.TrimSpace(targetURI); u != "" {
		_, aliases := s.SessionIdentityAliases(ctx, u)
		if len(aliases) > 1 {
			q = q.Where("target_uri IN (?)", bun.In(aliases))
		} else {
			q = q.Where("target_uri = ?", u)
		}
	}
	if u := strings.TrimSpace(subscriberURI); u != "" {
		_, aliases := s.SessionIdentityAliases(ctx, u)
		if len(aliases) > 1 {
			q = q.Where("subscriber_uri IN (?)", bun.In(aliases))
		} else {
			q = q.Where("subscriber_uri = ?", u)
		}
	}
	if st := strings.TrimSpace(status); st != "" {
		q = q.Where("status = ?", st)
	}
	err := q.Order("updated_at DESC", "created_at DESC").Limit(int64(limit)).Scan(ctx)
	if subs == nil {
		subs = []WatchSubscription{}
	}
	return subs, err
}

// activeChildCandidatesQuery selects starting or running sessions whose capabilities mention parentURI.
// The status term must match the idx_sessions_active_updated partial index term for term.
func (s *Store) activeChildCandidatesQuery(dest *[]Session, parentURI string) *bun.SelectQuery {
	return s.db.NewSelect().
		Model(dest).
		Where("status IN ('starting', 'running')").
		Where("capabilities_json LIKE ?", "%"+escapeSQLiteLike(parentURI)+"%").
		Order("updated_at DESC")
}

// ListActiveChildSessions finds active child sessions (status starting|running) whose capabilities_json
// declares parentUri or parentSessionUri equal to parentURI, verifying liveness for managed sessions.
func (s *Store) ListActiveChildSessions(ctx context.Context, parentURI string) ([]Session, error) {
	parentURI = strings.TrimSpace(parentURI)
	if parentURI == "" {
		return []Session{}, nil
	}
	var candidates []Session
	err := s.activeChildCandidatesQuery(&candidates, parentURI).Scan(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]Session, 0, len(candidates))
	for i := range candidates {
		sess := &candidates[i]
		if sess.CapabilitiesJSON == "" || sess.CapabilitiesJSON == "{}" {
			continue
		}
		var caps map[string]any
		if json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps) != nil {
			continue
		}
		if capString(caps, "parentUri", "parentSessionUri") != parentURI {
			continue
		}
		if sess.Ownership == "managed" || sess.Ownership == "hosted" || sess.SocketPath != "" || sess.PID > 0 {
			if !isPeerAlive(sess) {
				now := time.Now().UnixMilli()
				if sess.SocketPath != "" {
					_ = os.Remove(sess.SocketPath)
				}
				_ = s.markSessionCrashed(ctx, sess.SessionURI, now)
				continue
			}
		}
		out = append(out, *sess)
	}
	return out, nil
}

// TryAcquireSubscriptionLease atomically acquires or steals a watcher lease on an active subscription
// if the lease is expired, already owned by pid, unowned, or owned by a dead PID.
func (s *Store) TryAcquireSubscriptionLease(ctx context.Context, id string, pid int, leaseDuration time.Duration) (bool, error) {
	var acquired bool
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var sub WatchSubscription
		err := tx.NewSelect().Model(&sub).Where("id = ?", id).Scan(ctx)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if sub.Status != "active" {
			return nil
		}
		now := time.Now().UnixMilli()
		canAcquire := sub.LeaseUntilMs < now ||
			sub.WatcherPID == pid ||
			sub.WatcherPID <= 0 ||
			!IsPIDAlive(sub.WatcherPID)
		if !canAcquire {
			return nil
		}
		leaseUntil := now + leaseDuration.Milliseconds()
		res, err := tx.NewUpdate().
			Model((*WatchSubscription)(nil)).
			Set("watcher_pid = ?", pid).
			Set("lease_until_ms = ?", leaseUntil).
			Set("updated_at = ?", now).
			Where("id = ? AND status = 'active'", id).
			Exec(ctx)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		acquired = n == 1
		return nil
	})
	return acquired, err
}

// RenewSubscriptionLease extends the lease_until_ms if the subscription is still active and owned by pid.
func (s *Store) RenewSubscriptionLease(ctx context.Context, id string, pid int, leaseDuration time.Duration) (bool, error) {
	now := time.Now().UnixMilli()
	leaseUntil := now + leaseDuration.Milliseconds()
	res, err := s.db.NewUpdate().
		Model((*WatchSubscription)(nil)).
		Set("lease_until_ms = ?", leaseUntil).
		Set("updated_at = ?", now).
		Where("id = ? AND status = 'active' AND watcher_pid = ?", id, pid).
		Exec(ctx)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n == 1, nil
}

// ReleaseSubscriptionLease clears watcher_pid and lease_until_ms when a watcher exits cleanly
// while the subscription is still active and owned by pid.
func (s *Store) ReleaseSubscriptionLease(ctx context.Context, id string, pid int) error {
	now := time.Now().UnixMilli()
	_, err := s.db.NewUpdate().
		Model((*WatchSubscription)(nil)).
		Set("watcher_pid = 0").
		Set("lease_until_ms = 0").
		Set("updated_at = ?", now).
		Where("id = ? AND status = 'active' AND watcher_pid = ?", id, pid).
		Exec(ctx)
	return err
}

// WatchStoreSentinel computes a cheap, read-only SQLite fingerprint of the state relevant to
// watching targetURI (and optional subscription subID). When state.db-wal changes due to
// unrelated sessions, watchers compare this sentinel and immediately go back to sleeping
// without re-probing transcripts or external databases.
func (s *Store) WatchStoreSentinel(ctx context.Context, targetURI, subID string, includeReply bool) (string, error) {
	if s == nil || s.sqldb == nil {
		return "", nil
	}
	var b strings.Builder

	if sid := strings.TrimSpace(subID); sid != "" {
		var status, subscriberURI string
		var baseTurn, baseEv, expMs int64
		err := s.sqldb.QueryRowContext(ctx,
			`SELECT status, baseline_turn_seq, baseline_event_seq, expires_at_ms, COALESCE(subscriber_uri, '') FROM watch_subscriptions WHERE id = ?`, sid,
		).Scan(&status, &baseTurn, &baseEv, &expMs, &subscriberURI)
		if errors.Is(err, sql.ErrNoRows) {
			b.WriteString("sub:missing|")
		} else if err != nil {
			return "", err
		} else {
			fmt.Fprintf(&b, "sub:%s:%d:%d:%d|", status, baseTurn, baseEv, expMs)
			// Wake the worker when the subscriber's recorded status changes so it can stop serving an ended subscriber.
			if u := strings.TrimSpace(subscriberURI); u != "" {
				var subscriberStatus string
				if s.sqldb.QueryRowContext(ctx, `SELECT status FROM sessions WHERE session_uri = ?`, u).Scan(&subscriberStatus) == nil {
					fmt.Fprintf(&b, "subscriber:%s|", subscriberStatus)
				}
			}
		}
	}

	if u := strings.TrimSpace(targetURI); u != "" {
		canonical, aliases := s.SessionIdentityAliases(ctx, u)
		if canonical == "" {
			canonical = u
		}
		if len(aliases) == 0 {
			aliases = []string{canonical}
		}
		for _, a := range aliases {
			var status, ownership, sock, caps string
			var updatedAt int64
			err := s.sqldb.QueryRowContext(ctx,
				`SELECT status, ownership, socket_path, updated_at, capabilities_json FROM sessions WHERE session_uri = ?`, a,
			).Scan(&status, &ownership, &sock, &updatedAt, &caps)
			if err == nil {
				fmt.Fprintf(&b, "s:%s:%s:%s:%s:%d:%d|", a, status, ownership, sock, updatedAt, len(caps))
			}
		}
		if maxSeq, err := s.LatestLifecycleEventSeq(ctx, canonical); err == nil {
			fmt.Fprintf(&b, "le:%d|", maxSeq)
		}
		if children, err := s.ListActiveChildSessions(ctx, canonical); err == nil && len(children) > 0 {
			fmt.Fprintf(&b, "ch:%d:", len(children))
			for _, c := range children {
				fmt.Fprintf(&b, "%s:%s:%d,", c.SessionURI, c.Status, c.UpdatedAt)
			}
			b.WriteByte('|')
		}
		if includeReply {
			var maxMsg sql.NullInt64
			if err := s.sqldb.QueryRowContext(ctx,
				`SELECT MAX(created_at) FROM messages WHERE from_uri = ?`, canonical,
			).Scan(&maxMsg); err == nil && maxMsg.Valid {
				fmt.Fprintf(&b, "msg:%d|", maxMsg.Int64)
			}
		}
	}

	return b.String(), nil
}

// ListOrphanedOrExpiredSubscriptions returns active subscriptions whose expires_at_ms has passed,
// whose lease_until_ms has expired, or whose watcher_pid is dead/unset.
func (s *Store) ListOrphanedOrExpiredSubscriptions(ctx context.Context, nowMs int64, limit int) ([]WatchSubscription, error) {
	if nowMs <= 0 {
		nowMs = time.Now().UnixMilli()
	}
	if limit <= 0 {
		limit = 50
	}
	var active []WatchSubscription
	err := s.db.NewSelect().
		Model(&active).
		Where("status = 'active'").
		Order("updated_at ASC").
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]WatchSubscription, 0, len(active))
	for _, sub := range active {
		expired := sub.ExpiresAtMs > 0 && sub.ExpiresAtMs <= nowMs
		leaseExpired := sub.LeaseUntilMs < nowMs
		deadWatcher := sub.WatcherPID <= 0 || !IsPIDAlive(sub.WatcherPID)
		if expired || leaseExpired || deadWatcher {
			out = append(out, sub)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

// RecordSubscriptionNotification records a delivered lifecycle event notification on a subscription.
// If markDelivered is true (one-shot subscription), transitions status to 'delivered' and clears the watcher lease.
func (s *Store) RecordSubscriptionNotification(
	ctx context.Context,
	id string,
	eventSeq int64,
	turnSeq int64,
	turnID, turnStatus, endReason, deliveryChannel, deliveryState string,
	wakeupTriggered bool,
	msgID string,
	markDelivered bool,
) error {
	now := time.Now().UnixMilli()
	q := s.db.NewUpdate().
		Model((*WatchSubscription)(nil)).
		Set("last_event_seq = MAX(last_event_seq, ?)", eventSeq).
		Set("baseline_turn_seq = MAX(baseline_turn_seq, ?)", turnSeq).
		Set("result_turn_id = ?", turnID).
		Set("result_status = ?", turnStatus).
		Set("result_end_reason = ?", endReason).
		Set("delivery_channel = ?", deliveryChannel).
		Set("delivery_state = ?", deliveryState).
		Set("wakeup_triggered = ?", wakeupTriggered).
		Set("notification_msg_id = ?", msgID).
		Set("updated_at = ?", now).
		Where("id = ?", id)
	if markDelivered {
		q = q.Set("status = ?", "delivered").
			Set("lease_until_ms = 0").
			Set("watcher_pid = 0")
	}
	_, err := q.Exec(ctx)
	if err == nil {
		s.NotifyStoreChanged()
	}
	return err
}

// SetSubscriptionTaskOutcome updates task_outcome on a subscription row.
func (s *Store) SetSubscriptionTaskOutcome(ctx context.Context, id, taskOutcome string) error {
	taskOutcome = strings.TrimSpace(taskOutcome)
	if taskOutcome == "" {
		return nil
	}
	now := time.Now().UnixMilli()
	_, err := s.db.NewUpdate().
		Model((*WatchSubscription)(nil)).
		Set("task_outcome = ?", taskOutcome).
		Set("updated_at = ?", now).
		Where("id = ?", id).
		Exec(ctx)
	return err
}

// CancelSubscription marks a subscription cancelled and clears its watcher lease.
func (s *Store) CancelSubscription(ctx context.Context, id string) (*WatchSubscription, error) {
	now := time.Now().UnixMilli()
	res, err := s.db.NewUpdate().
		Model((*WatchSubscription)(nil)).
		Set("status = ?", "cancelled").
		Set("task_outcome = CASE WHEN COALESCE(task_outcome, '') = '' THEN 'cancelled' ELSE task_outcome END").
		Set("lease_until_ms = 0").
		Set("watcher_pid = 0").
		Set("updated_at = ?", now).
		Where("id = ?", id).
		Exec(ctx)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, sql.ErrNoRows
	}
	s.NotifyStoreChanged()
	return s.GetSubscription(ctx, id)
}

// MarkSubscriptionTimedOut transitions an active subscription to timed_out.
func (s *Store) MarkSubscriptionTimedOut(ctx context.Context, id, lastErr string) error {
	now := time.Now().UnixMilli()
	_, err := s.db.NewUpdate().
		Model((*WatchSubscription)(nil)).
		Set("status = ?", "timed_out").
		Set("task_outcome = ?", "timed_out").
		Set("last_error = ?", lastErr).
		Set("lease_until_ms = 0").
		Set("watcher_pid = 0").
		Set("updated_at = ?", now).
		Where("id = ? AND status = 'active'", id).
		Exec(ctx)
	if err == nil {
		s.NotifyStoreChanged()
	}
	return err
}

// UpdateSubscriptionPatrolState persists mid-flight progress, stall patrol, and direct-reply cursors.
func (s *Store) UpdateSubscriptionPatrolState(
	ctx context.Context,
	id string,
	lastProgressAtMs, lastStallAtMs int64,
	stallAlertCount int,
	lastMilestoneFP, lastReplyMsgID string,
) error {
	now := time.Now().UnixMilli()
	_, err := s.db.NewUpdate().
		Model((*WatchSubscription)(nil)).
		Set("last_progress_at_ms = ?", lastProgressAtMs).
		Set("last_stall_at_ms = ?", lastStallAtMs).
		Set("stall_alert_count = ?", stallAlertCount).
		Set("last_milestone_fp = ?", lastMilestoneFP).
		Set("last_reply_msg_id = ?", lastReplyMsgID).
		Set("updated_at = ?", now).
		Where("id = ?", id).
		Exec(ctx)
	return err
}

// AdvanceSubscriptionBaseline monotonically advances a subscription's baseline cursors after
// a turn has already been returned inline to the caller so the background watcher does not emit
// a duplicate notification for that same turn while continuing to watch subsequent turns.
func (s *Store) AdvanceSubscriptionBaseline(ctx context.Context, id string, baselineTurnSeq, lastEventSeq int64, turnID, turnStatus string) error {
	now := time.Now().UnixMilli()
	q := s.db.NewUpdate().
		Model((*WatchSubscription)(nil)).
		Set("baseline_turn_seq = MAX(baseline_turn_seq, ?)", baselineTurnSeq).
		Set("last_event_seq = MAX(last_event_seq, ?)", lastEventSeq).
		Set("turn_scope = ?", "next").
		Set("updated_at = ?", now).
		Where("id = ? AND status = 'active'", id)
	if strings.TrimSpace(turnID) != "" {
		q = q.Set("result_turn_id = ?", strings.TrimSpace(turnID))
	}
	if strings.TrimSpace(turnStatus) != "" {
		q = q.Set("result_status = ?", strings.TrimSpace(turnStatus))
	}
	_, err := q.Exec(ctx)
	if err == nil {
		s.NotifyStoreChanged()
	}
	return err
}

// CloseSubscription transitions an active subscription to finalStatus ('delivered'|'cancelled'|'failed'|'timed_out')
// and clears its watcher lease so no orphan worker remains active.
func (s *Store) CloseSubscription(ctx context.Context, id, finalStatus, lastErr string) error {
	if strings.TrimSpace(finalStatus) == "" {
		finalStatus = "cancelled"
	}
	now := time.Now().UnixMilli()
	q := s.db.NewUpdate().
		Model((*WatchSubscription)(nil)).
		Set("status = ?", finalStatus).
		Set("lease_until_ms = 0").
		Set("watcher_pid = 0").
		Set("updated_at = ?", now).
		Where("id = ? AND status = 'active'", id)
	if strings.TrimSpace(lastErr) != "" {
		q = q.Set("last_error = ?", strings.TrimSpace(lastErr))
	}
	switch finalStatus {
	case "cancelled":
		q = q.Set("task_outcome = CASE WHEN COALESCE(task_outcome, '') = '' THEN 'cancelled' ELSE task_outcome END")
	case "timed_out":
		q = q.Set("task_outcome = ?", "timed_out")
	case "failed":
		q = q.Set("task_outcome = ?", "failed")
	}
	_, err := q.Exec(ctx)
	if err == nil {
		s.NotifyStoreChanged()
	}
	return err
}

// ListDirectRepliesSince returns direct peer messages from fromURI (including coalesced native/managed
// identity aliases) to toURI (including aliases) with channel != 'watch' and created_at >= createdAfterMs,
// ordered by created_at ASC, id ASC.
// If afterMsgID is non-empty and appears in the result set, all messages up to and including
// afterMsgID are skipped so every direct peer reply is processed at most once.
func (s *Store) ListDirectRepliesSince(
	ctx context.Context,
	fromURI, toURI string,
	createdAfterMs int64,
	afterMsgID string,
	limit int,
) ([]Message, error) {
	fromURI = strings.TrimSpace(fromURI)
	toURI = strings.TrimSpace(toURI)
	if fromURI == "" || toURI == "" {
		return []Message{}, nil
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 200 {
		limit = 200
	}
	_, fromAliases := s.SessionIdentityAliases(ctx, fromURI)
	if len(fromAliases) == 0 {
		fromAliases = []string{fromURI}
	}
	_, toAliases := s.SessionIdentityAliases(ctx, toURI)
	if len(toAliases) == 0 {
		toAliases = []string{toURI}
	}
	var all []Message
	err := s.db.NewSelect().
		Model(&all).
		Where("from_uri IN (?)", bun.In(fromAliases)).
		Where("to_uri IN (?)", bun.In(toAliases)).
		Where("COALESCE(channel, '') != 'watch'").
		Where("created_at >= ?", createdAfterMs).
		Order("created_at ASC", "id ASC").
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	afterMsgID = strings.TrimSpace(afterMsgID)
	if afterMsgID != "" {
		for i, m := range all {
			if m.ID == afterMsgID {
				all = all[i+1:]
				break
			}
		}
	}
	if len(all) > limit {
		all = all[:limit]
	}
	if all == nil {
		all = []Message{}
	}
	return all, nil
}

// AckSubscription advances acked_event_seq (defaulting to last_event_seq if ackSeq <= 0),
// marks delivery_state = 'read_acked', transitions status 'delivered' -> 'acked', and
// acknowledges any linked notification mailbox message.
func (s *Store) AckSubscription(ctx context.Context, id string, ackSeq int64) (*WatchSubscription, error) {
	var out *WatchSubscription
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var sub WatchSubscription
		if err := tx.NewSelect().Model(&sub).Where("id = ?", id).Scan(ctx); err != nil {
			return err
		}
		now := time.Now().UnixMilli()
		if ackSeq <= 0 {
			ackSeq = sub.LastEventSeq
		}
		if ackSeq > sub.AckedEventSeq {
			sub.AckedEventSeq = ackSeq
		}
		sub.DeliveryState = "read_acked"
		if sub.Status == "delivered" {
			sub.Status = "acked"
		}
		sub.UpdatedAt = now

		if _, err := tx.NewUpdate().
			Model((*WatchSubscription)(nil)).
			Set("acked_event_seq = ?", sub.AckedEventSeq).
			Set("delivery_state = ?", sub.DeliveryState).
			Set("status = ?", sub.Status).
			Set("updated_at = ?", sub.UpdatedAt).
			Where("id = ?", id).
			Exec(ctx); err != nil {
			return err
		}

		if sub.NotificationMsgID != "" {
			if _, err := tx.NewUpdate().
				Model((*Message)(nil)).
				Set("acked_at = ?", now).
				Where("id = ? AND acked_at IS NULL", sub.NotificationMsgID).
				Exec(ctx); err != nil {
				return err
			}
		}

		out = &sub
		return nil
	})
	return out, err
}
