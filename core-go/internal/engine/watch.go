package engine

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/worktree"
)

// WatchOptions configures waiting for a managed or external session to reach a non-running state.
type WatchOptions struct {
	SessionURI      string
	Timeout         time.Duration
	PollInterval    time.Duration
	RefreshInterval time.Duration
	OnHeartbeat     func(beat int, sessionURI string)
}

// WatchResult summarizes the final or timed-out state of a watched session.
type WatchResult struct {
	Session            store.SessionSummary     `json:"session"`
	TimedOut           bool                     `json:"timedOut"`
	LatestOutput       string                   `json:"latestOutput,omitempty"`
	Worktree           *worktree.InspectSummary `json:"worktree,omitempty"`
	WatchingBackground bool                     `json:"watchingInBackground,omitempty"`
	NotifySessionURI   string                   `json:"notifySessionUri,omitempty"`
	NotifyDelivery     string                   `json:"notifyDelivery,omitempty"`
	NotifyNote         string                   `json:"notifyNote,omitempty"`
}

// WaitForCompletion polls st (and refreshes external observed/attached sessions via indexer.RefreshSession)
// until the target session transitions out of running/starting or opts.Timeout elapses.
func WaitForCompletion(ctx context.Context, st *store.Store, mgr *runtime.Manager, opts WatchOptions) (*WatchResult, error) {
	pollInterval := opts.PollInterval
	if pollInterval <= 0 {
		pollInterval = 200 * time.Millisecond
	}
	refreshInterval := opts.RefreshInterval
	if refreshInterval <= 0 {
		refreshInterval = 1 * time.Second
	}

	// Initial resolution & refresh.
	sess, err := indexer.RefreshSession(ctx, st, opts.SessionURI)
	if err != nil {
		return nil, err
	}
	canonicalURI := sess.SessionURI
	isManaged := sess.Ownership == "managed" || strings.TrimSpace(sess.SocketPath) != ""

	var deadline time.Time
	hasDeadline := opts.Timeout > 0
	if hasDeadline {
		deadline = time.Now().Add(opts.Timeout)
	}
	lastRefresh := time.Now()
	lastBeat := time.Now()
	beatCount := 0

	for {
		if sess.Status != "running" && sess.Status != "starting" {
			return buildWatchResult(ctx, st, mgr, sess, false), nil
		}
		if hasDeadline && time.Now().After(deadline) {
			return buildWatchResult(ctx, st, mgr, sess, true), nil
		}
		if opts.OnHeartbeat != nil && time.Since(lastBeat) >= 3*time.Second {
			beatCount++
			lastBeat = time.Now()
			opts.OnHeartbeat(beatCount, canonicalURI)
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(pollInterval):
		}

		if !isManaged && time.Since(lastRefresh) >= refreshInterval {
			lastRefresh = time.Now()
			if refreshed, rErr := indexer.RefreshSession(ctx, st, canonicalURI); rErr == nil && refreshed != nil {
				sess = refreshed
				continue
			}
		}
		fresh, gErr := st.GetSession(ctx, canonicalURI)
		if gErr != nil {
			return nil, gErr
		}
		sess = fresh
	}
}

func buildWatchResult(ctx context.Context, st *store.Store, mgr *runtime.Manager, sess *store.Session, timedOut bool) *WatchResult {
	summary := store.SummarizeSession(*sess)
	if unread, err := st.InboxMessages(ctx, sess.SessionURI, 100); err == nil {
		summary.UnreadInbox = len(unread)
	}
	latestOut := LatestSessionOutput(ctx, st, mgr, sess.SessionURI)
	var wtSummary *worktree.InspectSummary
	if wt := ExtractWorktreeMeta(sess); wt != nil {
		wtSummary, _ = worktree.Inspect(ctx, wt)
	}
	return &WatchResult{
		Session:      summary,
		TimedOut:     timedOut && (sess.Status == "running" || sess.Status == "starting"),
		LatestOutput: latestOut,
		Worktree:     wtSummary,
	}
}

// LatestSessionOutput returns the most recent assistant output from an in-process PeerHost
// or from the indexed transcript events in state.db.
func LatestSessionOutput(ctx context.Context, st *store.Store, mgr *runtime.Manager, sessionURI string) string {
	if mgr != nil {
		if out := strings.TrimSpace(mgr.LatestOutput(sessionURI)); out != "" {
			return out
		}
	}
	_ = indexer.EnsureSessionIndexed(ctx, st, sessionURI)
	events, err := st.ListTranscriptEvents(ctx, sessionURI)
	if err != nil {
		return ""
	}
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].Role == "assistant" && strings.TrimSpace(events[i].TextSnippet) != "" {
			out := strings.TrimSpace(events[i].TextSnippet)
			if len(out) > 2000 {
				out = out[:1997] + "..."
			}
			return out
		}
	}
	return ""
}

// DeliverWatchNotification delivers a watched session's completion summary back to recipientURI
// using the highest-fidelity channel supported by the recipient harness:
//  1. Live Peer UDS (.sock) push for LAP-managed sessions ("pushed_live")
//  2. `codex queue --thread <id> --message ... --resume` for Codex CLI/Desktop ("codex_queue_resume")
//  3. Durable SQLite mailbox ("queued_mailbox"; injected via Claude hooks or read via session_read(view='inbox'))
func DeliverWatchNotification(ctx context.Context, st *store.Store, mgr *runtime.Manager, res *WatchResult, recipientURI string) (deliveryActual string, msgID string, err error) {
	recipientURI = strings.TrimSpace(recipientURI)
	if recipientURI == "" || res == nil {
		return "", "", nil
	}

	var recipientSess *store.Session
	if found, gErr := st.GetSession(ctx, recipientURI); gErr == nil && found != nil {
		recipientSess = found
		recipientURI = found.SessionURI
	}

	body := formatWatchNotificationBody(res)
	fromURI := res.Session.SessionURI
	if fromURI == "" {
		fromURI = "lap://watch/notifier"
	}

	// 1. If recipient has a live managed .sock PeerHost, push live.
	if recipientSess != nil && strings.TrimSpace(recipientSess.SocketPath) != "" && mgr != nil {
		if rRes, rErr := mgr.RouteMessage(ctx, runtime.RouteMessageRequest{
			FromURI:  fromURI,
			ToURI:    recipientURI,
			Channel:  "watch",
			Body:     body,
			Delivery: "push",
		}); rErr == nil && rRes != nil {
			return rRes.DeliveryActual, rRes.MessageID, nil
		}
	}

	// 2. If recipient is an OpenAI Codex thread, queue AND resume via `codex queue --resume`.
	drv, threadID := runtime.ParseSessionURI(recipientURI)
	if recipientSess != nil && recipientSess.Driver != "" {
		drv = recipientSess.Driver
	}
	if strings.EqualFold(drv, "codex") && threadID != "" {
		if qErr := runtime.CodexQueue(ctx, threadID, body, true); qErr == nil {
			now := time.Now().UnixMilli()
			id := fmt.Sprintf("msg-watch-%d", now)
			_ = st.SendMessage(ctx, &store.Message{
				ID:          id,
				FromURI:     fromURI,
				ToURI:       recipientURI,
				Channel:     "watch",
				Body:        body,
				DeliveredAt: &now,
				CreatedAt:   now,
			})
			return "codex_queue_resume", id, nil
		}
	}

	// 3. Fallback: durable SQLite mailbox (injected on Claude hooks or readable via session_read(view='inbox')).
	if mgr != nil {
		rRes, rErr := mgr.RouteMessage(ctx, runtime.RouteMessageRequest{
			FromURI:  fromURI,
			ToURI:    recipientURI,
			Channel:  "watch",
			Body:     body,
			Delivery: "queue",
		})
		if rErr != nil {
			return "", "", rErr
		}
		return rRes.DeliveryActual, rRes.MessageID, nil
	}

	now := time.Now().UnixMilli()
	id := fmt.Sprintf("msg-watch-%d", now)
	if err := st.SendMessage(ctx, &store.Message{
		ID:        id,
		FromURI:   fromURI,
		ToURI:     recipientURI,
		Channel:   "watch",
		Body:      body,
		CreatedAt: now,
	}); err != nil {
		return "", "", err
	}
	return "queued_mailbox", id, nil
}

func formatWatchNotificationBody(res *WatchResult) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[LAP Watch] Session %s finished (%s)", res.Session.SessionURI, res.Session.Status)
	if res.Session.Title != "" {
		fmt.Fprintf(&b, " — %s", res.Session.Title)
	}
	if res.Worktree != nil {
		fmt.Fprintf(&b, "\nWorktree: %s (dirty=%t, commitsAhead=%d, changedFiles=%d)",
			res.Worktree.Branch, res.Worktree.Dirty, res.Worktree.CommitsAhead, len(res.Worktree.ChangedFiles))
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
