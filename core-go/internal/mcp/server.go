package mcpserver

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/engine"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/validate"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/workflow"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/worktree"
	"github.com/OffloopHQ/local-agent-protocol/spec"
)

const (
	maxMarkdownChars = 24000
	syncTTL          = 15 * time.Second
	fastSyncGrace    = 150 * time.Millisecond
)

const serverInstructions = `Local Agent Protocol (LAP) coordinates local coding agent sessions across Codex, Claude Code/Desktop/Cowork, OpenCode, Google Antigravity, and Gemini CLI via 7 focused MCP tools (use the 'agents' CLI for adopt, task board, YAML workflows, or low-level RPC introspection).
Workflow guidelines:
1. Start with agents_list (active + recent sessions by default; filter with since, driver, cwd, activeOnly) or sessions_search. Pass noSync=true on rapid follow-up reads.
2. Inspect sessions progressively with session_read: summary (default, supports batch sessionUris up to 10), outline, slice (turns="10:25"), files, media (includeImages=true for screenshots), handoff (cross-harness git-diff packet), or inbox (read-only peek of mailbox state).
3. Proactive closed-loop follow-up (when authorized for delegation or ongoing monitoring): immediately after agent_spawn or agent_send, subscribe with agent_wait({sessionUri, notifyOnComplete: true, continuous: true, includeProgress: true}). Treat turn_quiescent/session_quiescent as a verification checkpoint—never as task done—until you inspect actual output/files/tests via session_read; if incomplete, send targeted repair via agent_send while keeping the subscription active, then cancel with agent_wait({action: "cancel", subscriptionId}) and agent_stop once closed.
4. Anti-loop & delivery honesty: never claim a queued mailbox message woke an idle peer; ack processed inbound mail (agent_send mode="ack") and events (agent_wait action="ack") once; never auto-reply via agent_send to automated [LAP Lifecycle] channel="watch" notifications.
5. All read tools default to compact token-efficient Markdown (format="markdown"); pass format="json" for flattened structured JSON.`

func boolPtr(v bool) *bool { return &v }

func readOnlyAnnotations(title string) *mcp.ToolAnnotations {
	return &mcp.ToolAnnotations{
		Title:          title,
		ReadOnlyHint:   true,
		IdempotentHint: true,
		OpenWorldHint:  boolPtr(false),
	}
}

func writeAnnotations(title string, destructive, idempotent bool) *mcp.ToolAnnotations {
	return &mcp.ToolAnnotations{
		Title:           title,
		ReadOnlyHint:    false,
		DestructiveHint: boolPtr(destructive),
		IdempotentHint:  idempotent,
		OpenWorldHint:   boolPtr(false),
	}
}

// syncCoordinator runs SyncAll in a non-blocking background goroutine (never cancelled
// on foreground timeout) and waits at most fastSyncGrace (150ms) so warm ~37ms syncs
// return fresh synchronously while cold/heavy syncs degrade immediately to direct fallbacks.
type syncCoordinator struct {
	bg *indexer.BackgroundSyncManager
}

func newSyncCoordinator() *syncCoordinator {
	return &syncCoordinator{
		bg: indexer.NewBackgroundSyncManager(syncTTL),
	}
}

func (sc *syncCoordinator) maybeSync(ctx context.Context, _ *mcp.CallToolRequest, st *store.Store, noSync, includeCloud bool) (inBackground bool) {
	if noSync {
		return sc.bg.IsSyncing()
	}
	opts := indexer.SyncOptions{
		IncludeCloud: includeCloud,
	}
	grace := fastSyncGrace
	// On a brand-new empty state.db, kick off background indexing with 0ms wait
	// so the caller gets an instant direct-source fallback immediately.
	if !st.HasSessions(ctx) {
		grace = 0
	}
	return sc.bg.TriggerOrJoin(ctx, st, opts, grace)
}

func (sc *syncCoordinator) snapshot(ctx context.Context, st *store.Store, noSync, usedDirectFallback bool) indexer.SyncSnapshot {
	return sc.bg.Snapshot(ctx, st, noSync, usedDirectFallback)
}

func (sc *syncCoordinator) drainMaintenance(timeout time.Duration) {
	if sc == nil || sc.bg == nil {
		return
	}
	if timeout <= 0 {
		timeout = 400 * time.Millisecond
	}
	drainCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_ = sc.bg.WaitForMaintenance(drainCtx)
}

func formatSyncStatusBanner(s indexer.SyncSnapshot) string {
	if s.Freshness == "fresh" && s.Coverage == "complete" {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "_Index status: freshness=%s | coverage=%s | state=%s", s.Freshness, s.Coverage, s.State)
	if s.CacheAgeSec != nil {
		fmt.Fprintf(&b, " | cacheAge=%ds", *s.CacheAgeSec)
	}
	if len(s.DriversPending) > 0 {
		fmt.Fprintf(&b, " | pending=%s", strings.Join(s.DriversPending, ","))
	}
	if s.ExternalSyncLock {
		b.WriteString(" | externalSyncLock=true")
	}
	b.WriteString(" — results may be incomplete; absence of a session here does not prove non-existence._\n")
	return b.String()
}

// --- Tool Input Schemas ---

type listInput struct {
	IncludeArchived  *bool  `json:"includeArchived,omitempty" jsonschema:"Include stopped/archived sessions (default: true with active sessions pinned first; set false for active-only)"`
	IncludeAll       bool   `json:"includeAll,omitempty" jsonschema:"Alias for includeArchived=true"`
	ActiveOnly       bool   `json:"activeOnly,omitempty" jsonschema:"Only return currently running/idle/blocked sessions"`
	IncludeSubagents bool   `json:"includeSubagents,omitempty" jsonschema:"Include child/subagent sessions when listing archived sessions"`
	Driver           string `json:"driver,omitempty" jsonschema:"Filter by driver: codex|claude-code|claude-cowork|opencode|antigravity|gemini-cli"`
	Cwd              string `json:"cwd,omitempty" jsonschema:"Filter sessions whose working directory contains this substring"`
	Since            string `json:"since,omitempty" jsonschema:"Only sessions updated since (e.g. '7d', '24h', '168h', '2026-11-30', RFC3339)"`
	SinceHours       int    `json:"sinceHours,omitempty" jsonschema:"Only sessions updated within the last N hours"`
	Limit            int    `json:"limit,omitempty" jsonschema:"Max sessions to return (default 25, max 100)"`
	Offset           int    `json:"offset,omitempty" jsonschema:"Pagination offset"`
	Cursor           string `json:"cursor,omitempty" jsonschema:"Pagination cursor from previous response"`
	NoSync           bool   `json:"noSync,omitempty" jsonschema:"Skip host sync for faster follow-up calls"`
	IncludeCloud     bool   `json:"includeCloud,omitempty" jsonschema:"Also query Codex Cloud tasks"`
	Format           string `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

type searchInput struct {
	Query             string `json:"query" jsonschema:"FTS5 search query across cross-harness transcripts (special chars like '/', '-', ':', '.' are auto-sanitized)"`
	Driver            string `json:"driver,omitempty" jsonschema:"Optional driver filter"`
	Cwd               string `json:"cwd,omitempty" jsonschema:"Optional working directory substring filter"`
	SessionURI        string `json:"sessionUri,omitempty" jsonschema:"Optional single session URI filter (disables per-session hit cap)"`
	Since             string `json:"since,omitempty" jsonschema:"Optional time filter (e.g. '7d', '24h', '2026-11-30')"`
	Limit             int    `json:"limit,omitempty" jsonschema:"Max hits to return (default 15, max 50)"`
	MaxHitsPerSession int    `json:"maxHitsPerSession,omitempty" jsonschema:"Max hits per session for deduplication (default 3; ignored when sessionUri is set)"`
	NoSync            bool   `json:"noSync,omitempty" jsonschema:"Skip host sync for faster follow-up calls"`
	Format            string `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

// A concurrent refresh must not turn a noSync follow-up into another
// host-wide scan. An empty index still needs its cold-start fallback.
func (in searchInput) needsDirectSearch(ctx context.Context, st *store.Store, syncing bool, hits int) bool {
	return (syncing && !in.NoSync) || (hits == 0 && !st.HasTranscriptEvents(ctx))
}

type readInput struct {
	SessionURI    string   `json:"sessionUri,omitempty" jsonschema:"Canonical session URI (lap://<driver>/<id>), full session ID, or unambiguous ID prefix/suffix (>=4 chars)"`
	SessionURIs   []string `json:"sessionUris,omitempty" jsonschema:"Batch summarize up to 10 sessions (canonical URIs, full IDs, or >=4-char ID prefixes/suffixes)"`
	View          string   `json:"view,omitempty" jsonschema:"Granularity: summary (default) | outline | slice | files | media | handoff | inbox"`
	Turns         string   `json:"turns,omitempty" jsonschema:"Shorthand turn range 'start:end' or single seq 'N' (e.g. '10:25' or '15')"`
	TurnStart     int      `json:"turnStart,omitempty" jsonschema:"Starting event seq for outline/slice"`
	TurnEnd       int      `json:"turnEnd,omitempty" jsonschema:"Ending event seq for outline/slice"`
	MaxChars      int      `json:"maxChars,omitempty" jsonschema:"Character budget cap (default 2400 summary, 8000 outline/slice, <=12000 batch)"`
	Offset        int      `json:"offset,omitempty" jsonschema:"Pagination offset for files/outline/media"`
	Cursor        string   `json:"cursor,omitempty" jsonschema:"Pagination cursor from previous response"`
	Limit         int      `json:"limit,omitempty" jsonschema:"Page size for files/outline/media/inbox"`
	IncludeImages bool     `json:"includeImages,omitempty" jsonschema:"Attach inline ImageContent blocks for session screenshots/uploaded images"`
	MaxImages     int      `json:"maxImages,omitempty" jsonschema:"Max inline images to attach (default 2, max 4)"`
	TargetDriver  string   `json:"targetDriver,omitempty" jsonschema:"Target driver for view='handoff' (e.g. codex, claude-code, antigravity)"`
	IncludeAcked  bool     `json:"includeAcked,omitempty" jsonschema:"For view='inbox': include already-acknowledged messages"`
	MessageID     string   `json:"messageId,omitempty" jsonschema:"For view='inbox': inspect delivery/read state of a specific message ID"`
	Raw           bool     `json:"raw,omitempty" jsonschema:"Return raw JSONL lines in slice view instead of extracted readable text"`
	Format        string   `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

type handoffInput struct {
	SessionURI   string `json:"sessionUri" jsonschema:"Source session URI to summarize and hand off"`
	TargetDriver string `json:"targetDriver,omitempty" jsonschema:"Target agent driver (e.g. codex, claude-code, antigravity)"`
	Budget       int    `json:"budget,omitempty" jsonschema:"Approximate token budget (default 2500)"`
	Format       string `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

type adoptInput struct {
	SessionURI string `json:"sessionUri" jsonschema:"Session URI to adopt"`
	OnConflict string `json:"onConflict,omitempty" jsonschema:"Conflict policy if active writer exists: fork (default) | queue | error"`
	Prompt     string `json:"prompt,omitempty" jsonschema:"Optional prompt to send upon adoption"`
	Desktop    bool   `json:"desktop,omitempty" jsonschema:"Open Claude session in Claude Desktop App"`
	Background bool   `json:"background,omitempty" jsonschema:"Resume session in background"`
	Format     string `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

type spawnInput struct {
	Driver           string         `json:"driver" jsonschema:"Target driver: codex|claude-code|opencode|antigravity|acp-generic|mock"`
	Surface          string         `json:"surface,omitempty" jsonschema:"Optional target client surface (e.g. 'cli' default, or 'desktop' to hand off a new claude-code session to Claude Desktop App)"`
	Prompt           string         `json:"prompt,omitempty" jsonschema:"Initial turn prompt"`
	Role             string         `json:"role,omitempty" jsonschema:"Optional logical role name"`
	Cwd              string         `json:"cwd,omitempty" jsonschema:"Working directory (defaults to current directory)"`
	Model            string         `json:"model,omitempty" jsonschema:"Optional model override"`
	Workspace        string         `json:"workspace,omitempty" jsonschema:"Workspace mode: shared | git_worktree | readonly"`
	Worktree         bool           `json:"worktree,omitempty" jsonschema:"Isolate session in a dedicated Git worktree"`
	Background       bool           `json:"background,omitempty" jsonschema:"Run initial prompt asynchronously without waiting"`
	WaitSec          int            `json:"waitSec,omitempty" jsonschema:"Max seconds to wait for initial prompt before returning running handle (default 25, max 50; 0 when background=true)"`
	AutoSubscribe    *bool          `json:"autoSubscribe,omitempty" jsonschema:"Automatically create a task-bound final-only watch subscription (default true, events=['final','blocker'], continuous=false; pass false to opt out)"`
	Continuous       *bool          `json:"continuous,omitempty" jsonschema:"Keep the auto-watch subscription active across subsequent turns after the initial task converges (default false: task-bound once=true)"`
	Events           []string       `json:"events,omitempty" jsonschema:"Explicit event filter categories: final, blocker, milestone (alias progress), turn, lifecycle, stall, reply, all (default ['final','blocker'] — zero intermediate progress/stall noise)"`
	NotifySessionURI string         `json:"notifySessionUri,omitempty" jsonschema:"Optional explicit caller session URI for auto-subscribe notifications (auto-inferred when omitted)"`
	FromURI          string         `json:"fromUri,omitempty" jsonschema:"Optional originating caller session URI"`
	OutputSchema     map[string]any `json:"outputSchema,omitempty" jsonschema:"Optional JSON Schema for structured output validation"`
	GateCommand      string         `json:"gateCommand,omitempty" jsonschema:"Optional deterministic shell gate command"`
	Format           string         `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

type sendInput struct {
	SessionURI       string   `json:"sessionUri" jsonschema:"Target session URI, full ID, or unambiguous >=4-char ID prefix/suffix"`
	FromURI          string   `json:"fromUri,omitempty" jsonschema:"Sender session URI"`
	Message          string   `json:"message,omitempty" jsonschema:"Message body, turn prompt, or steering instruction (required unless mode='ack')"`
	Mode             string   `json:"mode,omitempty" jsonschema:"Action mode: message (default, delivery/read tracking only) | turn (canSendTurn=true, auto-subscribes by default) | steer (canSteer=true) | ack (ack unread inbox)"`
	Delivery         string   `json:"delivery,omitempty" jsonschema:"Mailbox routing for mode='message': auto (default, negotiates live socket / Claude peer mcp serve / Antigravity Sidecar / Codex queue --resume / mailbox) | push | queue"`
	IdempotencyKey   string   `json:"idempotencyKey,omitempty" jsonschema:"Optional caller idempotency key for mode='message' to guarantee retry-safe durable deduplication"`
	Strategy         string   `json:"strategy,omitempty" jsonschema:"Steering strategy for mode='steer': inject (default) | queue_next | interrupt_and_replace"`
	ExpectedTurnID   string   `json:"expectedTurnId,omitempty" jsonschema:"Optimistic lock on active turnId for mode='steer'"`
	Background       bool     `json:"background,omitempty" jsonschema:"For mode='turn': start turn asynchronously without waiting (returns immediately with auto-subscribed watch)"`
	WaitSec          int      `json:"waitSec,omitempty" jsonschema:"For mode='turn': max seconds to wait before returning running handle (default 25, max 50; 0 when background=true)"`
	AutoSubscribe    *bool    `json:"autoSubscribe,omitempty" jsonschema:"For mode='turn': automatically create a task-bound final-only watch subscription (default true, events=['final','blocker'], continuous=false; pass false to opt out; ignored for mode='message')"`
	Continuous       *bool    `json:"continuous,omitempty" jsonschema:"For mode='turn': keep the auto-watch subscription active across subsequent turns (default false: task-bound once=true)"`
	Events           []string `json:"events,omitempty" jsonschema:"For mode='turn': explicit event filter categories: final, blocker, milestone (alias progress), turn, lifecycle, stall, reply, all (default ['final','blocker'])"`
	NotifySessionURI string   `json:"notifySessionUri,omitempty" jsonschema:"For mode='turn': optional explicit caller session URI for auto-subscribe notifications (auto-inferred when omitted)"`
	MessageIDs       []string `json:"messageIds,omitempty" jsonschema:"Specific message IDs to acknowledge for mode='ack' (defaults to all unread for sessionUri)"`
	Format           string   `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

type steerInput struct {
	SessionURI     string `json:"sessionUri" jsonschema:"Target running session URI, full ID, or unambiguous >=4-char ID prefix/suffix (requires canSteer=true)"`
	ExpectedTurnID string `json:"expectedTurnId,omitempty" jsonschema:"Optimistic concurrency lock on active turnId"`
	Message        string `json:"message" jsonschema:"Steering instruction to inject"`
	Strategy       string `json:"strategy,omitempty" jsonschema:"Steering strategy: inject (default) | queue_next | interrupt_and_replace"`
	Format         string `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

type interruptInput struct {
	SessionURI string `json:"sessionUri" jsonschema:"Target running session URI"`
	TurnID     string `json:"turnId,omitempty" jsonschema:"Optional specific turnId to interrupt"`
}

type waitInput struct {
	SessionURI         string   `json:"sessionUri,omitempty" jsonschema:"Target session URI, full ID, or unambiguous >=4-char prefix/suffix to wait on (required for action='wait'|'events')"`
	Action             string   `json:"action,omitempty" jsonschema:"Action: wait (default) | status | list | events | ack | cancel"`
	TurnID             string   `json:"turnId,omitempty" jsonschema:"Optional specific turn ID to wait on"`
	TurnScope          string   `json:"turnScope,omitempty" jsonschema:"Turn scope: auto (default) | current | next"`
	WaitUntil          string   `json:"waitUntil,omitempty" jsonschema:"Completion boundary: quiescent (default) | turn | stopped"`
	TimeoutMs          int      `json:"timeoutMs,omitempty" jsonschema:"Inline wait timeout in ms (default 25000, max 50000)"`
	NotifyOnComplete   bool     `json:"notifyOnComplete,omitempty" jsonschema:"If still running after timeoutMs, keep watching in background via a durable subscription and push completion/progress/blocker/stall events back to the calling session (auto-inferred, no URI needed)"`
	NotifySessionURI   string   `json:"notifySessionUri,omitempty" jsonschema:"Optional override session URI to notify on completion (defaults to auto-inferred calling session)"`
	SubscriptionID     string   `json:"subscriptionId,omitempty" jsonschema:"Subscription ID for action='status'|'ack'|'cancel'"`
	Continuous         *bool    `json:"continuous,omitempty" jsonschema:"Keep background watch active across subsequent turns (default true when notifyOnComplete=true unless once=true)"`
	Once               bool     `json:"once,omitempty" jsonschema:"Deliver only a single matching turn notification and stop watching (sets continuous=false)"`
	Events             []string `json:"events,omitempty" jsonschema:"Explicit event filter categories: final, blocker, milestone (alias progress), turn, lifecycle, stall, reply, all (default ['final','blocker'] unless includeProgress=true)"`
	IncludeProgress    *bool    `json:"includeProgress,omitempty" jsonschema:"Legacy convenience alias: when true and events is omitted, enables milestone, stall, and reply patrol notifications in addition to final and blocker (default false)"`
	ProgressIntervalMs int      `json:"progressIntervalMs,omitempty" jsonschema:"Minimum interval in ms between throttled turn_progress notifications (default 60000)"`
	StallTimeoutMs     int      `json:"stallTimeoutMs,omitempty" jsonschema:"Inactivity threshold in ms before emitting stall_detected while a turn is running (default 180000)"`
	AfterEventSeq      int64    `json:"afterEventSeq,omitempty" jsonschema:"For action='events': replay lifecycle events with seq > afterEventSeq"`
	AckEventSeq        int64    `json:"ackEventSeq,omitempty" jsonschema:"For action='ack': acknowledge lifecycle events up to ackEventSeq"`
	Format             string   `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

type stopInput struct {
	SessionURI      string `json:"sessionUri" jsonschema:"Target managed session URI"`
	CleanupWorktree string `json:"cleanupWorktree,omitempty" jsonschema:"Worktree cleanup policy: auto (default) | force | keep"`
	Format          string `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

type workflowRunInput struct {
	FilePath string         `json:"filePath,omitempty" jsonschema:"Path to a .yaml/.yml/.py/.mjs/.js workflow file"`
	SpecYAML string         `json:"specYaml,omitempty" jsonschema:"Inline declarative YAML workflow spec"`
	Args     map[string]any `json:"args,omitempty" jsonschema:"Optional workflow input arguments"`
	WaitSec  int            `json:"waitSec,omitempty" jsonschema:"Max seconds to wait before returning running status (default 25, max 50)"`
	Format   string         `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

type inboxInput struct {
	SessionURI   string `json:"sessionUri" jsonschema:"Recipient session URI, full ID, or unambiguous >=4-char ID prefix/suffix"`
	MessageID    string `json:"messageId,omitempty" jsonschema:"Optional specific message ID to inspect delivery/read state (includes acked)"`
	IncludeAcked bool   `json:"includeAcked,omitempty" jsonschema:"Include already-acknowledged messages to verify read_acked status"`
	Limit        int    `json:"limit,omitempty" jsonschema:"Max messages to fetch (default 20)"`
	Ack          bool   `json:"ack,omitempty" jsonschema:"Mark fetched unread messages as acknowledged (false = read-only peek)"`
	Format       string `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

type taskBoardInput struct {
	Action      string   `json:"action" jsonschema:"Action: list | create | claim | update"`
	Team        string   `json:"team,omitempty" jsonschema:"Team ID (default 'default' for create)"`
	TaskID      string   `json:"taskId,omitempty" jsonschema:"Task ID (required for claim/update)"`
	Subject     string   `json:"subject,omitempty" jsonschema:"Task subject (required for create)"`
	Description string   `json:"description,omitempty" jsonschema:"Task description"`
	BlockedBy   []string `json:"blockedBy,omitempty" jsonschema:"Prerequisite task IDs for create"`
	OwnerURI    string   `json:"ownerUri,omitempty" jsonschema:"Claiming session URI for claim"`
	Status      string   `json:"status,omitempty" jsonschema:"Task status filter (list) or new status (update: pending|claimed|in_progress|completed|failed)"`
	Result      string   `json:"result,omitempty" jsonschema:"Optional JSON or text result for update"`
	Format      string   `json:"format,omitempty" jsonschema:"Output format: markdown (default) | json"`
}

type describeInput struct {
	Method string `json:"method" jsonschema:"LAP v0.1 JSON-RPC method name (e.g. turn.steer, session.spawn)"`
}

// --- Response & Error Helpers ---

func toolError(msg string, retryable bool, nextStep string) (*mcp.CallToolResult, any, error) {
	text := fmt.Sprintf("Error: %s\nRetryable: %t\nNext step: %s", msg, retryable, nextStep)
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{Text: text}},
	}, nil, nil
}

func sessionLookupError(selector string, err error) (*mcp.CallToolResult, any, error) {
	var ambErr *store.AmbiguousSessionError
	if errors.As(err, &ambErr) {
		return toolError(ambErr.Error(), false, "Pass a longer ID prefix/suffix or one of the canonical lap://<driver>/<id> URIs listed above.")
	}
	var shortErr *store.SelectorTooShortError
	if errors.As(err, &shortErr) {
		return toolError(shortErr.Error(), false, "Pass at least 4 characters of the session ID (prefix or suffix) or the full lap://<driver>/<id> URI.")
	}
	if errors.Is(err, sql.ErrNoRows) {
		return toolError(
			fmt.Sprintf("session %q not found (checked canonical URI, full session ID, and >=4-char ID prefix/suffix)", selector),
			false,
			"Verify the session ID or pass the full lap://<driver>/<id> URI from agents_list.",
		)
	}
	return toolError(err.Error(), false, "Verify sessionUri and retry.")
}

func textResult(text string) (*mcp.CallToolResult, any, error) {
	if len(text) > maxMarkdownChars {
		text = text[:maxMarkdownChars-36] + "\n\n...[truncated to 24,000 char cap]"
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: text}},
	}, nil, nil
}

func jsonResult(v any) (*mcp.CallToolResult, any, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return toolError(fmt.Sprintf("marshal response: %v", err), false, "Retry with format='markdown'.")
	}
	return &mcp.CallToolResult{
		Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
	}, nil, nil
}

func wantsJSONFormat(format string) bool {
	return strings.EqualFold(strings.TrimSpace(format), "json")
}

func inspectOutputEventCount(out map[string]any) int {
	for _, k := range []string{"eventCount", "totalEvents"} {
		if v, ok := out[k]; ok {
			switch n := v.(type) {
			case int:
				return n
			case int64:
				return int(n)
			}
		}
	}
	return -1
}

// inspectTranscriptWithDiskFallback serves session_read from SQLite first, and if an
// archived session's transcript_events were pruned by retention (0 events in SQLite),
// reads and renders directly from the session's disk JSONL without re-inserting into SQLite.
func inspectTranscriptWithDiskFallback(ctx context.Context, st *store.Store, opts store.InspectTranscriptOpts) (map[string]any, error) {
	out, err := st.InspectTranscriptWithOpts(ctx, opts)
	if err != nil {
		return nil, err
	}
	if inspectOutputEventCount(out) != 0 {
		// Also check files/media views when SQLite has 0 events for this session.
		view := strings.ToLower(strings.TrimSpace(opts.View))
		if view != "files" && view != "media" {
			return out, nil
		}
		sess, sErr := st.GetSession(ctx, opts.SessionURI)
		if sErr != nil || sess == nil {
			return out, nil
		}
		if seq, _ := st.NextTranscriptSeq(ctx, sess.SessionURI); seq > 1 {
			return out, nil
		}
		diskEvents, dErr := indexer.LoadTranscriptEventsFromDisk(ctx, st, sess)
		if dErr != nil || len(diskEvents) == 0 {
			return out, nil
		}
		return st.InspectTranscriptEvents(ctx, sess, diskEvents, opts)
	}
	sess, sErr := st.GetSession(ctx, opts.SessionURI)
	if sErr != nil || sess == nil {
		return out, nil
	}
	diskEvents, dErr := indexer.LoadTranscriptEventsFromDisk(ctx, st, sess)
	if dErr != nil || len(diskEvents) == 0 {
		return out, nil
	}
	return st.InspectTranscriptEvents(ctx, sess, diskEvents, opts)
}

func resolveOffset(offset int, cursor string) int {
	if strings.TrimSpace(cursor) != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(cursor)); err == nil && n >= 0 {
			return n
		}
	}
	if offset < 0 {
		return 0
	}
	return offset
}

// ServeStdio runs the LAP MCP server over stdio using the official Go MCP SDK.
func ServeStdio(ctx context.Context, version string) error {
	return ServeStdioWithOptions(ctx, version, os.Getenv("LAP_MCP_ALL_TOOLS") == "1")
}

// ServeStdioWithOptions runs the LAP MCP server over stdio, automatically sharing an
// on-demand UDS broker across concurrent local MCP clients (falling back to direct stdio
// when LAP_MCP_DIRECT=1, inside hot-reload child backends, or on unsupported platforms).
func ServeStdioWithOptions(ctx context.Context, version string, includeAllTools bool) error {
	return ServeStdioOrBroker(ctx, version, includeAllTools)
}

// ServeStdioDirect runs a standalone LAP MCP server directly over stdio without the shared UDS broker.
func ServeStdioDirect(ctx context.Context, version string, includeAllTools bool) error {
	dbPath, err := paths.StateDBPath()
	if err != nil {
		return err
	}
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		return err
	}
	defer st.Close()

	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	srv, hub, sc := newServerWithHubAndSync(st, mgr, version, includeAllTools)
	defer sc.drainMaintenance(400 * time.Millisecond)
	// The hot-reload client only proxies tools. Its parent owns the
	// transport, resource subscriptions, webhooks and channel notifications.
	if os.Getenv(envMCPChildBackend) != "1" {
		if err := hub.InitWatermarks(ctx, st); err != nil {
			return err
		}
		stopPoller := hub.StartPoller(ctx, srv, st, time.Second)
		defer stopPoller()
	}

	_, closeReloader := AttachBinaryHotReloader(ctx, srv, includeAllTools)
	defer closeReloader()
	directMeta := brokerClientMeta{CallerEnv: collectCallerEnv(), PPID: os.Getppid()}
	return srv.Run(ctx, hub.WrapTransportWithMeta(&mcp.StdioTransport{}, directMeta))
}

// NewServer constructs a lean LAP MCP server (7 core tools by default; set LAP_MCP_ALL_TOOLS=1 for legacy tools).
func NewServer(st *store.Store, mgr *runtime.Manager, version string) *mcp.Server {
	return NewServerWithOptions(st, mgr, version, os.Getenv("LAP_MCP_ALL_TOOLS") == "1")
}

// NewServerWithOptions constructs a LAP MCP server backed by st and mgr.
func NewServerWithOptions(st *store.Store, mgr *runtime.Manager, version string, includeAllTools bool) *mcp.Server {
	srv, _ := newServerWithHub(st, mgr, version, includeAllTools)
	return srv
}

func newServerWithHub(st *store.Store, mgr *runtime.Manager, version string, includeAllTools bool) (*mcp.Server, *NotificationHub) {
	srv, hub, _ := newServerWithHubAndSync(st, mgr, version, includeAllTools)
	return srv, hub
}

func newServerWithHubAndSync(st *store.Store, mgr *runtime.Manager, version string, includeAllTools bool) (*mcp.Server, *NotificationHub, *syncCoordinator) {
	hub := newNotificationHub(st, version)
	sc := newSyncCoordinator()
	srv := newServerWithSharedHub(st, mgr, hub, sc, version, includeAllTools)
	return srv, hub, sc
}

func newServerWithSharedHub(st *store.Store, mgr *runtime.Manager, hub *NotificationHub, sc *syncCoordinator, version string, includeAllTools bool) *mcp.Server {
	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "lap",
		Title:   "Local Agent Protocol",
		Version: version,
	}, &mcp.ServerOptions{
		Instructions:       serverInstructions,
		InitializedHandler: hub.OnInitialized,
		SubscribeHandler:   hub.OnSubscribe,
		UnsubscribeHandler: hub.OnUnsubscribe,
		Capabilities: &mcp.ServerCapabilities{
			Logging:      &mcp.LoggingCapabilities{},
			Resources:    &mcp.ResourceCapabilities{Subscribe: true, ListChanged: true},
			Experimental: map[string]any{"claude/channel": map[string]any{}},
			Extensions:   map[string]any{mcpEventsExtensionKey: map[string]any{}},
		},
	})
	hub.RegisterServer(srv)

	// Inject per-client broker metadata (callerEnv, ppid) and recover from any panics.
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (res mcp.Result, err error) {
			if req != nil {
				if ss, ok := req.GetSession().(*mcp.ServerSession); ok {
					ctx = withBrokerClientMeta(ctx, ss)
				}
			}
			defer func() {
				if r := recover(); r != nil {
					fmt.Fprintf(os.Stderr, "lap mcp panic in %s: %v\n%s\n", method, r, debug.Stack())
					if method == "tools/call" {
						res = &mcp.CallToolResult{
							IsError: true,
							Content: []mcp.Content{&mcp.TextContent{
								Text: fmt.Sprintf("Error: internal panic recovered (%v)\nRetryable: true\nNext step: Retry with narrower parameters or check `agents doctor`.", r),
							}},
						}
						err = nil
					} else {
						res = nil
						err = fmt.Errorf("internal server error (recovered from panic)")
					}
				}
			}()
			return next(ctx, method, req)
		}
	})

	registerTools(srv, st, mgr, sc, includeAllTools)
	registerResources(srv, st)
	registerPrompts(srv)

	return srv
}

func registerTools(srv *mcp.Server, st *store.Store, mgr *runtime.Manager, sc *syncCoordinator, includeAllTools bool) {
	// 1. agents_list
	mcp.AddTool[listInput, any](srv, &mcp.Tool{
		Name:        "agents_list",
		Description: "List active and recent local agent sessions across harnesses (active sessions pinned first by default; set activeOnly=true for active-only).",
		Annotations: readOnlyAnnotations("List Local Agent Sessions"),
	}, func(ctx context.Context, req *mcp.CallToolRequest, in listInput) (*mcp.CallToolResult, any, error) {
		if r, o, e, ok := validateFormat(in.Format); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateDriver("driver", in.Driver, false); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("sinceHours", in.SinceHours); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("limit", in.Limit); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("offset", in.Offset); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateCursor(in.Cursor); !ok {
			return r, o, e
		}
		updatedAfterMs, err := store.ParseSinceStrict(in.Since, in.SinceHours)
		if err != nil {
			return toolError(err.Error(), false, "Pass since like '7d', '24h', '2026-11-30', or an RFC3339 timestamp.")
		}
		bgSyncing := sc.maybeSync(ctx, req, st, in.NoSync, in.IncludeCloud)

		limit := in.Limit
		if limit <= 0 {
			limit = 25
		}
		if limit > 100 {
			limit = 100
		}
		offset := resolveOffset(in.Offset, in.Cursor)

		includeAll := true
		pinActiveFirst := true
		if in.ActiveOnly || (in.IncludeArchived != nil && !*in.IncludeArchived && !in.IncludeAll) {
			includeAll = false
			pinActiveFirst = false
		}

		filter := store.SessionFilter{
			IncludeAll:       includeAll,
			IncludeSubagents: in.IncludeSubagents,
			PinActiveFirst:   pinActiveFirst,
			Driver:           in.Driver,
			CwdSubstring:     in.Cwd,
			UpdatedAfterMs:   updatedAfterMs,
			Offset:           offset,
			Limit:            limit,
		}
		sessions, totalMatched, byDriver, err := st.ListSessionsFiltered(ctx, filter)
		if err != nil {
			return toolError(fmt.Sprintf("list sessions: %v", err), true, "Retry with noSync=true or run `agents doctor`.")
		}
		degradedMode := ""
		if len(sessions) == 0 && (bgSyncing || !st.HasSessions(ctx)) {
			if fbSessions, fbTotal, fbByDriver, fbErr := indexer.FastDiscoverRecentSessions(ctx, filter); fbErr == nil && len(fbSessions) > 0 {
				sessions = fbSessions
				totalMatched = fbTotal
				byDriver = fbByDriver
				degradedMode = "direct_source_fallback"
			}
		}
		summaries := store.SummarizeSessions(sessions)
		unreadCounts, _ := st.UnreadInboxCounts(ctx)
		totalUnreadShown := 0
		for i := range summaries {
			if cnt := unreadCounts[summaries[i].SessionURI]; cnt > 0 {
				summaries[i].UnreadInbox = cnt
				totalUnreadShown += cnt
			}
		}
		hasMore := offset+len(summaries) < totalMatched
		nextCursor := ""
		if hasMore {
			nextCursor = strconv.Itoa(offset + len(summaries))
		}
		syncStatus := sc.snapshot(ctx, st, in.NoSync, degradedMode != "")

		if wantsJSONFormat(in.Format) {
			payload := map[string]any{
				"sessions":       summaries,
				"returned":       len(summaries),
				"totalMatched":   totalMatched,
				"offset":         offset,
				"hasMore":        hasMore,
				"countsByDriver": byDriver,
				"syncStatus":     syncStatus,
			}
			if nextCursor != "" {
				payload["nextCursor"] = nextCursor
			}
			if degradedMode != "" {
				payload["indexMode"] = degradedMode
				payload["syncNote"] = "full SQLite index is building in background; served instantly via native direct-source fallback"
			} else if bgSyncing {
				payload["indexMode"] = "cached_while_syncing"
				payload["syncNote"] = "incremental refresh running in background; showing current index"
			}
			return jsonResult(payload)
		}

		var b strings.Builder
		fmt.Fprintf(&b, "## Local Agent Sessions (%d of %d", len(summaries), totalMatched)
		if offset > 0 {
			fmt.Fprintf(&b, ", offset %d", offset)
		}
		b.WriteString(")\n")
		if len(byDriver) > 0 {
			parts := make([]string, 0, len(byDriver))
			for d, c := range byDriver {
				parts = append(parts, fmt.Sprintf("%s: %d", d, c))
			}
			fmt.Fprintf(&b, "Drivers: %s\n", strings.Join(parts, ", "))
		}
		if banner := formatSyncStatusBanner(syncStatus); banner != "" {
			b.WriteString(banner)
		}
		if degradedMode != "" {
			b.WriteString("_Index note: full SQLite index is building in background; served instantly from native stores._\n")
		} else if bgSyncing {
			b.WriteString("_Index note: incremental refresh running in background; showing current index._\n")
		}
		if totalUnreadShown > 0 {
			fmt.Fprintf(&b, "_Inbox notice: %d unread mailbox message(s) waiting across listed sessions — inspect via `session_read({sessionUri, view: \"inbox\"})` and acknowledge via `agent_send({sessionUri, mode: \"ack\"})`._\n", totalUnreadShown)
		}
		b.WriteString("\n")
		if len(summaries) == 0 {
			if !includeAll {
				b.WriteString("No active sessions found. Pass `includeArchived: true` (e.g. with `since: \"7d\"`) to list historical sessions.\n")
			} else {
				b.WriteString("No sessions matched the current filters.\n")
			}
			return textResult(b.String())
		}

		for _, s := range summaries {
			title := s.Title
			if title == "" {
				title = s.Preview
			}
			if title == "" {
				title = "(untitled)"
			}
			meta := s.Driver
			if s.Surface != "" {
				meta += "/" + s.Surface
			}
			statusLabel := s.Status
			if s.LifecycleState == "unknown" {
				statusLabel = fmt.Sprintf("%s (lifecycle:unknown)", s.Status)
			}
			fmt.Fprintf(&b, "- `%s` [%s | %s | %s]", s.SessionURI, meta, statusLabel, s.UpdatedAtISO)
			if s.Cwd != "" {
				fmt.Fprintf(&b, " `%s`", filepath.Base(s.Cwd))
			}
			if s.GitBranch != "" {
				fmt.Fprintf(&b, " (%s)", s.GitBranch)
			}
			if s.UnreadInbox > 0 {
				fmt.Fprintf(&b, " [inbox:%d unread]", s.UnreadInbox)
			}
			fmt.Fprintf(&b, " — %s\n", title)
		}
		if hasMore {
			fmt.Fprintf(&b, "\n_More results available: pass `cursor: %q` (or `offset: %d`) with `noSync: true`._\n", nextCursor, offset+len(summaries))
		}
		return textResult(b.String())
	})

	// 2. sessions_search
	mcp.AddTool[searchInput, any](srv, &mcp.Tool{
		Name:        "sessions_search",
		Description: "Full-text search (SQLite FTS5 BM25) across normalized local agent transcripts with auto-sanitized syntax, per-session dedup, and driver/cwd/since/sessionUri filters.",
		Annotations: readOnlyAnnotations("Search Local Agent Transcripts"),
	}, func(ctx context.Context, req *mcp.CallToolRequest, in searchInput) (*mcp.CallToolResult, any, error) {
		if r, o, e, ok := validateFormat(in.Format); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateDriver("driver", in.Driver, false); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateSessionSelector("sessionUri", in.SessionURI, false); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("limit", in.Limit); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("maxHitsPerSession", in.MaxHitsPerSession); !ok {
			return r, o, e
		}
		q := strings.TrimSpace(in.Query)
		if q == "" {
			return toolError("query is required", false, "Provide a non-empty search query, e.g. `sessions_search({query: \"oauth refresh\"})`.")
		}
		updatedAfterMs, err := store.ParseSinceStrict(in.Since, 0)
		if err != nil {
			return toolError(err.Error(), false, "Pass since like '7d', '24h', or '2026-11-30'.")
		}
		bgSyncing := sc.maybeSync(ctx, req, st, in.NoSync, false)

		limit := in.Limit
		if limit <= 0 {
			limit = 15
		}
		if limit > 50 {
			limit = 50
		}
		maxPerSession := in.MaxHitsPerSession
		if maxPerSession <= 0 && strings.TrimSpace(in.SessionURI) == "" {
			maxPerSession = 3
		}

		searchOpts := store.SearchOpts{
			Query:             q,
			Driver:            in.Driver,
			CwdSubstring:      in.Cwd,
			SessionURI:        in.SessionURI,
			UpdatedAfterMs:    updatedAfterMs,
			Limit:             limit,
			MaxHitsPerSession: maxPerSession,
		}
		// Capture coverage before querying. A refresh finishing during ranking
		// cannot make this SQLite snapshot fresh retroactively.
		syncStatus := sc.snapshot(ctx, st, in.NoSync, false)
		hits, err := st.SearchTranscriptsRich(ctx, searchOpts)
		if err != nil {
			return toolError(fmt.Sprintf("search transcripts: %v", err), false, "Try simpler keywords or check the query.")
		}
		searchMode := "fts5"
		if len(hits) < limit && in.needsDirectSearch(ctx, st, bgSyncing, len(hits)) && ctx.Err() == nil {
			fbHits, fbMode, fbErr := indexer.FallbackSearchTranscripts(ctx, searchOpts)
			if fbErr == nil && len(fbHits) > 0 {
				seen := make(map[string]struct{}, len(hits))
				for _, h := range hits {
					seen[fmt.Sprintf("%s#%d", h.SessionURI, h.Seq)] = struct{}{}
				}
				hadFTS := len(hits) > 0
				for _, fh := range fbHits {
					key := fmt.Sprintf("%s#%d", fh.SessionURI, fh.Seq)
					if _, dup := seen[key]; dup {
						continue
					}
					seen[key] = struct{}{}
					hits = append(hits, fh)
					if len(hits) >= limit {
						break
					}
				}
				if hadFTS {
					searchMode = "hybrid_fts_and_" + fbMode
				} else {
					searchMode = fbMode
				}
			}
		}

		if searchMode != "fts5" {
			syncStatus = sc.snapshot(ctx, st, in.NoSync, true)
		}

		if wantsJSONFormat(in.Format) {
			type compactHit struct {
				SessionURI string `json:"sessionUri"`
				Driver     string `json:"driver,omitempty"`
				Title      string `json:"title,omitempty"`
				Cwd        string `json:"cwd,omitempty"`
				Seq        int    `json:"seq"`
				Role       string `json:"role"`
				Kind       string `json:"kind"`
				ToolName   string `json:"toolName,omitempty"`
				Snippet    string `json:"snippet"`
			}
			out := make([]compactHit, len(hits))
			for i, h := range hits {
				snip := strings.Join(strings.Fields(h.TextSnippet), " ")
				if len(snip) > 280 {
					snip = snip[:277] + "..."
				}
				out[i] = compactHit{
					SessionURI: h.SessionURI,
					Driver:     h.Driver,
					Title:      h.Title,
					Cwd:        h.Cwd,
					Seq:        h.Seq,
					Role:       h.Role,
					Kind:       h.Kind,
					ToolName:   h.ToolName,
					Snippet:    snip,
				}
			}
			payload := map[string]any{
				"query":      q,
				"count":      len(out),
				"searchMode": searchMode,
				"syncStatus": syncStatus,
				"hits":       out,
			}
			if searchMode != "fts5" {
				payload["syncNote"] = "results include a partial live search"
			} else if syncStatus.State == "syncing_in_background" {
				payload["syncNote"] = "refresh running in background; showing only the current index"
			}
			return jsonResult(payload)
		}

		var b strings.Builder
		fmt.Fprintf(&b, "## Search Results for %q (%d hits)\n", q, len(hits))
		if banner := formatSyncStatusBanner(syncStatus); banner != "" {
			b.WriteString(banner)
		}
		if searchMode != "fts5" {
			fmt.Fprintf(&b, "_Search mode: `%s` (partial live search)._\n", searchMode)
		}
		b.WriteString("\n")
		if len(hits) == 0 {
			b.WriteString("No matching transcript events found. Try broader keywords or run `agents sync --full` to backfill older transcripts.\n")
			return textResult(b.String())
		}
		for _, h := range hits {
			snip := strings.Join(strings.Fields(h.TextSnippet), " ")
			if len(snip) > 240 {
				snip = snip[:237] + "..."
			}
			label := h.Role + "/" + h.Kind
			if h.ToolName != "" {
				label += ":" + h.ToolName
			}
			meta := ""
			if h.Driver != "" {
				meta = h.Driver
			}
			if h.Cwd != "" {
				if meta != "" {
					meta += " | "
				}
				meta += filepath.Base(h.Cwd)
			}
			if h.Title != "" {
				if meta != "" {
					meta += " | "
				}
				meta += h.Title
			}
			if meta != "" {
				fmt.Fprintf(&b, "- **`%s` #%d** (%s) [%s]: %s\n", h.SessionURI, h.Seq, meta, label, snip)
			} else {
				fmt.Fprintf(&b, "- **`%s` #%d** [%s]: %s\n", h.SessionURI, h.Seq, label, snip)
			}
		}
		b.WriteString("\n_Use `session_read({sessionUri, view: \"slice\", turns: \"N:M\"})` to inspect surrounding turns._\n")
		return textResult(b.String())
	})

	// 3. session_read
	mcp.AddTool[readInput, any](srv, &mcp.Tool{
		Name:        "session_read",
		Description: "Progressively inspect one session (summary|outline|slice|files|media with inline ImageContent) or batch-summarize up to 10 sessionUris.",
		Annotations: readOnlyAnnotations("Read Session Transcript & Media"),
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in readInput) (*mcp.CallToolResult, any, error) {
		if r, o, e, ok := validateFormat(in.Format); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateEnum("view", in.View, []string{"summary", "outline", "slice", "files", "media", "handoff", "inbox"}, "Pass view='summary'|'outline'|'slice'|'files'|'media'|'handoff'|'inbox'."); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateDriver("targetDriver", in.TargetDriver, false); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("turnStart", in.TurnStart); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("turnEnd", in.TurnEnd); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("maxChars", in.MaxChars); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("offset", in.Offset); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("limit", in.Limit); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("maxImages", in.MaxImages); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateCursor(in.Cursor); !ok {
			return r, o, e
		}
		// Batch summary mode when sessionUris is provided.
		if len(in.SessionURIs) > 0 {
			if len(in.SessionURIs) > 10 {
				return toolError(fmt.Sprintf("batch sessionUris limit is 10 (got %d)", len(in.SessionURIs)), false, "Pass at most 10 URIs per session_read call.")
			}
			for _, u := range in.SessionURIs {
				if r, o, e, ok := validateSessionSelector("sessionUris", u, false); !ok {
					return r, o, e
				}
			}
			totalCap := in.MaxChars
			if totalCap <= 0 || totalCap > 12000 {
				totalCap = 12000
			}
			perCap := totalCap / len(in.SessionURIs)
			if perCap < 300 {
				perCap = 300
			}

			var batch indexer.SessionReadBatch
			summaries := make(map[string]map[string]any)
			results := make([]map[string]any, 0, len(in.SessionURIs))
			for _, u := range in.SessionURIs {
				if err := ctx.Err(); err != nil {
					return nil, nil, err
				}
				u = strings.TrimSpace(u)
				if u == "" {
					continue
				}
				out, ok := summaries[u]
				if !ok {
					err := batch.ResolveAndIndex(ctx, st, u)
					if err == nil {
						out, err = inspectTranscriptWithDiskFallback(ctx, st, store.InspectTranscriptOpts{
							SessionURI: u, View: "summary", MaxChars: perCap,
						})
					}
					if ctx.Err() != nil {
						return nil, nil, ctx.Err()
					}
					if err != nil {
						out = map[string]any{"sessionUri": u, "error": err.Error()}
					}
					summaries[u] = out
				}
				results = append(results, out)
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(map[string]any{"count": len(results), "sessions": results})
			}
			var md strings.Builder
			fmt.Fprintf(&md, "## Batch Session Summaries (%d sessions)\n\n", len(in.SessionURIs))
			for _, out := range results {
				if msg, ok := out["error"].(string); ok {
					fmt.Fprintf(&md, "### `%s`\n- Error: %s\n\n", out["sessionUri"], msg)
					continue
				}
				md.WriteString(formatInspectMarkdown("summary", out, perCap))
				md.WriteString("\n\n")
			}
			return textResult(limitInspectMarkdown(md.String(), totalCap))
		}

		if r, o, e, ok := validateSessionSelector("sessionUri", in.SessionURI, true); !ok {
			return r, o, e
		}
		turnStart, turnEnd := in.TurnStart, in.TurnEnd
		if strings.TrimSpace(in.Turns) != "" {
			ts, te, parseErr := parseTurnsShorthand(in.Turns)
			if parseErr != nil {
				return toolError(parseErr.Error(), false, "Use turns like '10:25' or '15' with positive integers and start <= end.")
			}
			if turnStart == 0 {
				turnStart = ts
			}
			if turnEnd == 0 {
				turnEnd = te
			}
		}
		if turnStart > 0 && turnEnd > 0 && turnStart > turnEnd {
			return toolError(fmt.Sprintf("invalid turn range: turnStart (%d) > turnEnd (%d)", turnStart, turnEnd), false, "Pass turnStart <= turnEnd (e.g. turns='10:25').")
		}

		view := strings.ToLower(strings.TrimSpace(in.View))
		if view == "" {
			view = "summary"
		}

		// Mailbox reads use registry aliases and durable messages only. They
		// must not discover native sessions or index transcripts.
		if view != "inbox" {
			var batch indexer.SessionReadBatch
			if err := batch.ResolveAndIndex(ctx, st, in.SessionURI); err != nil {
				if ctx.Err() != nil {
					return nil, nil, ctx.Err()
				}
				return sessionLookupError(in.SessionURI, err)
			}
		}
		if view == "handoff" {
			sess, sErr := st.GetSession(ctx, in.SessionURI)
			if sErr != nil {
				return sessionLookupError(in.SessionURI, sErr)
			}
			budget := 2500
			if in.MaxChars > 0 {
				budget = in.MaxChars / 4
				if budget < 300 {
					budget = 300
				}
			}
			pkt, hErr := indexer.BuildHandoff(ctx, st, sess.SessionURI, in.TargetDriver, budget)
			if hErr != nil {
				return sessionLookupError(in.SessionURI, hErr)
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(pkt)
			}
			return textResult(pkt.MarkdownPrompt)
		}
		if view == "inbox" {
			engine.ReconcileSubscriptions(ctx, st, mgr, func(subID string) {
				startBackgroundSubscriptionWorker(st, mgr, subID)
			})
			targetURI := strings.TrimSpace(in.SessionURI)
			if targetURI != "" {
				if sess, sErr := st.GetSession(ctx, targetURI); sErr == nil && sess != nil {
					targetURI = sess.SessionURI
				}
			}
			limit := in.Limit
			if limit <= 0 {
				limit = 20
			}
			msgs, mErr := st.ListMessages(ctx, targetURI, in.IncludeAcked, in.MessageID, limit)
			if mErr != nil {
				return toolError(fmt.Sprintf("read inbox: %v", mErr), true, "Retry session_read(view='inbox').")
			}
			return formatInboxResult(targetURI, msgs, 0, in.Format)
		}

		offset := resolveOffset(in.Offset, in.Cursor)
		out, err := inspectTranscriptWithDiskFallback(ctx, st, store.InspectTranscriptOpts{
			SessionURI: in.SessionURI,
			View:       view,
			TurnStart:  turnStart,
			TurnEnd:    turnEnd,
			MaxChars:   in.MaxChars,
			Offset:     offset,
			Limit:      in.Limit,
			Raw:        in.Raw,
		})
		if err != nil {
			return sessionLookupError(in.SessionURI, err)
		}

		// Format primary text block.
		var textBlock string
		if wantsJSONFormat(in.Format) {
			b, err := json.Marshal(out)
			if err != nil {
				return toolError(fmt.Sprintf("marshal inspect output: %v", err), false, "Retry with format='markdown'.")
			}
			textBlock = string(b)
		} else {
			textBlock = formatInspectMarkdown(view, out, in.MaxChars)
		}
		if len(textBlock) > maxMarkdownChars {
			textBlock = textBlock[:maxMarkdownChars-36] + "\n\n...[truncated to 24,000 char cap]"
		}

		contents := []mcp.Content{&mcp.TextContent{Text: textBlock}}

		// Attach multimodal ImageContent & ResourceLink blocks when view=="media" or includeImages==true.
		if view == "media" || in.IncludeImages {
			sess, _ := st.GetSession(ctx, in.SessionURI)
			if sess != nil {
				events, _ := st.ListTranscriptEvents(ctx, sess.SessionURI)
				mediaItems := store.DiscoverSessionMedia(ctx, sess, events)
				maxImgs := in.MaxImages
				if maxImgs <= 0 {
					maxImgs = 2
				}
				if maxImgs > 4 {
					maxImgs = 4
				}
				attachedImgs := 0
				for _, item := range mediaItems {
					sz := item.SizeBytes
					if item.Kind == "image" && in.IncludeImages && attachedImgs < maxImgs {
						rawBytes, readErr := store.ReadMediaBytes(item, store.MaxInlineImageBytes)
						if readErr == nil && len(rawBytes) > 0 {
							contents = append(contents,
								&mcp.TextContent{Text: fmt.Sprintf("Image: %s (%s, %d bytes)", item.Name, item.MIMEType, len(rawBytes))},
								&mcp.ImageContent{Data: rawBytes, MIMEType: item.MIMEType},
								&mcp.ResourceLink{
									URI:      item.ResourceURI,
									Name:     item.Name,
									MIMEType: item.MIMEType,
									Size:     &sz,
								},
							)
							attachedImgs++
							continue
						}
					}
					contents = append(contents, &mcp.ResourceLink{
						URI:      item.ResourceURI,
						Name:     item.Name,
						MIMEType: item.MIMEType,
						Size:     &sz,
					})
				}
			}
		}

		return &mcp.CallToolResult{Content: contents}, nil, nil
	})

	// Legacy standalone tools (4. session_handoff, 5. session_adopt) — only registered with --all-tools / LAP_MCP_ALL_TOOLS=1.
	if includeAllTools {
		mcp.AddTool[handoffInput, any](srv, &mcp.Tool{
			Name:        "session_handoff",
			Description: "Build a token-budgeted cross-harness handoff packet (summary, touched files, git diff stat, recent turns).",
			Annotations: readOnlyAnnotations("Build Session Handoff Packet"),
		}, func(ctx context.Context, _ *mcp.CallToolRequest, in handoffInput) (*mcp.CallToolResult, any, error) {
			if r, o, e, ok := validateFormat(in.Format); !ok {
				return r, o, e
			}
			if r, o, e, ok := validateSessionSelector("sessionUri", in.SessionURI, true); !ok {
				return r, o, e
			}
			if r, o, e, ok := validateDriver("targetDriver", in.TargetDriver, false); !ok {
				return r, o, e
			}
			if r, o, e, ok := validateNonNegInt("budget", in.Budget); !ok {
				return r, o, e
			}
			budget := in.Budget
			if budget <= 0 {
				budget = 2500
			}
			_ = indexer.EnsureSessionIndexed(ctx, st, in.SessionURI)
			pkt, err := indexer.BuildHandoff(ctx, st, in.SessionURI, in.TargetDriver, budget)
			if err != nil {
				return sessionLookupError(in.SessionURI, err)
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(pkt)
			}
			return textResult(pkt.MarkdownPrompt)
		})

		mcp.AddTool[adoptInput, any](srv, &mcp.Tool{
			Name:        "session_adopt",
			Description: "Adopt an observed or desktop session (fork, queue, resume, or hand off to desktop).",
			Annotations: writeAnnotations("Adopt Local Agent Session", false, false),
		}, func(ctx context.Context, _ *mcp.CallToolRequest, in adoptInput) (*mcp.CallToolResult, any, error) {
			if r, o, e, ok := validateFormat(in.Format); !ok {
				return r, o, e
			}
			if r, o, e, ok := validateSessionSelector("sessionUri", in.SessionURI, true); !ok {
				return r, o, e
			}
			if r, o, e, ok := validateEnum("onConflict", in.OnConflict, []string{"fork", "queue", "error"}, "Pass onConflict='fork'|'queue'|'error'."); !ok {
				return r, o, e
			}
			onConflict := strings.TrimSpace(in.OnConflict)
			if onConflict == "" {
				onConflict = "fork"
			}
			res, err := mgr.Adopt(ctx, runtime.AdoptRequest{
				SessionURI: in.SessionURI,
				OnConflict: onConflict,
				Prompt:     in.Prompt,
				Desktop:    in.Desktop,
				Background: in.Background,
			})
			if err != nil {
				return toolError(fmt.Sprintf("adopt session: %v", err), false, "Check onConflict ('fork'|'queue'|'error') or verify the session driver supports adoption.")
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(res)
			}
			var b strings.Builder
			fmt.Fprintf(&b, "## Adopted `%s` (mode: %s)\n", res.SessionURI, res.Mode)
			if strings.TrimSpace(res.Output) != "" {
				fmt.Fprintf(&b, "\n%s\n", res.Output)
			}
			return textResult(b.String())
		})
	}

	// 6. agent_spawn
	mcp.AddTool[spawnInput, any](srv, &mcp.Tool{
		Name:        "agent_spawn",
		Description: "Spawn a managed subagent session with optional Git worktree isolation, schema/gate controls, bounded waitSec timeout immunity, and automatic durable task subscription (autoSubscribe=true by default; pass autoSubscribe=false to opt out). Results, progress, and blockers are pushed back to the calling session without manual agent_wait; verify deliverables before agent_stop.",
		Annotations: writeAnnotations("Spawn Managed Subagent", false, false),
	}, func(ctx context.Context, req *mcp.CallToolRequest, in spawnInput) (*mcp.CallToolResult, any, error) {
		if r, o, e, ok := validateFormat(in.Format); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateDriver("driver", in.Driver, true); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateEnum("surface", in.Surface, []string{"cli", "desktop", "app", "ide"}, "Pass surface='cli' or surface='desktop'."); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateEnum("workspace", in.Workspace, []string{"shared", "git_worktree", "worktree", "readonly"}, "Pass workspace='shared'|'git_worktree'|'readonly'."); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("waitSec", in.WaitSec); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateSessionSelector("notifySessionUri", in.NotifySessionURI, false); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateSessionSelector("fromUri", in.FromURI, false); !ok {
			return r, o, e
		}
		engine.ReconcileSubscriptions(ctx, st, mgr, func(subID string) {
			startBackgroundSubscriptionWorker(st, mgr, subID)
		})
		wantAutoSubscribe := in.AutoSubscribe == nil || *in.AutoSubscribe
		wsMode := strings.ToLower(strings.TrimSpace(in.Workspace))
		if in.Worktree && wsMode == "readonly" {
			return toolError("conflicting options: worktree=true cannot be combined with workspace='readonly'", false, "Set worktree=false with workspace='readonly', or use workspace='git_worktree'.")
		}
		cwd := in.Cwd
		if cwd == "" {
			cwd, _ = os.Getwd()
		}
		if in.Worktree && wsMode == "" {
			wsMode = "git_worktree"
		}
		waitSec := in.WaitSec
		if in.Background {
			waitSec = 0
		} else if waitSec <= 0 {
			waitSec = 25
		} else if waitSec > 50 {
			waitSec = 50
		}

		if in.GateCommand != "" || in.OutputSchema != nil {
			exec := &engine.StepExecutor{Store: st, Manager: mgr}
			var gate *workflow.GateSpec
			if in.GateCommand != "" {
				gate = &workflow.GateSpec{Command: in.GateCommand, MaxRetries: 2}
			}
			type ctrlOut struct {
				res *workflow.StepResult
				err error
			}
			doneCh := make(chan ctrlOut, 1)
			go func() {
				res, err := workflow.ExecuteWithControls(context.Background(), exec, workflow.StepRequest{
					Driver:        in.Driver,
					Role:          in.Role,
					Cwd:           cwd,
					Prompt:        in.Prompt,
					WorkspaceMode: wsMode,
					OutputSchema:  in.OutputSchema,
					Gate:          gate,
				})
				doneCh <- ctrlOut{res: res, err: err}
			}()

			if waitSec > 0 {
				res, completed := waitWithHeartbeats(ctx, req, time.Duration(waitSec)*time.Second, "Running gated subagent", doneCh)
				if completed {
					if res.err != nil {
						return toolError(fmt.Sprintf("spawn with controls: %v", res.err), true, "Inspect gateCommand/outputSchema or retry with simpler prompt.")
					}
					payload := map[string]any{
						"status":           "completed",
						"sessionUri":       res.res.SessionURI,
						"output":           res.res.Output,
						"structuredOutput": res.res.StructuredOutput,
						"workspaceDir":     res.res.WorkspaceDir,
						"worktreeArtifact": res.res.WorktreeArtifact,
					}
					if wantsJSONFormat(in.Format) {
						return jsonResult(payload)
					}
					var b strings.Builder
					fmt.Fprintf(&b, "## Subagent Completed (`%s`)\n- **Workspace:** `%s`\n", res.res.SessionURI, res.res.WorkspaceDir)
					if res.res.WorktreeArtifact != nil {
						fmt.Fprintf(&b, "- **Worktree Branch:** `%s` (%d changed files)\n", res.res.WorktreeArtifact.Branch, len(res.res.WorktreeArtifact.ChangedFiles))
					}
					if strings.TrimSpace(res.res.Output) != "" {
						fmt.Fprintf(&b, "\n%s\n", res.res.Output)
					}
					return textResult(b.String())
				}
			}

			payload := map[string]any{
				"status":       "running",
				"driver":       in.Driver,
				"workspaceDir": cwd,
				"nextStep":     "Gated subagent is still running asynchronously. Call agents_list({activeOnly: true}) then agent_wait({sessionUri}) to check completion.",
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(payload)
			}
			return textResult(fmt.Sprintf("## Subagent Running (%s)\nStill running after %ds wait budget.\nNext step: call `agents_list({activeOnly: true})` and `agent_wait({sessionUri})`.\n", in.Driver, waitSec))
		}

		var wtHandle *worktree.Handle
		if wsMode == "git_worktree" || wsMode == "worktree" {
			home, err := paths.HomeDir()
			if err != nil {
				return toolError(err.Error(), false, "Verify LAP_HOME permissions.")
			}
			h, err := worktree.Create(ctx, cwd, filepath.Join(home, "worktrees"), fmt.Sprintf("mcp-%d", time.Now().UnixNano()), "lap/")
			if err != nil {
				return toolError(fmt.Sprintf("create worktree: %v", err), false, "Ensure cwd is inside a Git repository with at least one commit.")
			}
			wtHandle = h
			cwd = h.Path
		}

		// Start hosted session first so we immediately have a durable sessionUri & socketPath.
		res, err := mgr.StartHostedSession(context.Background(), runtime.SpawnRequest{
			Driver:  in.Driver,
			Surface: in.Surface,
			Role:    in.Role,
			Cwd:     cwd,
			Model:   in.Model,
		})
		if err != nil {
			if wtHandle != nil {
				_, _, _ = worktree.Finalize(context.Background(), wtHandle, "auto")
			}
			return toolError(fmt.Sprintf("spawn session: %v", err), true, "Verify the driver binary is installed with `agents doctor`.")
		}
		if wtHandle != nil {
			_ = engine.AttachWorktreeMeta(context.Background(), st, res.SessionURI, wtHandle)
		}

		status := "idle"
		var turnID, output string
		var structured any

		matchTokens := []string{in.Driver}
		if strings.TrimSpace(in.Role) != "" {
			matchTokens = append(matchTokens, strings.TrimSpace(in.Role))
		}
		if p := strings.TrimSpace(in.Prompt); p != "" {
			if len(p) > 40 {
				p = p[:40]
			}
			matchTokens = append(matchTokens, p)
		}
		if len(in.Events) > 0 {
			if _, _, _, fErr := store.NormalizeEventFilter(in.Events, nil); fErr != nil {
				return toolError(fErr.Error(), false, "Valid events categories: final, blocker, milestone (or progress), turn, lifecycle, stall, reply, all.")
			}
		}
		callerURI, callerSkipReason := resolveDelegationCaller(ctx, req, st, "agent_spawn", in.NotifySessionURI, in.FromURI, matchTokens, res.SessionURI)
		startWorker := func(subID string) {
			startBackgroundSubscriptionWorker(st, mgr, subID)
		}

		var watchReceipt *engine.AutoWatchReceipt

		if strings.TrimSpace(in.Prompt) != "" {
			// When running asynchronously (background=true or waitSec==0), arm auto-subscribe BEFORE
			// launching the turn goroutine so fast turns can never race ahead of the subscription baseline.
			if waitSec == 0 {
				watchReceipt, _ = engine.EnsureDelegatedAutoWatch(ctx, st, mgr, engine.AutoWatchRequest{
					TargetURI:              res.SessionURI,
					SubscriberURI:          callerURI,
					TurnStatus:             "running",
					TurnSeq:                0,
					AlreadyCompletedInline: false,
					AutoSubscribe:          wantAutoSubscribe,
					Continuous:             in.Continuous,
					Events:                 in.Events,
					SkipReason:             callerSkipReason,
					StartWorker:            startWorker,
				})
			}

			type turnOut struct {
				tr  *runtime.TurnResult
				err error
			}
			doneCh := make(chan turnOut, 1)
			go func(uri, prompt string) {
				tr, tErr := mgr.SendTurn(context.Background(), runtime.TurnRequest{
					SessionURI: uri,
					Prompt:     prompt,
				})
				doneCh <- turnOut{tr: tr, err: tErr}
			}(res.SessionURI, in.Prompt)

			if waitSec == 0 {
				status = "running"
				// Give the goroutine a brief moment to register activeTurnId.
				time.Sleep(25 * time.Millisecond)
				turnID = mgr.ActiveTurnID(res.SessionURI)
				if turnID != "" && callerURI != "" {
					subID := ""
					if watchReceipt != nil {
						subID = watchReceipt.SubscriptionID
					}
					_ = engine.PersistDelegationMeta(ctx, st, res.SessionURI, engine.DelegationMeta{
						DelegatedBy:     callerURI,
						DelegatedTurnID: turnID,
						SubscriptionID:  subID,
					})
				}
			} else {
				tRes, completed := waitWithHeartbeats(ctx, req, time.Duration(waitSec)*time.Second, "Waiting for subagent "+res.SessionURI, doneCh)
				if completed {
					if tRes.err != nil {
						return toolError(fmt.Sprintf("subagent turn failed: %v", tRes.err), true, fmt.Sprintf("Inspect session %s or retry with agent_send.", res.SessionURI))
					}
					status = "completed"
					if tRes.tr != nil {
						turnID = tRes.tr.TurnID
						output = tRes.tr.Output
						structured = tRes.tr.StructuredOutput
					}
					watchReceipt, _ = engine.EnsureDelegatedAutoWatch(ctx, st, mgr, engine.AutoWatchRequest{
						TargetURI:              res.SessionURI,
						SubscriberURI:          callerURI,
						TargetTurnID:           turnID,
						TurnStatus:             status,
						TurnSeq:                1,
						AlreadyCompletedInline: true,
						AutoSubscribe:          wantAutoSubscribe,
						Continuous:             in.Continuous,
						Events:                 in.Events,
						SkipReason:             callerSkipReason,
						StartWorker:            startWorker,
					})
				} else {
					status = "running"
					turnID = mgr.ActiveTurnID(res.SessionURI)
					watchReceipt, _ = engine.EnsureDelegatedAutoWatch(ctx, st, mgr, engine.AutoWatchRequest{
						TargetURI:              res.SessionURI,
						SubscriberURI:          callerURI,
						TargetTurnID:           turnID,
						TurnStatus:             "running",
						TurnSeq:                0,
						AlreadyCompletedInline: false,
						AutoSubscribe:          wantAutoSubscribe,
						Continuous:             in.Continuous,
						Events:                 in.Events,
						SkipReason:             callerSkipReason,
						StartWorker:            startWorker,
					})
				}
			}
		} else {
			watchReceipt, _ = engine.EnsureDelegatedAutoWatch(ctx, st, mgr, engine.AutoWatchRequest{
				TargetURI:              res.SessionURI,
				SubscriberURI:          callerURI,
				TurnStatus:             "idle",
				TurnSeq:                0,
				AlreadyCompletedInline: false,
				AutoSubscribe:          wantAutoSubscribe,
				Continuous:             in.Continuous,
				Events:                 in.Events,
				SkipReason:             callerSkipReason,
				StartWorker:            startWorker,
			})
		}

		var wtInspect *worktree.InspectSummary
		if wtHandle != nil && status == "completed" {
			wtInspect, _ = worktree.Inspect(ctx, wtHandle)
		}

		payload := map[string]any{
			"status":       status,
			"sessionUri":   res.SessionURI,
			"driver":       res.Driver,
			"ownership":    res.Ownership,
			"workspaceDir": res.WorkspaceDir,
			"socketPath":   res.SocketPath,
			"turnId":       turnID,
			"background":   in.Background,
			"output":       output,
		}
		engine.ApplyAutoWatchReceiptToMap(payload, watchReceipt)
		if structured != nil {
			payload["structuredOutput"] = structured
		}
		if wtInspect != nil {
			payload["worktree"] = wtInspect
		}
		if status == "running" {
			if watchReceipt != nil && watchReceipt.AutoSubscribed {
				payload["nextStep"] = fmt.Sprintf("Subagent is running asynchronously and is ALREADY auto-subscribed (subscriptionId=%q -> notifies %s via %s). Final results, progress, and blockers will be delivered automatically without manual agent_wait; use agent_send({sessionUri: %q, mode: \"steer\", expectedTurnId: %q, message: \"...\"}) if mid-flight redirection is needed.", watchReceipt.SubscriptionID, watchReceipt.NotifySessionURI, watchReceipt.NotifyDelivery, res.SessionURI, turnID)
			} else {
				payload["nextStep"] = fmt.Sprintf("Subagent is running asynchronously. Call agent_wait({sessionUri: %q}) to wait for completion or agent_send({sessionUri: %q, mode: \"steer\", expectedTurnId: %q, message: \"...\"}) to steer.", res.SessionURI, res.SessionURI, turnID)
			}
		}
		if wantsJSONFormat(in.Format) {
			return jsonResult(payload)
		}

		var b strings.Builder
		fmt.Fprintf(&b, "## Subagent `%s` (%s)\n", res.SessionURI, status)
		fmt.Fprintf(&b, "- **Driver:** %s | **Workspace:** `%s`\n", res.Driver, res.WorkspaceDir)
		if turnID != "" {
			fmt.Fprintf(&b, "- **Turn ID:** `%s`\n", turnID)
		}
		if watchMD := engine.FormatAutoWatchMarkdown(watchReceipt); watchMD != "" {
			b.WriteString(watchMD)
		}
		if wtInspect != nil {
			fmt.Fprintf(&b, "- **Worktree:** `%s` (dirty=%t, commitsAhead=%d, changedFiles=%d)\n", wtInspect.Branch, wtInspect.Dirty, wtInspect.CommitsAhead, len(wtInspect.ChangedFiles))
		}
		if status == "running" {
			if watchReceipt != nil && watchReceipt.AutoSubscribed {
				fmt.Fprintf(&b, "\n_Running asynchronously and auto-subscribed (`%s` -> `%s` via `%s`); no manual `agent_wait` required._\n", watchReceipt.SubscriptionID, watchReceipt.NotifySessionURI, watchReceipt.NotifyDelivery)
			} else {
				fmt.Fprintf(&b, "\n_Running asynchronously (exceeded %ds waitSec or background=true). Call `agent_wait({sessionUri: %q})` or `agent_send({sessionUri: %q, mode: \"steer\", expectedTurnId: %q, message: \"...\"})`._\n", waitSec, res.SessionURI, res.SessionURI, turnID)
			}
		} else if strings.TrimSpace(output) != "" {
			fmt.Fprintf(&b, "\n%s\n", output)
		}
		return textResult(b.String())
	})

	// 5. agent_send (unified: message | turn | steer | ack)
	mcp.AddTool[sendInput, any](srv, &mcp.Tool{
		Name:        "agent_send",
		Description: "Send a peer message (default, delivery/read tracking only — never auto-subscribes), run a delegated turn (mode='turn', auto-subscribes by default unless autoSubscribe=false), steer a running turn (mode='steer'), or acknowledge unread inbox messages (mode='ack'). Never auto-reply to automated [LAP Lifecycle] channel='watch' notifications; ack processed mail once.",
		Annotations: writeAnnotations("Send Message, Turn, Steer, or Ack", false, false),
	}, func(ctx context.Context, req *mcp.CallToolRequest, in sendInput) (*mcp.CallToolResult, any, error) {
		if r, o, e, ok := validateFormat(in.Format); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateEnum("mode", in.Mode, []string{"message", "turn", "steer", "ack"}, "Pass mode='message'|'turn'|'steer'|'ack'."); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateEnum("delivery", in.Delivery, []string{"auto", "push", "queue", "mailbox"}, "Pass delivery='auto'|'push'|'queue'."); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateEnum("strategy", in.Strategy, []string{"inject", "in_turn", "queue_next", "interrupt_and_replace"}, "Pass strategy='inject'|'queue_next'|'interrupt_and_replace'."); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateSessionSelector("fromUri", in.FromURI, false); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateSessionSelector("sessionUri", in.SessionURI, false); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateSessionSelector("notifySessionUri", in.NotifySessionURI, false); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("waitSec", in.WaitSec); !ok {
			return r, o, e
		}
		mode := strings.ToLower(strings.TrimSpace(in.Mode))
		if mode == "" {
			mode = "message"
		}
		if mode == "ack" {
			targetURI := strings.TrimSpace(in.SessionURI)
			if targetURI != "" {
				if sess, err := st.GetSession(ctx, targetURI); err == nil && sess != nil {
					targetURI = sess.SessionURI
				}
			}
			ids := in.MessageIDs
			if len(ids) == 0 {
				if targetURI == "" {
					return toolError("sessionUri or messageIds is required for mode='ack'", false, "Pass sessionUri (to ack all unread mail) or specific messageIds.")
				}
				unread, err := st.InboxMessages(ctx, targetURI, 100)
				if err != nil {
					return toolError(fmt.Sprintf("list unread inbox: %v", err), true, "Retry agent_send(mode='ack').")
				}
				for _, m := range unread {
					ids = append(ids, m.ID)
				}
			}
			acked, err := st.AckMessages(ctx, ids)
			if err != nil {
				return toolError(fmt.Sprintf("ack messages: %v", err), true, "Retry agent_send(mode='ack').")
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(map[string]any{"sessionUri": targetURI, "acked": acked, "messageIds": ids})
			}
			return textResult(fmt.Sprintf("Acknowledged %d mailbox message(s) for `%s` (`read_acked`).", acked, targetURI))
		}
		if strings.TrimSpace(in.SessionURI) == "" || strings.TrimSpace(in.Message) == "" {
			return toolError("sessionUri and message are required", false, "Provide both sessionUri and message (or use mode='ack').")
		}
		if mode == "steer" {
			receipt, err := mgr.Steer(ctx, runtime.SteerRequest{
				SessionURI:     in.SessionURI,
				ExpectedTurnID: in.ExpectedTurnID,
				Message:        in.Message,
				Strategy:       in.Strategy,
			})
			if err != nil {
				nextStep := "Check session_read for canSteer/canSendTurn capabilities, or queue a durable message with agent_send(mode='message')."
				if sess, sErr := st.GetSession(ctx, in.SessionURI); sErr == nil && sess != nil {
					sum := store.SummarizeSession(*sess)
					if !sum.CanSteer && !sum.CanSendTurn {
						nextStep = fmt.Sprintf("Session %s (%s/%s, %s) exposes neither a live Peer UDS socket (canSteer=false) nor headless turn control (canSendTurn=false). Use agent_send({sessionUri: %q, mode: \"message\", message: \"...\"}) to queue a mailbox message, or session_read(view='handoff') + agent_spawn for a managed session.", sum.SessionURI, sum.Driver, sum.Surface, sum.Ownership, sum.SessionURI)
					} else if sum.CanSendTurn {
						nextStep = fmt.Sprintf("If the active turn already finished or turnId mismatched, check session_read or send a new turn with agent_send({sessionUri: %q, mode: \"turn\", message: \"...\"}).", sum.SessionURI)
					}
				}
				return toolError(fmt.Sprintf("steer failed: %v", err), false, nextStep)
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(map[string]any{
					"turnId":            receipt.TurnID,
					"deliveryStatus":    receipt.DeliveryStatus,
					"effectiveStrategy": receipt.EffectiveStrategy,
					"messageId":         receipt.MessageID,
				})
			}
			return textResult(fmt.Sprintf("Steer `%s`: **%s** (effectiveStrategy: `%s`, turnId: `%s`).", in.SessionURI, receipt.DeliveryStatus, receipt.EffectiveStrategy, receipt.TurnID))
		}
		if mode == "turn" {
			if len(in.Events) > 0 {
				if _, _, _, fErr := store.NormalizeEventFilter(in.Events, nil); fErr != nil {
					return toolError(fErr.Error(), false, "Valid events categories: final, blocker, milestone (or progress), turn, lifecycle, stall, reply, all.")
				}
			}
			engine.ReconcileSubscriptions(ctx, st, mgr, func(subID string) {
				startBackgroundSubscriptionWorker(st, mgr, subID)
			})
			canonicalURI, _ := st.SessionIdentityAliases(ctx, in.SessionURI)
			targetURI := in.SessionURI
			if canonicalURI != "" {
				targetURI = canonicalURI
			}
			sess, _ := st.GetSession(ctx, targetURI)
			if sess != nil {
				targetURI = sess.SessionURI
			}
			sendTurnErr := func(err error) (*mcp.CallToolResult, any, error) {
				if sess != nil {
					sum := store.SummarizeSession(*sess)
					if !sum.CanSendTurn {
						return toolError(
							fmt.Sprintf("send turn: %v", err),
							false,
							fmt.Sprintf("Session %s (%s/%s, %s) has canSendTurn=false. Use agent_send({sessionUri: %q, mode: \"message\", message: \"...\"}) to queue a durable mailbox message, or session_read(view='handoff') + agent_spawn to run a managed headless session.", sum.SessionURI, sum.Driver, sum.Surface, sum.Ownership, sum.SessionURI),
						)
					}
				}
				return toolError(fmt.Sprintf("send turn: %v", err), true, "Verify the target session supports mode='turn' (canSendTurn=true in session_read) or use agent_send(mode='message').")
			}

			// Fail fast synchronously if session is missing or does not support headless mode='turn'
			// (without creating any watch subscription).
			if sess == nil || (strings.TrimSpace(sess.SocketPath) == "" && !store.SummarizeSession(*sess).CanSendTurn) {
				_, err := mgr.SendTurn(ctx, runtime.TurnRequest{
					SessionURI: targetURI,
					Prompt:     in.Message,
				})
				if err != nil {
					return sendTurnErr(err)
				}
			}

			var preTurnSeq int64
			if preSnap, pErr := engine.ProbeSessionTurnState(ctx, st, mgr, targetURI); pErr == nil && preSnap != nil {
				preTurnSeq = preSnap.TurnSeq
			}

			wantAutoSubscribe := in.AutoSubscribe == nil || *in.AutoSubscribe
			_, targetID := runtime.ParseSessionURI(targetURI)
			matchTokens := []string{in.SessionURI, targetURI}
			if targetID != "" {
				matchTokens = append(matchTokens, targetID)
			}
			callerURI, callerSkipReason := resolveDelegationCaller(ctx, req, st, "agent_send", in.NotifySessionURI, in.FromURI, matchTokens, targetURI)
			startWorker := func(subID string) {
				startBackgroundSubscriptionWorker(st, mgr, subID)
			}

			waitSec := in.WaitSec
			if in.Background {
				waitSec = 0
			} else if waitSec <= 0 {
				waitSec = 25
			} else if waitSec > 50 {
				waitSec = 50
			}

			isHosted := sess != nil && strings.TrimSpace(sess.SocketPath) != ""
			var watchReceipt *engine.AutoWatchReceipt
			if waitSec == 0 {
				watchReceipt, _ = engine.EnsureDelegatedAutoWatch(ctx, st, mgr, engine.AutoWatchRequest{
					TargetURI:              targetURI,
					SubscriberURI:          callerURI,
					TurnStatus:             "running",
					TurnSeq:                preTurnSeq,
					AlreadyCompletedInline: false,
					AutoSubscribe:          wantAutoSubscribe,
					Continuous:             in.Continuous,
					Events:                 in.Events,
					SkipReason:             callerSkipReason,
					StartWorker:            startWorker,
				})
			}

			type turnOut struct {
				tr  *runtime.TurnResult
				err error
			}
			doneCh := make(chan turnOut, 1)
			go func(uri, prompt string) {
				tr, tErr := mgr.SendTurn(context.Background(), runtime.TurnRequest{
					SessionURI: uri,
					Prompt:     prompt,
				})
				doneCh <- turnOut{tr: tr, err: tErr}
			}(targetURI, in.Message)

			var turnID, turnStatus, output string
			var structured any
			if waitSec == 0 {
				turnStatus = "running"
				time.Sleep(25 * time.Millisecond)
				turnID = mgr.ActiveTurnID(targetURI)
				if turnID != "" && callerURI != "" {
					subID := ""
					if watchReceipt != nil {
						subID = watchReceipt.SubscriptionID
					}
					_ = engine.PersistDelegationMeta(ctx, st, targetURI, engine.DelegationMeta{
						DelegatedBy:     callerURI,
						DelegatedTurnID: turnID,
						SubscriptionID:  subID,
					})
				}
				if !isHosted {
					go func(tURI string, seq int64) {
						tRes := <-doneCh
						if tRes.err != nil {
							tid := ""
							if tRes.tr != nil {
								tid = tRes.tr.TurnID
							}
							engine.NotifyDelegatedTurnFailure(context.Background(), st, mgr, tURI, tid, seq, tRes.err)
						}
					}(targetURI, preTurnSeq+1)
				}
			} else {
				tRes, completed := waitWithHeartbeats(ctx, req, time.Duration(waitSec)*time.Second, "Running turn on "+targetURI, doneCh)
				if completed {
					if tRes.err != nil {
						return sendTurnErr(tRes.err)
					}
					if tRes.tr != nil {
						turnID = tRes.tr.TurnID
						turnStatus = tRes.tr.Status
						output = tRes.tr.Output
						structured = tRes.tr.StructuredOutput
					}
					if turnStatus == "" {
						turnStatus = "completed"
					}
					postTurnSeq := preTurnSeq + 1
					if postSnap, pErr := engine.ProbeSessionTurnState(ctx, st, mgr, targetURI); pErr == nil && postSnap != nil && postSnap.TurnSeq > postTurnSeq {
						postTurnSeq = postSnap.TurnSeq
					}
					watchReceipt, _ = engine.EnsureDelegatedAutoWatch(ctx, st, mgr, engine.AutoWatchRequest{
						TargetURI:              targetURI,
						SubscriberURI:          callerURI,
						TargetTurnID:           turnID,
						TurnStatus:             turnStatus,
						TurnSeq:                postTurnSeq,
						AlreadyCompletedInline: true,
						AutoSubscribe:          wantAutoSubscribe,
						Continuous:             in.Continuous,
						Events:                 in.Events,
						SkipReason:             callerSkipReason,
						StartWorker:            startWorker,
					})
				} else {
					turnStatus = "running"
					turnID = mgr.ActiveTurnID(targetURI)
					watchReceipt, _ = engine.EnsureDelegatedAutoWatch(ctx, st, mgr, engine.AutoWatchRequest{
						TargetURI:              targetURI,
						SubscriberURI:          callerURI,
						TargetTurnID:           turnID,
						TurnStatus:             "running",
						TurnSeq:                preTurnSeq,
						AlreadyCompletedInline: false,
						AutoSubscribe:          wantAutoSubscribe,
						Continuous:             in.Continuous,
						Events:                 in.Events,
						SkipReason:             callerSkipReason,
						StartWorker:            startWorker,
					})
					if !isHosted {
						go func(tURI string, seq int64) {
							bgRes := <-doneCh
							if bgRes.err != nil {
								tid := ""
								if bgRes.tr != nil {
									tid = bgRes.tr.TurnID
								}
								engine.NotifyDelegatedTurnFailure(context.Background(), st, mgr, tURI, tid, seq, bgRes.err)
							}
						}(targetURI, preTurnSeq+1)
					}
				}
			}

			payload := map[string]any{
				"sessionUri":       targetURI,
				"turnId":           turnID,
				"status":           turnStatus,
				"background":       in.Background,
				"output":           output,
				"structuredOutput": structured,
			}
			engine.ApplyAutoWatchReceiptToMap(payload, watchReceipt)
			if turnStatus == "running" {
				if watchReceipt != nil && watchReceipt.AutoSubscribed {
					payload["nextStep"] = fmt.Sprintf("Turn is running asynchronously and is ALREADY auto-subscribed (subscriptionId=%q -> notifies %s via %s). Final results will be delivered automatically without manual agent_wait.", watchReceipt.SubscriptionID, watchReceipt.NotifySessionURI, watchReceipt.NotifyDelivery)
				} else {
					payload["nextStep"] = fmt.Sprintf("Turn is running asynchronously. Call agent_wait({sessionUri: %q}) to wait for completion.", targetURI)
				}
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(payload)
			}
			var b strings.Builder
			fmt.Fprintf(&b, "## Turn `%s` (%s)\n", turnID, turnStatus)
			if watchMD := engine.FormatAutoWatchMarkdown(watchReceipt); watchMD != "" {
				b.WriteString(watchMD)
			}
			if turnStatus == "running" {
				if watchReceipt != nil && watchReceipt.AutoSubscribed {
					fmt.Fprintf(&b, "\n_Running asynchronously and auto-subscribed (`%s` -> `%s` via `%s`); no manual `agent_wait` required._\n", watchReceipt.SubscriptionID, watchReceipt.NotifySessionURI, watchReceipt.NotifyDelivery)
				} else {
					fmt.Fprintf(&b, "\n_Running asynchronously. Call `agent_wait({sessionUri: %q})` to check completion._\n", targetURI)
				}
			} else if strings.TrimSpace(output) != "" {
				fmt.Fprintf(&b, "\n%s\n", output)
			}
			return textResult(b.String())
		}
		from := in.FromURI
		if from == "" {
			from = "lap://mcp/client"
		}
		targetURI := in.SessionURI
		var targetSummary *store.SessionSummary
		if sess, err := st.GetSession(ctx, in.SessionURI); err == nil && sess != nil {
			targetURI = sess.SessionURI
			sum := store.SummarizeSession(*sess)
			targetSummary = &sum
		}
		res, err := mgr.RouteMessage(ctx, runtime.RouteMessageRequest{
			FromURI:        from,
			ToURI:          targetURI,
			Body:           in.Message,
			Delivery:       in.Delivery,
			IdempotencyKey: in.IdempotencyKey,
		})
		if err != nil {
			return toolError(fmt.Sprintf("route message: %v", err), true, "Verify target sessionUri or retry with delivery='queue'.")
		}
		livePushed := res.DeliveryActual == "pushed_live" || res.DeliveryActual == "claude_peer_push" || res.DeliveryActual == "antigravity_sidecar_push" || res.DeliveryActual == "codex_queue_resume"
		wakeupCap := "none"
		if targetSummary != nil && targetSummary.WakeupCapability != "" {
			wakeupCap = targetSummary.WakeupCapability
		}
		deliveryNote := "Message pushed live to peer session."
		switch res.DeliveryActual {
		case "claude_peer_push":
			deliveryNote = "Delivered live via official claude mcp serve (`SendMessage`); target Claude session wakeup triggered (wakeupTriggered=true). recipientRead remains false (`delivered_unacked`) until acknowledged."
		case "antigravity_sidecar_push":
			deliveryNote = "Delivered via the user-enabled Antigravity App Sidecar (`agentapi send-message`); target conversation wakeup triggered (wakeupTriggered=true). recipientRead remains false (`delivered_unacked`) until the recipient acknowledges via agent_send({sessionUri, mode: \"ack\"})."
		case "codex_queue_resume":
			deliveryNote = "Delivered via `codex queue --resume`; Codex thread wakeup triggered (wakeupTriggered=true). recipientRead remains false (`delivered_unacked`) until acknowledged."
		case "pushed_live":
			deliveryNote = "Message pushed live over Peer UDS (.sock) (wakeupTriggered=true). recipientRead remains false until acknowledged."
			if res.SteeredTurnID != "" {
				deliveryNote = "Accepted by the active Codex turn " + res.SteeredTurnID + " via turn/steer. No new turn or wakeup was requested."
			}
		default:
			deliveryNote = "Stored durably in SQLite mailbox (queued_mailbox). Recipient has NOT read it yet and is not woken automatically from idle; check read state later via session_read({sessionUri, view: \"inbox\", messageId, includeAcked: true})."
			if targetSummary != nil {
				switch strings.ToLower(strings.TrimSpace(targetSummary.Driver)) {
				case "antigravity", "agy":
					switch targetSummary.Surface {
					case "app":
						if targetSummary.WakeupCapability == "antigravity_hook_next_turn" {
							deliveryNote = "Stored durably in SQLite mailbox (queued_mailbox; wakeupTriggered=false, recipientRead=false). Do NOT pass this App UUID to `agy --resume`/`--conversation` (App `~/.gemini/antigravity` is isolated from `agy` CLI `~/.gemini/antigravity-cli`). Antigravity hooks (`hooks.json`) inject mail on the next turn; for external idle wakeup enable `LAP Peer Wakeup Bridge` Sidecar (`agents setup --antigravity`) in Antigravity App, or continue headlessly via session_read(view='handoff') + agent_spawn."
						} else {
							deliveryNote = "Stored durably in SQLite mailbox (queued_mailbox; wakeupTriggered=false, recipientRead=false). No active Antigravity App Sidecar bridge is enabled, so an idle App GUI window cannot be woken externally, and App UUIDs (`~/.gemini/antigravity`) cannot be resumed via `agy --resume`/`--conversation` (`~/.gemini/antigravity-cli`). Enable the opt-in `LAP Peer Wakeup Bridge` Sidecar (`agents setup --antigravity`) in Antigravity App for idle wakeup, reopen the conversation in App (`hooks.json`), or use session_read(view='handoff') + agent_spawn."
						}
					case "ide":
						deliveryNote = "Stored durably in SQLite mailbox (queued_mailbox; wakeupTriggered=false, recipientRead=false). Antigravity IDE does not support Sidecars, cannot be woken externally from idle, and IDE UUIDs (`~/.gemini/antigravity-ide`) cannot be resumed via `agy --resume`/`--conversation`. Reopen in Antigravity IDE (`hooks.json` injects on next turn), or continue headlessly via session_read(view='handoff') + agent_spawn."
					}
				case "claude-code", "claude":
					deliveryNote = "Stored durably in SQLite mailbox (queued_mailbox; wakeupTriggered=false, recipientRead=false). Live idle wakeup via `claude mcp serve` was unavailable (target session stopped/historical or `crossSessionInbound` refused); Claude Code hooks (`agents hook-check`) inject pending mail on the next `SessionStart`/`UserPromptSubmit`/`PreToolUse` boundary, or use agent_send({sessionUri, mode: \"turn\"}) to run a follow-up turn."
				case "claude-cowork":
					deliveryNote = "Stored durably in SQLite mailbox (queued_mailbox; wakeupTriggered=false, recipientRead=false). Claude Cowork desktop sessions are observed-only and cannot be woken externally; inspect or continue via session_read(view='handoff') + agent_spawn."
				case "codex":
					if res.DeliveryWarning != "" {
						deliveryNote = "Stored durably in SQLite mailbox (queued_mailbox; wakeupTriggered=false, recipientRead=false). `codex queue --resume` could not wake the thread automatically (see deliveryWarning); run a direct turn via agent_send({sessionUri, mode: \"turn\"}) or check inbox later."
					} else {
						deliveryNote = "Stored durably in SQLite mailbox (queued_mailbox; wakeupTriggered=false, recipientRead=false). Pass delivery='push' to attempt `codex queue --resume` wakeup, or mode='turn' for direct headless resume."
					}
				case "opencode", "gemini-cli", "gemini":
					deliveryNote = "Stored durably in SQLite mailbox (queued_mailbox; wakeupTriggered=false, recipientRead=false). Observed " + targetSummary.Driver + " sessions do not expose an external idle-wakeup transport; inspect via session_read(view='inbox') or continue headlessly via agent_spawn."
				}
			}
		}
		if res.DeliveryActual == "queued_mailbox" && res.DeliveryWarning != "" && strings.HasPrefix(targetURI, "lap://codex/") {
			deliveryNote = res.DeliveryWarning
		}
		activeSubID, followUpHint := followUpSubscriptionHint(ctx, st, targetURI)
		if wantsJSONFormat(in.Format) {
			payload := map[string]any{
				"messageId":         res.MessageID,
				"sessionUri":        targetURI,
				"deliveryActual":    res.DeliveryActual,
				"livePushSupported": livePushed,
				"steeredTurnId":     res.SteeredTurnID,
				"codexQueued":       res.CodexQueued,
				"wakeupCapability":  wakeupCap,
				"wakeupTriggered":   res.WakeupTriggered,
				"recipientRead":     false,
				"deliveryNote":      deliveryNote,
			}
			if res.DeliveryWarning != "" {
				payload["deliveryWarning"] = res.DeliveryWarning
			}
			if activeSubID != "" {
				payload["activeSubscriptionId"] = activeSubID
			} else {
				payload["followUpHint"] = followUpHint
			}
			return jsonResult(payload)
		}
		if activeSubID != "" {
			return textResult(fmt.Sprintf("Sent message `%s` to `%s` (**%s**, livePush=%t, wakeupTriggered=%t, recipientRead=false).\n\n_%s_\n\n_Active watch subscription: `%s`._", res.MessageID, targetURI, res.DeliveryActual, livePushed, res.WakeupTriggered, deliveryNote, activeSubID))
		}
		return textResult(fmt.Sprintf("Sent message `%s` to `%s` (**%s**, livePush=%t, wakeupTriggered=%t, recipientRead=false).\n\n_%s_\n\n_%s_", res.MessageID, targetURI, res.DeliveryActual, livePushed, res.WakeupTriggered, deliveryNote, followUpHint))
	})

	// Legacy standalone tools (agent_steer, agent_interrupt) — only registered with --all-tools / LAP_MCP_ALL_TOOLS=1.
	if includeAllTools {
		mcp.AddTool[steerInput, any](srv, &mcp.Tool{
			Name:        "agent_steer",
			Description: "Steer a running turn mid-flight with expectedTurnId optimistic locking over Peer UDS (auto-degrades inject->queue_next on CLI drivers).",
			Annotations: writeAnnotations("Steer Running Agent Turn", false, false),
		}, func(ctx context.Context, _ *mcp.CallToolRequest, in steerInput) (*mcp.CallToolResult, any, error) {
			if r, o, e, ok := validateFormat(in.Format); !ok {
				return r, o, e
			}
			if r, o, e, ok := validateSessionSelector("sessionUri", in.SessionURI, true); !ok {
				return r, o, e
			}
			if r, o, e, ok := validateEnum("strategy", in.Strategy, []string{"inject", "in_turn", "queue_next", "interrupt_and_replace"}, "Pass strategy='inject'|'queue_next'|'interrupt_and_replace'."); !ok {
				return r, o, e
			}
			if strings.TrimSpace(in.Message) == "" {
				return toolError("sessionUri and message are required", false, "Provide sessionUri, message, and ideally expectedTurnId.")
			}
			receipt, err := mgr.Steer(ctx, runtime.SteerRequest{
				SessionURI:     in.SessionURI,
				ExpectedTurnID: in.ExpectedTurnID,
				Message:        in.Message,
				Strategy:       in.Strategy,
			})
			if err != nil {
				nextStep := "Check session_read for canSteer/canSendTurn capabilities, or queue a durable message with agent_send(mode='message')."
				if sess, sErr := st.GetSession(ctx, in.SessionURI); sErr == nil && sess != nil {
					sum := store.SummarizeSession(*sess)
					if !sum.CanSteer && !sum.CanSendTurn {
						nextStep = fmt.Sprintf("Session %s (%s/%s, %s) exposes neither a live Peer UDS socket (canSteer=false) nor headless turn control (canSendTurn=false). Use agent_send({sessionUri: %q, mode: \"message\", message: \"...\"}) to queue a mailbox message, or session_read(view='handoff') + agent_spawn for a managed session.", sum.SessionURI, sum.Driver, sum.Surface, sum.Ownership, sum.SessionURI)
					} else if sum.CanSendTurn {
						nextStep = fmt.Sprintf("If the active turn already finished or turnId mismatched, check session_read or send a new turn with agent_send({sessionUri: %q, mode: \"turn\", message: \"...\"}).", sum.SessionURI)
					}
				}
				return toolError(fmt.Sprintf("steer failed: %v", err), false, nextStep)
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(map[string]any{
					"turnId":            receipt.TurnID,
					"deliveryStatus":    receipt.DeliveryStatus,
					"effectiveStrategy": receipt.EffectiveStrategy,
					"messageId":         receipt.MessageID,
				})
			}
			return textResult(fmt.Sprintf("Steer `%s`: **%s** (effectiveStrategy: `%s`, turnId: `%s`).", in.SessionURI, receipt.DeliveryStatus, receipt.EffectiveStrategy, receipt.TurnID))
		})

		mcp.AddTool[interruptInput, any](srv, &mcp.Tool{
			Name:        "agent_interrupt",
			Description: "Interrupt the active turn of a hosted session over its Peer UDS.",
			Annotations: writeAnnotations("Interrupt Active Agent Turn", false, true),
		}, func(ctx context.Context, _ *mcp.CallToolRequest, in interruptInput) (*mcp.CallToolResult, any, error) {
			if r, o, e, ok := validateSessionSelector("sessionUri", in.SessionURI, true); !ok {
				return r, o, e
			}
			if err := mgr.Interrupt(ctx, in.SessionURI, in.TurnID); err != nil {
				return toolError(fmt.Sprintf("interrupt session: %v", err), true, "Verify the session is currently running via agents_list.")
			}
			return jsonResult(map[string]any{"interrupted": true, "sessionUri": in.SessionURI})
		})
	}

	// 10. agent_wait
	mcp.AddTool[waitInput, any](srv, &mcp.Tool{
		Name:        "agent_wait",
		Description: "Wait (up to 50s) for a managed or external session turn/quiescence, or manage durable patrol subscriptions (action: wait|status|list|events|ack|cancel). Set notifyOnComplete=true (continuous=true, includeProgress=true by default) for proactive closed-loop follow-up of turn_progress, session_blocked, peer_reply, stall_detected, and session_quiescent; always verify deliverables before closing and cancel once done.",
		Annotations: readOnlyAnnotations("Wait or Watch Session Completion"),
	}, func(ctx context.Context, req *mcp.CallToolRequest, in waitInput) (*mcp.CallToolResult, any, error) {
		if r, o, e, ok := validateFormat(in.Format); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateEnum("action", in.Action, []string{"wait", "status", "list", "events", "ack", "cancel"}, "Pass action='wait'|'status'|'list'|'events'|'ack'|'cancel'."); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateEnum("turnScope", in.TurnScope, []string{"auto", "current", "next"}, "Pass turnScope='auto'|'current'|'next'."); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateEnum("waitUntil", in.WaitUntil, []string{"quiescent", "turn", "stopped"}, "Pass waitUntil='quiescent'|'turn'|'stopped'."); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateSessionSelector("notifySessionUri", in.NotifySessionURI, false); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("timeoutMs", in.TimeoutMs); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("progressIntervalMs", in.ProgressIntervalMs); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("stallTimeoutMs", in.StallTimeoutMs); !ok {
			return r, o, e
		}

		// Opportunistically reconcile any orphaned/expired subscriptions (<1ms indexed lookup).
		engine.ReconcileSubscriptions(ctx, st, mgr, func(subID string) {
			startBackgroundSubscriptionWorker(st, mgr, subID)
		})

		action := strings.ToLower(strings.TrimSpace(in.Action))
		if action == "" {
			action = "wait"
		}

		switch action {
		case "status":
			subID := strings.TrimSpace(in.SubscriptionID)
			if subID == "" {
				return toolError("subscriptionId is required for action='status'", false, "Pass subscriptionId from agent_wait(action='list') or a previous notifyOnComplete response.")
			}
			sub, err := st.GetSubscription(ctx, subID)
			if err != nil {
				return toolError(fmt.Sprintf("get subscription %q: %v", subID, err), false, "Call agent_wait({action: \"list\"}) to inspect active subscriptions.")
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(map[string]any{"subscription": sub})
			}
			return textResult(fmt.Sprintf("## Watch Subscription `%s`\n- **Target:** `%s` -> **Subscriber:** `%s`\n- **Status:** %s | **Continuous:** %t | **Scope:** %s | **Until:** %s\n- **Last Event Seq:** %d | **Acked Seq:** %d | **Delivery:** %s (%s, wakeupTriggered=%t)\n",
				sub.ID, sub.TargetURI, sub.SubscriberURI, sub.Status, !sub.Once, sub.TurnScope, sub.WaitUntil, sub.LastEventSeq, sub.AckedEventSeq, sub.DeliveryChannel, sub.DeliveryState, sub.WakeupTriggered))

		case "list":
			targetURI := strings.TrimSpace(in.SessionURI)
			if targetURI != "" {
				if r, o, e, ok := validateSessionSelector("sessionUri", targetURI, false); !ok {
					return r, o, e
				}
				if s, sErr := st.GetSession(ctx, targetURI); sErr == nil && s != nil {
					targetURI = s.SessionURI
				}
			}
			subscriberURI := strings.TrimSpace(in.NotifySessionURI)
			if subscriberURI != "" {
				if s, sErr := st.GetSession(ctx, subscriberURI); sErr == nil && s != nil {
					subscriberURI = s.SessionURI
				}
			}
			subs, err := st.ListSubscriptions(ctx, targetURI, subscriberURI, "", 50)
			if err != nil {
				return toolError(fmt.Sprintf("list subscriptions: %v", err), true, "Retry agent_wait(action='list').")
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(map[string]any{"count": len(subs), "subscriptions": subs})
			}
			var b strings.Builder
			fmt.Fprintf(&b, "## Watch Subscriptions (%d)\n", len(subs))
			if len(subs) == 0 {
				b.WriteString("No watch subscriptions found.\n")
				return textResult(b.String())
			}
			for _, sub := range subs {
				fmt.Fprintf(&b, "- `%s` [%s | continuous=%t] `%s` -> `%s` (scope=%s, until=%s, lastEventSeq=%d, delivery=%s)\n",
					sub.ID, sub.Status, !sub.Once, sub.TargetURI, sub.SubscriberURI, sub.TurnScope, sub.WaitUntil, sub.LastEventSeq, sub.DeliveryState)
			}
			return textResult(b.String())

		case "events":
			if r, o, e, ok := validateSessionSelector("sessionUri", in.SessionURI, true); !ok {
				return r, o, e
			}
			targetURI := strings.TrimSpace(in.SessionURI)
			if s, sErr := st.GetSession(ctx, targetURI); sErr == nil && s != nil {
				targetURI = s.SessionURI
			}
			events, err := st.ListLifecycleEvents(ctx, targetURI, in.AfterEventSeq, 100)
			if err != nil {
				return toolError(fmt.Sprintf("list lifecycle events: %v", err), true, "Retry agent_wait(action='events').")
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(map[string]any{
					"sessionUri":    targetURI,
					"afterEventSeq": in.AfterEventSeq,
					"count":         len(events),
					"events":        events,
				})
			}
			var b strings.Builder
			fmt.Fprintf(&b, "## Lifecycle Events for `%s` (afterSeq=%d, count=%d)\n", targetURI, in.AfterEventSeq, len(events))
			for _, ev := range events {
				fmt.Fprintf(&b, "- #%d `%s` turn=`%s` (#%d) status=%s reason=%s workPending=%t\n",
					ev.Seq, ev.Kind, ev.TurnID, ev.TurnSeq, ev.Status, ev.EndReason, ev.WorkPending)
			}
			return textResult(b.String())

		case "ack":
			subID := strings.TrimSpace(in.SubscriptionID)
			if subID == "" {
				return toolError("subscriptionId is required for action='ack'", false, "Pass subscriptionId and optional ackEventSeq.")
			}
			sub, err := st.AckSubscription(ctx, subID, in.AckEventSeq)
			if err != nil {
				return toolError(fmt.Sprintf("ack subscription %q: %v", subID, err), false, "Verify subscriptionId via agent_wait(action='list').")
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(map[string]any{"subscription": sub, "acked": true})
			}
			return textResult(fmt.Sprintf("Acknowledged subscription `%s` through event seq %d (status=%s).", sub.ID, sub.AckedEventSeq, sub.Status))

		case "cancel":
			subID := strings.TrimSpace(in.SubscriptionID)
			if subID == "" {
				return toolError("subscriptionId is required for action='cancel'", false, "Pass subscriptionId from agent_wait(action='list').")
			}
			sub, err := st.CancelSubscription(ctx, subID)
			if err != nil {
				return toolError(fmt.Sprintf("cancel subscription %q: %v", subID, err), false, "Verify subscriptionId via agent_wait(action='list').")
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(map[string]any{"subscription": sub, "cancelled": true})
			}
			return textResult(fmt.Sprintf("Cancelled watch subscription `%s` (status=%s).", sub.ID, sub.Status))
		}

		if r, o, e, ok := validateSessionSelector("sessionUri", in.SessionURI, true); !ok {
			return r, o, e
		}
		timeoutMs := in.TimeoutMs
		if timeoutMs <= 0 {
			timeoutMs = 25000
		}
		if timeoutMs > 50000 {
			timeoutMs = 50000
		}

		// Validate explicit event filter categories upfront before waiting.
		var waitEventFilter string
		var waitEventCats map[string]bool
		if len(in.Events) > 0 || in.IncludeProgress != nil {
			var fErr error
			waitEventFilter, waitEventCats, _, fErr = store.NormalizeEventFilter(in.Events, in.IncludeProgress)
			if fErr != nil {
				return toolError(fErr.Error(), false, "Valid events categories: final, blocker, milestone (or progress), turn, lifecycle, stall, reply, all.")
			}
		} else {
			waitEventFilter, waitEventCats, _, _ = store.NormalizeEventFilter(nil, nil)
		}

		// Resolve target session first (preferring coalesced managed owner if a native URI was passed).
		waitTarget := in.SessionURI
		if canonical, _ := st.SessionIdentityAliases(ctx, in.SessionURI); canonical != "" {
			waitTarget = canonical
		}
		targetSess, err := indexer.RefreshSession(ctx, st, waitTarget)
		if err != nil {
			return sessionLookupError(in.SessionURI, err)
		}

		// If background completion pushback is requested, resolve recipient upfront so errors fail fast.
		wantNotify := in.NotifyOnComplete || strings.TrimSpace(in.NotifySessionURI) != ""
		var recipientURI string
		if wantNotify {
			if explicit := strings.TrimSpace(in.NotifySessionURI); explicit != "" {
				if rs, rErr := st.GetSession(ctx, explicit); rErr == nil && rs != nil {
					recipientURI = rs.SessionURI
				} else {
					recipientURI = explicit
				}
			} else {
				inferred, iErr := InferCallerSessionURI(ctx, req, st, in.SessionURI, targetSess.SessionURI)
				if iErr != nil {
					return toolError(
						fmt.Sprintf("notifyOnComplete auto-detection failed: %v", iErr),
						false,
						"Pass notifySessionUri explicitly (e.g. your session URI from agents_list), or omit notifyOnComplete to wait synchronously.",
					)
				}
				recipientURI = inferred
			}
		}

		wRes, err := engine.WaitForCompletion(ctx, st, mgr, engine.WatchOptions{
			SessionURI: targetSess.SessionURI,
			TurnID:     in.TurnID,
			TurnScope:  in.TurnScope,
			WaitUntil:  in.WaitUntil,
			Timeout:    time.Duration(timeoutMs) * time.Millisecond,
			OnHeartbeat: func(beat int, uri string) {
				sendProgressHeartbeat(ctx, req, beat, "Waiting for "+uri)
			},
		})
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return toolError("wait cancelled", true, "Retry agent_wait if you still want to monitor this session.")
			}
			return sessionLookupError(in.SessionURI, err)
		}

		if wRes.TimedOut && wantNotify && recipientURI != "" {
			continuous := true
			if in.Once || (in.Continuous != nil && !*in.Continuous) {
				continuous = false
			}
			includeProgress := waitEventCats["milestone"]
			progressIntervalMs := int64(in.ProgressIntervalMs)
			if !waitEventCats["milestone"] {
				progressIntervalMs = -1
			} else if progressIntervalMs <= 0 {
				progressIntervalMs = 60000
			}
			stallTimeoutMs := int64(in.StallTimeoutMs)
			if !waitEventCats["stall"] {
				stallTimeoutMs = -1
			} else if stallTimeoutMs <= 0 {
				stallTimeoutMs = 180000
			}
			scope := strings.ToLower(strings.TrimSpace(in.TurnScope))
			if scope == "" {
				scope = "auto"
			}
			waitUntil := strings.ToLower(strings.TrimSpace(in.WaitUntil))
			if waitUntil == "" {
				waitUntil = "quiescent"
			}
			baselineTurnSeq := wRes.TurnSeq
			if wRes.TurnStatus == "running" && baselineTurnSeq > 0 {
				baselineTurnSeq--
			}
			effectiveScope := scope
			if wRes.InitialSnapshot && continuous && scope == "auto" {
				effectiveScope = "next"
			}
			channel, note := engine.DescribeNotifyChannel(ctx, st, recipientURI)
			sub, _, sErr := st.CreateOrReuseSubscription(ctx, &store.WatchSubscription{
				ID:                 engine.NewSubscriptionID(),
				DedupKey:           engine.SubscriptionDedupKeyWithFilter(wRes.Session.SessionURI, recipientURI, scope, waitUntil, in.TurnID, !continuous, waitEventFilter, baselineTurnSeq),
				TargetURI:          wRes.Session.SessionURI,
				SubscriberURI:      recipientURI,
				TurnScope:          effectiveScope,
				WaitUntil:          waitUntil,
				TargetTurnID:       in.TurnID,
				BaselineTurnSeq:    baselineTurnSeq,
				BaselineEventSeq:   wRes.LastEventSeq,
				Once:               !continuous,
				IncludeProgress:    includeProgress,
				EventFilter:        waitEventFilter,
				ProgressIntervalMs: progressIntervalMs,
				StallTimeoutMs:     stallTimeoutMs,
				ExpiresAtMs:        time.Now().Add(2 * time.Hour).UnixMilli(),
			})
			if sErr != nil {
				return toolError(fmt.Sprintf("create watch subscription: %v", sErr), true, "Retry agent_wait with notifyOnComplete=true.")
			}
			startBackgroundSubscriptionWorker(st, mgr, sub.ID)
			wRes.WatchingBackground = true
			wRes.SubscriptionID = sub.ID
			wRes.Continuous = !sub.Once
			wRes.NotifySessionURI = recipientURI
			wRes.NotifyDelivery = channel
			wRes.NotifyNote = note
			if rs, rErr := st.GetSession(ctx, recipientURI); rErr == nil && rs != nil {
				rSum := store.SummarizeSession(*rs)
				wRes.WakeupCapability = rSum.WakeupCapability
			}
		}

		if wRes.InitialSnapshot && wRes.InitialSnapshotNote == "" {
			wRes.InitialSnapshotNote = fmt.Sprintf("Initial snapshot: session is already %s at turn %s (#%d, eventSeq=%d); no new turn executed during this wait.",
				wRes.Session.Status, wRes.ObservedTurnID, wRes.TurnSeq, wRes.LastEventSeq)
		}

		if wantsJSONFormat(in.Format) {
			return jsonResult(wRes)
		}
		var b strings.Builder
		fmt.Fprintf(&b, "## Wait Result for `%s`\n- **Session Status:** %s (%s) | **Turn Status:** %s | **Timed Out:** %t\n",
			wRes.Session.SessionURI, wRes.Session.Status, wRes.Session.Ownership, wRes.TurnStatus, wRes.TimedOut)
		if wRes.InitialSnapshot {
			fmt.Fprintf(&b, "- **Initial Snapshot:** true (_pre-existing state before watch; no new turn executed_)\n")
		}
		if wRes.ObservedTurnID != "" || wRes.EndReason != "" {
			fmt.Fprintf(&b, "- **Turn:** `%s` (#%d) | **End Reason:** %s | **Work Pending:** %t | **Freshness:** %s",
				wRes.ObservedTurnID, wRes.TurnSeq, wRes.EndReason, wRes.WorkPending, wRes.EvidenceFreshness)
			if wRes.ObservationMode != "" {
				fmt.Fprintf(&b, " | **Observation:** %s", wRes.ObservationMode)
			}
			b.WriteString("\n")
		}
		if wRes.MilestoneSummary != "" {
			fmt.Fprintf(&b, "- **Milestone:** %s\n", wRes.MilestoneSummary)
		}
		if wRes.StalledForMs > 0 {
			fmt.Fprintf(&b, "- **Stalled For:** %dms\n", wRes.StalledForMs)
		}
		if wRes.WatchingBackground {
			fmt.Fprintf(&b, "- **Background Watch:** active (`%s`, continuous=%t) -> will notify `%s` via `%s`\n- _%s_\n",
				wRes.SubscriptionID, wRes.Continuous, wRes.NotifySessionURI, wRes.NotifyDelivery, wRes.NotifyNote)
		}
		if wRes.Worktree != nil {
			fmt.Fprintf(&b, "- **Worktree:** `%s` (dirty=%t, commitsAhead=%d, changedFiles=%d)\n", wRes.Worktree.Branch, wRes.Worktree.Dirty, wRes.Worktree.CommitsAhead, len(wRes.Worktree.ChangedFiles))
			if len(wRes.Worktree.ChangedFiles) > 0 {
				fmt.Fprintf(&b, "  - Files: `%s`\n", strings.Join(wRes.Worktree.ChangedFiles, "`, `"))
			}
		}
		if wRes.LatestOutput != "" {
			fmt.Fprintf(&b, "\n### Latest Output\n%s\n", wRes.LatestOutput)
		}
		return textResult(b.String())
	})

	// 11. agent_stop
	mcp.AddTool[stopInput, any](srv, &mcp.Tool{
		Name:        "agent_stop",
		Description: "Stop a managed session and finalize its git worktree (auto prunes clean worktrees, preserves dirty ones).",
		Annotations: writeAnnotations("Stop Managed Session", true, true),
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in stopInput) (*mcp.CallToolResult, any, error) {
		if r, o, e, ok := validateFormat(in.Format); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateSessionSelector("sessionUri", in.SessionURI, true); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateEnum("cleanupWorktree", in.CleanupWorktree, []string{"auto", "force", "keep"}, "Pass cleanupWorktree='auto'|'force'|'keep'."); !ok {
			return r, o, e
		}
		sess, _ := st.GetSession(ctx, in.SessionURI)
		canonicalURI := in.SessionURI
		if sess != nil {
			canonicalURI = sess.SessionURI
		}
		wt := engine.ExtractWorktreeMeta(sess)
		if err := mgr.Stop(ctx, in.SessionURI); err != nil {
			return toolError(fmt.Sprintf("stop session: %v", err), true, "Verify the session is managed via agents_list.")
		}
		closedSubs := engine.CloseSubscriptionsForStoppedManagedSession(ctx, st, mgr, canonicalURI)
		var art *worktree.Artifact
		var pruned bool
		if wt != nil {
			var err error
			art, pruned, err = worktree.Finalize(ctx, wt, in.CleanupWorktree)
			if err != nil {
				return toolError(fmt.Sprintf("finalize worktree: %v", err), false, "Inspect git worktree state manually or retry with cleanupWorktree='keep'.")
			}
		}
		if wantsJSONFormat(in.Format) {
			out := map[string]any{
				"stopped":          true,
				"sessionUri":       canonicalURI,
				"pruned":           pruned,
				"worktreeArtifact": art,
			}
			if closedSubs > 0 {
				out["closedSubscriptions"] = closedSubs
			}
			return jsonResult(out)
		}
		if art != nil {
			return textResult(fmt.Sprintf("Stopped `%s` (preserved dirty worktree `%s` on branch `%s`, %d changed files).", in.SessionURI, art.Path, art.Branch, len(art.ChangedFiles)))
		}
		if pruned {
			return textResult(fmt.Sprintf("Stopped `%s` (pruned clean worktree).", in.SessionURI))
		}
		return textResult(fmt.Sprintf("Stopped `%s`.", in.SessionURI))
	})

	if !includeAllTools {
		return
	}

	// Legacy / CLI-overlap tools (workflow_run, inbox_read, task_board, lap_api_describe) — opt-in via --all-tools.
	mcp.AddTool[workflowRunInput, any](srv, &mcp.Tool{
		Name:        "workflow_run",
		Description: "Run a declarative YAML DAG workflow (from filePath or inline specYaml) or script workflow (.py/.mjs/.js) with bounded waitSec timeout immunity.",
		Annotations: writeAnnotations("Run Declarative Workflow", false, false),
	}, func(ctx context.Context, req *mcp.CallToolRequest, in workflowRunInput) (*mcp.CallToolResult, any, error) {
		if r, o, e, ok := validateFormat(in.Format); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("waitSec", in.WaitSec); !ok {
			return r, o, e
		}
		if strings.TrimSpace(in.FilePath) == "" && strings.TrimSpace(in.SpecYAML) == "" {
			return toolError("either filePath or specYaml is required", false, "Pass filePath (e.g. 'pipeline.yaml') or inline specYaml.")
		}
		waitSec := in.WaitSec
		if waitSec <= 0 {
			waitSec = 25
		} else if waitSec > 50 {
			waitSec = 50
		}

		exec := &engine.StepExecutor{Store: st, Manager: mgr}
		exe, _ := os.Executable()
		type wfOut struct {
			res any
			err error
		}
		doneCh := make(chan wfOut, 1)
		go func() {
			if strings.TrimSpace(in.SpecYAML) != "" {
				r, err := workflow.RunYAML(context.Background(), exec, []byte(in.SpecYAML), in.Args)
				doneCh <- wfOut{res: r, err: err}
				return
			}
			r, err := workflow.RunFile(context.Background(), exec, in.FilePath, in.Args, exe)
			doneCh <- wfOut{res: r, err: err}
		}()

		out, completed := waitWithHeartbeats(ctx, req, time.Duration(waitSec)*time.Second, "Running workflow", doneCh)
		if !completed {
			payload := map[string]any{
				"status":   "running",
				"nextStep": "Workflow is still running asynchronously. Monitor spawned sessions via agents_list({activeOnly: true}).",
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(payload)
			}
			return textResult(fmt.Sprintf("## Workflow Running\nStill executing after %ds wait budget. Use `agents_list({activeOnly: true})` to monitor active step sessions.\n", waitSec))
		}
		if out.err != nil {
			return toolError(fmt.Sprintf("workflow failed: %v", out.err), false, "Inspect the failing step error and YAML/script inputs.")
		}
		if wantsJSONFormat(in.Format) {
			return jsonResult(out.res)
		}
		if dagRes, ok := out.res.(*workflow.DAGResult); ok && dagRes != nil {
			var b strings.Builder
			fmt.Fprintf(&b, "## Workflow `%s` Completed (%d steps)\n\n", dagRes.Name, len(dagRes.Steps))
			for id, stRes := range dagRes.Steps {
				outPreview := strings.Join(strings.Fields(stRes.Output), " ")
				if len(outPreview) > 240 {
					outPreview = outPreview[:237] + "..."
				}
				fmt.Fprintf(&b, "- **`%s`**: %s\n", id, outPreview)
			}
			return textResult(b.String())
		}
		return jsonResult(out.res)
	})

	// 12. inbox_read
	mcp.AddTool[inboxInput, any](srv, &mcp.Tool{
		Name:        "inbox_read",
		Description: "Read peer mailbox messages for a session with explicit 3-state delivery status (queued_unread | delivered_unacked | read_acked). Pass ack=true to mark read; ack=false is a read-only peek.",
		Annotations: writeAnnotations("Read Peer Inbox", false, true),
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in inboxInput) (*mcp.CallToolResult, any, error) {
		if r, o, e, ok := validateFormat(in.Format); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateSessionSelector("sessionUri", in.SessionURI, false); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateNonNegInt("limit", in.Limit); !ok {
			return r, o, e
		}
		if strings.TrimSpace(in.SessionURI) == "" && strings.TrimSpace(in.MessageID) == "" {
			return toolError("sessionUri (or messageId) is required", false, "Provide the recipient sessionUri (or unambiguous ID prefix/suffix) or a specific messageId.")
		}
		targetURI := strings.TrimSpace(in.SessionURI)
		if targetURI != "" {
			if sess, err := st.GetSession(ctx, targetURI); err == nil && sess != nil {
				targetURI = sess.SessionURI
			}
		}
		limit := in.Limit
		if limit <= 0 {
			limit = 20
		}
		msgs, err := st.ListMessages(ctx, targetURI, in.IncludeAcked, in.MessageID, limit)
		if err != nil {
			return toolError(fmt.Sprintf("read inbox: %v", err), true, "Retry inbox_read.")
		}
		var acked int64
		nowMs := time.Now().UnixMilli()
		if in.Ack && len(msgs) > 0 {
			ids := make([]string, 0, len(msgs))
			for _, m := range msgs {
				if m.AckedAt == nil {
					ids = append(ids, m.ID)
				}
			}
			if len(ids) > 0 {
				acked, _ = st.AckMessages(ctx, ids)
				for i := range msgs {
					if msgs[i].AckedAt == nil {
						t := nowMs
						msgs[i].AckedAt = &t
					}
				}
			}
		}

		return formatInboxResult(targetURI, msgs, acked, in.Format)
	})

	// 13. task_board
	mcp.AddTool[taskBoardInput, any](srv, &mcp.Tool{
		Name:        "task_board",
		Description: "Interact with the shared SQLite DAG task board (action: list | create | claim | update).",
		Annotations: writeAnnotations("Manage Shared Task Board", false, false),
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in taskBoardInput) (*mcp.CallToolResult, any, error) {
		if r, o, e, ok := validateFormat(in.Format); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateEnum("action", in.Action, []string{"list", "create", "claim", "update"}, "Use action: 'list', 'create', 'claim', or 'update'."); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateEnum("status", in.Status, []string{"pending", "claimed", "in_progress", "gated", "completed", "failed", "cancelled"}, "Use status: 'pending'|'claimed'|'in_progress'|'gated'|'completed'|'failed'|'cancelled'."); !ok {
			return r, o, e
		}
		if r, o, e, ok := validateSessionSelector("ownerUri", in.OwnerURI, false); !ok {
			return r, o, e
		}
		action := strings.ToLower(strings.TrimSpace(in.Action))
		switch action {
		case "list", "":
			tasks, err := st.ListTasks(ctx, in.Team, in.Status)
			if err != nil {
				return toolError(fmt.Sprintf("list tasks: %v", err), true, "Retry task_board(action='list').")
			}
			if wantsJSONFormat(in.Format) {
				return jsonResult(map[string]any{"count": len(tasks), "tasks": tasks})
			}
			var b strings.Builder
			fmt.Fprintf(&b, "## Task Board (%d tasks)\n\n", len(tasks))
			if len(tasks) == 0 {
				b.WriteString("No tasks found.\n")
				return textResult(b.String())
			}
			for _, t := range tasks {
				owner := t.OwnerURI
				if owner == "" {
					owner = "unassigned"
				}
				fmt.Fprintf(&b, "- `%s` [%s | team:%s | owner:%s] **%s**", t.ID, t.Status, t.TeamID, owner, t.Subject)
				if t.BlockedByJSON != "" && t.BlockedByJSON != "[]" {
					fmt.Fprintf(&b, " (blockedBy: %s)", t.BlockedByJSON)
				}
				b.WriteString("\n")
			}
			return textResult(b.String())

		case "create":
			if strings.TrimSpace(in.Subject) == "" {
				return toolError("subject is required for action='create'", false, "Provide subject and optional team/description/blockedBy.")
			}
			team := strings.TrimSpace(in.Team)
			if team == "" {
				team = "default"
			}
			blockedJSON := "[]"
			if len(in.BlockedBy) > 0 {
				if b, err := json.Marshal(in.BlockedBy); err == nil {
					blockedJSON = string(b)
				}
			}
			task := &store.Task{
				ID:            fmt.Sprintf("task-%d", time.Now().UnixNano()),
				TeamID:        team,
				Subject:       in.Subject,
				Description:   in.Description,
				Status:        "pending",
				BlockedByJSON: blockedJSON,
			}
			if err := st.CreateTask(ctx, task); err != nil {
				return toolError(fmt.Sprintf("create task: %v", err), true, "Retry task_board(action='create').")
			}
			return jsonResult(task)

		case "claim":
			if strings.TrimSpace(in.TaskID) == "" {
				return toolError("taskId is required for action='claim'", false, "Call task_board(action='list') to see pending task IDs.")
			}
			owner := strings.TrimSpace(in.OwnerURI)
			if owner == "" {
				owner = "lap://mcp/client"
			}
			claimed, err := st.ClaimTask(ctx, in.TaskID, owner)
			if err != nil {
				return toolError(fmt.Sprintf("claim task: %v", err), false, "Verify taskId exists via task_board(action='list').")
			}
			return jsonResult(map[string]any{"taskId": in.TaskID, "claimed": claimed, "ownerUri": owner})

		case "update":
			if strings.TrimSpace(in.TaskID) == "" || strings.TrimSpace(in.Status) == "" {
				return toolError("taskId and status are required for action='update'", false, "Provide taskId and status ('pending'|'claimed'|'in_progress'|'completed'|'failed').")
			}
			if err := st.UpdateTask(ctx, in.TaskID, in.Status, in.Result); err != nil {
				return toolError(fmt.Sprintf("update task: %v", err), false, "Verify taskId exists via task_board(action='list').")
			}
			return jsonResult(map[string]any{"taskId": in.TaskID, "status": in.Status, "updated": true})

		default:
			return toolError(fmt.Sprintf("unknown action %q", in.Action), false, "Use action: 'list', 'create', 'claim', or 'update'.")
		}
	})

	// 14. lap_api_describe
	mcp.AddTool[describeInput, any](srv, &mcp.Tool{
		Name:        "lap_api_describe",
		Description: "Inspect the exact LAP v0.1 JSON-RPC schema for any method (e.g. turn.steer, session.spawn, session.adopt).",
		Annotations: readOnlyAnnotations("Describe LAP RPC Method"),
	}, func(_ context.Context, _ *mcp.CallToolRequest, in describeInput) (*mcp.CallToolResult, any, error) {
		var catalog struct {
			Methods []map[string]any `json:"methods"`
		}
		if err := json.Unmarshal(spec.MethodsV01JSON, &catalog); err != nil {
			return toolError(fmt.Sprintf("parse LAP spec: %v", err), false, "Report bug in embedded spec.")
		}
		for _, m := range catalog.Methods {
			if m["method"] == in.Method {
				return jsonResult(m)
			}
		}
		names := make([]string, 0, len(catalog.Methods))
		for _, m := range catalog.Methods {
			if name, ok := m["method"].(string); ok {
				names = append(names, name)
			}
		}
		return toolError(fmt.Sprintf("unknown LAP method %q", in.Method), false, "Available methods: "+strings.Join(names, ", "))
	})
}

func registerResources(srv *mcp.Server, st *store.Store) {
	// 0. lap://inbox/unread — all unacknowledged peer mailbox messages across local sessions
	srv.AddResource(&mcp.Resource{
		URI:         "lap://inbox/unread",
		Name:        "unread-inbox",
		Title:       "LAP Unread Mailbox Messages",
		Description: "All unacknowledged peer mailbox messages waiting across local agent sessions.",
		MIMEType:    "text/markdown",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		msgs, err := st.ListAllUnreadMessages(ctx, 50)
		if err != nil {
			return nil, err
		}
		var b strings.Builder
		fmt.Fprintf(&b, "## Unread LAP Mailbox Messages (%d)\n\n", len(msgs))
		if len(msgs) == 0 {
			b.WriteString("No unread mailbox messages.\n")
		}
		for _, m := range msgs {
			ts := time.UnixMilli(m.CreatedAt).UTC().Format(time.RFC3339)
			fmt.Fprintf(&b, "- **[%s]** to `%s` from `%s` @ %s: %s\n", m.ID, m.ToURI, m.FromURI, ts, m.Body)
		}
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{{
				URI:      req.Params.URI,
				MIMEType: "text/markdown",
				Text:     b.String(),
			}},
		}, nil
	})

	// 1. lap://{driver}/{id} — compact Markdown summary
	srv.AddResourceTemplate(&mcp.ResourceTemplate{
		URITemplate: "lap://{driver}/{id}",
		Name:        "session-summary",
		Title:       "LAP Session Summary",
		Description: "Compact Markdown summary of a local agent session.",
		MIMEType:    "text/markdown",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		uri := req.Params.URI
		_ = indexer.EnsureSessionIndexed(ctx, st, uri)
		out, err := st.InspectTranscriptWithOpts(ctx, store.InspectTranscriptOpts{
			SessionURI: uri,
			View:       "summary",
			MaxChars:   2400,
		})
		if err != nil {
			return nil, mcp.ResourceNotFoundError(uri)
		}
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{{
				URI:      uri,
				MIMEType: "text/markdown",
				Text:     formatInspectMarkdown("summary", out, 2400),
			}},
		}, nil
	})

	// 2. lap://{driver}/{id}/files — touched files list
	srv.AddResourceTemplate(&mcp.ResourceTemplate{
		URITemplate: "lap://{driver}/{id}/files",
		Name:        "session-files",
		Title:       "LAP Session Touched Files",
		Description: "Files touched during a local agent session.",
		MIMEType:    "text/markdown",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		uri := req.Params.URI
		sessionURI := strings.TrimSuffix(uri, "/files")
		_ = indexer.EnsureSessionIndexed(ctx, st, sessionURI)
		out, err := st.InspectTranscriptWithOpts(ctx, store.InspectTranscriptOpts{
			SessionURI: sessionURI,
			View:       "files",
			Limit:      200,
			MaxChars:   16000,
		})
		if err != nil {
			return nil, mcp.ResourceNotFoundError(uri)
		}
		return &mcp.ReadResourceResult{
			Contents: []*mcp.ResourceContents{{
				URI:      uri,
				MIMEType: "text/markdown",
				Text:     formatInspectMarkdown("files", out, 16000),
			}},
		}, nil
	})

	// 3. lap://{driver}/{id}/media/{name} — binary Blob for images or Text for markdown artifacts
	srv.AddResourceTemplate(&mcp.ResourceTemplate{
		URITemplate: "lap://{driver}/{id}/media/{name}",
		Name:        "session-media",
		Title:       "LAP Session Media & Artifacts",
		Description: "Binary image blob or Markdown artifact attached to a local agent session.",
	}, func(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		uri := req.Params.URI
		idx := strings.Index(uri, "/media/")
		if idx < 0 {
			return nil, mcp.ResourceNotFoundError(uri)
		}
		sessionURI := uri[:idx]
		rawName := uri[idx+len("/media/"):]
		name, err := url.PathUnescape(rawName)
		if err != nil || name == "" {
			return nil, mcp.ResourceNotFoundError(uri)
		}

		sess, err := st.GetSession(ctx, sessionURI)
		if err != nil {
			return nil, mcp.ResourceNotFoundError(uri)
		}
		events, _ := st.ListTranscriptEvents(ctx, sess.SessionURI)
		items := store.DiscoverSessionMedia(ctx, sess, events)
		for _, item := range items {
			if item.Name == name {
				data, readErr := store.ReadMediaBytes(item, store.MaxInlineImageBytes)
				if readErr != nil {
					return nil, readErr
				}
				rc := &mcp.ResourceContents{
					URI:      uri,
					MIMEType: item.MIMEType,
				}
				if item.Kind == "image" {
					rc.Blob = data
				} else {
					rc.Text = string(data)
				}
				return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{rc}}, nil
			}
		}
		return nil, mcp.ResourceNotFoundError(uri)
	})
}

func registerPrompts(srv *mcp.Server) {
	// 1. weekly_recap
	srv.AddPrompt(&mcp.Prompt{
		Name:        "weekly_recap",
		Title:       "Weekly Local Agent Recap",
		Description: "Summarize your recent coding agent sessions across Codex, Claude, OpenCode, and Antigravity.",
		Arguments: []*mcp.PromptArgument{
			{Name: "days", Description: "Number of days to look back (default '7')", Required: false},
		},
	}, func(_ context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		days := "7"
		if req.Params != nil && req.Params.Arguments != nil {
			if v := strings.TrimSpace(req.Params.Arguments["days"]); v != "" {
				days = v
			}
		}
		return &mcp.GetPromptResult{
			Description: fmt.Sprintf("Recap local coding sessions from the last %s days", days),
			Messages: []*mcp.PromptMessage{{
				Role: "user",
				Content: &mcp.TextContent{
					Text: fmt.Sprintf(
						"Use `agents_list({includeArchived: true, since: \"%sd\", limit: 50})` to list my coding sessions from the last %s days across all harnesses. "+
							"Group them by project/repository, inspect the most significant sessions with `session_read({sessionUri, view: \"summary\"})`, "+
							"and produce a concise weekly recap highlighting completed work, open threads, and key files touched.",
						days, days,
					),
				},
			}},
		}, nil
	})

	// 2. cross_agent_handoff
	srv.AddPrompt(&mcp.Prompt{
		Name:        "cross_agent_handoff",
		Title:       "Cross-Agent Session Handoff",
		Description: "Generate a bounded handoff packet from one local agent session to continue in another harness.",
		Arguments: []*mcp.PromptArgument{
			{Name: "sessionUri", Description: "Source session URI (e.g. lap://claude-code/<id>)", Required: true},
			{Name: "targetDriver", Description: "Target harness driver (e.g. codex, antigravity)", Required: false},
		},
	}, func(_ context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		var sessionURI, targetDriver string
		if req.Params != nil && req.Params.Arguments != nil {
			sessionURI = strings.TrimSpace(req.Params.Arguments["sessionUri"])
			targetDriver = strings.TrimSpace(req.Params.Arguments["targetDriver"])
		}
		if targetDriver == "" {
			targetDriver = "codex"
		}
		return &mcp.GetPromptResult{
			Description: "Cross-harness context handoff",
			Messages: []*mcp.PromptMessage{{
				Role: "user",
				Content: &mcp.TextContent{
					Text: fmt.Sprintf(
						"Call `session_read({sessionUri: %q, view: \"handoff\", targetDriver: %q})` to extract a structured handoff packet. "+
							"Review the summary, touched files, and git diff stat, then continue the task cleanly without repeating already-finished work.",
						sessionURI, targetDriver,
					),
				},
			}},
		}, nil
	})

	// 3. parallel_worktree_fix
	srv.AddPrompt(&mcp.Prompt{
		Name:        "parallel_worktree_fix",
		Title:       "Parallel Worktree Subagent Fix",
		Description: "Spawn an isolated Git worktree subagent with an optional verification gate command.",
		Arguments: []*mcp.PromptArgument{
			{Name: "driver", Description: "Subagent driver (e.g. codex, claude-code)", Required: false},
			{Name: "task", Description: "Concrete fix or implementation task", Required: true},
			{Name: "gateCommand", Description: "Verification shell command (e.g. 'go test ./...')", Required: false},
		},
	}, func(_ context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		driver := "codex"
		var task, gate string
		if req.Params != nil && req.Params.Arguments != nil {
			if v := strings.TrimSpace(req.Params.Arguments["driver"]); v != "" {
				driver = v
			}
			task = strings.TrimSpace(req.Params.Arguments["task"])
			gate = strings.TrimSpace(req.Params.Arguments["gateCommand"])
		}
		return &mcp.GetPromptResult{
			Description: "Run an isolated worktree subagent fix",
			Messages: []*mcp.PromptMessage{{
				Role: "user",
				Content: &mcp.TextContent{
					Text: fmt.Sprintf(
						"Spawn an isolated worktree subagent using `agent_spawn({driver: %q, worktree: true, prompt: %q, gateCommand: %q})`. "+
							"After completion, inspect the returned worktreeArtifact and stop the session with `agent_stop({sessionUri, cleanupWorktree: \"auto\"})`.",
						driver, task, gate,
					),
				},
			}},
		}, nil
	})
}

// --- Compact Markdown Formatters ---

func formatInboxResult(targetURI string, msgs []store.Message, acked int64, format string) (*mcp.CallToolResult, any, error) {
	type msgView struct {
		ID              string `json:"id"`
		FromURI         string `json:"fromUri"`
		ToURI           string `json:"toUri"`
		State           string `json:"state"`
		WakeupDelivered bool   `json:"wakeupDelivered"`
		RecipientRead   bool   `json:"recipientRead"`
		Body            string `json:"body"`
		CreatedAtISO    string `json:"createdAtIso"`
		DeliveredAtISO  string `json:"deliveredAtIso,omitempty"`
		AckedAtISO      string `json:"ackedAtIso,omitempty"`
	}
	views := make([]msgView, len(msgs))
	for i, m := range msgs {
		state := "queued_unread"
		if m.AckedAt != nil {
			state = "read_acked"
		} else if m.DeliveredAt != nil {
			state = "delivered_unacked"
		}
		mv := msgView{
			ID:              m.ID,
			FromURI:         m.FromURI,
			ToURI:           m.ToURI,
			State:           state,
			WakeupDelivered: m.DeliveredAt != nil,
			RecipientRead:   m.AckedAt != nil,
			Body:            m.Body,
			CreatedAtISO:    time.UnixMilli(m.CreatedAt).UTC().Format(time.RFC3339),
		}
		if m.DeliveredAt != nil {
			mv.DeliveredAtISO = time.UnixMilli(*m.DeliveredAt).UTC().Format(time.RFC3339)
		}
		if m.AckedAt != nil {
			mv.AckedAtISO = time.UnixMilli(*m.AckedAt).UTC().Format(time.RFC3339)
		}
		views[i] = mv
	}
	if wantsJSONFormat(format) {
		return jsonResult(map[string]any{
			"sessionUri": targetURI,
			"count":      len(views),
			"ackedNow":   acked,
			"messages":   views,
		})
	}
	var b strings.Builder
	fmt.Fprintf(&b, "## Inbox for `%s` (%d messages", targetURI, len(views))
	if acked > 0 {
		fmt.Fprintf(&b, ", %d newly acked", acked)
	}
	b.WriteString(")\n\n")
	if len(views) == 0 {
		b.WriteString("No matching messages.\n")
		return textResult(b.String())
	}
	for _, mv := range views {
		fmt.Fprintf(&b, "- **[%s]** (`%s`) from `%s` @ %s: %s\n", mv.ID, mv.State, mv.FromURI, mv.CreatedAtISO, mv.Body)
	}
	return textResult(b.String())
}

func formatInspectMarkdown(view string, data map[string]any, maxChars int) string {
	var b strings.Builder
	switch view {
	case "summary":
		sess, _ := data["session"].(store.SessionSummary)
		fmt.Fprintf(&b, "## Session `%s`\n", sess.SessionURI)
		meta := sess.Driver
		if sess.Surface != "" {
			meta += "/" + sess.Surface
		}
		fmt.Fprintf(&b, "- **Driver:** %s | **Status:** %s (%s) | **Updated:** %s\n", meta, sess.Status, sess.Ownership, sess.UpdatedAtISO)
		fmt.Fprintf(&b, "- **Capabilities:** canSteer=%t | canSendTurn=%t | messageDelivery=%s", sess.CanSteer, sess.CanSendTurn, sess.MessageDelivery)
		if sess.UnreadInbox > 0 {
			fmt.Fprintf(&b, " | **Unread Inbox:** %d", sess.UnreadInbox)
		}
		b.WriteString("\n")
		if sess.Title != "" {
			fmt.Fprintf(&b, "- **Title:** %s\n", sess.Title)
		}
		if sess.Cwd != "" {
			fmt.Fprintf(&b, "- **Cwd:** `%s`", sess.Cwd)
			if sess.GitBranch != "" {
				fmt.Fprintf(&b, " (branch: `%s`)", sess.GitBranch)
			}
			b.WriteString("\n")
		}
		fmt.Fprintf(&b, "- **Events:** %v | **Tool Calls:** %v | **Errors:** %v | **Files:** %v | **Media:** %v\n",
			data["eventCount"], data["toolCalls"], data["errors"], data["totalFiles"], data["mediaCount"])
		if fu, _ := data["firstUser"].(string); fu != "" {
			fmt.Fprintf(&b, "\n**First user:** %s\n", fu)
		}
		if la, _ := data["lastAssistant"].(string); la != "" {
			fmt.Fprintf(&b, "\n**Last assistant:** %s\n", la)
		}
		if files, ok := data["filesSample"].([]string); ok && len(files) > 0 {
			b.WriteString("\n### Touched Files (sample)\n")
			for _, f := range files {
				fmt.Fprintf(&b, "- `%s`\n", f)
			}
			if rem, _ := data["remainingFiles"].(int); rem > 0 {
				fmt.Fprintf(&b, "_...and %d more files. Call `session_read({sessionUri: %q, view: \"files\"})` to paginate all files._\n", rem, sess.SessionURI)
			}
		}
		if media, ok := data["mediaSample"].([]store.SessionMediaItem); ok && len(media) > 0 {
			b.WriteString("\n### Media & Artifacts (sample)\n")
			for _, m := range media {
				fmt.Fprintf(&b, "- `%s` (%s, %s, %d bytes) -> `%s`\n", m.Name, m.Kind, m.MIMEType, m.SizeBytes, m.ResourceURI)
			}
			fmt.Fprintf(&b, "_Call `session_read({sessionUri: %q, view: \"media\", includeImages: true})` to view inline images._\n", sess.SessionURI)
		}

	case "files":
		uri, _ := data["sessionUri"].(string)
		total, _ := data["totalFiles"].(int)
		offset, _ := data["offset"].(int)
		files, _ := data["files"].([]string)
		fmt.Fprintf(&b, "## Touched Files for `%s` (%d-%d of %d)\n\n", uri, offset+1, offset+len(files), total)
		for _, f := range files {
			fmt.Fprintf(&b, "- `%s`\n", f)
		}
		if hasMore, _ := data["hasMore"].(bool); hasMore {
			fmt.Fprintf(&b, "\n_More files available: pass `offset: %v`._\n", data["nextOffset"])
		}

	case "outline":
		uri, _ := data["sessionUri"].(string)
		items, _ := data["items"].([]map[string]any)
		fmt.Fprintf(&b, "## Outline for `%s` (%d shown of %v total events)\n\n", uri, len(items), data["totalEvents"])
		for _, it := range items {
			label := fmt.Sprintf("%v/%v", it["role"], it["kind"])
			if tn, _ := it["toolName"].(string); tn != "" {
				label += ":" + tn
			}
			fmt.Fprintf(&b, "- `#%v` [%s] %v\n", it["seq"], label, it["preview"])
		}
		if hasMore, _ := data["hasMore"].(bool); hasMore {
			fmt.Fprintf(&b, "\n_More events available: pass `turnStart: %v`._\n", data["nextTurnStart"])
		}

	case "slice":
		uri, _ := data["sessionUri"].(string)
		events, _ := data["events"].([]map[string]any)
		fmt.Fprintf(&b, "## Slice for `%s` (%d events)\n\n", uri, len(events))
		for _, ev := range events {
			label := fmt.Sprintf("%v/%v", ev["role"], ev["kind"])
			if tn, _ := ev["toolName"].(string); tn != "" {
				label += ":" + tn
			}
			fmt.Fprintf(&b, "### #%v [%s]\n%v\n\n", ev["seq"], label, ev["content"])
		}
		if hasMore, _ := data["hasMore"].(bool); hasMore {
			fmt.Fprintf(&b, "_More events available: pass `turnStart: %v`._\n", data["nextTurnStart"])
		}

	case "media":
		uri, _ := data["sessionUri"].(string)
		items, _ := data["items"].([]store.SessionMediaItem)
		fmt.Fprintf(&b, "## Media & Artifacts for `%s` (%d of %v)\n\n", uri, len(items), data["totalMedia"])
		if len(items) == 0 {
			b.WriteString("No images or markdown artifacts discovered for this session.\n")
		}
		for _, m := range items {
			fmt.Fprintf(&b, "- `%s` (%s, %s, %d bytes) -> `%s`\n", m.Name, m.Kind, m.MIMEType, m.SizeBytes, m.ResourceURI)
		}
		if hasMore, _ := data["hasMore"].(bool); hasMore {
			fmt.Fprintf(&b, "\n_More media available: pass `offset: %v`._\n", data["nextOffset"])
		}
	}

	return limitInspectMarkdown(b.String(), maxChars)
}

func limitInspectMarkdown(text string, limit int) string {
	if limit <= 0 || limit > maxMarkdownChars {
		limit = maxMarkdownChars
	}
	if len(text) <= limit {
		return text
	}
	suffix := ""
	if limit > 40 {
		suffix = "\n...[truncated to maxChars]"
		limit -= len(suffix)
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit] + suffix
}

func parseTurnsShorthand(raw string) (int, int, error) {
	return validate.ValidateTurnsExpr(raw)
}

func sendProgressHeartbeat(ctx context.Context, req *mcp.CallToolRequest, tick int, message string) {
	if req == nil || req.Session == nil || req.Params == nil {
		return
	}
	tok := req.Params.GetProgressToken()
	if tok == nil {
		return
	}
	_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
		ProgressToken: tok,
		Progress:      float64(tick),
		Message:       message,
	})
}

func waitWithHeartbeats[T any](ctx context.Context, req *mcp.CallToolRequest, waitDur time.Duration, message string, doneCh <-chan T) (T, bool) {
	var zero T
	timer := time.NewTimer(waitDur)
	defer timer.Stop()
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	beat := 0
	for {
		select {
		case res := <-doneCh:
			return res, true
		case <-timer.C:
			return zero, false
		case <-ctx.Done():
			return zero, false
		case <-ticker.C:
			beat++
			sendProgressHeartbeat(ctx, req, beat, message)
		}
	}
}

const defaultFollowUpHint = "If authorized for ongoing follow-up, subscribe via agent_wait({sessionUri, notifyOnComplete: true, continuous: true, includeProgress: true})."

func followUpSubscriptionHint(ctx context.Context, st *store.Store, targetURI string) (activeSubID string, hint string) {
	if st != nil && strings.TrimSpace(targetURI) != "" {
		if subs, err := st.ListSubscriptions(ctx, targetURI, "", "active", 5); err == nil && len(subs) > 0 {
			return subs[0].ID, ""
		}
	}
	return "", defaultFollowUpHint
}

func latestSessionOutput(ctx context.Context, st *store.Store, mgr *runtime.Manager, sessionURI string) string {
	if mgr != nil {
		if out := strings.TrimSpace(mgr.LatestOutput(sessionURI)); out != "" {
			if len(out) > 1200 {
				return out[:1197] + "..."
			}
			return out
		}
	}
	events, err := st.ListTranscriptEvents(ctx, sessionURI)
	if err != nil {
		return ""
	}
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].Role == "assistant" && strings.TrimSpace(events[i].TextSnippet) != "" {
			out := strings.TrimSpace(events[i].TextSnippet)
			if len(out) > 1200 {
				return out[:1197] + "..."
			}
			return out
		}
	}
	return ""
}
