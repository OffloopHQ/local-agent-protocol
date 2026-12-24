// Package validate provides canonical LAP v0.1 enums and strict input
// validation/normalization helpers aligned 1:1 with spec/v0.1/schema.json.
package validate

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Canonical LAP v0.1 enum slices — kept in 1:1 sync with spec/v0.1/schema.json
// and verified automatically by contract_sync_test.go.
var (
	BuiltinDriverIds = []string{
		"codex",
		"claude-code",
		"claude-cowork",
		"opencode",
		"antigravity",
		"gemini-cli",
		"grok-bot",
		"deepseek-harness",
		"acp-generic",
		"mock",
	}
	SurfaceIds = []string{"cli", "app", "ide", "desktop", "cowork", "cloud"}
	Ownerships = []string{"managed", "attached", "external_mcp", "ui_bridged", "observed"}
	SessionStatuses = []string{"starting", "idle", "running", "blocked", "stopped", "crashed"}
	TurnStatuses    = []string{"completed", "failed", "interrupted", "running"}
	BlockedKinds    = []string{"permission", "question", "auth"}

	SteeringCapabilities = []string{
		"native_in_turn",
		"queue_next",
		"interrupt_reprompt",
		"pty_inject",
		"ui_inject",
		"none",
	}
	InboundPushCapabilities = []string{
		"native_rpc",
		"channel",
		"hook_boundary",
		"substrate",
		"mailbox_poll",
		"none",
	}
	OutputSchemaCapabilities = []string{"native", "prompt_enforced", "none"}
	LifecycleCapabilities    = []string{"spawn", "resume", "fork", "stop", "adopt"}
	TranscriptCapabilities   = []string{"read", "watch", "search"}

	SteerStrategies = []string{"inject", "queue_next", "interrupt_and_replace"}
	SteerDeliveryStatuses = []string{
		"accepted_in_turn",
		"queued_for_next_turn",
		"degraded_interrupt",
		"rejected_turn_ended",
	}
	WorkspaceModes        = []string{"shared", "git_worktree", "readonly"}
	CleanupPolicies       = []string{"auto", "force", "keep"}
	AdoptConflictPolicies = []string{"fork", "queue", "error"}
	AdoptResultModes      = []string{"resumed", "queued", "forked", "handed_off", "desktop", "background"}
	ContextModes          = []string{"fresh", "handoff_slice", "fork"}
	SubstrateKinds        = []string{"auto", "none", "rex", "cmux", "tmux"}

	MessageDeliveryCapabilities = []string{"live_push", "mailbox_queue"}
	MessageDeliveryPolicies     = []string{"auto", "push", "queue"}
	MessageDeliveryActuals      = []string{"pushed_live", "antigravity_sidecar_push", "claude_peer_push", "codex_queue_resume", "queued_mailbox"}
	MessageLifecycleStates      = []string{"queued_unread", "delivered_unacked", "read_acked"}
	WatchDeliveryChannels = []string{
		"pushed_live",
		"antigravity_sidecar_push",
		"claude_peer_push",
		"codex_queue_resume",
		"codex_queued_only",
		"claude_hook_pending",
		"antigravity_hook_pending",
		"queued_mailbox",
		"pull_only",
	}

	TurnScopes          = []string{"auto", "current", "next", "turn_id"}
	WaitUntils          = []string{"quiescent", "turn", "stopped"}
	WaitActions         = []string{"wait", "status", "list", "events", "ack", "cancel"}
	EvidenceFreshnesses = []string{"fresh", "stale_cached", "refresh_failed", "source_missing"}
	WakeupCapabilities  = []string{
		"live_socket_push",
		"antigravity_sidecar_push",
		"claude_peer_push",
		"codex_queue_resume",
		"claude_hook_next_turn",
		"antigravity_hook_next_turn",
		"none",
	}
	SubscriptionStatuses = []string{"active", "delivered", "acked", "cancelled", "timed_out", "failed"}
	LifecycleEventKinds  = []string{
		"turn_started",
		"turn_progress",
		"turn_completed",
		"turn_failed",
		"turn_interrupted",
		"turn_paused",
		"session_quiescent",
		"session_blocked",
		"peer_reply",
		"stall_detected",
		"timed_out",
		"session_stopped",
		"session_crashed",
		"status_changed",
	}
	WatchEventCategories = []string{
		"final",
		"blocker",
		"milestone",
		"turn",
		"lifecycle",
		"stall",
		"reply",
		"all",
	}
	TaskOutcomes = []string{
		"succeeded",
		"failed",
		"cancelled",
		"timed_out",
		"blocked",
	}
	ObservationModes = []string{"native_push", "polled_degraded"}
	WatchDeliveryStates = []string{
		"pending",
		"transport_delivered",
		"queued_unread",
		"read_acked",
		"failed",
	}

	ReadViews          = []string{"summary", "outline", "slice", "files", "media", "handoff", "inbox"}
	SendModes          = []string{"message", "turn", "steer", "ack"}
	OutputFormats      = []string{"markdown", "json"}
	WaitAggregateModes = []string{"any", "all"}
	FailurePolicies    = []string{"fail_fast", "partial_ok"}

	TaskActions  = []string{"list", "create", "claim", "update"}
	TaskStatuses = []string{"pending", "claimed", "in_progress", "gated", "completed", "failed", "cancelled"}

	SourceKinds = []string{"jsonl", "sqlite", "api", "dom", "watermark", "sqlite_sig"}
	EventRoles  = []string{"user", "assistant", "tool", "system"}
	EventKinds  = []string{"message", "thinking", "tool_call", "tool_result", "file_edit", "error"}
	TurnNotificationKinds = []string{
		"thinking",
		"text_delta",
		"tool_start",
		"tool_end",
		"file_diff",
		"completed",
		"failed",
	}
	OSC7501States = []string{"off", "idle", "working", "blocked", "error", "done"}

	ErrorCodes = []int{
		-32700,
		-32600,
		-32601,
		-32602,
		-32603,
		-32001,
		-32002,
		-32003,
		-32004,
		-32005,
		-32006,
		-32007,
		-32008,
	}
)

var (
	reDriverSlug       = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	reSessionID        = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,256}$`)
	reSessionURI       = regexp.MustCompile(`^lap://[a-z0-9][a-z0-9._-]{0,63}/[A-Za-z0-9._:-]{1,256}$`)
	reLogicalPath      = regexp.MustCompile(`^(/[A-Za-z0-9._-]+)+$|^[A-Za-z0-9._-]+$`)
	reTurnsExpr        = regexp.MustCompile(`^[1-9][0-9]*(:[1-9][0-9]*)?$`)
	rePaginationCursor = regexp.MustCompile(`^[0-9]+$`)
)

func validateEnum(name, raw, def string, allowed []string, aliases map[string]string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		if def != "" {
			return def, nil
		}
		return "", fmt.Errorf("%s is required (expected one of: %s)", name, strings.Join(allowed, ", "))
	}
	if aliases != nil {
		if mapped, ok := aliases[v]; ok {
			v = mapped
		}
	}
	if !slices.Contains(allowed, v) {
		return "", fmt.Errorf("invalid %s %q (expected one of: %s)", name, raw, strings.Join(allowed, ", "))
	}
	return v, nil
}

// ValidateOutputFormat validates an output format ("markdown" default, or "json").
func ValidateOutputFormat(raw string) (string, error) {
	return validateEnum("format", raw, "markdown", OutputFormats, nil)
}

// ValidateDriverSlug validates a driver slug against DriverSlug regex.
func ValidateDriverSlug(raw string) (string, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return "", fmt.Errorf("driver is required")
	}
	if !reDriverSlug.MatchString(v) {
		return "", fmt.Errorf("invalid driver %q (must match ^[a-z0-9][a-z0-9._-]{0,63}$)", raw)
	}
	return v, nil
}

// ValidateSessionURI validates a canonical lap://<driver>/<session_id> URI.
func ValidateSessionURI(raw string) (string, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return "", fmt.Errorf("sessionUri is required")
	}
	if !reSessionURI.MatchString(v) {
		return "", fmt.Errorf("invalid sessionUri %q (expected lap://<driver>/<session_id>)", raw)
	}
	return v, nil
}

// ValidateSessionSelector validates a 3-tier session selector: either a canonical
// lap://<driver>/<session_id> URI or a bare SessionId / prefix / suffix.
func ValidateSessionSelector(raw string) (string, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return "", fmt.Errorf("sessionUri selector is required")
	}
	if strings.HasPrefix(v, "lap://") {
		return ValidateSessionURI(v)
	}
	if !reSessionID.MatchString(v) {
		return "", fmt.Errorf("invalid session selector %q (expected lap://<driver>/<id> or bare session ID characters [A-Za-z0-9._:-])", raw)
	}
	return v, nil
}

// ValidateLogicalPath validates a hierarchical delegation path or single role segment.
func ValidateLogicalPath(raw string) (string, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return "", fmt.Errorf("path is required")
	}
	if len(v) > 256 || !reLogicalPath.MatchString(v) {
		return "", fmt.Errorf("invalid logical path %q (max 256 chars, segments matching [A-Za-z0-9._-]+)", raw)
	}
	return v, nil
}

// ValidateReadView validates a session_read view ("summary" default).
func ValidateReadView(raw string) (string, error) {
	return validateEnum("view", raw, "summary", ReadViews, nil)
}

// ValidateTurnsExpr validates a turn range expression ("N" or "start:end" with 1 <= start <= end).
// Empty input returns (0, 0, nil).
func ValidateTurnsExpr(raw string) (int, int, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0, 0, nil
	}
	if !reTurnsExpr.MatchString(v) {
		return 0, 0, fmt.Errorf("invalid turns expression %q (expected 'N' or 'start:end' with 1-based positive integers)", raw)
	}
	parts := strings.Split(v, ":")
	start, err := strconv.Atoi(parts[0])
	if err != nil || start <= 0 {
		return 0, 0, fmt.Errorf("invalid turns start in %q", raw)
	}
	if len(parts) == 1 {
		return start, start, nil
	}
	end, err := strconv.Atoi(parts[1])
	if err != nil || end <= 0 {
		return 0, 0, fmt.Errorf("invalid turns end in %q", raw)
	}
	if start > end {
		return 0, 0, fmt.Errorf("invalid turns range %q: start (%d) must be <= end (%d)", raw, start, end)
	}
	return start, end, nil
}

// ValidateCursorAndOffset validates pagination offset and optional cursor.
// A non-empty cursor must be a non-negative decimal integer and takes precedence over offset.
func ValidateCursorAndOffset(offset int, cursor string) (int, error) {
	if offset < 0 {
		return 0, fmt.Errorf("offset must be >= 0, got %d", offset)
	}
	c := strings.TrimSpace(cursor)
	if c == "" {
		return offset, nil
	}
	if !rePaginationCursor.MatchString(c) {
		return 0, fmt.Errorf("invalid pagination cursor %q (expected non-negative decimal integer)", cursor)
	}
	n, err := strconv.Atoi(c)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid pagination cursor %q: %w", cursor, err)
	}
	return n, nil
}

// ValidateBoundedInt rejects negative values, returns def when val == 0,
// and clamps values exceeding max (when max > 0).
func ValidateBoundedInt(name string, val, def, max int) (int, error) {
	if val < 0 {
		return 0, fmt.Errorf("%s must be >= 0, got %d", name, val)
	}
	if val == 0 {
		return def, nil
	}
	if max > 0 && val > max {
		return max, nil
	}
	return val, nil
}

// ValidateNonNegativeInt rejects negative integers and returns val otherwise.
func ValidateNonNegativeInt(name string, val int) (int, error) {
	if val < 0 {
		return 0, fmt.Errorf("%s must be >= 0, got %d", name, val)
	}
	return val, nil
}

// ValidateSendMode validates agent_send mode ("message" default).
func ValidateSendMode(raw string) (string, error) {
	return validateEnum("mode", raw, "message", SendModes, nil)
}

// ValidateDeliveryPolicy validates message delivery policy ("auto" default; alias "mailbox" -> "queue").
func ValidateDeliveryPolicy(raw string) (string, error) {
	return validateEnum("delivery", raw, "auto", MessageDeliveryPolicies, map[string]string{
		"mailbox": "queue",
	})
}

// ValidateSteerStrategy validates steering strategy ("inject" default; alias "in_turn" -> "inject").
func ValidateSteerStrategy(raw string) (string, error) {
	return validateEnum("strategy", raw, "inject", SteerStrategies, map[string]string{
		"in_turn": "inject",
	})
}

// ValidateWorkspaceMode validates workspace isolation mode and worktree boolean compatibility.
// Alias "worktree" normalizes to "git_worktree". Combining worktree=true with a non-worktree
// workspace mode (such as "readonly" or "shared") returns an error.
func ValidateWorkspaceMode(workspace string, worktree bool) (string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(workspace))
	if trimmed == "" {
		if worktree {
			return "git_worktree", nil
		}
		return "shared", nil
	}
	mode, err := validateEnum("workspace", trimmed, "", WorkspaceModes, map[string]string{
		"worktree": "git_worktree",
	})
	if err != nil {
		return "", err
	}
	if worktree && mode != "git_worktree" {
		return "", fmt.Errorf("conflicting workspace options: worktree=true cannot be combined with workspace=%q", workspace)
	}
	return mode, nil
}

// ValidateCleanupPolicy validates worktree cleanup policy ("auto" default).
func ValidateCleanupPolicy(raw string) (string, error) {
	return validateEnum("cleanupWorktree", raw, "auto", CleanupPolicies, nil)
}

// ValidateConflictPolicy validates session.adopt conflict policy ("fork" default).
func ValidateConflictPolicy(raw string) (string, error) {
	return validateEnum("onConflict", raw, "fork", AdoptConflictPolicies, nil)
}

// ValidateTaskAction validates a task board action (required).
func ValidateTaskAction(raw string) (string, error) {
	return validateEnum("action", raw, "", TaskActions, nil)
}

// ValidateTaskStatus validates a shared DAG task status (required).
func ValidateTaskStatus(raw string) (string, error) {
	return validateEnum("status", raw, "", TaskStatuses, nil)
}

// ValidateWaitMode validates turn.wait aggregate mode ("all" default).
func ValidateWaitMode(raw string) (string, error) {
	return validateEnum("mode", raw, "all", WaitAggregateModes, nil)
}

// ValidateFailurePolicy validates workflow.fanout failure policy ("partial_ok" default).
func ValidateFailurePolicy(raw string) (string, error) {
	return validateEnum("failurePolicy", raw, "partial_ok", FailurePolicies, nil)
}

// ValidateTurnScope validates turn selection scope ("auto" default).
func ValidateTurnScope(raw string) (string, error) {
	return validateEnum("turnScope", raw, "auto", TurnScopes, nil)
}

// ValidateWaitUntil validates wait completion boundary ("quiescent" default).
func ValidateWaitUntil(raw string) (string, error) {
	return validateEnum("waitUntil", raw, "quiescent", WaitUntils, nil)
}

// ValidateWaitAction validates agent_wait operation action ("wait" default).
func ValidateWaitAction(raw string) (string, error) {
	return validateEnum("action", raw, "wait", WaitActions, nil)
}

// ValidateObservationMode validates observation transport mode ("polled_degraded" default).
func ValidateObservationMode(raw string) (string, error) {
	return validateEnum("observationMode", raw, "polled_degraded", ObservationModes, nil)
}

// ValidateWatchEventCategory validates a single subscription event filter category.
// Input alias "progress" normalizes to "milestone".
func ValidateWatchEventCategory(raw string) (string, error) {
	return validateEnum("events", raw, "", WatchEventCategories, map[string]string{
		"progress": "milestone",
	})
}

// ValidateTaskOutcome validates a normalized task outcome ("succeeded", "failed", "cancelled", "timed_out", "blocked").
func ValidateTaskOutcome(raw string) (string, error) {
	return validateEnum("taskOutcome", raw, "", TaskOutcomes, nil)
}
