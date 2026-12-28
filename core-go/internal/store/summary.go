package store

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
)

// SessionSummary is the flattened, token-efficient session representation
// promoted out of raw Session + CapabilitiesJSON (no nested capabilitiesJson string).
type SessionSummary struct {
	SessionURI       string `json:"sessionUri"`
	NativeSessionURI string `json:"nativeSessionUri,omitempty"`
	Driver           string `json:"driver"`
	Surface          string `json:"surface,omitempty"`
	Ownership        string `json:"ownership"`
	Status           string `json:"status"`
	LifecycleState   string `json:"lifecycleState,omitempty"`
	StatusSource     string `json:"statusSource,omitempty"`
	CanSteer         bool   `json:"canSteer"`
	CanSendTurn      bool   `json:"canSendTurn"`
	MessageDelivery  string `json:"messageDelivery"`
	WakeupCapability string `json:"wakeupCapability"`
	CanWakeFromIdle  bool   `json:"canWakeFromIdle"`
	UnreadInbox      int    `json:"unreadInbox,omitempty"`
	Title            string `json:"title,omitempty"`
	Preview          string `json:"preview,omitempty"`
	Cwd              string `json:"cwd,omitempty"`
	GitBranch        string `json:"gitBranch,omitempty"`
	ParentURI        string `json:"parentUri,omitempty"`
	IsSubagent       bool   `json:"isSubagent,omitempty"`
	UpdatedAt        int64  `json:"updatedAt"`
	UpdatedAtISO     string `json:"updatedAtIso"`
}

// SummarizeSession converts a raw Session row into a flattened SessionSummary
// with truthful delivery/control capability flags.
func SummarizeSession(s Session) SessionSummary {
	out := SessionSummary{
		SessionURI: s.SessionURI,
		Driver:     s.Driver,
		Ownership:  s.Ownership,
		Status:     s.Status,
		Cwd:        s.Cwd,
		GitBranch:  s.GitBranch,
		UpdatedAt:  s.UpdatedAt,
	}
	if s.UpdatedAt > 0 {
		out.UpdatedAtISO = time.UnixMilli(s.UpdatedAt).UTC().Format(time.RFC3339)
	}
	var nativeConvID, peerName string
	var hookAttached, codexOwner bool
	if s.CapabilitiesJSON != "" && s.CapabilitiesJSON != "{}" {
		var caps map[string]any
		if json.Unmarshal([]byte(s.CapabilitiesJSON), &caps) == nil {
			out.NativeSessionURI = capString(caps, "nativeSessionUri")
			codexOwner, _ = caps["codexControlOwner"].(bool)
			out.Surface = capString(caps, "surface")
			out.LifecycleState = capString(caps, "lifecycleState")
			out.StatusSource = capString(caps, "statusSource")
			out.Title = singleLineTruncate(capString(caps, "title"), 120)
			out.Preview = singleLineTruncate(capString(caps, "preview"), 160)
			out.ParentURI = capString(caps, "parentUri", "parentSessionUri")
			nativeConvID = capString(caps, "nativeConversationId", "nativeSessionId")
			peerName = capString(caps, "peerName")
			if v, ok := caps["isSubagent"].(bool); ok {
				out.IsSubagent = v
			}
			if v, ok := caps["hookAttached"].(bool); ok {
				hookAttached = v
			}
		}
	}

	drv := strings.ToLower(strings.TrimSpace(s.Driver))
	surf := strings.ToLower(strings.TrimSpace(out.Surface))
	hasLiveSocket := strings.TrimSpace(s.SocketPath) != ""

	out.CanSteer = hasLiveSocket || (drv == "codex" && codexOwner && s.Status == "running")
	if hasLiveSocket {
		out.CanSendTurn = true
		out.MessageDelivery = "live_push"
		if out.StatusSource == "" {
			out.StatusSource = "peer_socket"
		}
		if out.LifecycleState == "" {
			switch s.Status {
			case "running", "starting":
				out.LifecycleState = "running"
			case "idle":
				out.LifecycleState = "idle"
			case "stopped", "crashed":
				out.LifecycleState = "terminal"
			}
		}
		out.WakeupCapability = "live_socket_push"
		out.CanWakeFromIdle = true
	} else {
		out.MessageDelivery = "mailbox_queue"
		switch drv {
		case "codex", "claude-code", "claude", "opencode", "deepseek-harness", "dsh", "mock":
			out.CanSendTurn = true
		case "antigravity", "agy":
			out.CanSendTurn = surf == "cli" || nativeConvID != ""
		default:
			out.CanSendTurn = false
		}
		switch drv {
		case "codex":
			if out.CanSteer {
				out.MessageDelivery = "live_push"
			}
			out.WakeupCapability = "codex_queue_resume"
			out.CanWakeFromIdle = true
		case "claude-code", "claude":
			hasClaudePeer := s.PID > 0 && isActiveStatus(s.Status) && IsPIDAlive(s.PID) &&
				(peerName != "" || strings.HasPrefix(out.StatusSource, "claude_session_descriptor")) &&
				!isClaudeCrossSessionRefused()
			if hasClaudePeer {
				out.MessageDelivery = "live_push"
				out.WakeupCapability = "claude_peer_push"
				out.CanWakeFromIdle = true
				if s.Status == "running" {
					out.CanSteer = true
				}
			} else {
				out.WakeupCapability = "claude_hook_next_turn"
				out.CanWakeFromIdle = false
			}
		case "antigravity", "agy":
			if surf == "app" && paths.IsSocketAlive(paths.AntigravityBridgeSocketPath(), 60*time.Millisecond) {
				out.MessageDelivery = "live_push"
				out.WakeupCapability = "antigravity_sidecar_push"
				out.CanWakeFromIdle = true
			} else if s.Ownership == "attached" || hookAttached {
				out.WakeupCapability = "antigravity_hook_next_turn"
				out.CanWakeFromIdle = false
			} else {
				out.WakeupCapability = "none"
				out.CanWakeFromIdle = false
			}
		default:
			out.WakeupCapability = "none"
			out.CanWakeFromIdle = false
		}
	}
	return out
}

// SummarizeSessions converts a slice of raw Sessions into flattened SessionSummaries.
func SummarizeSessions(sessions []Session) []SessionSummary {
	out := make([]SessionSummary, len(sessions))
	for i, s := range sessions {
		out[i] = SummarizeSession(s)
	}
	return out
}

func isClaudeCrossSessionRefused() bool {
	home := strings.TrimSpace(os.Getenv("LAP_CLAUDE_HOME"))
	if home == "" {
		home = strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR"))
	}
	if home == "" {
		h, err := os.UserHomeDir()
		if err != nil || h == "" {
			return false
		}
		home = filepath.Join(h, ".claude")
	}
	data, err := os.ReadFile(filepath.Join(home, "settings.json"))
	if err != nil || len(data) == 0 {
		return false
	}
	var cfg struct {
		CrossSessionInbound string `json:"crossSessionInbound"`
	}
	if json.Unmarshal(data, &cfg) != nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(cfg.CrossSessionInbound), "refuse")
}

func capString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func singleLineTruncate(s string, maxChars int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	s = strings.Join(strings.Fields(s), " ")
	if maxChars <= 0 {
		return s
	}
	runes := []rune(s)
	if len(runes) <= maxChars {
		return s
	}
	if maxChars <= 3 {
		return string(runes[:maxChars])
	}
	return string(runes[:maxChars-3]) + "..."
}

// ParseSince converts a human-friendly time bound ("7d", "24h", "168h", "2026-11-30", RFC3339)
// or sinceHours into a Unix epoch millisecond cutoff. Returns 0 if neither is set or invalid.
func ParseSince(since string, sinceHours int) int64 {
	ms, err := ParseSinceStrict(since, sinceHours)
	if err != nil {
		return 0
	}
	return ms
}

// ParseSinceStrict parses a time bound and returns an error on unrecognized non-empty input.
func ParseSinceStrict(since string, sinceHours int) (int64, error) {
	since = strings.TrimSpace(since)
	if since == "" {
		if sinceHours > 0 {
			return time.Now().Add(-time.Duration(sinceHours) * time.Hour).UnixMilli(), nil
		}
		return 0, nil
	}
	lower := strings.ToLower(since)
	// Relative days: "7d", "1d", "30d"
	if strings.HasSuffix(lower, "d") && len(lower) > 1 {
		if days, err := strconv.Atoi(lower[:len(lower)-1]); err == nil && days >= 0 {
			return time.Now().Add(-time.Duration(days) * 24 * time.Hour).UnixMilli(), nil
		}
	}
	// Relative weeks: "2w"
	if strings.HasSuffix(lower, "w") && len(lower) > 1 {
		if weeks, err := strconv.Atoi(lower[:len(lower)-1]); err == nil && weeks >= 0 {
			return time.Now().Add(-time.Duration(weeks) * 7 * 24 * time.Hour).UnixMilli(), nil
		}
	}
	// Go duration: "24h", "168h", "30m"
	if dur, err := time.ParseDuration(lower); err == nil && dur >= 0 {
		return time.Now().Add(-dur).UnixMilli(), nil
	}
	// ISO date: "2026-11-30"
	if t, err := time.Parse("2006-01-02", since); err == nil {
		return t.UTC().UnixMilli(), nil
	}
	// RFC3339 / RFC3339Nano
	if t, err := time.Parse(time.RFC3339Nano, since); err == nil {
		return t.UnixMilli(), nil
	}
	if t, err := time.Parse(time.RFC3339, since); err == nil {
		return t.UnixMilli(), nil
	}
	return 0, fmt.Errorf("invalid since value %q (expected e.g. '7d', '24h', '168h', '2026-11-30', or RFC3339)", since)
}

// InspectTranscriptOpts configures progressive transcript inspection across 5 bounded views.
type InspectTranscriptOpts struct {
	SessionURI string
	View       string // summary | outline | slice | files | media
	TurnStart  int
	TurnEnd    int
	MaxChars   int
	Offset     int
	Limit      int
	Raw        bool // opt-in raw JSONL lines for slice view
}

// InspectTranscriptWithOpts progressively discloses a session transcript at summary, outline,
// slice, files, or media granularity with strict maxChars enforcement.
func (s *Store) InspectTranscriptWithOpts(ctx context.Context, opts InspectTranscriptOpts) (map[string]any, error) {
	view := strings.ToLower(strings.TrimSpace(opts.View))
	if view == "" {
		view = "summary"
	}
	sess, err := s.GetSession(ctx, opts.SessionURI)
	if err != nil {
		return nil, err
	}
	// Summaries need ordered snippets and file references, never the raw
	// location, turn IDs, or full event metadata.
	var events []TranscriptEvent
	if view == "summary" {
		if !s.normalizedTranscripts {
			err = s.db.NewSelect().Model(&events).Column("role", "kind", "text_snippet", "files_touched").
				Where("session_uri = ?", sess.SessionURI).Order("seq ASC", "id ASC").Scan(ctx)
		} else {
			events, err = s.listSummaryTranscriptEventsNormalized(ctx, sess.SessionURI)
		}
	} else {
		events, err = s.ListTranscriptEvents(ctx, sess.SessionURI)
	}
	if err != nil {
		return nil, err
	}
	return s.InspectTranscriptEvents(ctx, sess, events, opts)
}

// listSummaryTranscriptEventsNormalized loads only metadata columns (without snippet_blob)
// for all events of a session and lazily decodes ONLY the first non-empty user message and
// last non-empty assistant message actually displayed in the summary view.
func (s *Store) listSummaryTranscriptEventsNormalized(ctx context.Context, sessionURI string) ([]TranscriptEvent, error) {
	refID, ok, err := lookupSessionRefID(ctx, s.sqldb, sessionURI)
	if err != nil || !ok {
		return []TranscriptEvent{}, err
	}
	rows, err := s.sqldb.QueryContext(ctx, `
		SELECT id, role, kind, COALESCE(files_touched, ''), snippet_codec,
		       CASE WHEN snippet_codec = 0 THEN COALESCE(text_snippet, '') ELSE '' END
		FROM transcript_events
		WHERE session_ref_id = ?
		ORDER BY seq ASC, id ASC
	`, refID)
	if err != nil {
		return nil, err
	}
	type metaRow struct {
		ev    TranscriptEvent
		codec int
	}
	var items []metaRow
	for rows.Next() {
		var m metaRow
		if scanErr := rows.Scan(&m.ev.ID, &m.ev.Role, &m.ev.Kind, &m.ev.FilesTouched, &m.codec, &m.ev.TextSnippet); scanErr != nil {
			_ = rows.Close()
			return nil, scanErr
		}
		items = append(items, m)
	}
	if rErr := rows.Err(); rErr != nil {
		_ = rows.Close()
		return nil, rErr
	}
	_ = rows.Close()

	decodeByID := func(id int64) (string, error) {
		var codec int
		var plain string
		var blob []byte
		if err := s.sqldb.QueryRowContext(
			ctx,
			`SELECT snippet_codec, COALESCE(text_snippet, ''), snippet_blob FROM transcript_events WHERE id = ?`,
			id,
		).Scan(&codec, &plain, &blob); err != nil {
			return "", err
		}
		return decodeSnippet(codec, plain, blob)
	}

	// Lazily decode only the first non-empty user event if compressed.
	for i := range items {
		if items[i].ev.Role != "user" {
			continue
		}
		if items[i].codec != SnippetCodecPlain {
			decoded, decErr := decodeByID(items[i].ev.ID)
			if decErr != nil {
				return nil, fmt.Errorf("decode summary firstUser event %d: %w", items[i].ev.ID, decErr)
			}
			items[i].ev.TextSnippet = decoded
			items[i].codec = SnippetCodecPlain
		}
		if strings.TrimSpace(items[i].ev.TextSnippet) != "" {
			break
		}
	}

	// Lazily decode only the last non-empty assistant event if compressed.
	for i := len(items) - 1; i >= 0; i-- {
		if items[i].ev.Role != "assistant" {
			continue
		}
		if items[i].codec != SnippetCodecPlain {
			decoded, decErr := decodeByID(items[i].ev.ID)
			if decErr != nil {
				return nil, fmt.Errorf("decode summary lastAssistant event %d: %w", items[i].ev.ID, decErr)
			}
			items[i].ev.TextSnippet = decoded
			items[i].codec = SnippetCodecPlain
		}
		if strings.TrimSpace(items[i].ev.TextSnippet) != "" {
			break
		}
	}

	events := make([]TranscriptEvent, len(items))
	for i := range items {
		events[i] = items[i].ev
	}
	return events, nil
}

// InspectTranscriptEvents renders an inspection view (summary|outline|slice|files|media)
// from an explicit slice of TranscriptEvent values (e.g. loaded directly from disk JSONL
// for archived sessions whose SQLite transcript_events were pruned).
func (s *Store) InspectTranscriptEvents(ctx context.Context, sess *Session, events []TranscriptEvent, opts InspectTranscriptOpts) (map[string]any, error) {
	view := strings.ToLower(strings.TrimSpace(opts.View))
	if view == "" {
		view = "summary"
	}
	switch view {
	case "summary":
		return s.inspectSummaryView(ctx, sess, events, opts.MaxChars), nil

	case "files":
		return inspectFilesView(sess, events, opts.Offset, opts.Limit, opts.MaxChars), nil

	case "outline":
		return inspectOutlineView(sess, events, opts.TurnStart, opts.TurnEnd, opts.Offset, opts.Limit, opts.MaxChars), nil

	case "slice":
		return inspectSliceView(sess, events, opts.TurnStart, opts.TurnEnd, opts.MaxChars, opts.Raw), nil

	case "media":
		return inspectMediaView(ctx, sess, events, opts.Offset, opts.Limit), nil

	default:
		return nil, fmt.Errorf("unsupported inspect view %q (expected summary|outline|slice|files|media)", view)
	}
}

func collectTouchedFiles(events []TranscriptEvent) []string {
	fileSet := map[string]struct{}{}
	for _, ev := range events {
		if ev.FilesTouched != "" && ev.FilesTouched != "[]" {
			var fs []string
			if json.Unmarshal([]byte(ev.FilesTouched), &fs) == nil {
				for _, f := range fs {
					if f != "" {
						fileSet[f] = struct{}{}
					}
				}
			}
		}
	}
	files := make([]string, 0, len(fileSet))
	for f := range fileSet {
		files = append(files, f)
	}
	sort.Strings(files)
	return files
}

func (s *Store) inspectSummaryView(ctx context.Context, sess *Session, events []TranscriptEvent, maxChars int) map[string]any {
	if maxChars <= 0 {
		maxChars = 2400
	}
	toolCalls := 0
	errCount := 0
	var firstUser, lastAssistant string
	for _, ev := range events {
		if ev.Kind == "tool_call" {
			toolCalls++
		}
		if ev.Kind == "error" {
			errCount++
		}
		if ev.Role == "user" && firstUser == "" && strings.TrimSpace(ev.TextSnippet) != "" {
			firstUser = singleLineTruncate(ev.TextSnippet, 240)
		}
		if ev.Role == "assistant" && strings.TrimSpace(ev.TextSnippet) != "" {
			lastAssistant = ev.TextSnippet
		}
	}

	lastAssistant = singleLineTruncate(lastAssistant, 360)
	allFiles := collectTouchedFiles(events)
	const maxFilesSample = 8
	filesSample := allFiles
	remainingFiles := 0
	if len(filesSample) > maxFilesSample {
		remainingFiles = len(filesSample) - maxFilesSample
		filesSample = filesSample[:maxFilesSample]
	}

	allMedia := DiscoverSessionMedia(ctx, sess, events)
	const maxMediaSample = 5
	mediaSample := allMedia
	if len(mediaSample) > maxMediaSample {
		mediaSample = mediaSample[:maxMediaSample]
	}

	summary := SummarizeSession(*sess)
	// Preserve the 100-message preview cap without loading any message bodies.
	_ = s.db.NewRaw("SELECT count(*) FROM (SELECT 1 FROM messages WHERE to_uri = ? AND acked_at IS NULL LIMIT 100)", sess.SessionURI).Scan(ctx, &summary.UnreadInbox)

	// Enforce maxChars strictly on the resulting summary payload.
	build := func() map[string]any {
		return map[string]any{
			"view":           "summary",
			"session":        summary,
			"eventCount":     len(events),
			"toolCalls":      toolCalls,
			"errors":         errCount,
			"totalFiles":     len(allFiles),
			"filesSample":    filesSample,
			"remainingFiles": remainingFiles,
			"mediaCount":     len(allMedia),
			"mediaSample":    mediaSample,
			"firstUser":      firstUser,
			"lastAssistant":  lastAssistant,
		}
	}

	res := build()
	if b, err := json.Marshal(res); err == nil && len(b) > maxChars {
		// Progressively trim long fields to fit within maxChars.
		if len(lastAssistant) > 160 {
			lastAssistant = singleLineTruncate(lastAssistant, 160)
		}
		if len(firstUser) > 120 {
			firstUser = singleLineTruncate(firstUser, 120)
		}
		if len(summary.Preview) > 80 {
			summary.Preview = singleLineTruncate(summary.Preview, 80)
		}
		res = build()
		if b2, err2 := json.Marshal(res); err2 == nil && len(b2) > maxChars {
			for len(filesSample) > 2 {
				filesSample = filesSample[:len(filesSample)-1]
				remainingFiles = len(allFiles) - len(filesSample)
				res = build()
				if b3, err3 := json.Marshal(res); err3 == nil && len(b3) <= maxChars {
					break
				}
			}
		}
		if b2, err2 := json.Marshal(res); err2 == nil && len(b2) > maxChars {
			for len(mediaSample) > 0 {
				mediaSample = mediaSample[:len(mediaSample)-1]
				res = build()
				if b3, err3 := json.Marshal(res); err3 == nil && len(b3) <= maxChars {
					break
				}
			}
		}
	}
	return res
}

func inspectFilesView(sess *Session, events []TranscriptEvent, offset, limit, maxChars int) map[string]any {
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	if maxChars <= 0 {
		maxChars = 12000
	}
	allFiles := collectTouchedFiles(events)
	total := len(allFiles)
	if offset > total {
		offset = total
	}
	end := offset + limit
	if end > total {
		end = total
	}
	page := make([]string, 0, end-offset)
	used := 128
	for i := offset; i < end; i++ {
		if used+len(allFiles[i])+8 > maxChars && len(page) > 0 {
			break
		}
		page = append(page, allFiles[i])
		used += len(allFiles[i]) + 8
	}
	nextOffset := offset + len(page)
	hasMore := nextOffset < total
	out := map[string]any{
		"view":       "files",
		"sessionUri": sess.SessionURI,
		"totalFiles": total,
		"offset":     offset,
		"files":      page,
		"hasMore":    hasMore,
	}
	if hasMore {
		out["nextOffset"] = nextOffset
	}
	return out
}

func inspectOutlineView(sess *Session, events []TranscriptEvent, turnStart, turnEnd, offset, limit, maxChars int) map[string]any {
	if limit <= 0 {
		limit = 40
	}
	if limit > 200 {
		limit = 200
	}
	if maxChars <= 0 {
		maxChars = 8000
	}
	if offset < 0 {
		offset = 0
	}

	var filtered []TranscriptEvent
	for _, ev := range events {
		if turnStart > 0 && ev.Seq < turnStart {
			continue
		}
		if turnEnd > 0 && ev.Seq > turnEnd {
			continue
		}
		filtered = append(filtered, ev)
	}
	total := len(filtered)
	if offset > total {
		offset = total
	}

	items := make([]map[string]any, 0, limit)
	used := 160
	consumed := 0
	for i := offset; i < total && len(items) < limit; i++ {
		ev := filtered[i]
		preview := singleLineTruncate(ev.TextSnippet, 140)
		est := len(preview) + len(ev.ToolName) + len(ev.TurnID) + 64
		if used+est > maxChars && len(items) > 0 {
			break
		}
		item := map[string]any{
			"seq":     ev.Seq,
			"role":    ev.Role,
			"kind":    ev.Kind,
			"preview": preview,
		}
		if ev.TurnID != "" {
			item["turnId"] = ev.TurnID
		}
		if ev.ToolName != "" {
			item["toolName"] = ev.ToolName
		}
		items = append(items, item)
		used += est
		consumed++
	}

	hasMore := offset+consumed < total
	out := map[string]any{
		"view":        "outline",
		"sessionUri":  sess.SessionURI,
		"totalEvents": len(events),
		"matched":     total,
		"items":       items,
		"hasMore":     hasMore,
	}
	if hasMore {
		out["nextOffset"] = offset + consumed
		out["nextTurnStart"] = filtered[offset+consumed].Seq
	}
	return out
}

func inspectSliceView(sess *Session, events []TranscriptEvent, turnStart, turnEnd, maxChars int, rawMode bool) map[string]any {
	if maxChars <= 0 {
		maxChars = 8000
	}
	var out []map[string]any
	budget := maxChars
	var nextTurnStart int
	hasMore := false

	for idx, ev := range events {
		if turnStart > 0 && ev.Seq < turnStart {
			continue
		}
		if turnEnd > 0 && ev.Seq > turnEnd {
			continue
		}
		if budget <= 0 {
			hasMore = true
			nextTurnStart = ev.Seq
			break
		}

		var content string
		if rawMode {
			content = readRawSlice(ev.RawFile, ev.RawOffset, ev.RawLen, budget)
			if content == "" {
				content = truncateStr(ev.TextSnippet, budget)
			}
		} else {
			raw := readRawSlice(ev.RawFile, ev.RawOffset, ev.RawLen, budget*4)
			if raw != "" {
				content = extractReadableJSONLContent(raw)
			}
			if content == "" {
				content = ev.TextSnippet
			}
			content = truncateStr(content, budget)
		}

		budget -= len(content)
		item := map[string]any{
			"seq":       ev.Seq,
			"turnId":    ev.TurnID,
			"role":      ev.Role,
			"kind":      ev.Kind,
			"toolName":  ev.ToolName,
			"rawFile":   ev.RawFile,
			"rawOffset": ev.RawOffset,
			"rawLen":    ev.RawLen,
			"content":   content,
		}
		out = append(out, item)

		if budget <= 0 {
			// Check if another matching event remains.
			for j := idx + 1; j < len(events); j++ {
				if turnEnd > 0 && events[j].Seq > turnEnd {
					break
				}
				hasMore = true
				nextTurnStart = events[j].Seq
				break
			}
			break
		}
	}
	if out == nil {
		out = []map[string]any{}
	}
	res := map[string]any{
		"view":        "slice",
		"sessionUri":  sess.SessionURI,
		"totalEvents": len(events),
		"events":      out,
		"hasMore":     hasMore,
	}
	if hasMore && nextTurnStart > 0 {
		res["nextTurnStart"] = nextTurnStart
	}
	return res
}

func inspectMediaView(ctx context.Context, sess *Session, events []TranscriptEvent, offset, limit int) map[string]any {
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	all := DiscoverSessionMedia(ctx, sess, events)
	total := len(all)
	if offset > total {
		offset = total
	}
	end := offset + limit
	if end > total {
		end = total
	}
	page := all[offset:end]
	if page == nil {
		page = []SessionMediaItem{}
	}
	hasMore := end < total
	out := map[string]any{
		"view":       "media",
		"sessionUri": sess.SessionURI,
		"totalMedia": total,
		"items":      page,
		"hasMore":    hasMore,
	}
	if hasMore {
		out["nextOffset"] = end
	}
	return out
}

// extractReadableJSONLContent extracts clean human-readable text from a raw JSONL event line
// across Antigravity, Codex, Claude Code, and OpenCode transcript schemas.
func extractReadableJSONLContent(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return raw
	}
	if t := extractTextFromAny(obj["content"]); t != "" {
		return t
	}
	if msg, ok := obj["message"].(map[string]any); ok {
		if t := extractTextFromAny(msg["content"]); t != "" {
			return t
		}
	}
	if payload, ok := obj["payload"].(map[string]any); ok {
		if t := extractTextFromAny(payload["content"]); t != "" {
			return t
		}
		if t := extractTextFromAny(payload["text"]); t != "" {
			return t
		}
		if t := extractTextFromAny(payload["message"]); t != "" {
			return t
		}
		if t := extractTextFromAny(payload["output"]); t != "" {
			return t
		}
	}
	if t := extractTextFromAny(obj["text"]); t != "" {
		return t
	}
	if t := extractTextFromAny(obj["output"]); t != "" {
		return t
	}
	return ""
}

func extractTextFromAny(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case []any:
		var parts []string
		for _, elem := range x {
			switch item := elem.(type) {
			case string:
				if s := strings.TrimSpace(item); s != "" {
					parts = append(parts, s)
				}
			case map[string]any:
				if s, ok := item["text"].(string); ok && strings.TrimSpace(s) != "" {
					parts = append(parts, strings.TrimSpace(s))
				} else if s, ok := item["content"].(string); ok && strings.TrimSpace(s) != "" {
					parts = append(parts, strings.TrimSpace(s))
				}
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}
