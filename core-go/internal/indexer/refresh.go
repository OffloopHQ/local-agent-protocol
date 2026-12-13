package indexer

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// RefreshSession updates a single session's live status and latest transcript events.
// For managed PeerHost sessions (.sock), it reads directly from state.db; for external
// observed/attached sessions (Antigravity, Codex, Claude, OpenCode, Gemini), it performs
// a targeted single-driver refresh so `agent_wait` and `agents wait` detect completion promptly.
func RefreshSession(ctx context.Context, st *store.Store, uriOrID string) (*store.Session, error) {
	sess, err := st.GetSession(ctx, uriOrID)
	if err != nil {
		// One quick sync pass in case the session was just created externally.
		_, _ = SyncAll(ctx, st, SyncOptions{MaxFilesPerDriver: 5})
		sess, err = st.GetSession(ctx, uriOrID)
		if err != nil {
			return nil, err
		}
	}

	// Managed .sock sessions update state.db directly via PeerHost,
	// but if bound to (or eligible for) a native transcript, reconcile binding & run incremental sync.
	if sess.Ownership == "managed" || strings.TrimSpace(sess.SocketPath) != "" {
		ReconcileManagedAntigravityBinding(ctx, st, sess)
		caps := parseCapsMap(sess.CapabilitiesJSON)
		if stringFromMap(caps, "nativeConversationId", "nativeThreadId", "nativeSessionId", "nativeSessionUri", "transcriptPath", "rolloutPath") != "" {
			_ = EnsureSessionIndexed(ctx, st, sess.SessionURI)
			if updated, getErr := st.GetSession(ctx, sess.SessionURI); getErr == nil && updated != nil {
				return updated, nil
			}
		}
		return sess, nil
	}

	rep := &SyncReport{}
	opts := SyncOptions{MaxFilesPerDriver: 5}
	drv := strings.ToLower(strings.TrimSpace(sess.Driver))

	switch drv {
	case "antigravity", "agy":
		refreshAntigravitySession(ctx, st, sess, rep)
	case "codex":
		refreshCodexSession(ctx, st, sess, rep)
	case "claude-code", "claude", "claude-cowork":
		return refreshClaudeSession(ctx, st, sess)
	case "opencode":
		syncOpenCode(ctx, st, opts, rep)
	case "gemini-cli", "gemini":
		syncGemini(ctx, st, opts, rep)
	case "grok-bot":
		syncGrokBot(ctx, st, opts, rep)
	}

	if drv != "antigravity" && drv != "agy" {
		_ = EnsureSessionIndexed(ctx, st, sess.SessionURI)
	}
	updated, err := st.GetSession(ctx, sess.SessionURI)
	if err != nil {
		return sess, nil
	}
	return updated, nil
}

// SessionEnded reports whether a session's owning process has authoritatively exited: a managed
// PeerHost that stopped or crashed, a Claude Code process whose PID exited, or a Codex thread whose
// writer lock is released and that no Codex process has loaded. Other drivers also record idle work
// as stopped, so a stopped row alone never counts as ended. It reads no transcripts.
func SessionEnded(sess *store.Session) bool {
	if sess == nil || sess.Status != "stopped" && sess.Status != "crashed" {
		return false
	}
	if sess.Ownership == "managed" || sess.Ownership == "hosted" {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(sess.Driver)) {
	case "codex":
		codexHome := CodexHome()
		threadID := strings.TrimPrefix(sess.SessionURI, "lap://codex/")
		if held, known := isCodexWriterLockHeld(codexHome, threadID); held || !known {
			return false
		}
		_, loaded := loadCodexLoadedThreads(codexHome)[threadID]
		return !loaded
	case "claude-code", "claude", "claude-cowork":
		return stringFromMap(parseCapsMap(sess.CapabilitiesJSON), "statusSource") == "claude_pid_exited"
	}
	return false
}

// refreshCodexSession performs an O(1) single-session refresh for Codex using
// the OS-kernel writer lock, loaded-threads.json, rollout tail, and incremental JSONL sync.
func refreshCodexSession(ctx context.Context, st *store.Store, sess *store.Session, rep *SyncReport) {
	codexHome := CodexHome()
	threadID := strings.TrimPrefix(sess.SessionURI, "lap://codex/")
	caps := parseCapsMap(sess.CapabilitiesJSON)
	rolloutPath := stringFromMap(caps, "rolloutPath", "transcriptPath")
	capsHealed := false
	if rolloutPath == "" {
		if resolved := ResolveCodexRolloutPath(threadID); resolved != "" {
			rolloutPath = resolved
			caps["rolloutPath"] = resolved
			capsHealed = true
		}
	}

	if rolloutPath != "" {
		if fi, err := os.Stat(rolloutPath); err == nil && !fi.IsDir() {
			syncCodexJSONLFile(ctx, st, rolloutPath, rep)
		}
	}

	writerLocks := map[string]struct{}{}
	if held, _ := isCodexWriterLockHeld(codexHome, threadID); held {
		writerLocks[threadID] = struct{}{}
	}
	loaded := loadCodexLoadedThreads(codexHome)

	status, ownership, lifecycleState, statusSource := resolveCodexLiveState(threadID, rolloutPath, writerLocks, loaded)
	if status == "stopped" && sess.Status != "stopped" {
		statusSource = "codex_lock_released"
	}

	prevLifecycle := stringFromMap(caps, "lifecycleState")
	prevSource := stringFromMap(caps, "statusSource")
	if capsHealed || status != sess.Status || ownership != sess.Ownership || prevLifecycle != lifecycleState || prevSource != statusSource {
		caps["lifecycleState"] = lifecycleState
		caps["statusSource"] = statusSource
		sess.Status = status
		if sess.Ownership != "managed" && sess.SocketPath == "" {
			sess.Ownership = ownership
		}
		sess.CapabilitiesJSON = marshalCapsMap(caps)
		sess.UpdatedAt = time.Now().UnixMilli()
		_ = st.UpsertSession(ctx, sess)
		// Re-sync rollout incrementally after a lifecycle transition so the terminal
		// message that triggered idle/stopped is guaranteed to be indexed.
		if rolloutPath != "" {
			if fi, err := os.Stat(rolloutPath); err == nil && !fi.IsDir() {
				syncCodexJSONLFile(ctx, st, rolloutPath, rep)
			}
		}
	}
}

// Refresh the selected Claude transcript and its own child agents. The
// targeted indexer owns descriptor refresh and path repair for Code and
// Cowork. A subscription must not run driver-wide discovery for a known URI.
func refreshClaudeSession(ctx context.Context, st *store.Store, sess *store.Session) (*store.Session, error) {
	var batch SessionReadBatch
	if err := batch.ensureSessionIndexed(ctx, st, sess); err != nil {
		return nil, err
	}
	sess, err := st.GetSession(ctx, sess.SessionURI)
	if err != nil {
		return nil, err
	}
	caps := parseCapsMap(sess.CapabilitiesJSON)
	transcriptPath := stringFromMap(caps, "transcriptPath")
	if transcriptPath == "" {
		return sess, nil
	}
	if fi, err := os.Stat(transcriptPath); err != nil || fi.IsDir() {
		// A deleted transcript leaves the existing indexed history available.
		return sess, nil
	}
	subSep := string(filepath.Separator) + "subagents" + string(filepath.Separator)
	if strings.Contains(transcriptPath, subSep) {
		return sess, nil
	}
	// Remove legacy parent contamination even if a subagent file disappeared.
	if err := st.PurgeSessionTranscriptEventsByRawSubstr(ctx, sess.SessionURI, subSep); err != nil {
		return nil, err
	}
	sid := strings.TrimSuffix(filepath.Base(transcriptPath), filepath.Ext(transcriptPath))
	subDir := filepath.Join(filepath.Dir(transcriptPath), sid, "subagents")
	if fi, err := os.Stat(subDir); err == nil && fi.IsDir() {
		drv := sess.Driver
		if drv == "claude" {
			drv = "claude-code"
		}
		rep := &SyncReport{}
		for _, sf := range walkFilesWithMtime(subDir, ".jsonl", nil) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			syncClaudeJSONLFile(ctx, st, sf.path, drv, "lap://"+drv+"/", rep)
		}
		if len(rep.Warnings) > 0 {
			return nil, fmt.Errorf("failed to refresh Claude subagent transcripts")
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Attached sessions can predate descriptor publication. Their own tail
	// can still signal a new state while the process remains live.
	if sess.Ownership == "attached" && sess.PID > 0 && store.IsPIDAlive(sess.PID) {
		status, lifecycleState, statusSource := resolveClaudeLiveStatus(sess.Status, transcriptPath)
		if status != sess.Status || stringFromMap(caps, "lifecycleState") != lifecycleState || stringFromMap(caps, "statusSource") != statusSource {
			sess.Status = status
			caps["lifecycleState"] = lifecycleState
			caps["statusSource"] = statusSource
			sess.CapabilitiesJSON = marshalCapsMap(caps)
			sess.UpdatedAt = time.Now().UnixMilli()
			if err := st.UpsertSession(ctx, sess); err != nil {
				return nil, err
			}
		}
	}
	return sess, nil
}

// refreshAntigravitySession performs an O(1) single-session refresh for Antigravity:
// inspects its transcript.jsonl incrementally, looks up its single row in conversation_summaries.db,
// and refreshes only direct child subagents when the session is actively running.
func refreshAntigravitySession(ctx context.Context, st *store.Store, sess *store.Session, rep *SyncReport) {
	caps := parseCapsMap(sess.CapabilitiesJSON)
	surface := stringFromMap(caps, "surface")
	transcriptPath := stringFromMap(caps, "transcriptPath")
	capsIsSubagent, _ := caps["isSubagent"].(bool)
	convID := extractAntigravityConvID(sess.SessionURI)

	capsHealed := false
	if _, ok := antigravityTranscriptFileInfo(transcriptPath); !ok {
		if resolvedPath, resolvedSurface := ResolveAntigravityTranscriptPath(convID); resolvedPath != "" {
			if resolvedPath != transcriptPath {
				transcriptPath = resolvedPath
				caps["transcriptPath"] = resolvedPath
				capsHealed = true
			}
			if resolvedSurface != "" && !strings.EqualFold(surface, resolvedSurface) {
				surface = resolvedSurface
				caps["surface"] = resolvedSurface
				capsHealed = true
			}
		}
	}

	if _, ok := antigravityTranscriptFileInfo(transcriptPath); ok {
		syncAntigravityTranscriptFile(ctx, st, transcriptPath, sess.SessionURI, rep)
	}

	rowState, matchedRoot := lookupAntigravityRowForRefresh(ctx, surface, convID)
	rawStatus := rowState.rawStatus
	killed := rowState.killed
	notFullyIdle := rowState.notFullyIdle
	if rowState.found {
		if matchedRoot.Dir != "" {
			matchedPath := antigravityTranscriptPath(matchedRoot, convID)
			_, hasMatchedTranscript := antigravityTranscriptFileInfo(matchedPath)
			_, hasCurTranscript := antigravityTranscriptFileInfo(transcriptPath)
			if !hasCurTranscript && hasMatchedTranscript {
				transcriptPath = matchedPath
				caps["transcriptPath"] = matchedPath
				capsHealed = true
			} else if transcriptPath == "" {
				transcriptPath = matchedPath
				caps["transcriptPath"] = matchedPath
				capsHealed = true
			}
			if matchedRoot.Surface != "" && (surface == "" || (hasMatchedTranscript && !strings.EqualFold(surface, matchedRoot.Surface))) {
				surface = matchedRoot.Surface
				caps["surface"] = surface
				capsHealed = true
			}
		} else if surface == "" && matchedRoot.Surface != "" {
			surface = matchedRoot.Surface
			caps["surface"] = surface
			capsHealed = true
		}
	} else {
		if capsHealed {
			sess.CapabilitiesJSON = marshalCapsMap(caps)
			_ = st.UpsertSession(ctx, sess)
		}
		// No conversation_summaries.db row available (e.g., brain-only or test-seeded session):
		// still inspect transcript.jsonl tail when currently active so completion is detected.
		if (sess.Status != "running" && sess.Status != "starting") || transcriptPath == "" {
			return
		}
		rawStatus = "CASCADE_RUN_STATUS_RUNNING"
		notFullyIdle = true
	}

	isSubagent := rowState.parentID != "" || capsIsSubagent
	status, ownership, lifecycleState, statusSource := resolveAntigravityLifecycle(
		surface,
		rawStatus,
		killed,
		notFullyIdle,
		isSubagent,
		transcriptPath,
	)

	prevLifecycle := stringFromMap(caps, "lifecycleState")
	prevSource := stringFromMap(caps, "statusSource")
	if capsHealed || status != sess.Status || ownership != sess.Ownership || prevLifecycle != lifecycleState || prevSource != statusSource {
		caps["lifecycleState"] = lifecycleState
		caps["statusSource"] = statusSource
		if isSubagent {
			caps["isSubagent"] = true
			if rowState.parentID != "" {
				caps["parentUri"] = "lap://antigravity/" + rowState.parentID
			}
		}
		sess.Status = status
		if sess.Ownership != "managed" && sess.SocketPath == "" {
			sess.Ownership = ownership
		}
		sess.CapabilitiesJSON = marshalCapsMap(caps)
		sess.UpdatedAt = time.Now().UnixMilli()
		_ = st.UpsertSession(ctx, sess)
		// Re-sync transcript incrementally after a lifecycle transition so the terminal
		// assistant reply that triggered idle/stopped is guaranteed to be in transcript_events.
		if _, ok := antigravityTranscriptFileInfo(transcriptPath); ok {
			syncAntigravityTranscriptFile(ctx, st, transcriptPath, sess.SessionURI, rep)
		}
	}
	if rowState.found && matchedRoot.Dir != "" && (sess.Status == "running" || sess.Status == "starting") {
		refreshAntigravityDirectChildren(ctx, st, matchedRoot, convID, rep)
	}
}

type antigravityRefreshCandidate struct {
	row                 antigravityRowState
	root                AntigravityRoot
	hasTranscriptOnDisk bool
	isCLIMatch          bool
	isActive            bool
	matchesHintSurface  bool
}

func betterAntigravityRefreshCandidate(a, b antigravityRefreshCandidate) bool {
	if a.hasTranscriptOnDisk != b.hasTranscriptOnDisk {
		return a.hasTranscriptOnDisk
	}
	if a.isCLIMatch != b.isCLIMatch {
		return a.isCLIMatch
	}
	if a.isActive != b.isActive {
		return a.isActive
	}
	if a.row.updatedAt != b.row.updatedAt {
		return a.row.updatedAt > b.row.updatedAt
	}
	if a.matchesHintSurface != b.matchesHintSurface {
		return a.matchesHintSurface
	}
	return false
}

func lookupAntigravityRowForRefresh(ctx context.Context, surface, convID string) (antigravityRowState, AntigravityRoot) {
	if convID == "" {
		return antigravityRowState{}, AntigravityRoot{}
	}
	var best antigravityRefreshCandidate
	hasBest := false

	for _, root := range AntigravityRoots() {
		dbPath := filepath.Join(root.Dir, "conversation_summaries.db")
		if _, err := os.Stat(dbPath); err != nil {
			continue
		}
		dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(1500)", dbPath)
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			continue
		}
		colSet, err := sqliteTableColumns(ctx, db, "conversation_summaries")
		if err != nil || !colSet["conversation_id"] {
			_ = db.Close()
			continue
		}
		var parentMap map[string]string
		if pid := lookupAntigravityParent(ctx, db, convID); pid != "" {
			parentMap = map[string]string{convID: pid}
		}
		rowState := queryAntigravityRowState(ctx, db, colSet, parentMap, convID)
		_ = db.Close()
		if !rowState.found {
			continue
		}
		_, hasTranscript := antigravityTranscriptFileInfo(antigravityTranscriptPath(root, convID))
		cand := antigravityRefreshCandidate{
			row:                 rowState,
			root:                root,
			hasTranscriptOnDisk: hasTranscript,
			isCLIMatch:          isAntigravityCLISource(rowState.source) && strings.EqualFold(root.Surface, "cli"),
			isActive:            !rowState.killed && (rowState.notFullyIdle || strings.Contains(strings.ToUpper(rowState.rawStatus), "RUNNING")),
			matchesHintSurface:  surface != "" && strings.EqualFold(root.Surface, surface),
		}
		if !hasBest || betterAntigravityRefreshCandidate(cand, best) {
			best = cand
			hasBest = true
		}
	}
	if !hasBest {
		return antigravityRowState{}, AntigravityRoot{}
	}
	return best.row, best.root
}
