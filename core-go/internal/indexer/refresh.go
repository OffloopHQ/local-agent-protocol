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
		refreshClaudeSession(ctx, st, sess, opts, rep)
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

// refreshClaudeSession performs a targeted refresh for Claude Code and Claude Cowork sessions:
// runs lightweight Claude sync, self-heals missing transcriptPath across both Code & Cowork roots,
// incrementally syncs the session's JSONL transcript (and sibling subagent JSONLs for parent sessions),
// and reconciles live descriptor / JSONL tail status.
func refreshClaudeSession(ctx context.Context, st *store.Store, sess *store.Session, opts SyncOptions, rep *SyncReport) {
	syncClaude(ctx, st, opts, rep)
	if fresh, err := st.GetSession(ctx, sess.SessionURI); err == nil && fresh != nil {
		sess = fresh
	}
	drv := sess.Driver
	if drv == "claude" {
		drv = "claude-code"
	}
	uriPrefix := "lap://" + drv + "/"
	caps := parseCapsMap(sess.CapabilitiesJSON)
	transcriptPath := stringFromMap(caps, "transcriptPath")
	if transcriptPath != "" {
		if fi, err := os.Stat(transcriptPath); err != nil || fi.IsDir() {
			transcriptPath = ""
		}
	}
	if transcriptPath == "" {
		if resolved := ResolveClaudeTranscriptPath(drv, sess.SessionURI); resolved != "" {
			transcriptPath = resolved
			caps["transcriptPath"] = resolved
			sess.CapabilitiesJSON = marshalCapsMap(caps)
			_ = st.UpsertSession(ctx, sess)
		}
	}
	subSep := string(filepath.Separator) + "subagents" + string(filepath.Separator)
	isSubagentPath := strings.Contains(transcriptPath, subSep)
	if transcriptPath != "" {
		// Self-heal pre-v0.1.7 polluted parent sessions whose transcript_events contained /subagents/ rows.
		if !isSubagentPath {
			_ = st.PurgeSessionTranscriptEventsByRawSubstr(ctx, sess.SessionURI, subSep)
		}
		syncClaudeJSONLFile(ctx, st, transcriptPath, drv, uriPrefix, rep)
	}

	// If this is a parent session with a sibling `<sessionId>/subagents/` directory, refresh its
	// child subagent JSONLs so ListActiveChildSessions reflects live nested subagents immediately.
	if transcriptPath != "" && !isSubagentPath {
		sid := strings.TrimSuffix(filepath.Base(transcriptPath), filepath.Ext(transcriptPath))
		subDir := filepath.Join(filepath.Dir(transcriptPath), sid, "subagents")
		if fi, err := os.Stat(subDir); err == nil && fi.IsDir() {
			subFiles := walkFilesWithMtime(subDir, ".jsonl", nil)
			for _, sf := range subFiles {
				if ctx.Err() != nil {
					break
				}
				syncClaudeJSONLFile(ctx, st, sf.path, drv, uriPrefix, rep)
			}
		}
	}

	// Re-apply authoritative live descriptor + JSONL tail state on the session row.
	if fresh, err := st.GetSession(ctx, sess.SessionURI); err == nil && fresh != nil {
		sess = fresh
		if sess.Ownership == "attached" && sess.PID > 0 && store.IsPIDAlive(sess.PID) && transcriptPath != "" {
			caps = parseCapsMap(sess.CapabilitiesJSON)
			status, lifecycleState, statusSource := resolveClaudeLiveStatus(sess.Status, transcriptPath)
			if status != sess.Status || stringFromMap(caps, "lifecycleState") != lifecycleState || stringFromMap(caps, "statusSource") != statusSource {
				sess.Status = status
				caps["lifecycleState"] = lifecycleState
				caps["statusSource"] = statusSource
				sess.CapabilitiesJSON = marshalCapsMap(caps)
				sess.UpdatedAt = time.Now().UnixMilli()
				_ = st.UpsertSession(ctx, sess)
			}
		}
	}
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
