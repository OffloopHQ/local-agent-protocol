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

	// Managed .sock sessions update state.db directly via PeerHost.
	if sess.Ownership == "managed" || strings.TrimSpace(sess.SocketPath) != "" {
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
		syncClaude(ctx, st, opts, rep)
	case "opencode":
		syncOpenCode(ctx, st, opts, rep)
	case "gemini-cli", "gemini":
		syncGemini(ctx, st, opts, rep)
	}

	_ = EnsureSessionIndexed(ctx, st, sess.SessionURI)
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
	rolloutPath := stringFromMap(caps, "rolloutPath")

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
	if status != sess.Status || ownership != sess.Ownership || prevLifecycle != lifecycleState || prevSource != statusSource {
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

// refreshAntigravitySession reads the session's row from conversation_summaries.db and
// inspects its transcript.jsonl tail directly (O(1) 16 KiB seek) so lifecycle transitions
// are detected immediately even when SQLite signatures have not changed.
func refreshAntigravitySession(ctx context.Context, st *store.Store, sess *store.Session, rep *SyncReport) {
	// First run lightweight Antigravity sync (watermark-guarded, <5ms when unchanged).
	syncAntigravity(ctx, st, SyncOptions{MaxFilesPerDriver: 5}, rep)

	// Re-fetch in case syncAntigravity already transitioned status.
	fresh, err := st.GetSession(ctx, sess.SessionURI)
	if err == nil && fresh != nil {
		sess = fresh
	}

	caps := parseCapsMap(sess.CapabilitiesJSON)
	surface := stringFromMap(caps, "surface")
	transcriptPath := stringFromMap(caps, "transcriptPath")
	capsIsSubagent, _ := caps["isSubagent"].(bool)

	if transcriptPath != "" {
		if fi, err := os.Stat(transcriptPath); err == nil && !fi.IsDir() {
			syncAntigravityTranscriptFile(ctx, st, transcriptPath, sess.SessionURI, rep)
		}
	}

	convID := strings.TrimPrefix(sess.SessionURI, "lap://antigravity/")
	rowState, matchedRoot := lookupAntigravityRowForRefresh(ctx, surface, convID)
	rawStatus := rowState.rawStatus
	killed := rowState.killed
	notFullyIdle := rowState.notFullyIdle
	if rowState.found {
		if surface == "" {
			surface = matchedRoot.Surface
			if surface != "" {
				caps["surface"] = surface
			}
		}
		if transcriptPath == "" && matchedRoot.Dir != "" {
			transcriptPath = filepath.Join(matchedRoot.Dir, "brain", convID, ".system_generated", "logs", "transcript.jsonl")
		}
	} else {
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
	if status != sess.Status || ownership != sess.Ownership || prevLifecycle != lifecycleState || prevSource != statusSource {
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
		if transcriptPath != "" {
			if fi, err := os.Stat(transcriptPath); err == nil && !fi.IsDir() {
				syncAntigravityTranscriptFile(ctx, st, transcriptPath, sess.SessionURI, rep)
			}
		}
	}
}

func lookupAntigravityRowForRefresh(ctx context.Context, surface, convID string) (antigravityRowState, AntigravityRoot) {
	if convID == "" {
		return antigravityRowState{}, AntigravityRoot{}
	}
	roots := AntigravityRoots()
	// Check matching surface first, then fall back to remaining roots.
	ordered := make([]AntigravityRoot, 0, len(roots))
	for _, r := range roots {
		if surface != "" && strings.EqualFold(r.Surface, surface) {
			ordered = append(ordered, r)
		}
	}
	for _, r := range roots {
		if surface == "" || !strings.EqualFold(r.Surface, surface) {
			ordered = append(ordered, r)
		}
	}

	for _, root := range ordered {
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
		parentMap := loadAntigravityParents(ctx, db)
		rowState := queryAntigravityRowState(ctx, db, colSet, parentMap, convID)
		_ = db.Close()
		if rowState.found {
			return rowState, root
		}
	}
	return antigravityRowState{}, AntigravityRoot{}
}
