package indexer

import (
	"context"
	"encoding/json"
	"strings"
	"time"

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
		syncCodex(ctx, st, opts, rep)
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

// refreshAntigravitySession inspects the session's transcript.jsonl tail directly (O(1) 16 KiB seek)
// so running -> idle transitions are detected immediately even before SQLite WAL checkpoints.
func refreshAntigravitySession(ctx context.Context, st *store.Store, sess *store.Session, rep *SyncReport) {
	var caps struct {
		Surface        string `json:"surface"`
		TranscriptPath string `json:"transcriptPath"`
	}
	if sess.CapabilitiesJSON != "" && sess.CapabilitiesJSON != "{}" {
		_ = json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps)
	}

	// First run lightweight Antigravity sync (watermark-guarded, <5ms when unchanged).
	syncAntigravity(ctx, st, SyncOptions{MaxFilesPerDriver: 5}, rep)

	// Re-fetch in case SQLite already transitioned status.
	fresh, err := st.GetSession(ctx, sess.SessionURI)
	if err == nil && fresh != nil {
		sess = fresh
		if sess.CapabilitiesJSON != "" && sess.CapabilitiesJSON != "{}" {
			_ = json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps)
		}
	}

	if caps.TranscriptPath != "" {
		syncAntigravityTranscriptFile(ctx, st, caps.TranscriptPath, sess.SessionURI, rep)
	}

	if sess.Status == "running" || sess.Status == "starting" {
		status, ownership := resolveAntigravityStatusAndOwnership(
			caps.Surface,
			"CASCADE_RUN_STATUS_RUNNING",
			false,
			true,
			sess.UpdatedAt,
			caps.TranscriptPath,
			time.Now().UnixMilli(),
		)
		if status != sess.Status || ownership != sess.Ownership {
			sess.Status = status
			if sess.Ownership != "managed" && sess.SocketPath == "" {
				sess.Ownership = ownership
			}
			sess.UpdatedAt = time.Now().UnixMilli()
			_ = st.UpsertSession(ctx, sess)
		}
	}
}
