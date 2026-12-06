package engine

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// TurnRecord captures a single observed turn's lifecycle state and output.
type TurnRecord struct {
	TurnSeq          int64  `json:"turnSeq"`
	TurnID           string `json:"turnId"`
	Status           string `json:"status"` // running | completed | failed | interrupted | crashed | blocked
	EndReason        string `json:"endReason,omitempty"`
	Output           string `json:"output,omitempty"`
	WorkPending      bool   `json:"workPending,omitempty"`
	KnownIdleWait    bool   `json:"knownIdleWait,omitempty"`
	StepCount        int    `json:"stepCount,omitempty"`
	MilestoneSummary string `json:"milestoneSummary,omitempty"`
	MilestoneFP      string `json:"milestoneFp,omitempty"`
	BlockerDetail    string `json:"blockerDetail,omitempty"`
	StartedAt        int64  `json:"startedAt,omitempty"`
	EndedAt          int64  `json:"endedAt,omitempty"`
}

// ObservationEvidence records the authoritative source and freshness of a turn probe.
type ObservationEvidence struct {
	Freshness        string   `json:"freshness"` // fresh | refresh_failed | source_missing | stale_cached
	ObservationMode  string   `json:"observationMode,omitempty"`
	SourceKind       string   `json:"sourceKind,omitempty"`
	SourcePath       string   `json:"sourcePath,omitempty"`
	RawOffset        int64    `json:"rawOffset,omitempty"`
	BgLogBytes       int64    `json:"bgLogBytes,omitempty"`
	TurnID           string   `json:"turnId,omitempty"`
	TurnSeq          int64    `json:"turnSeq,omitempty"`
	EndReason        string   `json:"endReason,omitempty"`
	WorkPending      bool     `json:"workPending,omitempty"`
	StepCount        int      `json:"stepCount,omitempty"`
	MilestoneSummary string   `json:"milestoneSummary,omitempty"`
	ActiveChildren   []string `json:"activeChildren,omitempty"`
	ObservedAtMs     int64    `json:"observedAtMs"`
	RefreshError     string   `json:"refreshError,omitempty"`
}

// TurnProbeSnapshot is the authoritative, freshness-verified snapshot of a session's turn state.
type TurnProbeSnapshot struct {
	Session                     *store.Session      `json:"session"`
	Freshness                   string              `json:"freshness"`
	ObservationMode             string              `json:"observationMode,omitempty"`
	RefreshError                string              `json:"refreshError,omitempty"`
	TurnState                   string              `json:"turnState"`
	ActiveTurnID                string              `json:"activeTurnId,omitempty"`
	LastCompletedTurnID         string              `json:"lastCompletedTurnId,omitempty"`
	LastTurnStatus              string              `json:"lastTurnStatus,omitempty"`
	EndReason                   string              `json:"endReason,omitempty"`
	WorkPending                 bool                `json:"workPending,omitempty"`
	KnownIdleWait               bool                `json:"knownIdleWait,omitempty"`
	MilestoneSummary            string              `json:"milestoneSummary,omitempty"`
	MilestoneFP                 string              `json:"milestoneFp,omitempty"`
	BlockerDetail               string              `json:"blockerDetail,omitempty"`
	ActiveChildren              []string            `json:"activeChildren,omitempty"`
	TurnSeq                     int64               `json:"turnSeq,omitempty"`
	Turns                       []TurnRecord        `json:"turns,omitempty"`
	LastTurnOutput              string              `json:"lastTurnOutput,omitempty"`
	Evidence                    ObservationEvidence `json:"evidence"`
	LastRecordedTurnEventSeq    int64               `json:"-"`
	LastRecordedSessionEventSeq int64               `json:"-"`
}

// ProbeSessionTurnState inspects the authoritative live source for uriOrID (PeerHost UDS for
// managed sessions, or raw transcript/rollout JSONL + child session state for external sessions)
// and returns a freshness-stamped TurnProbeSnapshot.
func ProbeSessionTurnState(ctx context.Context, st *store.Store, mgr *runtime.Manager, uriOrID string) (*TurnProbeSnapshot, error) {
	now := time.Now().UnixMilli()
	sess, err := st.GetSession(ctx, uriOrID)
	if err != nil {
		sess, err = indexer.RefreshSession(ctx, st, uriOrID)
		if err != nil {
			return nil, err
		}
	}

	snap := &TurnProbeSnapshot{
		Session:   sess,
		Freshness: "stale_cached",
		TurnState: "unknown",
		Evidence: ObservationEvidence{
			Freshness:    "stale_cached",
			ObservedAtMs: now,
		},
	}

	isManaged := sess.Ownership == "managed" || strings.TrimSpace(sess.SocketPath) != ""
	if isManaged {
		probeManagedSession(ctx, st, mgr, sess, snap, now)
	} else {
		probeExternalSession(ctx, st, sess, snap, now)
	}

	// Child subagent check applies across ALL drivers when probe is fresh.
	if snap.Freshness == "fresh" {
		if children, cErr := st.ListActiveChildSessions(ctx, snap.Session.SessionURI); cErr == nil && len(children) > 0 {
			childURIs := make([]string, 0, len(children))
			for _, c := range children {
				childURIs = append(childURIs, c.SessionURI)
			}
			snap.WorkPending = true
			snap.KnownIdleWait = true
			snap.ActiveChildren = childURIs
			if snap.EndReason == "" || snap.EndReason == "planner_turn_done" || snap.EndReason == "session_idle" || snap.EndReason == "claude_end_turn" || snap.EndReason == "codex_task_complete" {
				snap.EndReason = "awaiting_subagents"
			}
			if len(snap.Turns) > 0 {
				last := &snap.Turns[len(snap.Turns)-1]
				last.WorkPending = true
				last.KnownIdleWait = true
				if last.EndReason == "" || last.EndReason == "planner_turn_done" {
					last.EndReason = "awaiting_subagents"
				}
			}
		}
	}

	// Synchronize ObservationEvidence with snapshot fields.
	snap.Evidence.Freshness = snap.Freshness
	snap.Evidence.ObservationMode = snap.ObservationMode
	snap.Evidence.RefreshError = snap.RefreshError
	snap.Evidence.TurnSeq = snap.TurnSeq
	snap.Evidence.EndReason = snap.EndReason
	snap.Evidence.WorkPending = snap.WorkPending
	snap.Evidence.MilestoneSummary = snap.MilestoneSummary
	if len(snap.Turns) > 0 {
		last := snap.Turns[len(snap.Turns)-1]
		if snap.Evidence.StepCount == 0 {
			snap.Evidence.StepCount = last.StepCount
		}
		if snap.MilestoneSummary == "" && last.MilestoneSummary != "" {
			snap.MilestoneSummary = last.MilestoneSummary
			snap.Evidence.MilestoneSummary = last.MilestoneSummary
		}
		if snap.MilestoneFP == "" && last.MilestoneFP != "" {
			snap.MilestoneFP = last.MilestoneFP
		}
		if snap.BlockerDetail == "" && last.BlockerDetail != "" {
			snap.BlockerDetail = last.BlockerDetail
		}
	}
	snap.Evidence.ActiveChildren = snap.ActiveChildren
	snap.Evidence.ObservedAtMs = now
	if snap.ActiveTurnID != "" {
		snap.Evidence.TurnID = snap.ActiveTurnID
	} else {
		snap.Evidence.TurnID = snap.LastCompletedTurnID
	}

	// Record idempotent lifecycle event on fresh probes.
	if snap.Freshness == "fresh" {
		recordProbeLifecycleEvent(ctx, st, snap, now)
	}

	return snap, nil
}

func probeManagedSession(ctx context.Context, st *store.Store, mgr *runtime.Manager, sess *store.Session, snap *TurnProbeSnapshot, now int64) {
	sock := strings.TrimSpace(sess.SocketPath)
	if sock != "" {
		udsCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		raw, uErr := rpc.CallUnix(udsCtx, sock, "status.get", nil)
		cancel()
		if uErr == nil {
			var info runtime.PeerStatusInfo
			if jErr := json.Unmarshal(raw, &info); jErr == nil {
				snap.Freshness = "fresh"
				snap.ObservationMode = "native_push"
				snap.Evidence.SourceKind = "peer_uds"
				snap.Evidence.SourcePath = sock
				snap.WorkPending = info.QueuedTurnCount > 0
				snap.TurnSeq = info.TurnSeq
				snap.ActiveTurnID = info.ActiveTurnID
				snap.LastCompletedTurnID = info.LastTurnID
				snap.LastTurnStatus = info.LastTurnStatus
				snap.LastTurnOutput = truncateOutput(info.LastOutput, 2000)

				// Re-fetch session row to keep metadata current.
				if freshSess, gErr := st.GetSession(ctx, sess.SessionURI); gErr == nil && freshSess != nil {
					sess = freshSess
					snap.Session = sess
				}
				if info.Status != "" {
					sess.Status = info.Status
				}

				// Build Turns from transcript_events + live PeerStatusInfo.
				events, _ := st.ListTranscriptEvents(ctx, sess.SessionURI)
				turns := turnsFromTranscriptEvents(events, sess.Status)
				turns = reconcilePeerTurns(turns, info)
				snap.Turns = turns
				if snap.TurnSeq == 0 && len(turns) > 0 {
					snap.TurnSeq = turns[len(turns)-1].TurnSeq
				}
				if snap.LastTurnOutput == "" && len(turns) > 0 {
					for i := len(turns) - 1; i >= 0; i-- {
						if strings.TrimSpace(turns[i].Output) != "" {
							snap.LastTurnOutput = truncateOutput(turns[i].Output, 2000)
							break
						}
					}
				}

				switch {
				case info.Status == "stopped":
					snap.TurnState = "stopped"
					snap.EndReason = "session_stopped"
				case info.Status == "crashed":
					snap.TurnState = "crashed"
					snap.LastTurnStatus = "crashed"
					snap.EndReason = "process_crashed"
				case info.Status == "blocked":
					snap.TurnState = "blocked"
					if sess.BlockedKind != "" {
						snap.EndReason = sess.BlockedKind
					} else {
						snap.EndReason = "session_blocked"
					}
				case info.ActiveTurnID != "" || info.Status == "running" || info.Status == "starting":
					snap.TurnState = "running"
					snap.EndReason = "turn_running"
				case info.LastTurnStatus != "":
					snap.TurnState = info.LastTurnStatus
					snap.EndReason = endReasonForTurnStatus(info.LastTurnStatus, "peer_turn_done")
				default:
					snap.TurnState = "idle"
					snap.EndReason = "session_idle"
				}
				return
			}
			uErr = fmt.Errorf("decode peer status.get: %w", uErr)
		}

		// UDS failed: re-check store in case session cleanly stopped.
		if freshSess, gErr := st.GetSession(ctx, sess.SessionURI); gErr == nil && freshSess != nil {
			sess = freshSess
			snap.Session = sess
		}
		if sess.Status == "stopped" {
			snap.Freshness = "fresh"
			snap.ObservationMode = "polled_degraded"
			snap.Evidence.SourceKind = "store_managed"
			snap.Evidence.SourcePath = sock
			snap.TurnState = "stopped"
			snap.EndReason = "session_stopped"
			populateTurnsFromStore(ctx, st, mgr, sess, snap)
			return
		}
		if sess.Status == "crashed" || (sess.PID > 0 && !store.IsPIDAlive(sess.PID)) {
			sess.Status = "crashed"
			sess.UpdatedAt = now
			_ = st.UpsertSession(ctx, sess)
			snap.Session = sess
			snap.Freshness = "fresh"
			snap.ObservationMode = "polled_degraded"
			snap.Evidence.SourceKind = "peer_uds"
			snap.Evidence.SourcePath = sock
			snap.TurnState = "crashed"
			snap.LastTurnStatus = "crashed"
			snap.EndReason = "process_crashed"
			populateTurnsFromStore(ctx, st, mgr, sess, snap)
			if len(snap.Turns) > 0 {
				last := &snap.Turns[len(snap.Turns)-1]
				if last.Status == "running" {
					last.Status = "crashed"
					last.EndReason = "process_crashed"
				}
			}
			return
		}

		// Temporary UDS error while PID is alive: NEVER declare completion!
		snap.Freshness = "refresh_failed"
		snap.ObservationMode = "polled_degraded"
		snap.RefreshError = uErr.Error()
		snap.Evidence.SourceKind = "peer_uds"
		snap.Evidence.SourcePath = sock
		snap.TurnState = "unknown"
		return
	}

	// Managed session without a socket path (e.g. stopped or seeded in unit tests).
	snap.ObservationMode = "polled_degraded"
	if freshSess, gErr := st.GetSession(ctx, sess.SessionURI); gErr == nil && freshSess != nil {
		sess = freshSess
		snap.Session = sess
	}
	if (sess.Status == "running" || sess.Status == "starting") && sess.PID > 0 && !store.IsPIDAlive(sess.PID) {
		sess.Status = "crashed"
		sess.UpdatedAt = now
		_ = st.UpsertSession(ctx, sess)
		snap.Session = sess
		snap.Freshness = "fresh"
		snap.Evidence.SourceKind = "store_managed"
		snap.TurnState = "crashed"
		snap.LastTurnStatus = "crashed"
		snap.EndReason = "process_crashed"
		return
	}
	snap.Freshness = "fresh"
	snap.Evidence.SourceKind = "store_managed"
	populateTurnsFromStore(ctx, st, mgr, sess, snap)
	applyStatusToManagedSnap(sess, snap)
}

func reconcilePeerTurns(turns []TurnRecord, info runtime.PeerStatusInfo) []TurnRecord {
	if info.LastTurnID != "" && info.LastTurnStatus != "" {
		found := false
		for i := range turns {
			if turns[i].TurnID == info.LastTurnID {
				turns[i].Status = info.LastTurnStatus
				turns[i].EndReason = endReasonForTurnStatus(info.LastTurnStatus, "peer_turn_done")
				if strings.TrimSpace(info.LastOutput) != "" {
					turns[i].Output = truncateOutput(info.LastOutput, 2000)
				}
				found = true
				break
			}
		}
		if !found {
			seq := info.TurnSeq
			if info.ActiveTurnID != "" && info.ActiveTurnID != info.LastTurnID && seq > 1 {
				seq--
			}
			if seq <= 0 {
				seq = int64(len(turns) + 1)
			}
			turns = append(turns, TurnRecord{
				TurnSeq:   seq,
				TurnID:    info.LastTurnID,
				Status:    info.LastTurnStatus,
				EndReason: endReasonForTurnStatus(info.LastTurnStatus, "peer_turn_done"),
				Output:    truncateOutput(info.LastOutput, 2000),
			})
		}
	}
	if info.ActiveTurnID != "" {
		found := false
		for i := range turns {
			if turns[i].TurnID == info.ActiveTurnID {
				turns[i].Status = "running"
				found = true
				break
			}
		}
		if !found {
			seq := info.TurnSeq
			if seq <= 0 {
				seq = int64(len(turns) + 1)
			}
			turns = append(turns, TurnRecord{
				TurnSeq: seq,
				TurnID:  info.ActiveTurnID,
				Status:  "running",
			})
		}
	}
	return turns
}

func populateTurnsFromStore(ctx context.Context, st *store.Store, mgr *runtime.Manager, sess *store.Session, snap *TurnProbeSnapshot) {
	events, _ := st.ListTranscriptEvents(ctx, sess.SessionURI)
	if len(events) > 0 {
		snap.Turns = turnsFromTranscriptEvents(events, sess.Status)
		if len(snap.Turns) > 0 {
			last := snap.Turns[len(snap.Turns)-1]
			snap.TurnSeq = last.TurnSeq
			if last.Status == "running" {
				snap.ActiveTurnID = last.TurnID
			} else {
				snap.LastCompletedTurnID = last.TurnID
				snap.LastTurnStatus = last.Status
			}
			for i := len(snap.Turns) - 1; i >= 0; i-- {
				if strings.TrimSpace(snap.Turns[i].Output) != "" {
					snap.LastTurnOutput = truncateOutput(snap.Turns[i].Output, 2000)
					break
				}
			}
		}
	}
	if snap.LastTurnOutput == "" {
		snap.LastTurnOutput = LatestSessionOutput(ctx, st, mgr, sess.SessionURI)
	}
}

func applyStatusToManagedSnap(sess *store.Session, snap *TurnProbeSnapshot) {
	switch sess.Status {
	case "running", "starting":
		snap.TurnState = "running"
		snap.EndReason = "turn_running"
	case "stopped":
		snap.TurnState = "stopped"
		snap.EndReason = "session_stopped"
	case "crashed":
		snap.TurnState = "crashed"
		snap.LastTurnStatus = "crashed"
		snap.EndReason = "process_crashed"
	case "blocked":
		snap.TurnState = "blocked"
		if sess.BlockedKind != "" {
			snap.EndReason = sess.BlockedKind
		} else {
			snap.EndReason = "session_blocked"
		}
	case "idle":
		if snap.LastTurnStatus != "" {
			snap.TurnState = snap.LastTurnStatus
			snap.EndReason = endReasonForTurnStatus(snap.LastTurnStatus, "peer_turn_done")
		} else {
			snap.TurnState = "idle"
			snap.EndReason = "session_idle"
		}
	default:
		snap.TurnState = "unknown"
	}
}

func probeExternalSession(ctx context.Context, st *store.Store, sess *store.Session, snap *TurnProbeSnapshot, now int64) {
	snap.ObservationMode = "polled_degraded"
	// Keep state.db fresh via indexer.
	if refreshed, rErr := indexer.RefreshSession(ctx, st, sess.SessionURI); rErr == nil && refreshed != nil {
		sess = refreshed
		snap.Session = sess
	}

	rawPath := extractRawSourcePath(sess.CapabilitiesJSON)
	if rawPath == "" {
		// Check transcript_events for a recorded raw_file locator.
		if events, err := st.ListTranscriptEvents(ctx, sess.SessionURI); err == nil {
			for i := len(events) - 1; i >= 0; i-- {
				if p := strings.TrimSpace(events[i].RawFile); p != "" {
					rawPath = p
					break
				}
			}
		}
	}

	if rawPath != "" {
		snap.Evidence.SourcePath = rawPath
		f, err := os.Open(rawPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				snap.Freshness = "source_missing"
			} else {
				snap.Freshness = "refresh_failed"
			}
			snap.RefreshError = err.Error()
			snap.Evidence.SourceKind = driverSourceKind(sess.Driver)
			snap.TurnState = "unknown"
			return
		}
		defer f.Close()

		fi, statErr := f.Stat()
		if statErr != nil {
			snap.Freshness = "refresh_failed"
			snap.RefreshError = statErr.Error()
			snap.Evidence.SourceKind = driverSourceKind(sess.Driver)
			snap.TurnState = "unknown"
			return
		}
		if fi.IsDir() {
			snap.Freshness = "refresh_failed"
			snap.RefreshError = "transcript source path is a directory"
			snap.Evidence.SourceKind = driverSourceKind(sess.Driver)
			snap.TurnState = "unknown"
			return
		}

		turns, rawOffset, parseErr := parseDriverRawFile(sess.Driver, f)
		if parseErr != nil {
			snap.Freshness = "refresh_failed"
			snap.RefreshError = parseErr.Error()
			snap.Evidence.SourceKind = driverSourceKind(sess.Driver)
			snap.TurnState = "unknown"
			return
		}

		snap.Freshness = "fresh"
		snap.Evidence.SourceKind = driverSourceKind(sess.Driver)
		snap.Evidence.RawOffset = rawOffset
		snap.Turns = turns

		applyParsedTurnsToSnapshot(sess, snap, now)
		if (strings.EqualFold(sess.Driver, "antigravity") || strings.EqualFold(sess.Driver, "agy")) && (snap.TurnState == "running" || snap.WorkPending) {
			snap.Evidence.BgLogBytes = measureAntigravityBgTaskLogs(rawPath)
		}
		// Synchronize session status in DB if raw file authoritatively shows running vs idle.
		if snap.TurnState == "running" && sess.Status != "running" && sess.Status != "stopped" && sess.Status != "crashed" {
			sess.Status = "running"
			sess.UpdatedAt = now
			_ = st.UpsertSession(ctx, sess)
		} else if isTerminalTurnState(snap.TurnState) && !snap.WorkPending && (sess.Status == "running" || sess.Status == "starting") {
			sess.Status = "idle"
			sess.UpdatedAt = now
			_ = st.UpsertSession(ctx, sess)
		}
		return
	}

	// No raw source path declared in CapabilitiesJSON or transcript_events.
	events, _ := st.ListTranscriptEvents(ctx, sess.SessionURI)
	if len(events) > 0 {
		snap.Freshness = "fresh"
		snap.Evidence.SourceKind = "transcript_events"
		snap.Turns = turnsFromTranscriptEvents(events, sess.Status)
		applyParsedTurnsToSnapshot(sess, snap, now)
		return
	}

	if strings.EqualFold(sess.Driver, "mock") {
		snap.Freshness = "fresh"
		snap.Evidence.SourceKind = "store_state"
		applyStatusToManagedSnap(sess, snap)
		return
	}

	// External non-mock session with NO readable raw source file and NO transcript_events.
	if sess.Status == "unknown" || sess.Status == "" {
		snap.Freshness = "source_missing"
		snap.RefreshError = "no readable raw transcript source file"
		snap.TurnState = "unknown"
		return
	}

	// External non-mock session with no raw source and no transcript_events cannot prove fresh completion.
	snap.Freshness = "source_missing"
	snap.RefreshError = "no readable raw transcript source file for external session"
	snap.TurnState = "unknown"
}

func applyParsedTurnsToSnapshot(sess *store.Session, snap *TurnProbeSnapshot, _ int64) {
	if len(snap.Turns) == 0 {
		switch sess.Status {
		case "running", "starting":
			snap.TurnState = "running"
			snap.EndReason = "turn_running"
		case "stopped":
			snap.TurnState = "stopped"
			snap.EndReason = "session_stopped"
		case "crashed":
			snap.TurnState = "crashed"
			snap.LastTurnStatus = "crashed"
			snap.EndReason = "process_crashed"
		case "blocked":
			snap.TurnState = "blocked"
			snap.EndReason = "session_blocked"
		case "idle":
			snap.TurnState = "idle"
			snap.EndReason = "session_idle"
		default:
			snap.TurnState = "unknown"
		}
		return
	}

	last := snap.Turns[len(snap.Turns)-1]
	snap.TurnSeq = last.TurnSeq
	snap.WorkPending = last.WorkPending
	snap.KnownIdleWait = last.KnownIdleWait
	snap.EndReason = last.EndReason
	snap.MilestoneSummary = last.MilestoneSummary
	snap.MilestoneFP = last.MilestoneFP
	snap.BlockerDetail = last.BlockerDetail
	snap.Evidence.StepCount = last.StepCount
	snap.Evidence.MilestoneSummary = last.MilestoneSummary

	for i := len(snap.Turns) - 1; i >= 0; i-- {
		if snap.Turns[i].Status != "running" {
			snap.LastCompletedTurnID = snap.Turns[i].TurnID
			snap.LastTurnStatus = snap.Turns[i].Status
			if strings.TrimSpace(snap.Turns[i].Output) != "" {
				snap.LastTurnOutput = truncateOutput(snap.Turns[i].Output, 2000)
			}
			break
		}
	}
	if snap.LastTurnOutput == "" {
		for i := len(snap.Turns) - 1; i >= 0; i-- {
			if strings.TrimSpace(snap.Turns[i].Output) != "" {
				snap.LastTurnOutput = truncateOutput(snap.Turns[i].Output, 2000)
				break
			}
		}
	}

	switch sess.Status {
	case "stopped":
		if last.Status == "running" {
			// Session stopped/exited mid-turn before the turn completed.
			snap.Turns[len(snap.Turns)-1].Status = "stopped"
			snap.Turns[len(snap.Turns)-1].EndReason = "session_stopped"
			snap.Turns[len(snap.Turns)-1].WorkPending = false
			snap.Turns[len(snap.Turns)-1].KnownIdleWait = false
			snap.TurnState = "stopped"
			snap.EndReason = "session_stopped"
			snap.WorkPending = false
			snap.KnownIdleWait = false
			return
		}
		// Last turn already closed cleanly (completed/failed/interrupted) before session became stopped:
		// because the session itself is authoritatively stopped, any in-session background task or
		// plan-mode handoff from that turn is no longer running. Clear WorkPending so TurnQuiescent
		// resolves cleanly and mid-flight stall patrol never treats a stopped session as active work.
		snap.Turns[len(snap.Turns)-1].WorkPending = false
		snap.Turns[len(snap.Turns)-1].KnownIdleWait = false
		snap.WorkPending = false
		snap.KnownIdleWait = false
		if last.Status == "completed" && (last.EndReason == "awaiting_background_tasks" || last.EndReason == "plan_mode_handoff" || last.EndReason == "awaiting_subagents") {
			snap.Turns[len(snap.Turns)-1].EndReason = "planner_turn_done"
			snap.EndReason = "planner_turn_done"
		}
		snap.TurnState = last.Status
		snap.LastCompletedTurnID = last.TurnID
		snap.LastTurnStatus = last.Status
		return
	case "crashed":
		snap.Turns[len(snap.Turns)-1].WorkPending = false
		snap.Turns[len(snap.Turns)-1].KnownIdleWait = false
		snap.WorkPending = false
		snap.KnownIdleWait = false
		snap.TurnState = "crashed"
		snap.LastTurnStatus = "crashed"
		snap.EndReason = "process_crashed"
		return
	case "blocked":
		snap.TurnState = "blocked"
		if sess.BlockedKind != "" {
			snap.EndReason = sess.BlockedKind
		} else {
			snap.EndReason = "session_blocked"
		}
		return
	}

	if last.Status == "running" {
		snap.ActiveTurnID = last.TurnID
		snap.TurnState = "running"
		if snap.EndReason == "" {
			snap.EndReason = "turn_running"
		}
	} else {
		snap.TurnState = last.Status
		snap.LastCompletedTurnID = last.TurnID
		snap.LastTurnStatus = last.Status
	}
}

func driverSourceKind(driver string) string {
	switch strings.ToLower(strings.TrimSpace(driver)) {
	case "codex":
		return "codex_rollout"
	case "claude-code", "claude", "claude-cowork":
		return "claude_jsonl"
	case "antigravity", "agy":
		return "antigravity_transcript"
	default:
		return "raw_jsonl"
	}
}

func extractRawSourcePath(capsJSON string) string {
	if capsJSON == "" || capsJSON == "{}" {
		return ""
	}
	var caps struct {
		RolloutPath    string `json:"rolloutPath"`
		TranscriptPath string `json:"transcriptPath"`
		RawFile        string `json:"rawFile"`
	}
	if json.Unmarshal([]byte(capsJSON), &caps) != nil {
		return ""
	}
	for _, p := range []string{caps.RolloutPath, caps.TranscriptPath, caps.RawFile} {
		if t := strings.TrimSpace(p); t != "" {
			return t
		}
	}
	return ""
}

func parseDriverRawFile(driver string, r io.Reader) ([]TurnRecord, int64, error) {
	switch strings.ToLower(strings.TrimSpace(driver)) {
	case "codex":
		return parseCodexRollout(r)
	case "claude-code", "claude", "claude-cowork":
		return parseClaudeJSONL(r)
	case "antigravity", "agy":
		return parseAntigravityTranscript(r)
	default:
		return parseGenericJSONL(r)
	}
}

func readJSONLLines(r io.Reader, fn func(lineNum int, line []byte)) (int64, error) {
	br := bufio.NewReaderSize(r, 64*1024)
	var offset int64
	lineNum := 0
	for {
		chunk, err := br.ReadBytes('\n')
		offset += int64(len(chunk))
		if len(chunk) > 0 {
			trimmed := strings.TrimSpace(string(chunk))
			if trimmed != "" {
				lineNum++
				fn(lineNum, []byte(trimmed))
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return offset, err
		}
	}
	return offset, nil
}

// parseCodexRollout parses Codex rollout-*.jsonl turn boundaries.
func parseCodexRollout(r io.Reader) ([]TurnRecord, int64, error) {
	var turns []TurnRecord
	var fallbackTurns []TurnRecord
	sawExplicitTaskEvents := false

	offset, err := readJSONLLines(r, func(lineNum int, line []byte) {
		var env struct {
			Timestamp string          `json:"timestamp"`
			Type      string          `json:"type"`
			Payload   json.RawMessage `json:"payload"`
		}
		if json.Unmarshal(line, &env) != nil {
			return
		}
		ts := parseTimestampMs(env.Timestamp)

		switch env.Type {
		case "event_msg":
			var p struct {
				Type             string `json:"type"`
				TurnID           string `json:"turn_id"`
				RootTurnID       string `json:"root_turn_id"`
				LastAgentMessage string `json:"last_agent_message"`
				Message          string `json:"message"`
				Text             string `json:"text"`
				Name             string `json:"name"`
				ToolName         string `json:"tool_name"`
				ItemType         string `json:"item_type"`
			}
			if json.Unmarshal(env.Payload, &p) != nil {
				return
			}
			tid := strings.TrimSpace(p.TurnID)
			if tid == "" {
				tid = strings.TrimSpace(p.RootTurnID)
			}
			switch p.Type {
			case "task_started":
				sawExplicitTaskEvents = true
				seq := int64(len(turns) + 1)
				if tid == "" {
					tid = fmt.Sprintf("turn-%d", seq)
				}
				turns = append(turns, TurnRecord{
					TurnSeq:          seq,
					TurnID:           tid,
					Status:           "running",
					MilestoneSummary: "task started",
					MilestoneFP:      fmt.Sprintf("t%d-started", seq),
					StartedAt:        ts,
				})
			case "item_completed", "tool_call", "exec_command_begin", "exec_command_end":
				toolLabel := strings.TrimSpace(p.Name)
				if toolLabel == "" {
					toolLabel = strings.TrimSpace(p.ToolName)
				}
				if toolLabel == "" {
					toolLabel = strings.TrimSpace(p.ItemType)
				}
				if toolLabel == "" {
					toolLabel = p.Type
				}
				recordCodexStepMilestone(turns, toolLabel)
				recordCodexStepMilestone(fallbackTurns, toolLabel)
				if p.Type == "exec_command_end" {
					setCodexKnownIdleWait(turns, false)
					setCodexKnownIdleWait(fallbackTurns, false)
				} else if p.Type == "exec_command_begin" || p.Type == "tool_call" {
					isWait := isKnownExternalWaitCommand(string(env.Payload))
					setCodexKnownIdleWait(turns, isWait)
					setCodexKnownIdleWait(fallbackTurns, isWait)
				}
			case "task_complete":
				sawExplicitTaskEvents = true
				idx := findTurnIndex(turns, tid)
				if idx < 0 {
					seq := int64(len(turns) + 1)
					if tid == "" {
						tid = fmt.Sprintf("turn-%d", seq)
					}
					turns = append(turns, TurnRecord{TurnSeq: seq, TurnID: tid})
					idx = len(turns) - 1
				}
				turns[idx].Status = "completed"
				turns[idx].EndReason = "codex_task_complete"
				turns[idx].KnownIdleWait = false
				turns[idx].EndedAt = ts
				if msg := strings.TrimSpace(p.LastAgentMessage); msg != "" {
					turns[idx].Output = truncateOutput(msg, 2000)
				} else if msg := strings.TrimSpace(p.Message); msg != "" {
					turns[idx].Output = truncateOutput(msg, 2000)
				}
			case "task_aborted", "turn_aborted":
				sawExplicitTaskEvents = true
				idx := findTurnIndex(turns, tid)
				if idx < 0 {
					seq := int64(len(turns) + 1)
					if tid == "" {
						tid = fmt.Sprintf("turn-%d", seq)
					}
					turns = append(turns, TurnRecord{TurnSeq: seq, TurnID: tid})
					idx = len(turns) - 1
				}
				turns[idx].Status = "interrupted"
				turns[idx].EndReason = "turn_interrupted"
				turns[idx].KnownIdleWait = false
				turns[idx].EndedAt = ts
			case "error":
				sawExplicitTaskEvents = true
				idx := findTurnIndex(turns, tid)
				if idx < 0 {
					seq := int64(len(turns) + 1)
					if tid == "" {
						tid = fmt.Sprintf("turn-%d", seq)
					}
					turns = append(turns, TurnRecord{TurnSeq: seq, TurnID: tid})
					idx = len(turns) - 1
				}
				turns[idx].Status = "failed"
				turns[idx].EndReason = "turn_error"
				turns[idx].KnownIdleWait = false
				turns[idx].EndedAt = ts
				if msg := strings.TrimSpace(p.Message); msg != "" {
					turns[idx].Output = truncateOutput(msg, 2000)
				}
			case "user_message":
				seq := int64(len(fallbackTurns) + 1)
				fallbackTurns = append(fallbackTurns, TurnRecord{
					TurnSeq:   seq,
					TurnID:    fmt.Sprintf("turn-%d", seq),
					Status:    "running",
					StartedAt: ts,
				})
			case "agent_message":
				msg := strings.TrimSpace(p.Message)
				if msg == "" {
					msg = strings.TrimSpace(p.Text)
				}
				if len(turns) > 0 && msg != "" {
					turns[len(turns)-1].Output = truncateOutput(msg, 2000)
				}
				if len(fallbackTurns) == 0 {
					fallbackTurns = append(fallbackTurns, TurnRecord{
						TurnSeq: 1,
						TurnID:  "turn-1",
					})
				}
				last := &fallbackTurns[len(fallbackTurns)-1]
				last.Status = "completed"
				last.EndReason = "codex_agent_message"
				last.Output = truncateOutput(msg, 2000)
				last.EndedAt = ts
			}

		case "response_item":
			var p struct {
				Type    string          `json:"type"`
				Role    string          `json:"role"`
				Name    string          `json:"name"`
				Content json.RawMessage `json:"content"`
			}
			if json.Unmarshal(env.Payload, &p) != nil {
				return
			}
			itemType := strings.ToLower(strings.TrimSpace(p.Type))
			if itemType == "function_call" || itemType == "custom_tool_call" {
				toolLabel := strings.TrimSpace(p.Name)
				if toolLabel == "" {
					toolLabel = itemType
				}
				recordCodexStepMilestone(turns, toolLabel)
				recordCodexStepMilestone(fallbackTurns, toolLabel)
				isWait := strings.EqualFold(toolLabel, "agent_wait") || isKnownExternalWaitCommand(string(env.Payload))
				setCodexKnownIdleWait(turns, isWait)
				setCodexKnownIdleWait(fallbackTurns, isWait)
				return
			}
			role := strings.ToLower(strings.TrimSpace(p.Role))
			text := extractTextFromContent(p.Content)
			if role == "user" {
				seq := int64(len(fallbackTurns) + 1)
				fallbackTurns = append(fallbackTurns, TurnRecord{
					TurnSeq:   seq,
					TurnID:    fmt.Sprintf("turn-%d", seq),
					Status:    "running",
					StartedAt: ts,
				})
			} else if role == "assistant" {
				if len(turns) > 0 && text != "" {
					turns[len(turns)-1].Output = truncateOutput(text, 2000)
				}
				if len(fallbackTurns) == 0 {
					fallbackTurns = append(fallbackTurns, TurnRecord{
						TurnSeq: 1,
						TurnID:  "turn-1",
					})
				}
				last := &fallbackTurns[len(fallbackTurns)-1]
				last.Status = "completed"
				last.EndReason = "codex_assistant_message"
				if text != "" {
					last.Output = truncateOutput(text, 2000)
				}
				last.EndedAt = ts
			}
		}
	})
	if err != nil {
		return nil, offset, err
	}
	if sawExplicitTaskEvents {
		return turns, offset, nil
	}
	return fallbackTurns, offset, nil
}

// parseClaudeJSONL parses Claude Code/Desktop JSONL transcripts.
func parseClaudeJSONL(r io.Reader) ([]TurnRecord, int64, error) {
	var turns []TurnRecord

	offset, err := readJSONLLines(r, func(lineNum int, line []byte) {
		var row struct {
			Type       string          `json:"type"`
			Subtype    string          `json:"subtype"`
			UUID       string          `json:"uuid"`
			Timestamp  string          `json:"timestamp"`
			StopReason string          `json:"stop_reason"`
			Content    json.RawMessage `json:"content"`
			Error      any             `json:"error"`
			Message    struct {
				Role       string          `json:"role"`
				StopReason string          `json:"stop_reason"`
				Content    json.RawMessage `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal(line, &row) != nil {
			return
		}
		ts := parseTimestampMs(row.Timestamp)
		rawContent := row.Message.Content
		if len(rawContent) == 0 {
			rawContent = row.Content
		}

		switch row.Type {
		case "user":
			if isPureToolResultContent(rawContent) {
				// Tool result belongs to the active turn; keep it running.
				return
			}
			seq := int64(len(turns) + 1)
			tid := strings.TrimSpace(row.UUID)
			if tid == "" {
				tid = fmt.Sprintf("turn-%d", seq)
			}
			turns = append(turns, TurnRecord{
				TurnSeq:   seq,
				TurnID:    tid,
				Status:    "running",
				StartedAt: ts,
			})

		case "assistant":
			if len(turns) == 0 || turns[len(turns)-1].Status != "running" {
				seq := int64(len(turns) + 1)
				tid := strings.TrimSpace(row.UUID)
				if tid == "" {
					tid = fmt.Sprintf("turn-%d", seq)
				}
				turns = append(turns, TurnRecord{
					TurnSeq:   seq,
					TurnID:    tid,
					Status:    "running",
					StartedAt: ts,
				})
			}
			last := &turns[len(turns)-1]
			text := extractTextFromContent(rawContent)
			if text != "" {
				last.Output = truncateOutput(text, 2000)
			}
			stopReason := strings.TrimSpace(row.Message.StopReason)
			if stopReason == "" {
				stopReason = strings.TrimSpace(row.StopReason)
			}
			toolUses := extractClaudeToolUseNames(rawContent)
			if len(toolUses) > 0 || stopReason == "tool_use" {
				last.StepCount++
				isBlockedQuestion := false
				for _, tn := range toolUses {
					lower := strings.ToLower(tn)
					if lower == "ask_question" || lower == "askuserquestion" {
						isBlockedQuestion = true
						last.Status = "blocked"
						last.EndReason = "question"
						last.WorkPending = false
						last.BlockerDetail = extractClaudeToolUseInputPreview(rawContent, tn)
						break
					}
				}
				if isBlockedQuestion {
					return
				}
				if last.StepCount > 0 && (last.StepCount == 1 || last.StepCount%5 == 0) {
					firstTool := "tool_use"
					summaryNames := "tool_use"
					if len(toolUses) > 0 {
						firstTool = toolUses[0]
						summaryNames = strings.Join(toolUses, ",")
					}
					last.MilestoneSummary = fmt.Sprintf("step %d: %s", last.StepCount, summaryNames)
					last.MilestoneFP = fmt.Sprintf("s%d-%s", last.StepCount/5, firstTool)
				}
				last.KnownIdleWait = isKnownExternalWaitCommand(string(rawContent))
			}
			switch stopReason {
			case "end_turn", "stop_sequence", "max_tokens", "refusal":
				last.Status = "completed"
				last.EndReason = "claude_end_turn"
				last.KnownIdleWait = false
				last.EndedAt = ts
			case "tool_use", "":
				last.Status = "running"
			}

		case "system":
			if row.Subtype == "stop_hook_summary" && len(turns) > 0 {
				last := &turns[len(turns)-1]
				if last.Status == "running" {
					last.Status = "completed"
					last.EndReason = "claude_end_turn"
					last.EndedAt = ts
				}
			}

		case "error":
			if len(turns) == 0 {
				tid := strings.TrimSpace(row.UUID)
				if tid == "" {
					tid = "turn-1"
				}
				turns = append(turns, TurnRecord{
					TurnSeq: 1,
					TurnID:  tid,
				})
			}
			last := &turns[len(turns)-1]
			last.Status = "failed"
			last.EndReason = "turn_error"
			last.EndedAt = ts
			if row.Error != nil {
				last.Output = truncateOutput(fmt.Sprintf("%v", row.Error), 2000)
			}
		}
	})
	return turns, offset, err
}

var (
	agBgTaskStartRe  = regexp.MustCompile(`(?im)^Tool is running as a background task with task id:\s*([^\s]+)`)
	agBgTaskDoneRe   = regexp.MustCompile(`Task id "([^"]+)" (?:finished|was canceled|was killed)`)
	agSysMsgSenderRe = regexp.MustCompile(`\[Message\][^\n]*\bsender=([^\s]+)`)
)

// isKnownExternalWaitCommand returns true when a tool invocation or background task description
// represents an intentional blocking external wait (CI watcher, scheduled timer, or LAP wait)
// where transcript silence is expected normal waiting rather than a stalled turn.
func isKnownExternalWaitCommand(raw string) bool {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return false
	}
	if strings.Contains(s, "gh run watch") ||
		(strings.Contains(s, "gh pr checks") && strings.Contains(s, "--watch")) ||
		strings.Contains(s, "glab ci trace") ||
		(strings.Contains(s, "glab ci status") && strings.Contains(s, "--live")) ||
		strings.Contains(s, "agents wait") ||
		strings.Contains(s, "agent_wait") ||
		strings.Contains(s, "task description: timer:") ||
		strings.HasPrefix(s, "timer:") {
		return true
	}
	return false
}

func allActiveBgTasksKnownWait(tasks map[string]bool) bool {
	if len(tasks) == 0 {
		return false
	}
	for _, isWait := range tasks {
		if !isWait {
			return false
		}
	}
	return true
}

func setCodexKnownIdleWait(turns []TurnRecord, isWait bool) {
	if len(turns) == 0 {
		return
	}
	last := &turns[len(turns)-1]
	if last.Status == "running" {
		last.KnownIdleWait = isWait
	}
}

func extractAntigravityManagedKillTaskID(calls []json.RawMessage) string {
	for _, raw := range calls {
		var obj struct {
			Name      string          `json:"name"`
			ToolName  string          `json:"tool_name"`
			Args      json.RawMessage `json:"args"`
			Arguments json.RawMessage `json:"arguments"`
			Input     json.RawMessage `json:"input"`
		}
		if json.Unmarshal(raw, &obj) != nil {
			continue
		}
		name := obj.Name
		if name == "" {
			name = obj.ToolName
		}
		if !strings.EqualFold(strings.TrimSpace(name), "manage_task") {
			continue
		}
		rawArgs := obj.Args
		if len(rawArgs) == 0 {
			rawArgs = obj.Arguments
		}
		if len(rawArgs) == 0 {
			rawArgs = obj.Input
		}
		var m map[string]any
		if json.Unmarshal(rawArgs, &m) == nil && m != nil {
			action, _ := m["Action"].(string)
			taskID, _ := m["TaskId"].(string)
			if strings.EqualFold(strings.TrimSpace(action), "kill") && strings.TrimSpace(taskID) != "" {
				return strings.TrimSpace(taskID)
			}
		}
	}
	return ""
}

func hasAntigravityKnownWaitToolCall(calls []json.RawMessage) bool {
	for _, raw := range calls {
		var obj struct {
			Name      string          `json:"name"`
			ToolName  string          `json:"tool_name"`
			Args      json.RawMessage `json:"args"`
			Arguments json.RawMessage `json:"arguments"`
			Input     json.RawMessage `json:"input"`
			Function  struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			} `json:"function"`
		}
		if json.Unmarshal(raw, &obj) != nil {
			continue
		}
		name := obj.Name
		if name == "" {
			name = obj.ToolName
		}
		if name == "" {
			name = obj.Function.Name
		}
		switch strings.ToLower(strings.TrimSpace(name)) {
		case "schedule", "agent_wait":
			return true
		case "run_command":
			if isKnownExternalWaitCommand(string(obj.Args)) ||
				isKnownExternalWaitCommand(string(obj.Arguments)) ||
				isKnownExternalWaitCommand(string(obj.Input)) ||
				isKnownExternalWaitCommand(string(obj.Function.Arguments)) {
				return true
			}
		}
	}
	return false
}

func measureAntigravityBgTaskLogs(rawTranscriptPath string) int64 {
	if strings.TrimSpace(rawTranscriptPath) == "" {
		return 0
	}
	// Expected layout: <brain>/<conv-id>/.system_generated/logs/transcript.jsonl
	// Sibling task logs live at: <brain>/<conv-id>/.system_generated/tasks/*.log
	sysGenDir := filepath.Dir(filepath.Dir(rawTranscriptPath))
	tasksDir := filepath.Join(sysGenDir, "tasks")
	entries, err := os.ReadDir(tasksDir)
	if err != nil {
		return 0
	}
	var total int64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		if fi, sErr := e.Info(); sErr == nil {
			total += fi.Size()
		}
	}
	return total
}

// parseAntigravityTranscript parses Antigravity transcript.jsonl turn boundaries,
// plan-mode handoffs, subagent waits, and background shell tasks while enforcing
// strict immutability of closed turns (a completed/failed/interrupted turn never reopens as running).
func parseAntigravityTranscript(r io.Reader) ([]TurnRecord, int64, error) {
	var turns []TurnRecord
	// activeBgTasks maps taskID -> true if task is a known external wait (Timer / CI watch / agents wait).
	activeBgTasks := map[string]bool{}

	openNewTurn := func(stepID, lineNum int, ts int64) *TurnRecord {
		if stepID <= 0 {
			stepID = lineNum
		}
		seq := int64(len(turns) + 1)
		turns = append(turns, TurnRecord{
			TurnSeq:     seq,
			TurnID:      fmt.Sprintf("step:%d", stepID),
			Status:      "running",
			WorkPending: len(activeBgTasks) > 0,
			StartedAt:   ts,
		})
		return &turns[len(turns)-1]
	}

	offset, err := readJSONLLines(r, func(lineNum int, line []byte) {
		var row struct {
			Type      string            `json:"type"`
			StepIndex int               `json:"step_index"`
			Status    string            `json:"status"`
			Content   string            `json:"content"`
			Timestamp string            `json:"timestamp"`
			ToolCalls []json.RawMessage `json:"tool_calls"`
		}
		if json.Unmarshal(line, &row) != nil {
			return
		}
		ts := parseTimestampMs(row.Timestamp)
		statusUpper := strings.ToUpper(strings.TrimSpace(row.Status))

		switch strings.ToUpper(strings.TrimSpace(row.Type)) {
		case "USER_INPUT":
			openNewTurn(row.StepIndex, lineNum, ts)

		case "PLANNER_RESPONSE":
			var last *TurnRecord
			if len(turns) == 0 || turns[len(turns)-1].Status != "running" {
				// Terminal turns are immutable: subsequent planner activity opens a new turn.
				last = openNewTurn(row.StepIndex, lineNum, ts)
			} else {
				last = &turns[len(turns)-1]
			}
			if strings.TrimSpace(row.Content) != "" {
				last.Output = truncateOutput(row.Content, 2000)
			}

			if statusUpper == "ERROR" {
				last.Status = "failed"
				last.EndReason = "turn_error"
				last.WorkPending = false
				last.KnownIdleWait = false
				last.EndedAt = ts
				return
			}
			if statusUpper == "CANCELED" || statusUpper == "CANCELLED" {
				last.Status = "interrupted"
				last.EndReason = "turn_interrupted"
				last.WorkPending = false
				last.KnownIdleWait = false
				last.EndedAt = ts
				return
			}

			if len(row.ToolCalls) > 0 {
				if killedID := extractAntigravityManagedKillTaskID(row.ToolCalls); killedID != "" {
					delete(activeBgTasks, killedID)
				}
				last.StepCount++
				toolNames := extractToolCallNames(row.ToolCalls)
				hasPlanHandoff := false
				hasSubagent := false
				hasAskQuestion := false
				milestoneTool := ""
				for _, name := range toolNames {
					switch strings.ToLower(name) {
					case "ask_question":
						hasAskQuestion = true
					case "update_focus", "update_steps":
						milestoneTool = strings.ToLower(name)
					case "exit_plan_mode", "enter_plan_mode":
						hasPlanHandoff = true
					case "invoke_subagent":
						hasSubagent = true
					}
				}
				if hasAskQuestion {
					last.Status = "blocked"
					last.EndReason = "question"
					last.WorkPending = false
					last.KnownIdleWait = false
					last.BlockerDetail = extractToolArgPreview(row.ToolCalls, "ask_question")
					return
				}
				if milestoneTool != "" {
					if summary := extractToolArgPreview(row.ToolCalls, milestoneTool); summary != "" {
						last.MilestoneSummary = summary
						last.MilestoneFP = milestoneHash(summary)
					}
				} else if last.StepCount > 0 && (last.StepCount == 1 || last.StepCount%5 == 0) && len(toolNames) > 0 {
					last.MilestoneSummary = fmt.Sprintf("step %d: %s", last.StepCount, strings.Join(toolNames, ","))
					last.MilestoneFP = fmt.Sprintf("s%d-%s", last.StepCount/5, toolNames[0])
				}
				hasKnownWaitTool := hasAntigravityKnownWaitToolCall(row.ToolCalls)
				if hasPlanHandoff {
					last.Status = "running"
					last.WorkPending = true
					last.KnownIdleWait = false
					last.EndReason = "plan_mode_handoff"
				} else if hasSubagent {
					last.Status = "running"
					last.WorkPending = true
					last.KnownIdleWait = true
					last.EndReason = "awaiting_subagents"
				} else {
					last.Status = "running"
					last.WorkPending = len(activeBgTasks) > 0
					last.KnownIdleWait = hasKnownWaitTool
					if last.WorkPending {
						last.EndReason = "awaiting_background_tasks"
					} else {
						last.EndReason = "tool_running"
					}
				}
				return
			}

			if statusUpper == "DONE" || (statusUpper == "" && strings.TrimSpace(row.Content) != "") {
				last.Status = "completed"
				last.EndedAt = ts
				if len(activeBgTasks) > 0 {
					last.WorkPending = true
					last.KnownIdleWait = true
					last.EndReason = "awaiting_background_tasks"
				} else {
					last.WorkPending = false
					last.KnownIdleWait = false
					last.EndReason = "planner_turn_done"
				}
			} else {
				last.Status = "running"
			}

		case "GENERIC":
			// Only register background tasks from actual RUNNING harness steps (never from
			// synchronous DONE command outputs that may quote another session's transcript).
			if statusUpper == "RUNNING" {
				header := row.Content
				if idx := strings.Index(header, "\nCommand output:"); idx >= 0 {
					header = header[:idx]
				}
				if !strings.Contains(header, "\nCompleted At:") {
					isWaitTask := isKnownExternalWaitCommand(header)
					for _, m := range agBgTaskStartRe.FindAllStringSubmatch(header, -1) {
						if len(m) > 1 && strings.TrimSpace(m[1]) != "" {
							activeBgTasks[strings.TrimSpace(m[1])] = isWaitTask
						}
					}
				}
			}
			if len(turns) == 0 {
				return
			}
			last := &turns[len(turns)-1]
			switch statusUpper {
			case "RUNNING":
				if last.Status == "running" {
					if len(activeBgTasks) > 0 {
						last.WorkPending = true
						last.EndReason = "awaiting_background_tasks"
						if allActiveBgTasksKnownWait(activeBgTasks) {
							last.KnownIdleWait = true
						}
					}
				}
			case "ERROR":
				if last.Status == "running" {
					last.Status = "failed"
					last.EndReason = "turn_error"
					last.WorkPending = false
					last.KnownIdleWait = false
					last.EndedAt = ts
				}
			}

		case "SYSTEM_MESSAGE":
			for _, m := range agBgTaskDoneRe.FindAllStringSubmatch(row.Content, -1) {
				if len(m) > 1 && strings.TrimSpace(m[1]) != "" {
					delete(activeBgTasks, strings.TrimSpace(m[1]))
				}
			}
			// Scheduled timers (and non-"still running" task messages) deliver wakeup as
			// `[Message] ... sender=<task-id> ...` without a `Task id "..." finished` line.
			lowerContent := strings.ToLower(row.Content)
			isStillRunningNotice := strings.Contains(lowerContent, "background command is still running") ||
				strings.Contains(lowerContent, "still running after")
			if !isStillRunningNotice {
				for _, m := range agSysMsgSenderRe.FindAllStringSubmatch(row.Content, -1) {
					if len(m) > 1 {
						senderID := strings.TrimSpace(m[1])
						if _, ok := activeBgTasks[senderID]; ok {
							delete(activeBgTasks, senderID)
						}
					}
				}
			}
			// A reactive wakeup arriving after a closed turn MUST open a new TurnRecord
			// rather than mutating the already-terminal turn back into running.
			if len(turns) > 0 {
				last := &turns[len(turns)-1]
				if last.Status != "running" {
					openNewTurn(row.StepIndex, lineNum, ts)
				} else if last.WorkPending || last.EndReason == "awaiting_subagents" || last.EndReason == "plan_mode_handoff" || last.EndReason == "awaiting_background_tasks" {
					last.Status = "running"
					last.WorkPending = len(activeBgTasks) > 0
					if !last.WorkPending {
						last.KnownIdleWait = false
					}
				}
			}
		}
	})
	return turns, offset, err
}

func parseGenericJSONL(r io.Reader) ([]TurnRecord, int64, error) {
	var turns []TurnRecord
	offset, err := readJSONLLines(r, func(lineNum int, line []byte) {
		var row struct {
			Role    string          `json:"role"`
			Type    string          `json:"type"`
			Content json.RawMessage `json:"content"`
			Text    string          `json:"text"`
		}
		if json.Unmarshal(line, &row) != nil {
			return
		}
		role := strings.ToLower(strings.TrimSpace(row.Role))
		if role == "" {
			role = strings.ToLower(strings.TrimSpace(row.Type))
		}
		switch role {
		case "user", "user_input", "user_message":
			seq := int64(len(turns) + 1)
			turns = append(turns, TurnRecord{
				TurnSeq: seq,
				TurnID:  fmt.Sprintf("turn-%d", seq),
				Status:  "running",
			})
		case "assistant", "agent_message", "planner_response":
			if len(turns) == 0 || turns[len(turns)-1].Status != "running" {
				seq := int64(len(turns) + 1)
				turns = append(turns, TurnRecord{TurnSeq: seq, TurnID: fmt.Sprintf("turn-%d", seq)})
			}
			last := &turns[len(turns)-1]
			last.Status = "completed"
			last.EndReason = "turn_completed"
			text := strings.TrimSpace(row.Text)
			if text == "" {
				text = extractTextFromContent(row.Content)
			}
			if text != "" {
				last.Output = truncateOutput(text, 2000)
			}
		case "error":
			if len(turns) == 0 {
				turns = append(turns, TurnRecord{TurnSeq: 1, TurnID: "turn-1"})
			}
			last := &turns[len(turns)-1]
			last.Status = "failed"
			last.EndReason = "turn_error"
		}
	})
	return turns, offset, err
}

func turnsFromTranscriptEvents(events []store.TranscriptEvent, sessionStatus string) []TurnRecord {
	var turns []TurnRecord
	for _, ev := range events {
		role := strings.ToLower(strings.TrimSpace(ev.Role))
		switch role {
		case "user":
			seq := int64(len(turns) + 1)
			tid := strings.TrimSpace(ev.TurnID)
			if tid == "" {
				tid = fmt.Sprintf("turn-%d", seq)
			}
			turns = append(turns, TurnRecord{
				TurnSeq:   seq,
				TurnID:    tid,
				Status:    "running",
				StartedAt: ev.CreatedAt,
			})
		case "assistant":
			if len(turns) == 0 {
				tid := strings.TrimSpace(ev.TurnID)
				if tid == "" {
					tid = "turn-1"
				}
				turns = append(turns, TurnRecord{
					TurnSeq: 1,
					TurnID:  tid,
				})
			}
			last := &turns[len(turns)-1]
			if ev.TurnID != "" && last.TurnID != ev.TurnID && last.Status != "running" {
				seq := int64(len(turns) + 1)
				turns = append(turns, TurnRecord{
					TurnSeq: seq,
					TurnID:  ev.TurnID,
				})
				last = &turns[len(turns)-1]
			}
			if strings.TrimSpace(ev.TextSnippet) != "" {
				last.Output = truncateOutput(ev.TextSnippet, 2000)
			}
			if sessionStatus != "running" && sessionStatus != "starting" {
				last.Status = "completed"
				last.EndReason = "turn_completed"
				last.EndedAt = ev.CreatedAt
			}
		}
	}
	return turns
}

func extractToolCallNames(calls []json.RawMessage) []string {
	names := make([]string, 0, len(calls))
	for _, raw := range calls {
		var s string
		if json.Unmarshal(raw, &s) == nil && strings.TrimSpace(s) != "" {
			names = append(names, strings.TrimSpace(s))
			continue
		}
		var obj struct {
			Name     string `json:"name"`
			ToolName string `json:"tool_name"`
			Function struct {
				Name string `json:"name"`
			} `json:"function"`
		}
		if json.Unmarshal(raw, &obj) == nil {
			for _, candidate := range []string{obj.Name, obj.ToolName, obj.Function.Name} {
				if t := strings.TrimSpace(candidate); t != "" {
					names = append(names, t)
					break
				}
			}
		}
	}
	return names
}

func milestoneHash(summary string) string {
	sum := sha1.Sum([]byte(strings.TrimSpace(summary)))
	return fmt.Sprintf("m-%x", sum[:6])
}

func recordCodexStepMilestone(turns []TurnRecord, toolLabel string) {
	if len(turns) == 0 {
		return
	}
	last := &turns[len(turns)-1]
	if last.Status != "running" {
		return
	}
	last.StepCount++
	if last.StepCount == 1 || last.StepCount%5 == 0 {
		if toolLabel == "" {
			toolLabel = "tool"
		}
		last.MilestoneSummary = fmt.Sprintf("step %d: %s", last.StepCount, toolLabel)
		last.MilestoneFP = fmt.Sprintf("s%d-%s", last.StepCount/5, toolLabel)
	}
}

func extractToolArgPreview(calls []json.RawMessage, targetTool string) string {
	targetLower := strings.ToLower(strings.TrimSpace(targetTool))
	for _, raw := range calls {
		var obj struct {
			Name      string          `json:"name"`
			ToolName  string          `json:"tool_name"`
			Args      json.RawMessage `json:"args"`
			Arguments json.RawMessage `json:"arguments"`
			Input     json.RawMessage `json:"input"`
			Function  struct {
				Name      string          `json:"name"`
				Arguments json.RawMessage `json:"arguments"`
			} `json:"function"`
		}
		if json.Unmarshal(raw, &obj) != nil {
			continue
		}
		name := obj.Name
		if name == "" {
			name = obj.ToolName
		}
		if name == "" {
			name = obj.Function.Name
		}
		if strings.ToLower(strings.TrimSpace(name)) != targetLower {
			continue
		}
		rawArgs := obj.Args
		if len(rawArgs) == 0 {
			rawArgs = obj.Arguments
		}
		if len(rawArgs) == 0 {
			rawArgs = obj.Input
		}
		if len(rawArgs) == 0 {
			rawArgs = obj.Function.Arguments
		}
		return summarizeToolArgs(targetLower, rawArgs)
	}
	return ""
}

func summarizeToolArgs(toolLower string, rawArgs json.RawMessage) string {
	if len(rawArgs) == 0 {
		return ""
	}
	// Handle JSON-encoded string arguments (e.g. OpenAI/function-call style).
	var asStr string
	if json.Unmarshal(rawArgs, &asStr) == nil {
		trimmed := strings.TrimSpace(asStr)
		if strings.HasPrefix(trimmed, "{") {
			rawArgs = json.RawMessage(trimmed)
		} else {
			return truncateOutput(trimmed, 200)
		}
	}
	var m map[string]any
	if json.Unmarshal(rawArgs, &m) == nil && m != nil {
		switch toolLower {
		case "update_focus":
			if f, ok := m["focus"].(string); ok && strings.TrimSpace(f) != "" {
				return truncateOutput(f, 200)
			}
		case "update_steps":
			if steps, ok := m["steps"].([]any); ok && len(steps) > 0 {
				var inProg string
				doneCount := 0
				for _, item := range steps {
					if sm, ok := item.(map[string]any); ok {
						st, _ := sm["status"].(string)
						title, _ := sm["title"].(string)
						if st == "done" {
							doneCount++
						}
						if st == "in_progress" && inProg == "" && strings.TrimSpace(title) != "" {
							inProg = strings.TrimSpace(title)
						}
					}
				}
				if inProg != "" {
					return truncateOutput(fmt.Sprintf("%s (%d/%d done)", inProg, doneCount, len(steps)), 200)
				}
				return fmt.Sprintf("steps updated (%d/%d done)", doneCount, len(steps))
			}
		case "ask_question", "askuserquestion":
			if q, ok := m["question"].(string); ok && strings.TrimSpace(q) != "" {
				return truncateOutput(q, 200)
			}
			if qs, ok := m["questions"].([]any); ok && len(qs) > 0 {
				if qm, ok := qs[0].(map[string]any); ok {
					if q, ok := qm["question"].(string); ok && strings.TrimSpace(q) != "" {
						return truncateOutput(q, 200)
					}
				}
			}
			if p, ok := m["prompt"].(string); ok && strings.TrimSpace(p) != "" {
				return truncateOutput(p, 200)
			}
		}
	}
	return truncateOutput(string(rawArgs), 200)
}

func extractClaudeToolUseNames(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	var blocks []struct {
		Type string `json:"type"`
		Name string `json:"name"`
	}
	if json.Unmarshal(raw, &blocks) != nil {
		return nil
	}
	var names []string
	for _, b := range blocks {
		if b.Type == "tool_use" && strings.TrimSpace(b.Name) != "" {
			names = append(names, strings.TrimSpace(b.Name))
		}
	}
	return names
}

func extractClaudeToolUseInputPreview(raw json.RawMessage, targetTool string) string {
	if len(raw) == 0 {
		return ""
	}
	targetLower := strings.ToLower(strings.TrimSpace(targetTool))
	var blocks []struct {
		Type  string          `json:"type"`
		Name  string          `json:"name"`
		Input json.RawMessage `json:"input"`
	}
	if json.Unmarshal(raw, &blocks) != nil {
		return ""
	}
	for _, b := range blocks {
		if b.Type == "tool_use" && strings.ToLower(strings.TrimSpace(b.Name)) == targetLower {
			return summarizeToolArgs(targetLower, b.Input)
		}
	}
	return ""
}

func isPureToolResultContent(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var blocks []struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(raw, &blocks) != nil || len(blocks) == 0 {
		return false
	}
	for _, b := range blocks {
		if b.Type != "tool_result" {
			return false
		}
	}
	return true
}

func extractTextFromContent(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return strings.TrimSpace(s)
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &blocks) == nil {
		var parts []string
		for _, b := range blocks {
			if (b.Type == "text" || b.Type == "output_text" || b.Type == "") && strings.TrimSpace(b.Text) != "" {
				parts = append(parts, strings.TrimSpace(b.Text))
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

func findTurnIndex(turns []TurnRecord, turnID string) int {
	if turnID != "" {
		for i := len(turns) - 1; i >= 0; i-- {
			if turns[i].TurnID == turnID {
				return i
			}
		}
	}
	for i := len(turns) - 1; i >= 0; i-- {
		if turns[i].Status == "running" {
			return i
		}
	}
	if len(turns) > 0 {
		return len(turns) - 1
	}
	return -1
}

func parseTimestampMs(raw string) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UnixMilli()
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UnixMilli()
	}
	return 0
}

func truncateOutput(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if maxLen > 3 && len(s) > maxLen {
		return s[:maxLen-3] + "..."
	}
	return s
}

func isTerminalTurnState(state string) bool {
	switch state {
	case "completed", "failed", "interrupted", "crashed", "stopped":
		return true
	default:
		return false
	}
}

func endReasonForTurnStatus(status, defaultCompleted string) string {
	switch status {
	case "completed":
		return defaultCompleted
	case "failed":
		return "turn_error"
	case "interrupted":
		return "turn_interrupted"
	case "crashed":
		return "process_crashed"
	case "stopped":
		return "session_stopped"
	case "blocked":
		return "session_blocked"
	default:
		return status
	}
}

func eventKindForSnapshot(snap *TurnProbeSnapshot) string {
	if snap == nil {
		return ""
	}
	switch snap.TurnState {
	case "stopped":
		return "session_stopped"
	case "crashed":
		return "session_crashed"
	case "blocked":
		return "session_blocked"
	case "failed":
		return "turn_failed"
	case "interrupted":
		return "turn_interrupted"
	case "completed":
		if snap.WorkPending || len(snap.ActiveChildren) > 0 {
			return "turn_paused"
		}
		return "turn_quiescent"
	case "running":
		if snap.WorkPending {
			return "turn_paused"
		}
		return "turn_started"
	default:
		return ""
	}
}

func recordProbeLifecycleEvent(ctx context.Context, st *store.Store, snap *TurnProbeSnapshot, now int64) {
	if st == nil || snap == nil || snap.Session == nil {
		return
	}
	kind := eventKindForSnapshot(snap)
	if kind == "" {
		return
	}
	turnID := snap.ActiveTurnID
	if turnID == "" {
		turnID = snap.LastCompletedTurnID
	}
	evBytes, _ := json.Marshal(snap.Evidence)
	sum := sha1.Sum([]byte(snap.Session.SessionURI))
	evID := fmt.Sprintf("ev-%x-t%d-%s", sum[:6], snap.TurnSeq, kind)
	if kind == "turn_paused" && snap.Evidence.RawOffset > 0 {
		evID = fmt.Sprintf("ev-%x-t%d-%s-o%d", sum[:6], snap.TurnSeq, kind, snap.Evidence.RawOffset)
	}
	method := "event.turn"
	if kind == "session_stopped" || kind == "session_crashed" || kind == "session_blocked" || kind == "status_changed" {
		method = "event.status"
	}
	_, seq, _ := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
		EventID:       evID,
		SessionURI:    snap.Session.SessionURI,
		TurnID:        turnID,
		TurnSeq:       snap.TurnSeq,
		Method:        method,
		Kind:          kind,
		Status:        snap.TurnState,
		EndReason:     snap.EndReason,
		WorkPending:   snap.WorkPending,
		OutputSnippet: truncateOutput(snap.LastTurnOutput, 500),
		EvidenceJSON:  string(evBytes),
		CreatedAt:     now,
	})
	if method == "event.status" {
		snap.LastRecordedSessionEventSeq = seq
	} else {
		snap.LastRecordedTurnEventSeq = seq
	}

	// If the session itself also transitioned to stopped while the latest turn completed cleanly,
	// record session_stopped separately without overwriting the turn_quiescent event seq.
	if snap.Session.Status == "stopped" && kind != "session_stopped" && kind != "session_crashed" {
		stopEv := snap.Evidence
		stopEv.EndReason = "session_stopped"
		stopBytes, _ := json.Marshal(stopEv)
		stopID := fmt.Sprintf("ev-%x-t%d-session_stopped", sum[:6], snap.TurnSeq)
		_, stopSeq, _ := st.AppendLifecycleEvent(ctx, &store.LifecycleEvent{
			EventID:       stopID,
			SessionURI:    snap.Session.SessionURI,
			TurnID:        turnID,
			TurnSeq:       snap.TurnSeq,
			Method:        "event.status",
			Kind:          "session_stopped",
			Status:        "stopped",
			EndReason:     "session_stopped",
			WorkPending:   false,
			OutputSnippet: truncateOutput(snap.LastTurnOutput, 500),
			EvidenceJSON:  string(stopBytes),
			CreatedAt:     now,
		})
		snap.LastRecordedSessionEventSeq = stopSeq
	}
}
