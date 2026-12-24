package indexer

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	lapruntime "github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func syncClaude(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	syncClaudeCode(ctx, st, opts, rep)
	if ctx.Err() != nil {
		return
	}
	syncClaudeCowork(ctx, st, opts, rep)
}

func syncClaudeCode(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	home := ClaudeHome()
	if home != "" {
		// Always sync real-time ~/.claude/sessions/*.json live descriptors (<1ms, zero subprocess).
		syncClaudeSessionDescriptors(ctx, st, home, rep)
	}
	if !LiveCLIProbesDisabled() {
		syncClaudeLiveAgents(ctx, st, opts, rep)
	}

	maxFiles := effectiveMaxFiles(opts)
	if home != "" {
		syncClaudeProjectJSONL(ctx, st, home, opts, maxFiles, rep)
	}
	if ctx.Err() != nil {
		return
	}
	if appSupport := ClaudeAppSupport(); appSupport != "" {
		syncClaudeDesktopMetadata(ctx, st, appSupport, "claude-code", "lap://claude-code/", "claude-code-sessions", "claude-desktop:watermark", opts, rep)
	}
}

func syncClaudeCowork(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	maxFiles := effectiveMaxFiles(opts)
	if appSupport := ClaudeAppSupport(); appSupport != "" {
		syncClaudeDesktopMetadata(ctx, st, appSupport, "claude-cowork", "lap://claude-cowork/", "local-agent-mode-sessions", "claude-cowork-meta:watermark", opts, rep)
		if ctx.Err() != nil {
			return
		}
		syncClaudeCoworkJSONL(ctx, st, appSupport, opts, maxFiles, rep)
	}
}

type claudeSessionDescriptor struct {
	PID             int    `json:"pid"`
	SessionID       string `json:"sessionId"`
	Cwd             string `json:"cwd"`
	StartedAt       int64  `json:"startedAt"`
	Version         string `json:"version"`
	Kind            string `json:"kind"`
	Entrypoint      string `json:"entrypoint"`
	HostSessionID   string `json:"hostSessionId"`
	Name            string `json:"name"`
	Status          string `json:"status"`
	PeerProtocol    int    `json:"peerProtocol,omitempty"`
	UpdatedAt       int64  `json:"updatedAt"`
	StatusUpdatedAt int64  `json:"statusUpdatedAt"`
}

// syncClaudeSessionDescriptors reads public ~/.claude/sessions/<pid>.json metadata files
// written by active Claude Desktop Code Tab and Claude Code CLI processes.
// Security invariant: strictly reads regular *.json files ONLY — NEVER opens or inspects
// *.key files or internal messagingSocketPath sockets.
func syncClaudeSessionDescriptors(ctx context.Context, st *store.Store, claudeHome string, rep *SyncReport) {
	var batch SessionReadBatch
	batch.syncClaudeDescriptors(ctx, st, claudeHome, rep, nil)
}

func readClaudeDescriptor(dir, name string) (claudeSessionDescriptor, bool) {
	var desc claudeSessionDescriptor
	if !strings.EqualFold(filepath.Ext(name), ".json") {
		return desc, false
	}
	path := filepath.Join(dir, name)
	fi, err := os.Lstat(path)
	if err != nil || !fi.Mode().IsRegular() {
		return desc, false
	}
	data, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(data, &desc) != nil {
		return desc, false
	}
	desc.SessionID = strings.TrimSpace(desc.SessionID)
	if desc.UpdatedAt == 0 && desc.StartedAt == 0 && desc.StatusUpdatedAt == 0 {
		// A missing clock must not turn every read into a heartbeat.
		desc.UpdatedAt = fi.ModTime().UnixMilli()
	}
	return desc, desc.PID > 0 && desc.SessionID != ""
}

// Prefer the exact live PID only when its session ID agrees. Share one
// fallback scan across stale, missing or reused PIDs in this request.
func (b *SessionReadBatch) syncClaudeDescriptors(ctx context.Context, st *store.Store, claudeHome string, rep *SyncReport, target *store.Session) {
	if ctx.Err() != nil {
		return
	}
	dir := filepath.Join(claudeHome, "sessions")
	var descriptors []claudeSessionDescriptor
	reusedPID := false
	if target != nil && target.PID > 0 {
		d, ok := readClaudeDescriptor(dir, strconv.Itoa(target.PID)+".json")
		if ok && d.PID == target.PID && store.IsPIDAlive(d.PID) {
			reusedPID = target.SessionURI != "lap://claude-code/"+d.SessionID
			if !reusedPID {
				descriptors = []claudeSessionDescriptor{d}
			}
		}
	}
	if len(descriptors) == 0 {
		if b.claudeByURI == nil {
			entries, err := os.ReadDir(dir)
			if err != nil {
				return
			}
			b.claudeByURI = make(map[string][]claudeSessionDescriptor)
			for _, entry := range entries {
				if ctx.Err() != nil {
					return
				}
				if d, ok := readClaudeDescriptor(dir, entry.Name()); ok {
					if target == nil {
						descriptors = append(descriptors, d)
					} else {
						uri := "lap://claude-code/" + d.SessionID
						b.claudeByURI[uri] = append(b.claudeByURI[uri], d)
					}
				}
			}
		}
		if target != nil {
			descriptors = b.claudeByURI[target.SessionURI]
		}
	}
	liveURIs := make(map[string]struct{}, len(descriptors))
	for _, desc := range descriptors {
		if ctx.Err() != nil {
			return
		}
		sid := desc.SessionID
		if !store.IsPIDAlive(desc.PID) {
			continue
		}

		uri := "lap://claude-code/" + sid
		liveURIs[uri] = struct{}{}
		rep.SourcesScanned++

		caps := map[string]any{}
		if existing, getErr := st.GetSession(ctx, uri); getErr == nil && existing != nil {
			caps = parseCapsMap(existing.CapabilitiesJSON)
		}
		transcriptPath := stringFromMap(caps, "transcriptPath")
		if transcriptPath != "" {
			if fi, sErr := os.Stat(transcriptPath); sErr != nil || fi.IsDir() {
				transcriptPath = ""
			}
		}
		if transcriptPath == "" {
			transcriptPath = resolveClaudeTopLevelTranscriptPath(claudeHome, sid)
		}
		status, lifecycleState, statusSource := resolveClaudeLiveStatus(desc.Status, transcriptPath)

		surface := "cli"
		if strings.Contains(strings.ToLower(strings.TrimSpace(desc.Entrypoint)), "desktop") {
			surface = "desktop"
		}
		caps["surface"] = surface
		if ep := strings.TrimSpace(desc.Entrypoint); ep != "" {
			caps["entrypoint"] = ep
		}
		if kind := strings.TrimSpace(desc.Kind); kind != "" {
			caps["kind"] = kind
		}
		if hs := strings.TrimSpace(desc.HostSessionID); hs != "" {
			caps["hostSessionId"] = hs
			if strings.HasPrefix(hs, "local_") && hs != sid {
				caps["desktopSessionId"] = hs
			}
		}
		if ver := strings.TrimSpace(desc.Version); ver != "" {
			caps["claudeVersion"] = ver
		}
		if desc.PeerProtocol > 0 {
			caps["peerProtocol"] = desc.PeerProtocol
		}
		if pn := strings.TrimSpace(desc.Name); pn != "" {
			caps["peerName"] = pn
			if stringFromMap(caps, "title") == "" {
				caps["title"] = pn
			}
		}
		if transcriptPath != "" {
			caps["transcriptPath"] = transcriptPath
		}
		caps["lifecycleState"] = lifecycleState
		caps["statusSource"] = statusSource

		updatedAt := desc.StatusUpdatedAt
		if desc.UpdatedAt > updatedAt {
			updatedAt = desc.UpdatedAt
		}
		if updatedAt == 0 {
			updatedAt = desc.StartedAt
		}

		sess := &store.Session{
			SessionURI:       uri,
			Driver:           "claude-code",
			Ownership:        "attached",
			Cwd:              strings.TrimSpace(desc.Cwd),
			PID:              desc.PID,
			ProcStartMs:      desc.StartedAt,
			Status:           status,
			CapabilitiesJSON: marshalCapsMap(caps),
			UpdatedAt:        updatedAt,
		}
		if upserted, uErr := upsertSessionPreserving(ctx, st, sess, true); uErr != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("claude descriptor upsert %s: %v", uri, uErr))
		} else if upserted {
			rep.SessionsUpserted++
		}
	}

	// Reconcile previously attached Claude sessions whose OS PID exited.
	var activeRows []store.Session
	var listErr error
	if target != nil {
		if len(liveURIs) != 0 {
			return
		}
		if row, err := st.GetSession(ctx, target.SessionURI); err == nil && row != nil {
			activeRows = append(activeRows, *row)
		}
	} else {
		activeRows, _, _, listErr = st.ListSessionsFiltered(ctx, store.SessionFilter{
			IncludeAll: false, IncludeSubagents: true, Driver: "claude-code",
		})
	}
	if listErr == nil && ctx.Err() == nil {
		reconcileNow := time.Now().UnixMilli()
		for i := range activeRows {
			if ctx.Err() != nil {
				return
			}
			row := &activeRows[i]
			if row.Ownership != "attached" || strings.TrimSpace(row.SocketPath) != "" {
				continue
			}
			if _, ok := liveURIs[row.SessionURI]; ok {
				continue
			}
			// Only demote when PID is known-dead or descriptor-backed session vanished.
			caps := parseCapsMap(row.CapabilitiesJSON)
			if isSub, _ := caps["isSubagent"].(bool); isSub {
				continue
			}
			src := stringFromMap(caps, "statusSource")
			isDescBacked := strings.HasPrefix(src, "claude_session_descriptor")
			pidReassigned := target != nil && reusedPID && row.PID == target.PID && isDescBacked
			if (row.PID > 0 && !store.IsPIDAlive(row.PID)) || (isDescBacked && row.PID == 0) || pidReassigned {
				row.Ownership = "observed"
				row.Status = "stopped"
				row.PID = 0
				row.CapabilitiesJSON = mergeLifecycleCaps(row.CapabilitiesJSON, "terminal", "claude_pid_exited")
				row.UpdatedAt = reconcileNow
				if err := st.UpsertSession(ctx, row); err != nil {
					rep.Warnings = append(rep.Warnings, fmt.Sprintf("claude descriptor demotion: %v", err))
				} else {
					rep.SessionsUpserted++
				}
			}
		}
	}
}

func resolveClaudeLiveStatus(descStatus, transcriptPath string) (status, lifecycleState, statusSource string) {
	mappedDesc := "idle"
	switch strings.ToLower(strings.TrimSpace(descStatus)) {
	case "running", "working", "busy", "executing", "in_progress", "active":
		mappedDesc = "running"
	case "starting":
		mappedDesc = "starting"
	case "blocked", "waiting", "waiting_for_approval", "waiting_for_input":
		mappedDesc = "blocked"
	}

	tailState, _ := InspectClaudeJSONLTailState(transcriptPath)
	switch {
	case tailState == "blocked" || mappedDesc == "blocked":
		return "blocked", "running", "claude_session_descriptor+jsonl_tail"
	case tailState == "running":
		return "running", "running", "claude_session_descriptor+jsonl_tail"
	case mappedDesc == "running" || mappedDesc == "starting":
		return mappedDesc, "running", "claude_session_descriptor"
	default:
		return "idle", "idle", "claude_session_descriptor"
	}
}

// InspectClaudeJSONLTailState performs an O(1) seek over the last 64 KiB of a Claude Code/Desktop
// JSONL transcript to detect whether a turn is currently mid-flight ("running"), waiting on a
// user question ("blocked"), or finished ("idle"). Returns "" if unreadable or empty.
func InspectClaudeJSONLTailState(filePath string) (string, int64) {
	filePath = strings.TrimSpace(filePath)
	if filePath == "" {
		return "", 0
	}
	f, err := os.Open(filePath)
	if err != nil {
		return "", 0
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || fi.IsDir() {
		return "", 0
	}
	mtimeMs := fi.ModTime().UnixMilli()
	const tailWindow int64 = 64 * 1024
	if fi.Size() > tailWindow {
		if _, sErr := f.Seek(-tailWindow, io.SeekEnd); sErr == nil {
			// Discard partial first line after mid-file seek.
			r := bufio.NewReaderSize(f, 32*1024)
			_, _ = r.ReadBytes('\n')
			return scanClaudeTailReader(r), mtimeMs
		}
	}
	return scanClaudeTailReader(bufio.NewReaderSize(f, 32*1024)), mtimeMs
}

func scanClaudeTailReader(r *bufio.Reader) string {
	state := ""
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytesTrimRightCRLF(line)
			if len(trimmed) > 0 && trimmed[0] == '{' {
				var row struct {
					Type       string          `json:"type"`
					Subtype    string          `json:"subtype"`
					StopReason string          `json:"stop_reason"`
					Content    json.RawMessage `json:"content"`
					Message    struct {
						StopReason string          `json:"stop_reason"`
						Content    json.RawMessage `json:"content"`
					} `json:"message"`
				}
				if json.Unmarshal(trimmed, &row) == nil {
					rawContent := row.Message.Content
					if len(rawContent) == 0 {
						rawContent = row.Content
					}
					switch row.Type {
					case "user", "api-request":
						state = "running"
					case "assistant":
						sr := strings.TrimSpace(row.Message.StopReason)
						if sr == "" {
							sr = strings.TrimSpace(row.StopReason)
						}
						if claudeContentHasAskQuestion(rawContent) {
							state = "blocked"
						} else if sr == "tool_use" || claudeContentHasToolUse(rawContent) {
							state = "running"
						} else if sr == "end_turn" || sr == "stop_sequence" || sr == "max_tokens" || sr == "refusal" || claudeContentHasText(rawContent) {
							state = "idle"
						}
					case "system":
						if row.Subtype == "stop_hook_summary" {
							state = "idle"
						}
					case "error":
						state = "idle"
					}
				}
			}
		}
		if err != nil {
			break
		}
	}
	return state
}

func claudeContentHasToolUse(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var blocks []struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(raw, &blocks) != nil {
		return false
	}
	for _, b := range blocks {
		if b.Type == "tool_use" {
			return true
		}
	}
	return false
}

func claudeContentHasText(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return strings.TrimSpace(s) != ""
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &blocks) != nil {
		return false
	}
	for _, b := range blocks {
		if b.Type == "text" && strings.TrimSpace(b.Text) != "" {
			return true
		}
	}
	return false
}

func claudeContentHasAskQuestion(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var blocks []struct {
		Type string `json:"type"`
		Name string `json:"name"`
	}
	if json.Unmarshal(raw, &blocks) != nil {
		return false
	}
	for _, b := range blocks {
		if b.Type == "tool_use" {
			lower := strings.ToLower(strings.TrimSpace(b.Name))
			if lower == "ask_question" || lower == "askuserquestion" {
				return true
			}
		}
	}
	return false
}

func syncClaudeLiveAgents(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	const liveWatermarkID = "claude:live:watermark"
	nowMs := time.Now().UnixMilli()
	if !opts.FullScan {
		if src, err := st.GetTranscriptSource(ctx, liveWatermarkID); err == nil && src != nil {
			if nowMs-src.MtimeMs < 30_000 {
				return
			}
		}
	}
	// Record watermark before/after probe so a slow/missing `claude` binary is throttled for 30s.
	defer func() {
		_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID:    liveWatermarkID,
			Driver:      "claude-code",
			SessionURI:  "lap://claude-code/_live_watermark",
			SourceKind:  "watermark",
			Locator:     "claude agents",
			CursorToken: strconv.FormatInt(nowMs, 10),
			MtimeMs:     nowMs,
		})
	}()

	claudeBin := lapruntime.ResolveClaudeBinary()
	if claudeBin == "" {
		return
	}
	probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	cmd := exec.CommandContext(probeCtx, claudeBin, "agents", "--json", "--all")
	cmd.Env = lapruntime.FilteredClaudeEnv()
	out, err := cmd.Output()
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("claude agents probe failed: %v", err))
		return
	}
	rep.SourcesScanned++

	items := extractJSONObjectList(out, "agents", "sessions", "items", "data")
	for _, item := range items {
		id := stringFromMap(item, "sessionId", "session_id", "id")
		if id == "" {
			continue
		}
		uri := "lap://claude-code/" + id

		existing, getErr := st.GetSession(ctx, uri)
		caps := map[string]any{}
		if getErr == nil && existing != nil {
			caps = parseCapsMap(existing.CapabilitiesJSON)
		}

		rawStatus := stringFromMap(item, "status", "state")
		status := "stopped"
		ownership := "observed"
		if rawStatus != "" {
			status = mapExternalStatus(rawStatus)
			if status != "stopped" {
				ownership = "attached"
			}
		}
		lifecycleState := "terminal"
		switch status {
		case "running", "starting", "blocked":
			lifecycleState = "running"
		case "idle":
			lifecycleState = "idle"
		}
		pid := int(sqliteAnyToInt64(item["pid"]))

		// Never let an empty-status or passive `claude agents` entry demote an already live,
		// OS-PID-verified session (such as an active Claude Desktop Code tab from ~/.claude/sessions/*.json).
		existingLive := existing != nil &&
			((existing.PID > 0 && store.IsPIDAlive(existing.PID)) ||
				strings.HasPrefix(stringFromMap(caps, "statusSource"), "claude_session_descriptor"))
		forceStatus := rawStatus != "" && status != "stopped"
		if existingLive && (rawStatus == "" || status == "stopped") {
			status = existing.Status
			ownership = existing.Ownership
			if pid == 0 {
				pid = existing.PID
			}
			forceStatus = false
		} else {
			caps["lifecycleState"] = lifecycleState
			caps["statusSource"] = "claude_live_probe"
		}

		agentPath := stringFromMap(item, "path")
		if agentPath == "" {
			if name := stringFromMap(item, "agentName", "agent_name", "name"); name != "" {
				agentPath = "/root/" + name
			}
		}
		if kind := stringFromMap(item, "kind"); kind != "" {
			caps["kind"] = kind
		}
		capsJSON := marshalCapsMap(caps)
		updatedAt := parseTimestampMs(
			item["updatedAt"],
			parseTimestampMs(
				item["updated_at"],
				parseTimestampMs(
					item["startedAt"],
					parseTimestampMs(item["started_at"], time.Now().UnixMilli()),
				),
			),
		)
		sess := &store.Session{
			SessionURI:       uri,
			Driver:           "claude-code",
			Path:             agentPath,
			Ownership:        ownership,
			Cwd:              stringFromMap(item, "cwd", "projectPath", "workingDirectory"),
			GitBranch:        stringFromMap(item, "gitBranch", "git_branch", "branch"),
			PID:              pid,
			Status:           status,
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        updatedAt,
		}
		if upserted, err := upsertSessionPreserving(ctx, st, sess, forceStatus); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("claude live upsert %s: %v", sess.SessionURI, err))
		} else if upserted {
			rep.SessionsUpserted++
		}
	}

	// Note: `claude agents --json --all` lists configured agent definitions on many Claude Code versions
	// rather than active OS processes; live session demotion is governed strictly by OS PID liveness in
	// syncClaudeSessionDescriptors, never by absence from `claude agents`.
}

type fileWithMtime struct {
	path    string
	mtimeMs int64
}

func walkFilesWithMtime(root, suffix string, skipFile func(name string) bool) []fileWithMtime {
	return walkFilesWithMtimePruned(root, suffix, skipFile, 0)
}

func walkFilesWithMtimePruned(root, suffix string, skipFile func(name string) bool, dirWatermarkMs int64) []fileWithMtime {
	info, err := os.Stat(root)
	if err != nil || !info.IsDir() {
		return nil
	}
	lowerSuffix := strings.ToLower(suffix)
	cutoffMs := dirWatermarkMs - 2000
	var out []fileWithMtime
	// Never prune subdirectories by directory mtime: on POSIX/APFS, editing a file in place
	// does not update parent dir mtime, and creating a file in a nested directory
	// (e.g. claude-code-sessions/<org>/<acct>/local_*.json or projects/<slug>/<sid>/subagents/*.jsonl)
	// does not update ancestor dir mtime. Filter individual files by file mtime instead.
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.IsDir() {
			switch strings.ToLower(d.Name()) {
			case "skills-plugin", "rpm", "fonts", "outputs", "node_modules", ".git":
				return fs.SkipDir
			}
			return nil
		}
		name := d.Name()
		if !strings.HasSuffix(strings.ToLower(name), lowerSuffix) {
			return nil
		}
		if skipFile != nil && skipFile(name) {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return nil
		}
		mtimeMs := fi.ModTime().UnixMilli()
		if dirWatermarkMs > 0 && mtimeMs < cutoffMs {
			return nil
		}
		out = append(out, fileWithMtime{path: p, mtimeMs: mtimeMs})
		return nil
	})
	return out
}

// isClaudeParentSessionLive reports whether a subagent's parent (or ancestor up to 4 levels)
// is currently live and attached/managed (with a living OS PID when PID > 0).
func isClaudeParentSessionLive(ctx context.Context, st *store.Store, uriPrefix, parentSessionID string) bool {
	if st == nil || strings.TrimSpace(parentSessionID) == "" {
		return false
	}
	curURI := uriPrefix + strings.TrimSpace(parentSessionID)
	for depth := 0; depth < 4 && curURI != ""; depth++ {
		parent, err := st.GetSession(ctx, curURI)
		if err != nil || parent == nil {
			return false
		}
		if (parent.Ownership == "attached" || parent.Ownership == "managed" || parent.Ownership == "hosted") &&
			(parent.Status == "starting" || parent.Status == "idle" || parent.Status == "running" || parent.Status == "blocked") {
			if parent.PID == 0 || store.IsPIDAlive(parent.PID) {
				return true
			}
			return false
		}
		caps := parseCapsMap(parent.CapabilitiesJSON)
		nextParent := stringFromMap(caps, "parentUri", "parentSessionUri")
		if nextParent == "" || nextParent == curURI {
			return false
		}
		curURI = nextParent
	}
	return false
}

// resolveClaudeSubagentLineage determines whether a Claude JSONL file represents a nested/subagent
// session (supporting single- and multi-level `/subagents/` hierarchies as well as `isSidechain` lines),
// returning its collision-free subagent session ID, immediate parent session ID, and topology path.
func resolveClaudeSubagentLineage(filePath, lineSessionID, lineParentID, agentName string, isSidechain bool) (isSubagent bool, subagentID, parentSessionID, agentPath string) {
	normPath := filepath.ToSlash(filePath)
	parts := strings.Split(normPath, "/")
	baseID := deriveSessionIDFromFilename(filePath)

	// Walk all `/subagents/` segments to support both single-level
	// (`.../<parent-uuid>/subagents/agent-<id>.jsonl`) and multi-level nested subagents
	// (`.../<root-uuid>/subagents/agent-<p1>/subagents/agent-<c2>.jsonl`).
	var subagentIdx []int
	for i, seg := range parts {
		if seg == "subagents" && i > 0 && i < len(parts)-1 {
			subagentIdx = append(subagentIdx, i)
		}
	}
	if len(subagentIdx) > 0 {
		isSubagent = true
		lastIdx := subagentIdx[len(subagentIdx)-1]
		// Only treat parts[lastIdx-1] as parentSessionID when it is NOT the project slug
		// directly under `projects/` (e.g. `projects/-tmp-demo/subagents/agent.jsonl`).
		if lastIdx < 2 || parts[lastIdx-2] != "projects" {
			parentSessionID = strings.TrimSpace(parts[lastIdx-1])
		}
	}
	if isSidechain {
		isSubagent = true
	}

	if lp := strings.TrimSpace(lineParentID); lp != "" {
		lp = strings.TrimPrefix(lp, "lap://claude-code/")
		lp = strings.TrimPrefix(lp, "lap://claude-cowork/")
		lp = strings.TrimPrefix(lp, "lap://claude/")
		if lp != "" && lp != baseID {
			parentSessionID = lp
		}
	}
	if isSubagent && parentSessionID == "" {
		if ls := strings.TrimSpace(lineSessionID); ls != "" && ls != baseID {
			parentSessionID = ls
		}
	}

	if !isSubagent {
		return false, "", "", ""
	}

	subagentID = baseID
	if parentSessionID != "" && subagentID == parentSessionID {
		subagentID = parentSessionID + "__subagent"
	}

	leafLabel := strings.TrimSpace(agentName)
	if leafLabel == "" {
		leafLabel = strings.TrimPrefix(subagentID, "agent-")
		if leafLabel == "" {
			leafLabel = subagentID
		}
	}
	if len(subagentIdx) > 1 {
		var ancestors []string
		for _, idx := range subagentIdx[1:] {
			anc := strings.TrimSpace(parts[idx-1])
			if anc != "" {
				ancestors = append(ancestors, anc)
			}
		}
		if len(ancestors) > 0 {
			agentPath = "/root/" + strings.Join(ancestors, "/") + "/" + leafLabel
			return true, subagentID, parentSessionID, agentPath
		}
	}
	agentPath = "/root/" + leafLabel
	return true, subagentID, parentSessionID, agentPath
}

type claudeHeaderMeta struct {
	SessionID        string
	ParentID         string
	Cwd              string
	GitBranch        string
	AgentName        string
	IsSidechain      bool
	IdentityConflict bool
}

var errClaudeHeaderIdentityConflict = errors.New("claude header identity conflict")

func (m *claudeHeaderMeta) merge(other claudeHeaderMeta) {
	if m.SessionID == "" {
		m.SessionID = other.SessionID
	}
	if m.ParentID == "" {
		m.ParentID = other.ParentID
	}
	if m.Cwd == "" {
		m.Cwd = other.Cwd
	}
	if m.GitBranch == "" {
		m.GitBranch = other.GitBranch
	}
	if m.AgentName == "" {
		m.AgentName = other.AgentName
	}
	if other.IsSidechain {
		m.IsSidechain = true
	}
}

// parseClaudeHeaderObject decodes a single top-level JSON object via json.Decoder
// for BOTH <=1 MiB and >1 MiB Claude JSONL lines so field extraction, alias priority,
// optional-field type tolerance, and identity-conflict rejection are identical across
// the 1 MiB threshold.
func parseClaudeHeaderObject(dec *json.Decoder, stream *oversizedLineStream) (claudeHeaderMeta, bool, error) {
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		if stream != nil {
			return claudeHeaderMeta{}, false, classifyDecodeErr(stream, err)
		}
		return claudeHeaderMeta{}, false, nil
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return claudeHeaderMeta{}, false, nil
	}

	var (
		rawSessionID      string
		rawSessionIDSnake string
		seenSessionID     bool
		seenSessionSnake  bool
		rawParentID       string
		rawParentIDSnake  string
		rawParentURI      string
		rawCwd            string
		rawProjectPath    string
		rawWorkDir        string
		rawGitBranch      string
		rawGitBranchSnake string
		rawAgentName      string
		rawAgentNameSnake string
		rawIsSidechain    bool
		identityConflict  bool
	)
	recordSessionID := func(dst *string, seen *bool, val any, isContainer bool) {
		if isContainer {
			if *seen && *dst != "" {
				identityConflict = true
			}
			*seen = true
			return
		}
		s := ""
		if sv, ok := val.(string); ok {
			s = strings.TrimSpace(sv)
		}
		if *seen && *dst != s {
			identityConflict = true
		}
		*seen = true
		*dst = s
	}
	recordString := func(dst *string, val any) {
		if s, ok := val.(string); ok {
			*dst = strings.TrimSpace(s)
		}
	}

	for dec.More() {
		ktok, err := dec.Token()
		if err != nil {
			if stream != nil {
				return claudeHeaderMeta{}, false, classifyDecodeErr(stream, err)
			}
			return claudeHeaderMeta{}, false, nil
		}
		k, ok := ktok.(string)
		if !ok {
			return claudeHeaderMeta{}, false, nil
		}
		switch k {
		case "sessionId", "session_id",
			"parentSessionId", "parent_session_id", "parentUri",
			"cwd", "projectPath", "workingDirectory",
			"gitBranch", "git_branch",
			"agentName", "agent_name",
			"isSidechain":
			vtok, err := dec.Token()
			if err != nil {
				if stream != nil {
					return claudeHeaderMeta{}, false, classifyDecodeErr(stream, err)
				}
				return claudeHeaderMeta{}, false, nil
			}
			if d, isDelim := vtok.(json.Delim); isDelim {
				if err := skipDecoderContainer(dec, d, 1); err != nil {
					if stream != nil {
						return claudeHeaderMeta{}, false, classifyDecodeErr(stream, err)
					}
					return claudeHeaderMeta{}, false, nil
				}
				switch k {
				case "sessionId":
					recordSessionID(&rawSessionID, &seenSessionID, nil, true)
				case "session_id":
					recordSessionID(&rawSessionIDSnake, &seenSessionSnake, nil, true)
				}
				continue
			}
			switch k {
			case "sessionId":
				recordSessionID(&rawSessionID, &seenSessionID, vtok, false)
			case "session_id":
				recordSessionID(&rawSessionIDSnake, &seenSessionSnake, vtok, false)
			case "parentSessionId":
				recordString(&rawParentID, vtok)
			case "parent_session_id":
				recordString(&rawParentIDSnake, vtok)
			case "parentUri":
				recordString(&rawParentURI, vtok)
			case "cwd":
				recordString(&rawCwd, vtok)
			case "projectPath":
				recordString(&rawProjectPath, vtok)
			case "workingDirectory":
				recordString(&rawWorkDir, vtok)
			case "gitBranch":
				recordString(&rawGitBranch, vtok)
			case "git_branch":
				recordString(&rawGitBranchSnake, vtok)
			case "agentName":
				recordString(&rawAgentName, vtok)
			case "agent_name":
				recordString(&rawAgentNameSnake, vtok)
			case "isSidechain":
				if b, ok := vtok.(bool); ok {
					rawIsSidechain = b
				}
			}
		default:
			if err := skipDecoderValue(dec, 1); err != nil {
				if stream != nil {
					return claudeHeaderMeta{}, false, classifyDecodeErr(stream, err)
				}
				return claudeHeaderMeta{}, false, nil
			}
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		if stream != nil {
			return claudeHeaderMeta{}, false, classifyDecodeErr(stream, err)
		}
		return claudeHeaderMeta{}, false, nil
	}
	if d, ok := endTok.(json.Delim); !ok || d != '}' {
		return claudeHeaderMeta{}, false, nil
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		if stream != nil {
			return claudeHeaderMeta{}, false, classifyDecodeErr(stream, err)
		}
		return claudeHeaderMeta{}, false, nil
	}
	if stream != nil && stream.invalidUTF8 {
		return claudeHeaderMeta{}, false, nil
	}
	if identityConflict || (rawSessionID != "" && rawSessionIDSnake != "" && rawSessionID != rawSessionIDSnake) {
		return claudeHeaderMeta{}, false, errClaudeHeaderIdentityConflict
	}
	return claudeHeaderMeta{
		SessionID:   firstNonEmpty(rawSessionID, rawSessionIDSnake),
		ParentID:    firstNonEmpty(rawParentID, rawParentIDSnake, rawParentURI),
		Cwd:         firstNonEmpty(rawCwd, rawProjectPath, rawWorkDir),
		GitBranch:   firstNonEmpty(rawGitBranch, rawGitBranchSnake),
		AgentName:   firstNonEmpty(rawAgentName, rawAgentNameSnake),
		IsSidechain: rawIsSidechain,
	}, true, nil
}

// readClaudeJSONLHeaderFields scans up to maxLines of a Claude JSONL file to extract
// top-level session metadata, safely decoding >1 MiB first-turn records (such as
// pasted images) up to oversizedLineSkipCapBytes (16 MiB) without dropping the session.
func readClaudeJSONLHeaderFields(ctx context.Context, filePath string, maxLines int, needCwd bool) (meta claudeHeaderMeta, openErr error, unreadable bool) {
	if ctx != nil && ctx.Err() != nil {
		return meta, ctx.Err(), true
	}
	f, err := os.Open(filePath)
	if err != nil {
		return meta, err, !os.IsNotExist(err)
	}
	defer f.Close()

	r := bufio.NewReaderSize(f, 32*1024)
	isSubagentPath := strings.Contains(filepath.ToSlash(filePath), "/subagents/")
	remainingDrain := oversizedLineSkipCapBytes
	for i := 0; i < maxLines; i++ {
		var oversizedMeta claudeHeaderMeta
		var oversizedConflict bool
		line, rawConsumed, _, status, readErr := readBoundedLineClassified(ctx, r, maxRawHydrateBytes, remainingDrain, func(s *oversizedLineStream) (bool, error) {
			parsed, ok, perr := parseClaudeHeaderObject(json.NewDecoder(s), s)
			if errors.Is(perr, errClaudeHeaderIdentityConflict) {
				oversizedConflict = true
				return false, nil
			}
			if perr != nil || !ok {
				return false, perr
			}
			oversizedMeta = parsed
			return true, nil
		})
		if ctx != nil && ctx.Err() != nil {
			return claudeHeaderMeta{}, ctx.Err(), true
		}
		switch status {
		case lineOversizedSkipped:
			remainingDrain -= rawConsumed
			if remainingDrain < 0 {
				remainingDrain = 0
			}
			if meta.SessionID != "" && oversizedMeta.SessionID != "" && meta.SessionID != oversizedMeta.SessionID {
				return claudeHeaderMeta{IdentityConflict: true}, nil, true
			}
			meta.merge(oversizedMeta)
		case lineOK:
			if trimmed := bytes.TrimSpace(line); len(trimmed) > 0 {
				parsed, ok, perr := parseClaudeHeaderObject(json.NewDecoder(bytes.NewReader(trimmed)), nil)
				if errors.Is(perr, errClaudeHeaderIdentityConflict) {
					return claudeHeaderMeta{IdentityConflict: true}, nil, true
				}
				if ok {
					if meta.SessionID != "" && parsed.SessionID != "" && meta.SessionID != parsed.SessionID {
						return claudeHeaderMeta{IdentityConflict: true}, nil, true
					}
					meta.merge(parsed)
				}
			}
		default:
			if oversizedConflict {
				return claudeHeaderMeta{IdentityConflict: true}, nil, true
			}
			unreadable = true
			return meta, nil, unreadable
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			unreadable = true
			return meta, nil, unreadable
		}
		if meta.SessionID != "" {
			if needCwd {
				if meta.Cwd != "" && (!meta.IsSidechain || meta.AgentName != "") {
					break
				}
			} else if meta.IsSidechain || !isSubagentPath {
				break
			}
		}
		if readErr != nil {
			break
		}
	}
	return meta, nil, unreadable
}

func readClaudeJSONLHeaderMeta(filePath string, mtimeMs int64) *store.Session {
	return readClaudeJSONLHeaderMetaCtx(context.Background(), filePath, mtimeMs)
}

func readClaudeJSONLHeaderMetaCtx(ctx context.Context, filePath string, mtimeMs int64) *store.Session {
	meta, openErr, _ := readClaudeJSONLHeaderFields(ctx, filePath, 6, true)
	if openErr != nil {
		return nil
	}
	lineSessionID, lineParentID, cwd, gitBranch, agentName, isSidechain := meta.SessionID, meta.ParentID, meta.Cwd, meta.GitBranch, meta.AgentName, meta.IsSidechain

	isSubagent, subagentID, parentSessionID, agentPath := resolveClaudeSubagentLineage(filePath, lineSessionID, lineParentID, agentName, isSidechain)
	sessionID := lineSessionID
	var desktopSessionID string
	if isSubagent {
		sessionID = subagentID
	} else if strings.EqualFold(filepath.Base(filePath), "audit.jsonl") {
		metaSID, deskID := deriveCoworkAuditSessionID(filePath)
		desktopSessionID = deskID
		if metaSID != "" {
			sessionID = metaSID
		} else if sessionID == "" {
			sessionID = deskID
		}
	} else if sessionID == "" {
		// Always preserve filename fallback during session discovery so a Claude
		// rollout whose first line exceeds 16 MiB is never silently dropped.
		sessionID = deriveSessionIDFromFilename(filePath)
	}

	status := "stopped"
	ownership := "observed"
	lifecycleState := "terminal"
	statusSource := "claude_jsonl_historical"

	caps := map[string]any{
		"transcriptPath": filePath,
		"lifecycleState": lifecycleState,
		"statusSource":   statusSource,
	}
	if desktopSessionID != "" && desktopSessionID != sessionID {
		caps["desktopSessionId"] = desktopSessionID
	}
	if isSubagent {
		caps["isSubagent"] = true
		if parentSessionID != "" {
			caps["parentUri"] = "lap://claude-code/" + parentSessionID
		}
	}
	capsJSON := "{}"
	if b, err := json.Marshal(caps); err == nil {
		capsJSON = string(b)
	}

	return &store.Session{
		SessionURI:       "lap://claude-code/" + sessionID,
		Driver:           "claude-code",
		Path:             agentPath,
		Ownership:        ownership,
		Cwd:              cwd,
		GitBranch:        gitBranch,
		Status:           status,
		CapabilitiesJSON: capsJSON,
		UpdatedAt:        mtimeMs,
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func syncClaudeProjectJSONL(ctx context.Context, st *store.Store, claudeHome string, opts SyncOptions, maxBodyFiles int, rep *SyncReport) {
	scanStartMs := time.Now().UnixMilli()
	// 1. Uncapped metadata discovery pass (watermark-accelerated + dir-mtime pruned + parallel workers).
	watermark := int64(0)
	if !opts.FullScan {
		if src, err := st.GetTranscriptSource(ctx, "claude-projects:watermark"); err == nil && src != nil {
			watermark = src.MtimeMs
		}
	}
	allFiles := walkFilesWithMtimePruned(filepath.Join(claudeHome, "projects"), ".jsonl", nil, watermark)
	if len(allFiles) == 0 {
		if scanStartMs > watermark {
			_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
				SourceID:    "claude-projects:watermark",
				Driver:      "claude-code",
				SessionURI:  "lap://claude-code/_watermark",
				SourceKind:  "watermark",
				Locator:     filepath.Join(claudeHome, "projects"),
				CursorToken: strconv.FormatInt(scanStartMs, 10),
				MtimeMs:     scanStartMs,
			})
		}
		return
	}
	var changed []fileWithMtime
	maxMtime := watermark
	for _, f := range allFiles {
		if f.mtimeMs > maxMtime {
			maxMtime = f.mtimeMs
		}
		if f.mtimeMs > watermark {
			changed = append(changed, f)
		}
	}

	if len(changed) > 0 {
		workers := goruntime.NumCPU()
		if workers > 16 {
			workers = 16
		}
		if workers < 2 {
			workers = 2
		}
		jobs := make(chan fileWithMtime, len(changed))
		for _, f := range changed {
			jobs <- f
		}
		close(jobs)

		var mu sync.Mutex
		batch := make([]*store.Session, 0, len(changed))
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var local []*store.Session
				for f := range jobs {
					if ctx.Err() != nil {
						return
					}
					if sess := readClaudeJSONLHeaderMetaCtx(ctx, f.path, f.mtimeMs); sess != nil {
						local = append(local, sess)
					}
				}
				if len(local) > 0 {
					mu.Lock()
					batch = append(batch, local...)
					mu.Unlock()
				}
			}()
		}
		wg.Wait()

		if len(batch) > 0 {
			if err := st.UpsertSessionsBatchPassive(ctx, batch); err != nil {
				rep.Warnings = append(rep.Warnings, fmt.Sprintf("claude projects batch upsert: %v", err))
			} else {
				rep.SessionsUpserted += len(batch)
			}
		}
	}

	// 2. Eager full-text FTS5 body indexing on newest root/recent files (bounded unless --full).
	var bodyFiles []fileWithMtime
	if !opts.FullScan && watermark > 0 {
		cutoff := watermark - 2000
		for _, f := range allFiles {
			if f.mtimeMs >= cutoff {
				bodyFiles = append(bodyFiles, f)
			}
		}
	} else {
		bodyFiles = allFiles
	}
	sort.Slice(bodyFiles, func(i, j int) bool {
		if bodyFiles[i].mtimeMs != bodyFiles[j].mtimeMs {
			return bodyFiles[i].mtimeMs > bodyFiles[j].mtimeMs
		}
		return bodyFiles[i].path < bodyFiles[j].path
	})
	if maxBodyFiles > 0 && len(bodyFiles) > maxBodyFiles {
		bodyFiles = bodyFiles[:maxBodyFiles]
	}
	allBodiesOK := true
	for _, f := range bodyFiles {
		if ctx.Err() != nil {
			return
		}
		if !syncClaudeJSONLFile(ctx, st, f.path, "claude-code", "lap://claude-code/", rep) {
			allBodiesOK = false
		}
	}

	// Persist watermark only after all body indexing succeeds without cancellation
	// so failed or timed-out passes never permanently skip unindexed files on retry.
	if ctx.Err() != nil || !allBodiesOK {
		return
	}
	if scanStartMs > maxMtime {
		maxMtime = scanStartMs
	}
	if maxMtime > watermark {
		_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID:    "claude-projects:watermark",
			Driver:      "claude-code",
			SessionURI:  "lap://claude-code/_watermark",
			SourceKind:  "watermark",
			Locator:     filepath.Join(claudeHome, "projects"),
			CursorToken: strconv.FormatInt(maxMtime, 10),
			MtimeMs:     maxMtime,
		})
	}
}

func syncClaudeCoworkJSONL(ctx context.Context, st *store.Store, appSupport string, opts SyncOptions, maxFiles int, rep *SyncReport) {
	scanStartMs := time.Now().UnixMilli()
	const wmID = "claude-cowork-jsonl:watermark"
	var watermark int64
	if !opts.FullScan {
		if src, err := st.GetTranscriptSource(ctx, wmID); err == nil && src != nil {
			watermark = src.MtimeMs
		}
	}
	allFiles := walkFilesWithMtimePruned(filepath.Join(appSupport, "local-agent-mode-sessions"), ".jsonl", nil, watermark)
	if len(allFiles) == 0 {
		if scanStartMs > watermark {
			_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
				SourceID:    wmID,
				Driver:      "claude-cowork",
				SessionURI:  "lap://claude-cowork/_jsonl_watermark",
				SourceKind:  "watermark",
				Locator:     filepath.Join(appSupport, "local-agent-mode-sessions"),
				CursorToken: strconv.FormatInt(scanStartMs, 10),
				MtimeMs:     scanStartMs,
			})
		}
		return
	}
	sort.Slice(allFiles, func(i, j int) bool {
		if allFiles[i].mtimeMs != allFiles[j].mtimeMs {
			return allFiles[i].mtimeMs > allFiles[j].mtimeMs
		}
		return allFiles[i].path < allFiles[j].path
	})
	maxMtime := allFiles[0].mtimeMs
	if maxFiles > 0 && len(allFiles) > maxFiles {
		allFiles = allFiles[:maxFiles]
	}
	allBodiesOK := true
	for _, f := range allFiles {
		if ctx.Err() != nil {
			return
		}
		if !opts.FullScan && watermark > 0 && f.mtimeMs < watermark-2000 {
			continue
		}
		if !syncClaudeJSONLFile(ctx, st, f.path, "claude-cowork", "lap://claude-cowork/", rep) {
			allBodiesOK = false
		}
	}
	if ctx.Err() != nil || !allBodiesOK {
		return
	}
	if scanStartMs > maxMtime {
		maxMtime = scanStartMs
	}
	if maxMtime > watermark {
		_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID:    wmID,
			Driver:      "claude-cowork",
			SessionURI:  "lap://claude-cowork/_jsonl_watermark",
			SourceKind:  "watermark",
			Locator:     filepath.Join(appSupport, "local-agent-mode-sessions"),
			CursorToken: strconv.FormatInt(maxMtime, 10),
			MtimeMs:     maxMtime,
		})
	}
}

type claudeParsedEvent struct {
	turnID       string
	role         string
	kind         string
	toolName     string
	filesTouched []string
	text         string
	rawOffset    int64
	rawLen       int64
	createdAt    int64
}

func syncClaudeJSONLFile(ctx context.Context, st *store.Store, filePath, driver, uriPrefix string, rep *SyncReport) bool {
	rep.SourcesScanned++
	sourceID := driver + ":jsonl:" + filePath

	existingSrc, err := st.GetTranscriptSource(ctx, sourceID)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s get source %s: %v", driver, filePath, err))
		return false
	}

	// Self-heal pre-v0.1.7 subagent cursors where a `/subagents/agent-*.jsonl` file was previously
	// indexed under its parent's session URI: purge those polluted rows from the parent and reset
	// startOffset to 0 so the subagent is cleanly indexed under its own URI with parentUri populated.
	isSubPath, expectedSubID, expectedParentID, _ := resolveClaudeSubagentLineage(filePath, "", "", "", false)
	if isSubPath && existingSrc != nil && existingSrc.SessionURI != uriPrefix+expectedSubID {
		if err := st.PurgeSessionTranscriptEventsByRawSubstr(ctx, existingSrc.SessionURI, filePath); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s repair transcript source: %v", driver, err))
			return false
		}
		existingSrc = nil
	}

	startOffset := parseOffsetCursor(existingSrc)

	lines, newOffset, mtimeMs, err := readJSONLLinesIncremental(ctx, filePath, startOffset)
	if err != nil {
		if !os.IsNotExist(err) {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s read jsonl %s: %v", driver, filePath, err))
		}
		return isPermanentSourceReadErr(err)
	}
	if len(lines) == 0 && existingSrc != nil && newOffset == startOffset {
		if isSubPath && expectedParentID != "" {
			if existingSess, gErr := st.GetSession(ctx, uriPrefix+expectedSubID); gErr == nil && existingSess != nil {
				c := parseCapsMap(existingSess.CapabilitiesJSON)
				if stringFromMap(c, "parentUri") == "" {
					c["isSubagent"] = true
					c["parentUri"] = uriPrefix + expectedParentID
					existingSess.CapabilitiesJSON = marshalCapsMap(c)
					if err := st.UpsertSession(ctx, existingSess); err != nil {
						rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s repair subagent lineage: %v", driver, err))
						return false
					}
				}
			}
		}
		return true
	}

	sessionID := ""
	if existingSrc != nil && strings.HasPrefix(existingSrc.SessionURI, uriPrefix) {
		sessionID = strings.TrimPrefix(existingSrc.SessionURI, uriPrefix)
	}

	var lineSessionID, lineParentID, cwd, gitBranch, agentName string
	isSidechain := false
	var events []claudeParsedEvent

	for _, ln := range lines {
		if ctx.Err() != nil {
			return false
		}
		var obj map[string]any
		if err := json.Unmarshal(ln.Data, &obj); err != nil {
			continue
		}

		if sid := stringFromMap(obj, "sessionId", "session_id"); sid != "" {
			lineSessionID = sid
		}
		if pid := stringFromMap(obj, "parentSessionId", "parent_session_id", "parentUri"); pid != "" {
			lineParentID = pid
		}
		if c := stringFromMap(obj, "cwd", "projectPath", "workingDirectory"); c != "" {
			cwd = c
		}
		if b := stringFromMap(obj, "gitBranch", "git_branch"); b != "" {
			gitBranch = b
		}
		if sc, _ := obj["isSidechain"].(bool); sc {
			isSidechain = true
		}
		if an := stringFromMap(obj, "agentName", "agent_name"); an != "" {
			agentName = an
		}

		ts := parseTimestampMs(obj["timestamp"], parseTimestampMs(obj["created_at"], mtimeMs))
		turnID := claudeLineTurnID(obj)
		lineType := strings.ToLower(stringFromMap(obj, "type"))

		parsed := parseClaudeLineEvents(obj, lineType, turnID, ln.RawOffset, ln.RawLen, ts)
		events = append(events, parsed...)
	}

	isSubagent, subagentID, parentSessionID, agentPath := resolveClaudeSubagentLineage(filePath, lineSessionID, lineParentID, agentName, isSidechain)
	var desktopSessionID string
	if isSubagent {
		// Critical: NEVER let a subagent JSONL line's `sessionId` (which carries the parent UUID)
		// overwrite the subagent's own session URI or dump subagent events into the parent session!
		sessionID = subagentID
	} else if strings.EqualFold(filepath.Base(filePath), "audit.jsonl") {
		metaSID, deskID := deriveCoworkAuditSessionID(filePath)
		desktopSessionID = deskID
		if metaSID != "" {
			sessionID = metaSID
		} else {
			if lineSessionID != "" {
				sessionID = lineSessionID
			}
			if sessionID == "" || strings.EqualFold(sessionID, "audit") {
				sessionID = deskID
			}
		}
	} else {
		if lineSessionID != "" {
			sessionID = lineSessionID
		}
		if sessionID == "" {
			sessionID = deriveSessionIDFromFilename(filePath)
		}
	}
	if sessionID == "" {
		sessionID = deriveSessionIDFromFilename(filePath)
	}
	sessionURI := uriPrefix + sessionID

	// Self-heal pre-v0.1.19 Cowork audit.jsonl sources previously mis-indexed under lap://claude-cowork/audit.
	if existingSrc != nil && existingSrc.SessionURI != sessionURI && strings.HasSuffix(existingSrc.SessionURI, "/audit") {
		_ = st.PurgeSessionTranscriptEventsByRawSubstr(ctx, existingSrc.SessionURI, filePath)
		existingSrc = nil
	}

	existingSess, _ := st.GetSession(ctx, sessionURI)
	caps := map[string]any{}
	if existingSess != nil {
		caps = parseCapsMap(existingSess.CapabilitiesJSON)
	}
	caps["transcriptPath"] = filePath
	if desktopSessionID != "" && desktopSessionID != sessionID {
		caps["desktopSessionId"] = desktopSessionID
	}
	status := "stopped"
	ownership := "observed"
	forceStatus := false
	if isSubagent {
		caps["isSubagent"] = true
		if parentSessionID != "" {
			caps["parentUri"] = uriPrefix + parentSessionID
		}
		tailState, _ := InspectClaudeJSONLTailState(filePath)
		parentLive := parentSessionID != "" && isClaudeParentSessionLive(ctx, st, uriPrefix, parentSessionID)
		if parentLive && (tailState == "running" || tailState == "blocked") && time.Now().UnixMilli()-mtimeMs < 10*60*1000 {
			status = tailState
			ownership = "attached"
			caps["lifecycleState"] = "running"
			caps["statusSource"] = "claude_subagent_jsonl_live"
			forceStatus = true
		} else {
			status = "stopped"
			ownership = "observed"
			caps["lifecycleState"] = "terminal"
			caps["statusSource"] = "claude_subagent_jsonl_done"
			if existingSess != nil && existingSess.Status != "stopped" {
				forceStatus = true
			}
		}
	}
	if existingSess == nil || cwd != "" || gitBranch != "" || agentPath != "" || isSubagent || stringFromMap(caps, "transcriptPath") != filePath {
		sess := &store.Session{
			SessionURI:       sessionURI,
			Driver:           driver,
			Path:             agentPath,
			Ownership:        ownership,
			Cwd:              cwd,
			GitBranch:        gitBranch,
			Status:           status,
			CapabilitiesJSON: marshalCapsMap(caps),
			UpdatedAt:        mtimeMs,
		}
		if upserted, err := upsertSessionPreserving(ctx, st, sess, forceStatus); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s upsert session %s: %v", driver, sessionURI, err))
			return false
		} else if upserted && existingSess == nil {
			rep.SessionsUpserted++
		}
	}

	batch := make([]*store.TranscriptEvent, 0, len(events))
	for _, pe := range events {
		if ctx.Err() != nil {
			return false
		}
		batch = append(batch, &store.TranscriptEvent{
			SessionURI:   sessionURI,
			TurnID:       pe.turnID,
			Role:         pe.role,
			Kind:         pe.kind,
			ToolName:     pe.toolName,
			FilesTouched: marshalFilesTouched(pe.filesTouched),
			TextSnippet:  pe.text,
			RawFile:      filePath,
			RawOffset:    pe.rawOffset,
			RawLen:       pe.rawLen,
			CreatedAt:    pe.createdAt,
		})
	}
	inserted, err := st.CommitTranscriptDelta(ctx, existingSrc, &store.TranscriptSource{
		SourceID:    sourceID,
		Driver:      driver,
		SessionURI:  sessionURI,
		SourceKind:  "jsonl",
		Locator:     filePath,
		CursorToken: strconv.FormatInt(newOffset, 10),
		MtimeMs:     mtimeMs,
	}, batch)
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s commit transcript delta %s: %v", driver, sessionURI, err))
		return false
	}
	rep.EventsIndexed += inserted
	return true
}

func parseClaudeLineEvents(obj map[string]any, lineType, turnID string, rawOffset, rawLen, ts int64) []claudeParsedEvent {
	return parseClaudeLineEventsWithCap(obj, lineType, turnID, rawOffset, rawLen, ts, maxSnippetBytes)
}

func parseClaudeLineEventsWithCap(obj map[string]any, lineType, turnID string, rawOffset, rawLen, ts int64, maxBytes int) []claudeParsedEvent {
	// Standard Claude Code / Cowork message envelope: {type: "user"|"assistant"|"system", message: {role, content}}
	if msg, ok := obj["message"].(map[string]any); ok {
		role := normalizeRole(stringFromMap(msg, "role"), normalizeRole(lineType, "assistant"))
		return parseClaudeMessageContentWithCap(msg["content"], role, turnID, rawOffset, rawLen, ts, maxBytes)
	}

	// Fallback for flat audit lines (e.g., Cowork audit JSONL or system lines without nested message).
	switch lineType {
	case "user", "assistant", "system", "tool", "tool_use", "tool_result", "error", "message":
		role := normalizeRole(stringFromMap(obj, "role"), normalizeRole(lineType, "system"))
		if content, hasContent := obj["content"]; hasContent {
			if evs := parseClaudeMessageContentWithCap(content, role, turnID, rawOffset, rawLen, ts, maxBytes); len(evs) > 0 {
				return evs
			}
		}
		toolName := stringFromMap(obj, "tool_name", "toolName", "tool", "name")
		var files []string
		files = append(files, extractFilesFromMap(obj)...)
		if inp, ok := obj["input"].(map[string]any); ok {
			files = append(files, extractFilesFromMap(inp)...)
		}
		text := stringFromMap(obj, "text", "summary", "body", "message", "output")
		kind := "message"
		if lineType == "tool_use" || toolName != "" {
			kind = "tool_call"
		} else if lineType == "tool_result" {
			kind = "tool_result"
			role = "tool"
		} else if lineType == "error" {
			kind = "error"
		}
		if text == "" && toolName == "" {
			return nil
		}
		return []claudeParsedEvent{{
			turnID:       turnID,
			role:         role,
			kind:         kind,
			toolName:     toolName,
			filesTouched: files,
			text:         truncateSnippet(text, maxBytes),
			rawOffset:    rawOffset,
			rawLen:       rawLen,
			createdAt:    ts,
		}}
	default:
		// Generic audit line with role/text/content even if type is custom.
		if roleRaw := stringFromMap(obj, "role"); roleRaw != "" {
			role := normalizeRole(roleRaw, "assistant")
			if content, ok := obj["content"]; ok {
				return parseClaudeMessageContentWithCap(content, role, turnID, rawOffset, rawLen, ts, maxBytes)
			}
			if text := stringFromMap(obj, "text", "message"); text != "" {
				return []claudeParsedEvent{{
					turnID:    turnID,
					role:      role,
					kind:      "message",
					text:      truncateSnippet(text, maxBytes),
					rawOffset: rawOffset,
					rawLen:    rawLen,
					createdAt: ts,
				}}
			}
		}
	}
	return nil
}

func parseClaudeMessageContentWithCap(content any, role, turnID string, rawOffset, rawLen, ts int64, maxBytes int) []claudeParsedEvent {
	switch c := content.(type) {
	case string:
		text := truncateSnippet(c, maxBytes)
		if text == "" {
			return nil
		}
		return []claudeParsedEvent{{
			turnID:    turnID,
			role:      role,
			kind:      "message",
			text:      text,
			rawOffset: rawOffset,
			rawLen:    rawLen,
			createdAt: ts,
		}}

	case []any:
		var out []claudeParsedEvent
		for _, elem := range c {
			blk, ok := elem.(map[string]any)
			if !ok {
				continue
			}
			blkType := strings.ToLower(stringFromMap(blk, "type"))
			switch blkType {
			case "text":
				if text := truncateSnippet(stringFromMap(blk, "text"), maxBytes); text != "" {
					out = append(out, claudeParsedEvent{
						turnID:    turnID,
						role:      role,
						kind:      "message",
						text:      text,
						rawOffset: rawOffset,
						rawLen:    rawLen,
						createdAt: ts,
					})
				}

			case "thinking":
				if text := truncateSnippet(stringFromMap(blk, "thinking", "text"), maxBytes); text != "" {
					out = append(out, claudeParsedEvent{
						turnID:    turnID,
						role:      role,
						kind:      "thinking",
						text:      text,
						rawOffset: rawOffset,
						rawLen:    rawLen,
						createdAt: ts,
					})
				}

			case "tool_use":
				toolName := stringFromMap(blk, "name")
				var files []string
				var inputStr string
				if inp, ok := blk["input"].(map[string]any); ok {
					files = append(files, extractFilesFromMap(inp)...)
					if b, err := json.Marshal(inp); err == nil {
						inputStr = string(b)
					}
				}
				snippet := strings.TrimSpace(toolName + " " + inputStr)
				out = append(out, claudeParsedEvent{
					turnID:       turnID,
					role:         "assistant",
					kind:         "tool_call",
					toolName:     toolName,
					filesTouched: files,
					text:         truncateSnippet(snippet, maxBytes),
					rawOffset:    rawOffset,
					rawLen:       rawLen,
					createdAt:    ts,
				})

			case "tool_result":
				kind := "tool_result"
				if isErr, _ := blk["is_error"].(bool); isErr {
					kind = "error"
				}
				resText := extractToolResultContent(blk["content"])
				out = append(out, claudeParsedEvent{
					turnID:    turnID,
					role:      "tool",
					kind:      kind,
					text:      truncateSnippet(resText, maxBytes),
					rawOffset: rawOffset,
					rawLen:    rawLen,
					createdAt: ts,
				})
			}
		}
		return out
	}
	return nil
}

func extractToolResultContent(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, elem := range c {
			if m, ok := elem.(map[string]any); ok {
				if t := stringFromMap(m, "text", "content"); t != "" {
					parts = append(parts, t)
				}
			} else if s, ok := elem.(string); ok && strings.TrimSpace(s) != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, "\n")
	case map[string]any:
		if t := stringFromMap(c, "text", "content", "output"); t != "" {
			return t
		}
	}
	return ""
}

func isClaudeNonSessionJSON(name string) bool {
	switch strings.ToLower(name) {
	case "scheduled-tasks.json", "tasks.json", "manifest.json", "plugin.json",
		"cowork-gb-cache.json", "remote-session-spaces.json", ".claude.json",
		"android.json", "ios.json", "package.json", "tsconfig.json":
		return true
	}
	return false
}

func deriveCoworkAuditSessionID(auditFilePath string) (canonicalID string, desktopID string) {
	parentDir := filepath.Dir(auditFilePath)
	parentName := strings.TrimSpace(filepath.Base(parentDir))
	if parentName != "" && parentName != "." && parentName != string(filepath.Separator) {
		desktopID = parentName
	}
	metaPath := parentDir + ".json"
	if data, err := os.ReadFile(metaPath); err == nil && len(data) > 0 {
		var meta claudeDesktopMeta
		if json.Unmarshal(data, &meta) == nil {
			if rawDesk := firstNonEmpty(meta.SessionID, meta.SessionIDSnake); strings.HasPrefix(rawDesk, "local_") {
				desktopID = rawDesk
			}
			canonicalID = firstNonEmpty(meta.CLISessionID, meta.SessionID, meta.SessionIDSnake, meta.ID)
		}
	}
	return canonicalID, desktopID
}

type claudeDesktopMeta struct {
	SessionID        string          `json:"sessionId"`
	SessionIDSnake   string          `json:"session_id"`
	CLISessionID     string          `json:"cliSessionId"`
	ID               string          `json:"id"`
	PermissionMode   string          `json:"permissionMode"`
	Cwd              string          `json:"cwd"`
	ProjectPath      string          `json:"projectPath"`
	WorkingDirectory string          `json:"workingDirectory"`
	OriginCwd        string          `json:"originCwd"`
	GitBranch        string          `json:"gitBranch"`
	GitBranchSnake   string          `json:"git_branch"`
	Branch           string          `json:"branch"`
	LastActivityAt   any             `json:"lastActivityAt"`
	UpdatedAt        any             `json:"updatedAt"`
	UpdatedAtSnake   any             `json:"updated_at"`
	Title            string          `json:"title"`
	Name             string          `json:"name"`
	Model            string          `json:"model"`
	IsArchived       bool            `json:"isArchived"`
	PostTurnSummary  string          `json:"postTurnSummary"`
	SpawnedFrom      json.RawMessage `json:"spawnedFrom"`
}

func syncClaudeDesktopMetadata(ctx context.Context, st *store.Store, appSupport, driver, uriPrefix, subDir, watermarkID string, opts SyncOptions, rep *SyncReport) {
	scanStartMs := time.Now().UnixMilli()
	watermark := int64(0)
	if !opts.FullScan {
		if src, err := st.GetTranscriptSource(ctx, watermarkID); err == nil && src != nil {
			watermark = src.MtimeMs
		}
	}
	// Strictly scan only .json session files (never touch any .key or non-session config files).
	allFiles := walkFilesWithMtimePruned(filepath.Join(appSupport, subDir), ".json", isClaudeNonSessionJSON, watermark)
	if len(allFiles) == 0 {
		if scanStartMs > watermark {
			_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
				SourceID:    watermarkID,
				Driver:      driver,
				SessionURI:  uriPrefix + "_watermark",
				SourceKind:  "watermark",
				Locator:     filepath.Join(appSupport, subDir),
				CursorToken: strconv.FormatInt(scanStartMs, 10),
				MtimeMs:     scanStartMs,
			})
		}
		return
	}

	var changed []fileWithMtime
	maxMtime := watermark
	for _, f := range allFiles {
		if f.mtimeMs > maxMtime {
			maxMtime = f.mtimeMs
		}
		if f.mtimeMs > watermark {
			changed = append(changed, f)
		}
	}
	if len(changed) == 0 {
		if scanStartMs > watermark {
			_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
				SourceID:    watermarkID,
				Driver:      driver,
				SessionURI:  uriPrefix + "_watermark",
				SourceKind:  "watermark",
				Locator:     filepath.Join(appSupport, subDir),
				CursorToken: strconv.FormatInt(scanStartMs, 10),
				MtimeMs:     scanStartMs,
			})
		}
		return
	}
	rep.SourcesScanned += len(changed)

	workers := goruntime.NumCPU()
	if workers > 16 {
		workers = 16
	}
	if workers < 2 {
		workers = 2
	}
	jobs := make(chan fileWithMtime, len(changed))
	for _, f := range changed {
		jobs <- f
	}
	close(jobs)

	var mu sync.Mutex
	batch := make([]*store.Session, 0, len(changed))
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]*store.Session, 0, 64)
			for f := range jobs {
				if ctx.Err() != nil {
					return
				}
				data, err := os.ReadFile(f.path)
				if err != nil || len(data) == 0 {
					continue
				}
				var meta claudeDesktopMeta
				if err := json.Unmarshal(data, &meta); err != nil {
					continue
				}
				sessionID := firstNonEmpty(meta.CLISessionID, meta.SessionID, meta.SessionIDSnake, meta.ID)
				if sessionID == "" {
					// Skip arbitrary non-session JSON artifacts that carry no session identifiers unless named local_*.json.
					derived := deriveSessionIDFromFilename(f.path)
					if !strings.HasPrefix(derived, "local_") && strings.Count(derived, "-") < 4 {
						continue
					}
					sessionID = derived
				}
				updatedAt := parseTimestampMs(
					meta.LastActivityAt,
					parseTimestampMs(meta.UpdatedAt, parseTimestampMs(meta.UpdatedAtSnake, f.mtimeMs)),
				)
				caps := map[string]any{
					"desktopSource": subDir,
				}
				if rawDeskID := firstNonEmpty(meta.SessionID, meta.SessionIDSnake); strings.HasPrefix(rawDeskID, "local_") && rawDeskID != sessionID {
					caps["desktopSessionId"] = rawDeskID
				} else if baseDeskID := deriveSessionIDFromFilename(f.path); strings.HasPrefix(baseDeskID, "local_") && baseDeskID != sessionID {
					caps["desktopSessionId"] = baseDeskID
				}
				if pm := strings.TrimSpace(meta.PermissionMode); pm != "" {
					caps["permissionMode"] = pm
				}
				if driver == "claude-cowork" {
					auditCand := filepath.Join(strings.TrimSuffix(f.path, filepath.Ext(f.path)), "audit.jsonl")
					if fi, aErr := os.Stat(auditCand); aErr == nil && !fi.IsDir() {
						caps["transcriptPath"] = auditCand
					}
				}
				if t := firstNonEmpty(meta.Title, meta.Name); t != "" {
					caps["title"] = t
				}
				if m := strings.TrimSpace(meta.Model); m != "" {
					caps["model"] = m
				}
				if meta.IsArchived {
					caps["archived"] = true
				}
				if s := strings.TrimSpace(meta.PostTurnSummary); s != "" {
					caps["preview"] = truncateSnippet(s, 512)
				}
				if len(meta.SpawnedFrom) > 0 && string(meta.SpawnedFrom) != "null" && string(meta.SpawnedFrom) != "\"\"" {
					caps["isSubagent"] = true
					var parentStr string
					if json.Unmarshal(meta.SpawnedFrom, &parentStr) == nil && strings.TrimSpace(parentStr) != "" {
						caps["parentUri"] = uriPrefix + strings.TrimSpace(parentStr)
					} else {
						var parentObj map[string]any
						if json.Unmarshal(meta.SpawnedFrom, &parentObj) == nil {
							if pid := stringFromMap(parentObj, "cliSessionId", "sessionId", "session_id", "id"); pid != "" {
								caps["parentUri"] = uriPrefix + pid
							}
						}
					}
				}
				caps["statusSource"] = "claude_desktop_meta"
				capsJSON := "{}"
				if b, err := json.Marshal(caps); err == nil {
					capsJSON = string(b)
				}
				local = append(local, &store.Session{
					SessionURI:       uriPrefix + sessionID,
					Driver:           driver,
					Ownership:        "observed",
					Cwd:              firstNonEmpty(meta.Cwd, meta.ProjectPath, meta.WorkingDirectory, meta.OriginCwd),
					GitBranch:        firstNonEmpty(meta.GitBranch, meta.GitBranchSnake, meta.Branch),
					Status:           "stopped",
					CapabilitiesJSON: capsJSON,
					UpdatedAt:        updatedAt,
				})
			}
			if len(local) > 0 {
				mu.Lock()
				batch = append(batch, local...)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(batch) > 0 {
		if err := st.UpsertSessionsBatchPassive(ctx, batch); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("%s desktop batch upsert: %v", driver, err))
		} else {
			rep.SessionsUpserted += len(batch)
		}
	}
	_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID:    watermarkID,
		Driver:      driver,
		SessionURI:  uriPrefix + "_watermark",
		SourceKind:  "watermark",
		Locator:     filepath.Join(appSupport, subDir),
		CursorToken: strconv.FormatInt(maxMtime, 10),
		MtimeMs:     maxMtime,
	})
}

func resolveClaudeTopLevelTranscriptPath(claudeHome, sid string) string {
	if claudeHome == "" || sid == "" {
		return ""
	}
	if matches, _ := filepath.Glob(filepath.Join(claudeHome, "projects", "*", sid+".jsonl")); len(matches) > 0 {
		for _, p := range matches {
			if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
				return p
			}
		}
	}
	return ""
}

// ResolveClaudeTranscriptPath locates a Claude Code or Claude Cowork JSONL transcript on disk
// from a session URI or raw session ID.
func ResolveClaudeTranscriptPath(driver, uriOrID string) string {
	sid := strings.TrimSpace(uriOrID)
	sid = strings.TrimPrefix(sid, "lap://claude-code/")
	sid = strings.TrimPrefix(sid, "lap://claude-cowork/")
	sid = strings.TrimPrefix(sid, "lap://claude/")
	if sid == "" {
		return ""
	}
	drv := strings.ToLower(strings.TrimSpace(driver))
	if drv == "claude-cowork" {
		if appSupport := ClaudeAppSupport(); appSupport != "" {
			root := filepath.Join(appSupport, "local-agent-mode-sessions")
			var found string
			_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
				if err != nil {
					return nil
				}
				if d.IsDir() {
					switch strings.ToLower(d.Name()) {
					case "skills-plugin", "rpm", "fonts", "outputs", "node_modules", ".git":
						return fs.SkipDir
					}
					return nil
				}
				name := d.Name()
				if strings.EqualFold(name, sid+".jsonl") {
					found = p
					return fs.SkipAll
				}
				if strings.EqualFold(name, "audit.jsonl") {
					parentBase := filepath.Base(filepath.Dir(p))
					if strings.EqualFold(parentBase, sid) || strings.EqualFold(parentBase, "local_"+sid) {
						found = p
						return fs.SkipAll
					}
				}
				if strings.HasSuffix(strings.ToLower(name), ".json") && !isClaudeNonSessionJSON(name) {
					if data, rErr := os.ReadFile(p); rErr == nil && len(data) > 0 {
						var meta claudeDesktopMeta
						if json.Unmarshal(data, &meta) == nil {
							if strings.EqualFold(strings.TrimSpace(meta.CLISessionID), sid) ||
								strings.EqualFold(strings.TrimSpace(meta.SessionID), sid) ||
								strings.EqualFold(strings.TrimSpace(meta.SessionIDSnake), sid) {
								cand := filepath.Join(strings.TrimSuffix(p, filepath.Ext(p)), "audit.jsonl")
								if fi, sErr := os.Stat(cand); sErr == nil && !fi.IsDir() {
									found = cand
									return fs.SkipAll
								}
							}
						}
					}
				}
				return nil
			})
			if found != "" {
				return found
			}
		}
	}
	if home := ClaudeHome(); home != "" {
		if p := resolveClaudeTopLevelTranscriptPath(home, sid); p != "" {
			return p
		}
		projectsRoot := filepath.Join(home, "projects")
		if subMatches, _ := filepath.Glob(filepath.Join(projectsRoot, "*", "*", "subagents", sid+".jsonl")); len(subMatches) > 0 {
			for _, p := range subMatches {
				if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
					return p
				}
			}
		}
		// Multi-level nested subagent fallback walk (bounded strictly to subagent IDs so
		// arbitrary non-existent UUIDs never trigger a full projects tree walk).
		if strings.HasPrefix(sid, "agent-") {
			var found string
			_ = filepath.WalkDir(projectsRoot, func(p string, d fs.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return nil
				}
				if strings.EqualFold(d.Name(), sid+".jsonl") {
					found = p
					return fs.SkipAll
				}
				return nil
			})
			if found != "" {
				return found
			}
		}
	}
	return ""
}
