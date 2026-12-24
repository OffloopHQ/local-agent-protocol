package indexer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/klauspost/compress/zstd"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// DeepSeekHarnessHome returns the DeepSeek Harness data directory
// ($LAP_DSH_HOME else $DSH_HOME else ~/.dsh when LAP_HOME is unset).
func DeepSeekHarnessHome() string {
	if v := strings.TrimSpace(os.Getenv("LAP_DSH_HOME")); v != "" {
		return filepath.Clean(v)
	}
	if v := strings.TrimSpace(os.Getenv("DSH_HOME")); v != "" {
		return filepath.Clean(v)
	}
	if strings.TrimSpace(os.Getenv("LAP_HOME")) != "" {
		return ""
	}
	home := userHome()
	if home == "" {
		return ""
	}
	return filepath.Join(home, ".dsh")
}

// parseDeepSeekSessionLogFilename strictly allowlists DeepSeek Harness session log files:
// session.jsonl, session.jsonl.zstd, session.v<N>.jsonl, session.v<N>.jsonl.zstd.
func parseDeepSeekSessionLogFilename(name string) (version int, compressed bool, ok bool) {
	lower := strings.ToLower(strings.TrimSpace(name))
	if strings.HasSuffix(lower, ".jsonl.zstd") {
		compressed = true
		lower = strings.TrimSuffix(lower, ".jsonl.zstd")
	} else if strings.HasSuffix(lower, ".jsonl") {
		compressed = false
		lower = strings.TrimSuffix(lower, ".jsonl")
	} else {
		return 0, false, false
	}
	if lower == "session" {
		return 0, compressed, true
	}
	if strings.HasPrefix(lower, "session.v") {
		verStr := strings.TrimPrefix(lower, "session.v")
		if verStr == "" {
			return 0, false, false
		}
		v, err := strconv.Atoi(verStr)
		if err != nil || v < 0 {
			return 0, false, false
		}
		return v, compressed, true
	}
	return 0, false, false
}

type dshSessionLogCandidate struct {
	sessionID  string
	sessionDir string
	logPath    string
	version    int
	compressed bool
	mtimeMs    int64
	size       int64
}

func findBestDeepSeekSessionLog(sessionDir string) (dshSessionLogCandidate, bool) {
	entries, err := os.ReadDir(sessionDir)
	if err != nil {
		return dshSessionLogCandidate{}, false
	}
	var best dshSessionLogCandidate
	found := false
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		ver, comp, ok := parseDeepSeekSessionLogFilename(e.Name())
		if !ok {
			continue
		}
		fi, err := e.Info()
		if err != nil || !fi.Mode().IsRegular() {
			continue
		}
		cand := dshSessionLogCandidate{
			sessionID:  filepath.Base(sessionDir),
			sessionDir: sessionDir,
			logPath:    filepath.Join(sessionDir, e.Name()),
			version:    ver,
			compressed: comp,
			mtimeMs:    fi.ModTime().UnixMilli(),
			size:       fi.Size(),
		}
		if !found || cand.version > best.version || (cand.version == best.version && cand.mtimeMs > best.mtimeMs) {
			best = cand
			found = true
		}
	}
	return best, found
}

// ResolveDeepSeekHarnessTranscriptPath locates the active log file and session directory for a
// DeepSeek Harness session ID or lap://deepseek-harness/<id> URI.
func ResolveDeepSeekHarnessTranscriptPath(sessionIDOrURI string) (logPath string, sessionDir string) {
	id := strings.TrimSpace(sessionIDOrURI)
	id = strings.TrimPrefix(id, "lap://deepseek-harness/")
	id = strings.TrimPrefix(id, "lap://dsh/")
	if id == "" || strings.Contains(id, "/") || strings.Contains(id, "\\") || id == "." || id == ".." {
		return "", ""
	}
	dshHome := DeepSeekHarnessHome()
	if dshHome == "" {
		return "", ""
	}
	sessionsRoot := filepath.Join(dshHome, "sessions")
	projEntries, err := os.ReadDir(sessionsRoot)
	if err != nil {
		return "", ""
	}
	var best dshSessionLogCandidate
	found := false
	for _, pe := range projEntries {
		if !pe.IsDir() {
			continue
		}
		candDir := filepath.Join(sessionsRoot, pe.Name(), id)
		if cand, ok := findBestDeepSeekSessionLog(candDir); ok {
			if !found || cand.mtimeMs > best.mtimeMs {
				best = cand
				found = true
			}
		}
	}
	if !found {
		return "", ""
	}
	return best.logPath, best.sessionDir
}

type dshWorkspaceInfo struct {
	cwdBySession map[string]string
	desktopSet   map[string]struct{}
	archivedSet  map[string]struct{}
}

func loadDeepSeekWorkspaceInfo(dshHome string) dshWorkspaceInfo {
	info := dshWorkspaceInfo{
		cwdBySession: map[string]string{},
		desktopSet:   map[string]struct{}{},
		archivedSet:  map[string]struct{}{},
	}
	if dshHome == "" {
		return info
	}
	data, err := os.ReadFile(filepath.Join(dshHome, "storages", "workspace.json"))
	if err != nil || len(data) == 0 {
		return info
	}
	var doc struct {
		Global struct {
			ArchivedSessionIDs []string `json:"archivedSessionIds"`
		} `json:"global"`
		Tables struct {
			Workspaces map[string]struct {
				Path       string   `json:"path"`
				SessionIDs []string `json:"sessionIds"`
			} `json:"workspaces"`
		} `json:"tables"`
	}
	if json.Unmarshal(data, &doc) != nil {
		return info
	}
	for _, sid := range doc.Global.ArchivedSessionIDs {
		if s := strings.TrimSpace(sid); s != "" {
			info.archivedSet[s] = struct{}{}
		}
	}
	for _, ws := range doc.Tables.Workspaces {
		wsPath := strings.TrimSpace(ws.Path)
		for _, sid := range ws.SessionIDs {
			s := strings.TrimSpace(sid)
			if s == "" {
				continue
			}
			info.desktopSet[s] = struct{}{}
			if wsPath != "" {
				info.cwdBySession[s] = wsPath
			}
		}
	}
	return info
}

type dshProjCacheMeta struct {
	cwd         string
	title       string
	createdAt   int64
	hasOpenTurn bool
	turnKnown   bool
	sandboxMode string
}

func loadLegacyDeepSeekProjCache(dshHome string) map[string]dshProjCacheMeta {
	out := map[string]dshProjCacheMeta{}
	if dshHome == "" {
		return out
	}
	data, err := os.ReadFile(filepath.Join(dshHome, "storages", "session_projcache.json"))
	if err != nil || len(data) == 0 {
		return out
	}
	var doc struct {
		Tables struct {
			Sessions map[string]struct {
				Identity struct {
					CreatedAt int64  `json:"createdAt"`
					Cwd       string `json:"cwd"`
				} `json:"identity"`
				Rows struct {
					Title struct {
						Val string `json:"val"`
					} `json:"title"`
				} `json:"rows"`
			} `json:"sessions"`
		} `json:"tables"`
	}
	if json.Unmarshal(data, &doc) != nil {
		return out
	}
	for sid, rec := range doc.Tables.Sessions {
		out[sid] = dshProjCacheMeta{
			cwd:       strings.TrimSpace(rec.Identity.Cwd),
			title:     strings.TrimSpace(rec.Rows.Title.Val),
			createdAt: rec.Identity.CreatedAt,
		}
	}
	return out
}

func loadDeepSeekSessionProjCache(dshHome, sessionID string, legacy map[string]dshProjCacheMeta) dshProjCacheMeta {
	if dshHome != "" && sessionID != "" {
		p := filepath.Join(dshHome, "storages", "session_projcache", "sessions", sessionID+".json")
		if data, err := os.ReadFile(p); err == nil && len(data) > 0 {
			var doc struct {
				Record struct {
					Identity struct {
						CreatedAt int64  `json:"createdAt"`
						Cwd       string `json:"cwd"`
					} `json:"identity"`
					Rows struct {
						Title struct {
							Val string `json:"val"`
						} `json:"title"`
						SandboxMode struct {
							Val string `json:"val"`
						} `json:"sandboxMode"`
						TurnBoundary struct {
							Val struct {
								OpenTurnStartSeq *int64 `json:"openTurnStartSeq"`
							} `json:"val"`
						} `json:"turnBoundary"`
						ApprovalState struct {
							Val struct {
								TurnOpen *bool `json:"turnOpen"`
							} `json:"val"`
						} `json:"approvalState"`
					} `json:"rows"`
				} `json:"record"`
			}
			if json.Unmarshal(data, &doc) == nil {
				meta := dshProjCacheMeta{
					cwd:         strings.TrimSpace(doc.Record.Identity.Cwd),
					title:       strings.TrimSpace(doc.Record.Rows.Title.Val),
					createdAt:   doc.Record.Identity.CreatedAt,
					sandboxMode: strings.TrimSpace(doc.Record.Rows.SandboxMode.Val),
				}
				if doc.Record.Rows.TurnBoundary.Val.OpenTurnStartSeq != nil {
					meta.hasOpenTurn = true
					meta.turnKnown = true
				} else if doc.Record.Rows.ApprovalState.Val.TurnOpen != nil {
					meta.hasOpenTurn = *doc.Record.Rows.ApprovalState.Val.TurnOpen
					meta.turnKnown = true
				}
				return meta
			}
		}
	}
	if legacy != nil {
		if m, ok := legacy[sessionID]; ok {
			return m
		}
	}
	return dshProjCacheMeta{}
}

func discoverDeepSeekSessionCandidates(dshHome string) []dshSessionLogCandidate {
	if dshHome == "" {
		return nil
	}
	sessionsRoot := filepath.Join(dshHome, "sessions")
	projEntries, err := os.ReadDir(sessionsRoot)
	if err != nil {
		return nil
	}
	var out []dshSessionLogCandidate
	for _, pe := range projEntries {
		if !pe.IsDir() || strings.HasPrefix(pe.Name(), ".") {
			continue
		}
		projDir := filepath.Join(sessionsRoot, pe.Name())
		sessEntries, err := os.ReadDir(projDir)
		if err != nil {
			continue
		}
		for _, se := range sessEntries {
			if !se.IsDir() || strings.HasPrefix(se.Name(), ".") {
				continue
			}
			sessDir := filepath.Join(projDir, se.Name())
			if cand, ok := findBestDeepSeekSessionLog(sessDir); ok {
				out = append(out, cand)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].mtimeMs != out[j].mtimeMs {
			return out[i].mtimeMs > out[j].mtimeMs
		}
		return out[i].logPath < out[j].logPath
	})
	return out
}

// isZstdFile checks extension or Zstandard magic bytes (0x28 0xB5 0x2F 0xFD).
func isZstdFile(path string) bool {
	if strings.HasSuffix(strings.ToLower(path), ".zstd") || strings.HasSuffix(strings.ToLower(path), ".zst") {
		return true
	}
	f, err := os.Open(path)
	if err != nil {
		return false
	}
	defer f.Close()
	var magic [4]byte
	n, _ := io.ReadFull(f, magic[:])
	return n == 4 && magic[0] == 0x28 && magic[1] == 0xB5 && magic[2] == 0x2F && magic[3] == 0xFD
}

// readDeepSeekZstdLines decompresses a single- or multi-frame Zstandard JSONL log in pure Go.
// If a live writer left an incomplete trailing frame, valid lines already decoded are preserved.
func readDeepSeekZstdLines(ctx context.Context, path string) ([]rawLine, int64, int64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, 0, 0, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, 0, info.ModTime().UnixMilli(), err
	}
	defer f.Close()

	dec, err := zstd.NewReader(f)
	if err != nil {
		return nil, 0, info.ModTime().UnixMilli(), err
	}
	defer dec.Close()

	br := bufio.NewReaderSize(dec, 64*1024)
	var lines []rawLine
	for {
		if err := ctx.Err(); err != nil {
			return nil, info.Size(), info.ModTime().UnixMilli(), err
		}
		chunk, readErr := br.ReadBytes('\n')
		if len(chunk) > 0 {
			trimmed := bytesTrimRightCRLF(chunk)
			if len(trimmed) > 0 && trimmed[0] == '{' && !isDeepSeekNoisyEventLine(trimmed) {
				cp := make([]byte, len(trimmed))
				copy(cp, trimmed)
				lines = append(lines, rawLine{
					Data:      cp,
					RawOffset: 0,
					RawLen:    0,
				})
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			// Tolerate torn-tail frames on active/crashed writers when valid lines were decoded.
			if len(lines) > 0 {
				break
			}
			return nil, info.Size(), info.ModTime().UnixMilli(), readErr
		}
	}
	return lines, info.Size(), info.ModTime().UnixMilli(), nil
}

// isDeepSeekNoisyEventLine performs a zero-allocation prefix/substring pre-filter to skip
// high-frequency streaming chunk events and internal telemetry records before JSON unmarshaling.
func isDeepSeekNoisyEventLine(line []byte) bool {
	head := line
	if len(head) > 96 {
		head = head[:96]
	}
	for _, tok := range [][]byte{
		[]byte(`"type":"assistant/chunk"`),
		[]byte(`"type":"reasoning-chunks"`),
		[]byte(`"type":"tool-call-chunks"`),
		[]byte(`"type":"text-chunks"`),
		[]byte(`"type":"session-log-`),
		[]byte(`"type":"step/start"`),
		[]byte(`"type":"step/end"`),
		[]byte(`"type":"job/registered"`),
		[]byte(`"type":"job/settled"`),
		[]byte(`"type":"agent/inbox/spliced"`),
		[]byte(`"type":"system/message"`),
		[]byte(`"type":"permission/preset"`),
		[]byte(`"type":"sandbox/mode"`),
		[]byte(`"type":"approval/policy"`),
		[]byte(`"type":"request/context"`),
	} {
		if bytes.Contains(head, tok) {
			return true
		}
	}
	return false
}

// peekDeepSeekHeader reads only the opening session header line of a DeepSeek Harness log
// (compressed or uncompressed) so fast discovery can extract cwd/createdAt cheaply.
func peekDeepSeekHeader(path string, compressed bool) (id, cwd string, createdAt int64) {
	f, err := os.Open(path)
	if err != nil {
		return "", "", 0
	}
	defer f.Close()

	var r io.Reader = f
	if compressed {
		dec, err := zstd.NewReader(f)
		if err != nil {
			return "", "", 0
		}
		defer dec.Close()
		r = dec
	}
	br := bufio.NewReaderSize(r, 8*1024)
	for i := 0; i < 4; i++ {
		line, err := br.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 && trimmed[0] == '{' {
			var hdr struct {
				Type      string `json:"type"`
				ID        string `json:"id"`
				Cwd       string `json:"cwd"`
				CreatedAt int64  `json:"createdAt"`
			}
			if json.Unmarshal(trimmed, &hdr) == nil && hdr.Type == "session" {
				return strings.TrimSpace(hdr.ID), strings.TrimSpace(hdr.Cwd), hdr.CreatedAt
			}
		}
		if err != nil {
			break
		}
	}
	return "", "", 0
}

type dshParsedEvent struct {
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

type dshTranscriptMeta struct {
	sessionID       string
	cwd             string
	title           string
	model           string
	parentSessionID string
	isSubagent      bool
	firstUser       string
	hasOpenTurn     bool
	sawTurnEvent    bool
	lastTurnReason  string
	createdAt       int64
	lastEventAt     int64
}

func extractDeepSeekContentBlocks(raw any) (texts []string, reasonings []string) {
	arr, ok := raw.([]any)
	if !ok {
		if s, ok := raw.(string); ok && strings.TrimSpace(s) != "" {
			return []string{strings.TrimSpace(s)}, nil
		}
		return nil, nil
	}
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		blockType := strings.ToLower(strings.TrimSpace(stringFromMap(m, "type")))
		switch blockType {
		case "text":
			if t := strings.TrimSpace(stringFromMap(m, "text")); t != "" {
				texts = append(texts, t)
			}
		case "reasoning", "thinking":
			if t := strings.TrimSpace(stringFromMap(m, "text", "thinking")); t != "" {
				reasonings = append(reasonings, t)
			}
		case "tool-result":
			nestedTexts, _ := extractDeepSeekContentBlocks(m["content"])
			texts = append(texts, nestedTexts...)
		}
	}
	return texts, reasonings
}

func parseDeepSeekHarnessLines(lines []rawLine, fallbackMtimeMs int64) (dshTranscriptMeta, []dshParsedEvent) {
	var meta dshTranscriptMeta
	var events []dshParsedEvent
	currentTurnID := ""

	for _, ln := range lines {
		if isDeepSeekNoisyEventLine(ln.Data) {
			continue
		}
		var obj map[string]any
		if json.Unmarshal(ln.Data, &obj) != nil {
			continue
		}
		evType := strings.TrimSpace(stringFromMap(obj, "type"))
		if evType == "" {
			continue
		}
		// Skip high-frequency streaming chunks and internal telemetry records.
		switch evType {
		case "assistant/chunk", "reasoning-chunks", "tool-call-chunks", "text-chunks",
			"step/start", "step/end", "agent/inbox/spliced", "system/message",
			"permission/preset", "sandbox/mode", "approval/policy", "request/context",
			"job/registered", "job/settled":
			continue
		}
		if strings.HasPrefix(evType, "session-log-") {
			continue
		}

		ts := parseTimestampMs(obj["time"], parseTimestampMs(obj["createdAt"], fallbackMtimeMs))
		if ts > meta.lastEventAt {
			meta.lastEventAt = ts
		}
		data, _ := obj["data"].(map[string]any)

		turnID := currentTurnID
		if data != nil {
			if turnNum, ok := data["turn"].(float64); ok && turnNum > 0 {
				turnID = fmt.Sprintf("turn-%d", int64(turnNum))
			}
		}

		switch evType {
		case "session":
			if id := stringFromMap(obj, "id"); id != "" {
				meta.sessionID = id
			}
			if cwd := stringFromMap(obj, "cwd"); cwd != "" {
				meta.cwd = cwd
			}
			if c := parseTimestampMs(obj["createdAt"], 0); c > 0 {
				meta.createdAt = c
			}
			if pid := stringFromMap(obj, "parentSessionId", "parentId"); pid != "" {
				meta.parentSessionID = pid
				meta.isSubagent = true
			}
			if depth, ok := obj["delegationDepth"].(float64); ok && depth > 0 {
				meta.isSubagent = true
			}
		case "session/title":
			if data != nil {
				if t := stringFromMap(data, "title"); t != "" {
					meta.title = t
				}
			}
		case "request/header":
			if data != nil {
				if hdr, ok := data["header"].(map[string]any); ok {
					if cfg, ok := hdr["config"].(map[string]any); ok {
						if m := stringFromMap(cfg, "model"); m != "" {
							meta.model = m
						}
					}
				}
			}
		case "turn/start":
			meta.sawTurnEvent = true
			meta.hasOpenTurn = true
			if turnID != "" {
				currentTurnID = turnID
			}
		case "turn/end":
			meta.sawTurnEvent = true
			meta.hasOpenTurn = false
			if data != nil {
				if reason, ok := data["reason"].(map[string]any); ok {
					meta.lastTurnReason = stringFromMap(reason, "kind")
				}
			}
		case "user/message":
			if data == nil {
				continue
			}
			rawContent := data["content"]
			if rawContent == nil {
				if msg, ok := data["message"].(map[string]any); ok {
					rawContent = msg["content"]
				}
			}
			texts, _ := extractDeepSeekContentBlocks(rawContent)
			text := strings.TrimSpace(strings.Join(texts, "\n"))
			if text == "" {
				continue
			}
			if meta.firstUser == "" {
				meta.firstUser = text
			}
			events = append(events, dshParsedEvent{
				turnID:    turnID,
				role:      "user",
				kind:      "message",
				text:      truncateSnippet(text, maxSnippetBytes),
				rawOffset: ln.RawOffset,
				rawLen:    ln.RawLen,
				createdAt: ts,
			})
		case "assistant/message":
			if data == nil {
				continue
			}
			msg, _ := data["message"].(map[string]any)
			if msg == nil {
				continue
			}
			texts, reasonings := extractDeepSeekContentBlocks(msg["content"])
			if len(reasonings) > 0 {
				events = append(events, dshParsedEvent{
					turnID:    turnID,
					role:      "assistant",
					kind:      "thinking",
					text:      truncateSnippet(strings.Join(reasonings, "\n"), maxSnippetBytes),
					rawOffset: ln.RawOffset,
					rawLen:    ln.RawLen,
					createdAt: ts,
				})
			}
			if len(texts) > 0 {
				events = append(events, dshParsedEvent{
					turnID:    turnID,
					role:      "assistant",
					kind:      "message",
					text:      truncateSnippet(strings.Join(texts, "\n"), maxSnippetBytes),
					rawOffset: ln.RawOffset,
					rawLen:    ln.RawLen,
					createdAt: ts,
				})
			}
		case "tool/call":
			if data == nil {
				continue
			}
			toolName := stringFromMap(data, "name")
			var files []string
			var argText string
			switch a := data["arguments"].(type) {
			case string:
				argText = a
				var argMap map[string]any
				if json.Unmarshal([]byte(a), &argMap) == nil {
					files = append(files, extractFilesFromMap(argMap)...)
				}
			case map[string]any:
				files = append(files, extractFilesFromMap(a)...)
				if b, err := json.Marshal(a); err == nil {
					argText = string(b)
				}
			}
			snippet := strings.TrimSpace(toolName + " " + argText)
			if toolName != "" || snippet != "" {
				events = append(events, dshParsedEvent{
					turnID:       turnID,
					role:         "assistant",
					kind:         "tool_call",
					toolName:     toolName,
					filesTouched: files,
					text:         truncateSnippet(snippet, maxSnippetBytes),
					rawOffset:    ln.RawOffset,
					rawLen:       ln.RawLen,
					createdAt:    ts,
				})
			}
		case "tool/result":
			if data == nil {
				continue
			}
			kind := "tool_result"
			if data["error"] != nil {
				kind = "error"
			}
			var texts []string
			if msg, ok := data["message"].(map[string]any); ok {
				if isErr, _ := msg["isError"].(bool); isErr {
					kind = "error"
				}
				texts, _ = extractDeepSeekContentBlocks(msg["content"])
			}
			text := strings.TrimSpace(strings.Join(texts, "\n"))
			if text == "" && kind == "error" {
				if eObj, ok := data["error"].(map[string]any); ok {
					text = stringFromMap(eObj, "message", "code")
				}
			}
			if text != "" || kind == "error" {
				events = append(events, dshParsedEvent{
					turnID:    turnID,
					role:      "tool",
					kind:      kind,
					text:      truncateSnippet(text, maxSnippetBytes),
					rawOffset: ln.RawOffset,
					rawLen:    ln.RawLen,
					createdAt: ts,
				})
			}
		}
	}

	return meta, events
}

func resolveDeepSeekHarnessLiveState(sessionDir string, proj dshProjCacheMeta, sawTranscriptTurn, transcriptOpenTurn bool) (status, ownership, lifecycleState, statusSource string) {
	lockHeld, lockKnown := isDeepSeekHarnessSessionLockHeld(sessionDir)
	if lockHeld {
		openTurn := false
		if sawTranscriptTurn {
			openTurn = transcriptOpenTurn
		} else if proj.turnKnown {
			openTurn = proj.hasOpenTurn
		}
		if openTurn {
			return "running", "attached", "running", "dsh_session_lock"
		}
		return "idle", "attached", "idle", "dsh_session_lock"
	}
	if lockKnown {
		return "stopped", "observed", "stopped", "dsh_session_lock_absent"
	}
	if sawTranscriptTurn && transcriptOpenTurn {
		return "running", "observed", "running", "dsh_transcript_tail"
	}
	return "stopped", "observed", "stopped", "dsh_transcript_eof"
}

func parseZstdCursor(src *store.TranscriptSource) (size, mtimeMs int64, emitted int, ok bool) {
	if src == nil || !strings.HasPrefix(src.CursorToken, "zstd:") {
		return 0, 0, 0, false
	}
	parts := strings.Split(strings.TrimPrefix(src.CursorToken, "zstd:"), ":")
	if len(parts) != 3 {
		return 0, 0, 0, false
	}
	s, e1 := strconv.ParseInt(parts[0], 10, 64)
	m, e2 := strconv.ParseInt(parts[1], 10, 64)
	c, e3 := strconv.Atoi(parts[2])
	if e1 != nil || e2 != nil || e3 != nil || c < 0 {
		return 0, 0, 0, false
	}
	return s, m, c, true
}

func syncDeepSeekHarness(ctx context.Context, st *store.Store, opts SyncOptions, rep *SyncReport) {
	dshHome := DeepSeekHarnessHome()
	if dshHome == "" {
		return
	}
	candidates := discoverDeepSeekSessionCandidates(dshHome)
	if len(candidates) == 0 {
		return
	}
	wsInfo := loadDeepSeekWorkspaceInfo(dshHome)
	legacyProj := loadLegacyDeepSeekProjCache(dshHome)

	maxFiles := effectiveMaxFiles(opts)
	cutoffMs := eagerRetentionCutoffMs(opts)
	eagerIndexed := 0

	for _, cand := range candidates {
		if ctx.Err() != nil {
			return
		}
		proj := loadDeepSeekSessionProjCache(dshHome, cand.sessionID, legacyProj)
		shouldIndexBody := (maxFiles == 0 || eagerIndexed < maxFiles) && (cutoffMs == 0 || cand.mtimeMs >= cutoffMs)
		if shouldIndexBody {
			eagerIndexed++
			syncDeepSeekHarnessSession(ctx, st, cand, proj, wsInfo, true, rep)
		} else {
			syncDeepSeekHarnessSession(ctx, st, cand, proj, wsInfo, false, rep)
		}
	}
}

func syncDeepSeekHarnessSession(
	ctx context.Context,
	st *store.Store,
	cand dshSessionLogCandidate,
	proj dshProjCacheMeta,
	wsInfo dshWorkspaceInfo,
	indexBody bool,
	rep *SyncReport,
) {
	if cand.logPath == "" || cand.sessionID == "" {
		return
	}
	uri := "lap://deepseek-harness/" + cand.sessionID
	surface := "cli"
	if _, ok := wsInfo.desktopSet[cand.sessionID]; ok {
		surface = "desktop"
	}
	_, archived := wsInfo.archivedSet[cand.sessionID]

	cwd := proj.cwd
	if cwd == "" {
		cwd = wsInfo.cwdBySession[cand.sessionID]
	}

	if !indexBody {
		if cwd == "" {
			_, hdrCwd, _ := peekDeepSeekHeader(cand.logPath, cand.compressed)
			if hdrCwd != "" {
				cwd = hdrCwd
			}
		}
		status, ownership, lifecycleState, statusSource := resolveDeepSeekHarnessLiveState(cand.sessionDir, proj, false, false)
		caps := map[string]any{
			"transcriptPath": cand.logPath,
			"surface":        surface,
			"lifecycleState": lifecycleState,
			"statusSource":   statusSource,
		}
		if proj.title != "" {
			caps["title"] = proj.title
		}
		if archived {
			caps["archived"] = true
		}
		capsJSON := "{}"
		if b, err := json.Marshal(caps); err == nil {
			capsJSON = string(b)
		}
		changed, err := upsertSessionPreserving(ctx, st, &store.Session{
			SessionURI:       uri,
			Driver:           "deepseek-harness",
			Ownership:        ownership,
			Cwd:              cwd,
			Status:           status,
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        cand.mtimeMs,
		}, true)
		if err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("deepseek-harness upsert %s: %v", uri, err))
		} else if changed {
			rep.SessionsUpserted++
		}
		return
	}

	rep.SourcesScanned++
	sourceID := "deepseek-harness:jsonl:" + cand.logPath
	src, _ := st.GetTranscriptSource(ctx, sourceID)

	var lines []rawLine
	var newCursor string
	var prevEmitted int
	var mtimeMs = cand.mtimeMs

	if cand.compressed || isZstdFile(cand.logPath) {
		if prevSize, prevMtime, emitted, ok := parseZstdCursor(src); ok && prevSize == cand.size && prevMtime == cand.mtimeMs {
			// Unchanged compressed file: refresh live lock status without decompressing.
			status, ownership, lifecycleState, statusSource := resolveDeepSeekHarnessLiveState(cand.sessionDir, proj, false, false)
			caps := map[string]any{
				"transcriptPath": cand.logPath,
				"surface":        surface,
				"lifecycleState": lifecycleState,
				"statusSource":   statusSource,
			}
			if existing, err := st.GetSession(ctx, uri); err == nil && existing != nil {
				for k, v := range parseCapsMap(existing.CapabilitiesJSON) {
					if _, set := caps[k]; !set {
						caps[k] = v
					}
				}
			}
			if proj.title != "" {
				caps["title"] = proj.title
			}
			if archived {
				caps["archived"] = true
			}
			if b, err := json.Marshal(caps); err == nil {
				if changed, uErr := upsertSessionPreserving(ctx, st, &store.Session{
					SessionURI:       uri,
					Driver:           "deepseek-harness",
					Ownership:        ownership,
					Cwd:              cwd,
					Status:           status,
					CapabilitiesJSON: string(b),
					UpdatedAt:        cand.mtimeMs,
				}, true); uErr == nil && changed {
					rep.SessionsUpserted++
				}
			}
			return
		} else if ok {
			prevEmitted = emitted
		}

		var err error
		lines, _, mtimeMs, err = readDeepSeekZstdLines(ctx, cand.logPath)
		if err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("deepseek-harness read %s: %v", cand.logPath, err))
			return
		}
	} else {
		startOffset := parseOffsetCursor(src)
		var nextOffset int64
		var err error
		lines, nextOffset, mtimeMs, err = readJSONLLinesIncremental(ctx, cand.logPath, startOffset)
		if err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("deepseek-harness read %s: %v", cand.logPath, err))
			return
		}
		if len(lines) == 0 && src != nil {
			// Still refresh live lock status on unchanged uncompressed file.
			status, ownership, lifecycleState, statusSource := resolveDeepSeekHarnessLiveState(cand.sessionDir, proj, false, false)
			if existing, gErr := st.GetSession(ctx, uri); gErr == nil && existing != nil {
				caps := parseCapsMap(existing.CapabilitiesJSON)
				caps["lifecycleState"] = lifecycleState
				caps["statusSource"] = statusSource
				if proj.title != "" {
					caps["title"] = proj.title
				}
				if b, err := json.Marshal(caps); err == nil {
					if changed, uErr := upsertSessionPreserving(ctx, st, &store.Session{
						SessionURI:       uri,
						Driver:           "deepseek-harness",
						Ownership:        ownership,
						Cwd:              cwd,
						Status:           status,
						CapabilitiesJSON: string(b),
						UpdatedAt:        mtimeMs,
					}, true); uErr == nil && changed {
						rep.SessionsUpserted++
					}
				}
			}
			return
		}
		newCursor = strconv.FormatInt(nextOffset, 10)
	}

	meta, parsed := parseDeepSeekHarnessLines(lines, mtimeMs)
	if meta.cwd != "" {
		cwd = meta.cwd
	}
	title := proj.title
	if meta.title != "" {
		title = meta.title
	}
	updatedAt := mtimeMs
	if meta.lastEventAt > updatedAt {
		updatedAt = meta.lastEventAt
	}
	status, ownership, lifecycleState, statusSource := resolveDeepSeekHarnessLiveState(cand.sessionDir, proj, meta.sawTurnEvent, meta.hasOpenTurn)

	caps := map[string]any{
		"transcriptPath": cand.logPath,
		"surface":        surface,
		"lifecycleState": lifecycleState,
		"statusSource":   statusSource,
	}
	if existing, err := st.GetSession(ctx, uri); err == nil && existing != nil {
		for k, v := range parseCapsMap(existing.CapabilitiesJSON) {
			if _, set := caps[k]; !set {
				caps[k] = v
			}
		}
	}
	if title != "" {
		caps["title"] = title
	}
	if meta.firstUser != "" {
		caps["preview"] = truncateSnippet(meta.firstUser, 300)
	}
	if meta.model != "" {
		caps["model"] = meta.model
	}
	if meta.isSubagent {
		caps["isSubagent"] = true
	}
	if meta.parentSessionID != "" {
		caps["parentUri"] = "lap://deepseek-harness/" + meta.parentSessionID
	}
	if archived {
		caps["archived"] = true
	}
	capsJSON := "{}"
	if b, err := json.Marshal(caps); err == nil {
		capsJSON = string(b)
	}

	changed, err := upsertSessionPreserving(ctx, st, &store.Session{
		SessionURI:       uri,
		Driver:           "deepseek-harness",
		Ownership:        ownership,
		Cwd:              cwd,
		Status:           status,
		CapabilitiesJSON: capsJSON,
		UpdatedAt:        updatedAt,
	}, true)
	if err != nil {
		rep.Warnings = append(rep.Warnings, fmt.Sprintf("deepseek-harness upsert %s: %v", uri, err))
		return
	}
	if changed {
		rep.SessionsUpserted++
	}

	toEmit := parsed
	if cand.compressed || isZstdFile(cand.logPath) {
		if prevEmitted > len(parsed) {
			// File was rewritten/truncated; avoid negative slice.
			prevEmitted = 0
		}
		toEmit = parsed[prevEmitted:]
		newCursor = fmt.Sprintf("zstd:%d:%d:%d", cand.size, cand.mtimeMs, len(parsed))
	}

	if len(toEmit) > 0 {
		nextSeq, err := st.NextTranscriptSeq(ctx, uri)
		if err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("deepseek-harness seq %s: %v", uri, err))
			return
		}
		batch := make([]*store.TranscriptEvent, 0, len(toEmit))
		for _, pe := range toEmit {
			batch = append(batch, &store.TranscriptEvent{
				SessionURI:   uri,
				TurnID:       pe.turnID,
				Seq:          nextSeq,
				Role:         pe.role,
				Kind:         pe.kind,
				ToolName:     pe.toolName,
				FilesTouched: marshalFilesTouched(pe.filesTouched),
				TextSnippet:  pe.text,
				RawFile:      cand.logPath,
				RawOffset:    pe.rawOffset,
				RawLen:       pe.rawLen,
				CreatedAt:    pe.createdAt,
			})
			nextSeq++
		}
		if err := st.InsertTranscriptEventsBatch(ctx, batch); err != nil {
			rep.Warnings = append(rep.Warnings, fmt.Sprintf("deepseek-harness insert %s: %v", uri, err))
			return
		}
		rep.EventsIndexed += len(batch)
	}

	_ = st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID:    sourceID,
		Driver:      "deepseek-harness",
		SessionURI:  uri,
		SourceKind:  "jsonl",
		Locator:     cand.logPath,
		CursorToken: newCursor,
		MtimeMs:     mtimeMs,
	})
}

func refreshDeepSeekHarnessSession(ctx context.Context, st *store.Store, sess *store.Session, rep *SyncReport) {
	if sess == nil {
		return
	}
	dshHome := DeepSeekHarnessHome()
	if dshHome == "" {
		return
	}
	sid := strings.TrimPrefix(sess.SessionURI, "lap://deepseek-harness/")
	sid = strings.TrimPrefix(sid, "lap://dsh/")
	caps := parseCapsMap(sess.CapabilitiesJSON)
	logPath := stringFromMap(caps, "transcriptPath")
	sessionDir := ""
	if logPath != "" {
		if fi, err := os.Stat(logPath); err == nil && !fi.IsDir() {
			sessionDir = filepath.Dir(logPath)
		} else {
			logPath = ""
		}
	}
	if logPath == "" {
		if nativeID := stringFromMap(caps, "nativeSessionId", "nativeConversationId", "nativeSessionUri"); nativeID != "" {
			logPath, sessionDir = ResolveDeepSeekHarnessTranscriptPath(nativeID)
		}
	}
	if logPath == "" {
		logPath, sessionDir = ResolveDeepSeekHarnessTranscriptPath(sid)
	}
	if logPath == "" || sessionDir == "" {
		return
	}
	cand, ok := findBestDeepSeekSessionLog(sessionDir)
	if !ok {
		return
	}
	cand.sessionID = sid
	wsInfo := loadDeepSeekWorkspaceInfo(dshHome)
	legacyProj := loadLegacyDeepSeekProjCache(dshHome)
	proj := loadDeepSeekSessionProjCache(dshHome, sid, legacyProj)
	syncDeepSeekHarnessSession(ctx, st, cand, proj, wsInfo, true, rep)
}

func loadDeepSeekHarnessEventsFromDisk(ctx context.Context, sessionURI, filePath string) ([]store.TranscriptEvent, error) {
	var lines []rawLine
	var mtimeMs int64
	var err error
	if isZstdFile(filePath) {
		lines, _, mtimeMs, err = readDeepSeekZstdLines(ctx, filePath)
	} else {
		lines, _, mtimeMs, err = readJSONLLinesIncremental(ctx, filePath, 0)
	}
	if err != nil {
		return nil, err
	}
	_, parsed := parseDeepSeekHarnessLines(lines, mtimeMs)
	out := make([]store.TranscriptEvent, 0, len(parsed))
	for i, pe := range parsed {
		out = append(out, store.TranscriptEvent{
			SessionURI:   sessionURI,
			TurnID:       pe.turnID,
			Seq:          i + 1,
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
	return out, nil
}

func fastDiscoverDeepSeekHarness(ctx context.Context, limit int) []store.Session {
	dshHome := DeepSeekHarnessHome()
	if dshHome == "" {
		return nil
	}
	candidates := discoverDeepSeekSessionCandidates(dshHome)
	if len(candidates) == 0 {
		return nil
	}
	if limit > 0 && len(candidates) > limit {
		candidates = candidates[:limit]
	}
	wsInfo := loadDeepSeekWorkspaceInfo(dshHome)
	legacyProj := loadLegacyDeepSeekProjCache(dshHome)

	out := make([]store.Session, 0, len(candidates))
	for _, cand := range candidates {
		if ctx.Err() != nil {
			return out
		}
		proj := loadDeepSeekSessionProjCache(dshHome, cand.sessionID, legacyProj)
		cwd := proj.cwd
		if cwd == "" {
			cwd = wsInfo.cwdBySession[cand.sessionID]
		}
		if cwd == "" {
			_, hdrCwd, _ := peekDeepSeekHeader(cand.logPath, cand.compressed)
			cwd = hdrCwd
		}
		surface := "cli"
		if _, ok := wsInfo.desktopSet[cand.sessionID]; ok {
			surface = "desktop"
		}
		status, ownership, lifecycleState, statusSource := resolveDeepSeekHarnessLiveState(cand.sessionDir, proj, false, false)
		caps := map[string]any{
			"transcriptPath": cand.logPath,
			"surface":        surface,
			"lifecycleState": lifecycleState,
			"statusSource":   statusSource,
		}
		if proj.title != "" {
			caps["title"] = proj.title
		}
		if _, archived := wsInfo.archivedSet[cand.sessionID]; archived {
			caps["archived"] = true
		}
		capsJSON := "{}"
		if b, err := json.Marshal(caps); err == nil {
			capsJSON = string(b)
		}
		out = append(out, store.Session{
			SessionURI:       "lap://deepseek-harness/" + cand.sessionID,
			Driver:           "deepseek-harness",
			Ownership:        ownership,
			Cwd:              cwd,
			Status:           status,
			CapabilitiesJSON: capsJSON,
			UpdatedAt:        cand.mtimeMs,
		})
	}
	return out
}
