package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

const (
	maxSnippetBytes          = 4096
	defaultMaxFilesPerDriver = 100
)

// SyncOptions controls cross-harness session discovery and transcript indexing.
// Session metadata discovery is always uncapped; MaxFilesPerDriver only caps
// eager full-text JSONL body indexing per sync pass (any older session is lazily
// indexed on demand by EnsureSessionIndexed when inspected or handed off).
type SyncOptions struct {
	IncludeCloud      bool
	FullScan          bool
	MaxFilesPerDriver int
	// Drivers optionally restricts SyncAll to a subset of provider drivers
	// (e.g. ["codex", "claude-code"]). Empty preserves the default all-driver scan.
	Drivers    []string
	OnProgress func(driver, message string, current, total int)
}

// NormalizeDriverName canonicalizes provider/driver aliases used across CLI, MCP,
// and external callers to LAP's canonical driver names.
func NormalizeDriverName(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "codex":
		return "codex"
	case "claude", "claude-code", "claude_code":
		return "claude-code"
	case "claude-cowork", "claude_cowork":
		return "claude-cowork"
	case "gemini", "gemini-cli", "gemini_cli":
		return "gemini-cli"
	case "opencode":
		return "opencode"
	case "antigravity", "agy":
		return "antigravity"
	case "grok-bot", "grokbot", "grok_bot":
		return "grok-bot"
	case "deepseek-harness", "deepseek_harness", "dsh", "deepseek":
		return "deepseek-harness"
	default:
		return strings.ToLower(strings.TrimSpace(raw))
	}
}

func emitProgress(opts SyncOptions, driver, message string, current, total int) {
	if opts.OnProgress != nil {
		opts.OnProgress(driver, message, current, total)
	}
}

// sqliteDBSignature returns a fast metadata signature combining (size, mtimeMs)
// of dbPath and its companion -wal file so unchanged SQLite DBs can be skipped on warm sync.
func sqliteDBSignature(dbPath string) string {
	var dbSize, dbMtime, walSize, walMtime int64
	if fi, err := os.Stat(dbPath); err == nil {
		dbSize = fi.Size()
		dbMtime = fi.ModTime().UnixMilli()
	}
	if fi, err := os.Stat(dbPath + "-wal"); err == nil {
		walSize = fi.Size()
		walMtime = fi.ModTime().UnixMilli()
	}
	return fmt.Sprintf("db:%d:%d|wal:%d:%d", dbSize, dbMtime, walSize, walMtime)
}

func effectiveMaxFiles(opts SyncOptions) int {
	if opts.FullScan {
		return 0
	}
	if opts.MaxFilesPerDriver > 0 {
		return opts.MaxFilesPerDriver
	}
	return defaultMaxFilesPerDriver
}

func eagerRetentionCutoffMs(opts SyncOptions) int64 {
	if opts.FullScan {
		return 0
	}
	days := store.DefaultRetentionOpts().RetentionDays
	if days <= 0 {
		return 0
	}
	return time.Now().Add(-time.Duration(days) * 24 * time.Hour).UnixMilli()
}

// SyncReport summarizes the outcome of a SyncAll pass.
type SyncReport struct {
	SessionsUpserted          int      `json:"sessionsUpserted"`
	EventsIndexed             int      `json:"eventsIndexed"`
	SourcesScanned            int      `json:"sourcesScanned"`
	CodexEventsUpgraded       int      `json:"codexEventsUpgraded,omitempty"`
	CodexUpgradePending       bool     `json:"codexUpgradePending,omitempty"`
	OversizedCompactedSkipped int      `json:"oversizedCompactedSkipped,omitempty"`
	OversizedDrainPaused      int      `json:"oversizedDrainPaused,omitempty"`
	Warnings                  []string `json:"warnings,omitempty"`
}

// SyncAll scans supported local agent harnesses (or only opts.Drivers when non-empty)
// and updates the LAP store incrementally.
func SyncAll(ctx context.Context, st *store.Store, opts SyncOptions) (*SyncReport, error) {
	rep := &SyncReport{}
	if err := ctx.Err(); err != nil {
		return rep, err
	}

	type driverTask struct {
		name    string
		message string
		run     func(context.Context, *store.Store, SyncOptions, *SyncReport)
	}
	allTasks := []driverTask{
		{name: "codex", message: "Syncing codex sessions", run: syncCodex},
		{name: "claude-code", message: "Syncing claude-code sessions", run: syncClaudeCode},
		{name: "claude-cowork", message: "Syncing claude-cowork sessions", run: syncClaudeCowork},
		{name: "gemini", message: "Syncing gemini sessions", run: syncGemini},
		{name: "opencode", message: "Syncing opencode sessions", run: syncOpenCode},
		{name: "antigravity", message: "Syncing antigravity sessions", run: syncAntigravity},
		{name: "grok-bot", message: "Syncing grok-bot sessions", run: syncGrokBot},
		{name: "deepseek-harness", message: "Syncing deepseek-harness sessions", run: syncDeepSeekHarness},
	}

	tasks := allTasks
	if len(opts.Drivers) > 0 {
		allowed := make(map[string]bool, len(opts.Drivers))
		for _, raw := range opts.Drivers {
			switch NormalizeDriverName(raw) {
			case "codex":
				allowed["codex"] = true
			case "claude-code":
				allowed["claude-code"] = true
			case "claude-cowork":
				allowed["claude-cowork"] = true
			case "gemini-cli":
				allowed["gemini"] = true
			case "opencode":
				allowed["opencode"] = true
			case "antigravity":
				allowed["antigravity"] = true
			case "grok-bot":
				allowed["grok-bot"] = true
			case "deepseek-harness":
				allowed["deepseek-harness"] = true
			}
		}
		tasks = make([]driverTask, 0, len(allowed))
		for _, t := range allTasks {
			if allowed[t.name] {
				tasks = append(tasks, t)
			}
		}
	}

	totalDrivers := len(tasks)
	for i, task := range tasks {
		if err := ctx.Err(); err != nil {
			return rep, err
		}
		emitProgress(opts, task.name, task.message, i+1, totalDrivers)
		task.run(ctx, st, opts, rep)
	}
	return rep, ctx.Err()
}

// SessionReadBatch shares discovery only within a single sequential read request.
// The zero value is ready for use. Never reuse it across requests.
type SessionReadBatch struct {
	claudeByURI map[string][]claudeSessionDescriptor
	candidates  map[string][]store.Session
}

// ResolveAndIndex resolves a selector, discovering only on a cold miss.
// Direct resolution already indexes the matched session.
func (b *SessionReadBatch) ResolveAndIndex(ctx context.Context, st *store.Store, selector string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sess, err := st.GetSession(ctx, selector)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = b.resolveSingleSessionDirect(ctx, st, selector)
		return err
	}
	if err != nil {
		return err
	}
	return b.ensureSessionIndexed(ctx, st, sess)
}

// EnsureSessionIndexed incrementally indexes a single session's transcript file on demand.
// Because transcript sync uses byte-offset cursors in transcript_sources, calling this on
// an already-indexed session is O(delta) and picks up newly appended live events.
func EnsureSessionIndexed(ctx context.Context, st *store.Store, sessionURI string) error {
	sess, err := st.GetSession(ctx, sessionURI)
	if err != nil {
		return err
	}
	var batch SessionReadBatch
	return batch.ensureSessionIndexed(ctx, st, sess)
}

func (b *SessionReadBatch) ensureSessionIndexed(ctx context.Context, st *store.Store, sess *store.Session) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	caps := parseCapsMap(sess.CapabilitiesJSON)
	rep := &SyncReport{}

	switch strings.ToLower(strings.TrimSpace(sess.Driver)) {
	case "codex":
		rolloutPath := stringFromMap(caps, "rolloutPath", "transcriptPath")
		if rolloutPath != "" {
			if fi, statErr := os.Stat(rolloutPath); statErr != nil || fi.IsDir() {
				rolloutPath = ""
			}
		}
		if rolloutPath == "" {
			if nativeID := stringFromMap(caps, "nativeThreadId", "nativeConversationId", "nativeSessionUri"); nativeID != "" {
				rolloutPath = ResolveCodexRolloutPath(nativeID)
			}
		}
		if rolloutPath == "" {
			rolloutPath = ResolveCodexRolloutPath(sess.SessionURI)
		}
		if rolloutPath != "" {
			if stringFromMap(caps, "rolloutPath") != rolloutPath {
				caps["rolloutPath"] = rolloutPath
				sess.CapabilitiesJSON = marshalCapsMap(caps)
				if err := st.UpsertSession(ctx, sess); err != nil {
					return err
				}
			}
			syncCodexJSONLFile(ctx, st, rolloutPath, rep)
			if ctx.Err() == nil && len(rep.Warnings) != 0 {
				return errors.New("failed to refresh Codex transcript index")
			}
		}
	case "claude-code", "claude", "claude-cowork":
		drv := sess.Driver
		if drv == "claude" {
			drv = "claude-code"
		}
		if drv == "claude-code" {
			if home := ClaudeHome(); home != "" {
				b.syncClaudeDescriptors(ctx, st, home, rep, sess)
				if err := ctx.Err(); err != nil {
					return err
				}
				if len(rep.Warnings) != 0 {
					return errors.New("failed to refresh Claude session status")
				}
				fresh, err := st.GetSession(ctx, sess.SessionURI)
				if err != nil {
					return err
				}
				sess = fresh
				caps = parseCapsMap(sess.CapabilitiesJSON)
			}
		}
		uriPrefix := "lap://" + drv + "/"
		transcriptPath := stringFromMap(caps, "transcriptPath")
		if transcriptPath != "" {
			if fi, statErr := os.Stat(transcriptPath); statErr != nil || fi.IsDir() {
				transcriptPath = ""
			}
		}
		if transcriptPath == "" {
			if nativeID := stringFromMap(caps, "nativeSessionId", "nativeConversationId", "nativeSessionUri", "desktopSessionId", "hostSessionId"); nativeID != "" {
				transcriptPath = ResolveClaudeTranscriptPath(drv, nativeID)
			}
		}
		if transcriptPath == "" {
			transcriptPath = ResolveClaudeTranscriptPath(drv, sess.SessionURI)
		}
		if transcriptPath != "" {
			if stringFromMap(caps, "transcriptPath") != transcriptPath {
				caps["transcriptPath"] = transcriptPath
				sess.CapabilitiesJSON = marshalCapsMap(caps)
				if err := st.UpsertSession(ctx, sess); err != nil {
					return err
				}
			}
			syncClaudeJSONLFile(ctx, st, transcriptPath, drv, uriPrefix, rep)
			if ctx.Err() == nil && len(rep.Warnings) != 0 {
				// Keep the cached history readable when the original source
				// is gone, but never mask a failed refresh as a current read.
				return errors.New("failed to refresh Claude transcript index")
			}
		}
	case "gemini-cli", "gemini":
		if p := stringFromMap(caps, "transcriptPath"); p != "" {
			if fi, statErr := os.Stat(p); statErr == nil && !fi.IsDir() {
				syncGeminiChatFile(ctx, st, p, fi.ModTime().UnixMilli(), rep)
			}
		}
	case "opencode":
		syncOpenCode(ctx, st, SyncOptions{MaxFilesPerDriver: 5}, rep)
	case "grok-bot":
		if p := stringFromMap(caps, "transcriptPath"); p != "" {
			agentID := strings.TrimPrefix(sess.SessionURI, "lap://grok-bot/")
			if agentID != "" {
				syncGrokBotTranscriptReplica(ctx, st, agentID, p, SyncOptions{}, rep)
			}
		} else {
			syncGrokBot(ctx, st, SyncOptions{MaxFilesPerDriver: 5}, rep)
		}
	case "deepseek-harness", "dsh":
		refreshDeepSeekHarnessSession(ctx, st, sess, rep)
	case "antigravity", "agy":
		if ReconcileManagedAntigravityBinding(ctx, st, sess) {
			caps = parseCapsMap(sess.CapabilitiesJSON)
		}
		var resolvedPath, resolvedSurface string
		if p := stringFromMap(caps, "transcriptPath"); p != "" {
			if _, ok := antigravityTranscriptFileInfo(p); ok {
				resolvedPath = p
			}
		}
		if resolvedPath == "" {
			if nativeConvID := stringFromMap(caps, "nativeConversationId"); nativeConvID != "" {
				resolvedPath, resolvedSurface = ResolveAntigravityTranscriptPath(nativeConvID)
			}
		}
		if resolvedPath == "" {
			if nativeURI := stringFromMap(caps, "nativeSessionUri"); nativeURI != "" {
				resolvedPath, resolvedSurface = ResolveAntigravityTranscriptPath(nativeURI)
			}
		}
		if resolvedPath == "" {
			resolvedPath, resolvedSurface = ResolveAntigravityTranscriptPath(sess.SessionURI)
		}
		if resolvedPath == "" {
			return nil
		}

		changed := false
		if stringFromMap(caps, "transcriptPath") != resolvedPath {
			caps["transcriptPath"] = resolvedPath
			changed = true
		}
		if resolvedSurface != "" {
			isManaged := sess.Ownership == "managed" || strings.TrimSpace(sess.SocketPath) != ""
			curSurface := stringFromMap(caps, "surface")
			if (!isManaged || curSurface == "") && !strings.EqualFold(curSurface, resolvedSurface) {
				caps["surface"] = resolvedSurface
				changed = true
			}
		}
		if changed {
			sess.CapabilitiesJSON = marshalCapsMap(caps)
			if err := st.UpsertSession(ctx, sess); err != nil {
				return err
			}
		}

		syncAntigravityTranscriptFile(ctx, st, resolvedPath, sess.SessionURI, rep)
		if ctx.Err() == nil && len(rep.Warnings) != 0 {
			return errors.New("failed to refresh Antigravity transcript index")
		}
	}
	return ctx.Err()
}

func userHome() string {
	h, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return h
}

// CodexHome returns the Codex config/state directory ($CODEX_HOME else ~/.codex).
func CodexHome() string {
	if v := strings.TrimSpace(os.Getenv("CODEX_HOME")); v != "" {
		return v
	}
	return filepath.Join(userHome(), ".codex")
}

// ClaudeHome returns the Claude Code config directory ($LAP_CLAUDE_HOME else $CLAUDE_CONFIG_DIR else ~/.claude).
func ClaudeHome() string {
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_HOME")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); v != "" {
		return v
	}
	return filepath.Join(userHome(), ".claude")
}

// ClaudeAppSupport returns the Claude Desktop Application Support directory.
func ClaudeAppSupport() string {
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_APPSUPPORT")); v != "" {
		return v
	}
	return filepath.Join(userHome(), "Library", "Application Support", "Claude")
}

// GeminiHome returns the Gemini CLI config directory ($LAP_GEMINI_HOME else ~/.gemini).
func GeminiHome() string {
	if v := strings.TrimSpace(os.Getenv("LAP_GEMINI_HOME")); v != "" {
		return v
	}
	return filepath.Join(userHome(), ".gemini")
}

// OpenCodeDataDir returns the OpenCode data directory ($LAP_OPENCODE_DATA_DIR else ~/.local/share/opencode).
func OpenCodeDataDir() string {
	if v := strings.TrimSpace(os.Getenv("LAP_OPENCODE_DATA_DIR")); v != "" {
		return v
	}
	return filepath.Join(userHome(), ".local", "share", "opencode")
}

// LiveCLIProbesDisabled returns true when live CLI subprocess probes should be skipped.
func LiveCLIProbesDisabled() bool {
	return os.Getenv("LAP_DISABLE_LIVE_CLI_PROBE") == "1"
}

type rawLine struct {
	Data      []byte
	RawOffset int64
	RawLen    int64
}

type jsonlReadResult struct {
	Lines            []rawLine
	NextOffset       int64
	OversizedSkipped int
	IncompleteTail   bool
	HitDrainBudget   bool
}

// readJSONLLinesIncremental reads complete lines starting at startOffset.
// If the file shrank below startOffset, it resets to 0.
func readJSONLLinesIncremental(ctx context.Context, path string, startOffset int64) ([]rawLine, int64, int64, error) {
	res, mtimeMs, err := readJSONLLinesIncrementalWithOptions(ctx, path, startOffset, false)
	return res.Lines, res.NextOffset, mtimeMs, err
}

func readJSONLLinesIncrementalWithOptions(ctx context.Context, path string, startOffset int64, allowCodexCompacted bool) (jsonlReadResult, int64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return jsonlReadResult{NextOffset: startOffset}, 0, err
	}
	size := info.Size()
	mtimeMs := info.ModTime().UnixMilli()

	if startOffset < 0 || startOffset > size {
		startOffset = 0
	}
	if startOffset == size {
		return jsonlReadResult{NextOffset: startOffset}, mtimeMs, nil
	}

	f, err := os.Open(path)
	if err != nil {
		return jsonlReadResult{NextOffset: startOffset}, mtimeMs, err
	}
	defer f.Close()

	if _, err := f.Seek(startOffset, io.SeekStart); err != nil {
		return jsonlReadResult{NextOffset: startOffset}, mtimeMs, err
	}

	res, err := readJSONLLinesFromReaderWithOptions(ctx, f, startOffset, allowCodexCompacted)
	return res, mtimeMs, err
}

func readJSONLLinesFromReaderWithOptions(ctx context.Context, src io.Reader, startOffset int64, allowCodexCompacted bool) (jsonlReadResult, error) {
	sc := newJSONLStreamScanner(ctx, src, startOffset, allowCodexCompacted, nil)
	res := jsonlReadResult{NextOffset: startOffset}
	for {
		ln, ok := sc.Next()
		if !ok {
			break
		}
		res.Lines = append(res.Lines, ln)
	}
	res.NextOffset = sc.curOffset
	res.OversizedSkipped = sc.oversizedSkipped
	switch sc.stop {
	case scanStopEOF:
		return res, nil
	case scanStopTruncatedTail, scanStopOversizedIncomplete:
		res.IncompleteTail = true
		return res, nil
	case scanStopDrainBudget:
		res.HitDrainBudget = true
		return res, nil
	case scanStopReadErr:
		return res, sc.stopErr
	default:
		return res, ErrRawSourceUnavailable
	}
}

func bytesTrimRightCRLF(b []byte) []byte {
	end := len(b)
	for end > 0 && (b[end-1] == '\n' || b[end-1] == '\r') {
		end--
	}
	return b[:end]
}

// collectFiles walks root and returns regular files with the given suffix,
// ordered newest-first by mtime and capped at maxFiles when maxFiles > 0.
func collectFiles(root, suffix string, maxFiles int) []string {
	type fileEntry struct {
		path  string
		mtime int64
	}
	info, err := os.Stat(root)
	if err != nil || !info.IsDir() {
		return nil
	}

	var entries []fileEntry
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if !strings.HasSuffix(strings.ToLower(d.Name()), strings.ToLower(suffix)) {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return nil
		}
		entries = append(entries, fileEntry{path: p, mtime: fi.ModTime().UnixNano()})
		return nil
	})

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].mtime != entries[j].mtime {
			return entries[i].mtime > entries[j].mtime
		}
		return entries[i].path < entries[j].path
	})

	if maxFiles > 0 && len(entries) > maxFiles {
		entries = entries[:maxFiles]
	}
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.path
	}
	return out
}

// upsertSessionPreserving merges incoming session fields with any existing row so
// passive transcript scans do not overwrite richer live/metadata state.
// Returns (createdOrUpdated bool, err error).
func upsertSessionPreserving(ctx context.Context, st *store.Store, incoming *store.Session, authoritativeStatus bool) (bool, error) {
	if incoming.SessionURI == "" {
		return false, nil
	}
	existing, err := st.GetSession(ctx, incoming.SessionURI)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}

	if existing == nil {
		if incoming.Ownership == "" {
			incoming.Ownership = "observed"
		}
		if incoming.Status == "" {
			incoming.Status = "stopped"
		}
		if incoming.CapabilitiesJSON == "" {
			incoming.CapabilitiesJSON = "{}"
		}
		if incoming.UpdatedAt == 0 {
			incoming.UpdatedAt = time.Now().UnixMilli()
		}
		if err := st.UpsertSession(ctx, incoming); err != nil {
			return false, err
		}
		return true, nil
	}

	merged := *existing
	if incoming.Driver != "" {
		merged.Driver = incoming.Driver
	}
	if incoming.Path != "" {
		merged.Path = incoming.Path
	}
	if incoming.Cwd != "" {
		merged.Cwd = incoming.Cwd
	}
	if incoming.GitRepo != "" {
		merged.GitRepo = incoming.GitRepo
	}
	if incoming.GitBranch != "" {
		merged.GitBranch = incoming.GitBranch
	}
	if incoming.PID != 0 {
		merged.PID = incoming.PID
	}
	if incoming.ProcStartMs != 0 {
		merged.ProcStartMs = incoming.ProcStartMs
	}
	if incoming.SocketPath != "" {
		merged.SocketPath = incoming.SocketPath
	}
	if incoming.SubstrateRef != "" {
		merged.SubstrateRef = incoming.SubstrateRef
	}
	if incoming.BlockedKind != "" {
		merged.BlockedKind = incoming.BlockedKind
	}
	if incoming.CapabilitiesJSON != "" && incoming.CapabilitiesJSON != "{}" {
		merged.CapabilitiesJSON = incoming.CapabilitiesJSON
	}
	if authoritativeStatus && existing.Ownership != "managed" {
		if incoming.Ownership != "" {
			merged.Ownership = incoming.Ownership
		}
		if incoming.Status != "" {
			merged.Status = incoming.Status
		}
	}
	if incoming.UpdatedAt > merged.UpdatedAt {
		merged.UpdatedAt = incoming.UpdatedAt
	}

	if merged == *existing {
		return false, nil
	}
	if err := st.UpsertSession(ctx, &merged); err != nil {
		return false, err
	}
	return true, nil
}

func truncateSnippet(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	// Walk back to a valid UTF-8 rune boundary.
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func isPermanentSourceReadErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrRawSourceUnavailable) || os.IsNotExist(err) || os.IsPermission(err)
}

func deriveCodexFilenameSessionID(filePath string) string {
	base := deriveSessionIDFromFilename(filePath)
	if len(base) >= 36 {
		cand := base[len(base)-36:]
		if strings.Count(cand, "-") == 4 {
			return cand
		}
	}
	return base
}

// ExtractAuthorizedNativeIDs extracts canonical native session/conversation IDs bound
// to a managed session via sessions.capabilities_json so live disk hydration can verify
// coalesced managed-to-native transcripts without weakening anti-spoofing checks.
func ExtractAuthorizedNativeIDs(capabilitiesJSON string) []string {
	caps := parseCapsMap(capabilitiesJSON)
	if len(caps) == 0 {
		return nil
	}
	keys := []string{
		"nativeConversationId",
		"nativeThreadId",
		"nativeSessionId",
		"nativeSessionUri",
		"desktopSessionId",
		"hostSessionId",
	}
	seen := make(map[string]struct{}, len(keys))
	var out []string
	for _, k := range keys {
		raw := strings.TrimSpace(stringFromMap(caps, k))
		if raw == "" {
			continue
		}
		if _, sid, ok := ParseExactSessionURI(raw); ok {
			raw = sid
		}
		if raw == "" {
			continue
		}
		if _, dup := seen[raw]; dup {
			continue
		}
		seen[raw] = struct{}{}
		out = append(out, raw)
	}
	return out
}

func normalizeFilesTouched(files []string) []string {
	if len(files) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(files))
	uniq := make([]string, 0, len(files))
	for _, f := range files {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		if _, ok := seen[f]; ok {
			continue
		}
		seen[f] = struct{}{}
		uniq = append(uniq, f)
	}
	if len(uniq) == 0 {
		return nil
	}
	sort.Strings(uniq)
	return uniq
}

func marshalFilesTouched(files []string) string {
	uniq := normalizeFilesTouched(files)
	if len(uniq) == 0 {
		return ""
	}
	b, err := json.Marshal(uniq)
	if err != nil {
		return ""
	}
	return string(b)
}

func extractFilesFromMap(m map[string]any) []string {
	if len(m) == 0 {
		return nil
	}
	var out []string
	for _, key := range []string{"file_path", "path", "filePath", "target_file", "filename", "notebook_path"} {
		if v, ok := m[key].(string); ok && strings.TrimSpace(v) != "" {
			out = append(out, strings.TrimSpace(v))
		}
	}
	if arr, ok := m["files"].([]any); ok {
		for _, item := range arr {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, strings.TrimSpace(s))
			}
		}
	}
	return out
}

func parseStrictTimestampMs(v any) (int64, bool) {
	switch t := v.(type) {
	case string:
		t = strings.TrimSpace(t)
		if t == "" {
			return 0, false
		}
		if parsed, err := time.Parse(time.RFC3339Nano, t); err == nil {
			return parsed.UnixMilli(), true
		}
		if parsed, err := time.Parse(time.RFC3339, t); err == nil {
			return parsed.UnixMilli(), true
		}
		if n, err := strconv.ParseInt(t, 10, 64); err == nil && n > 0 {
			return normalizeEpochMs(n), true
		}
	case float64:
		if t > 0 {
			return normalizeEpochMs(int64(t)), true
		}
	case int64:
		if t > 0 {
			return normalizeEpochMs(t), true
		}
	case json.Number:
		if n, err := t.Int64(); err == nil && n > 0 {
			return normalizeEpochMs(n), true
		}
	}
	return 0, false
}

func parseTimestampMs(v any, fallback int64) int64 {
	if ts, ok := parseStrictTimestampMs(v); ok {
		return ts
	}
	if fallback == 0 {
		return time.Now().UnixMilli()
	}
	return fallback
}

func normalizeEpochMs(n int64) int64 {
	if n <= 0 {
		return time.Now().UnixMilli()
	}
	// Heuristic: values < 1e12 are Unix seconds; >= 1e12 are milliseconds.
	if n < 1_000_000_000_000 {
		return n * 1000
	}
	return n
}

func stringFromMap(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func parseOffsetCursor(src *store.TranscriptSource) int64 {
	if src == nil || src.CursorToken == "" {
		return 0
	}
	v, err := strconv.ParseInt(strings.TrimSpace(src.CursorToken), 10, 64)
	if err != nil || v < 0 {
		return 0
	}
	return v
}
