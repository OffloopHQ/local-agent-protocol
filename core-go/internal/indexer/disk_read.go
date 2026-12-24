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
	"path/filepath"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

const (
	maxRawHydrateBytes       = 1024 * 1024
	maxWholeFileHydrateBytes = 20 * 1024 * 1024
)

var (
	// ErrDiskSessionNotFound indicates no exact disk transcript exists for the requested session URI.
	ErrDiskSessionNotFound = errors.New("session transcript not found on disk")
	// ErrRawSourceMissing indicates the referenced raw transcript file no longer exists.
	ErrRawSourceMissing = errors.New("raw transcript source file missing")
	// ErrRawSourceChanged indicates the raw transcript record changed or no longer matches the indexed event.
	ErrRawSourceChanged = errors.New("raw transcript source changed")
	// ErrRawSourceUnavailable indicates the raw transcript file cannot be read (e.g. permission or size ceiling).
	ErrRawSourceUnavailable = errors.New("raw transcript source unavailable")
	// ErrHydrationUnsupported indicates the provider does not use per-line JSONL records for raw hydration.
	ErrHydrationUnsupported = errors.New("raw line hydration unsupported for provider")
)

// readBoundedLine reads one newline-delimited record up to maxBytes of content
// (excluding at most one trailing \r\n), checking ctx cancellation on every
// ReadSlice chunk. Preserves compatibility for callers that do not use oversized
// record classification; when stopOnOverflow is false, drains up to oversizedLineSkipCapBytes.
// Returns (trimmedLine, rawByteLen, hasNewline, tooLong, readErr).
func readBoundedLine(ctx context.Context, r *bufio.Reader, maxBytes int, stopOnOverflow bool) ([]byte, int64, bool, bool, error) {
	if stopOnOverflow {
		trimmed, rawByteLen, hasNewline, status, err := readBoundedLineClassified(ctx, r, maxBytes, 0, nil)
		switch status {
		case lineOK:
			return trimmed, rawByteLen, hasNewline, false, err
		case lineOversizedIncomplete:
			return nil, rawByteLen, false, true, err
		default:
			if err != nil {
				return nil, rawByteLen, hasNewline, false, err
			}
			return nil, rawByteLen, hasNewline, true, nil
		}
	}
	trimmed, rawByteLen, hasNewline, status, err := readBoundedLineClassified(ctx, r, maxBytes, oversizedLineSkipCapBytes, func(s *oversizedLineStream) (bool, error) {
		s.skipUTF8Check = true
		_, copyErr := io.Copy(io.Discard, s)
		return copyErr == nil, copyErr
	})
	if status == lineOK {
		return trimmed, rawByteLen, hasNewline, false, err
	}
	return nil, rawByteLen, hasNewline, true, err
}

// ParseExactSessionURI validates and splits a canonical lap://<provider>/<id> URI,
// rejecting path traversal, glob wildcards, whitespace, and control characters.
func ParseExactSessionURI(uri string) (provider, id string, ok bool) {
	u := strings.TrimSpace(uri)
	if !strings.HasPrefix(u, "lap://") {
		return "", "", false
	}
	rest := strings.TrimPrefix(u, "lap://")
	p, sessionID, found := strings.Cut(rest, "/")
	if !found || p == "" || len(p) > 32 || !isValidDriverToken(p) {
		return "", "", false
	}
	if !isSafeExactSessionID(sessionID) {
		return "", "", false
	}
	return p, sessionID, true
}

func isValidDriverToken(s string) bool {
	for i := 0; i < len(s); i++ {
		b := s[i]
		if !((b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '-' || b == '_') {
			return false
		}
	}
	return true
}

func isSafeExactSessionID(id string) bool {
	if id == "" || len(id) > 256 {
		return false
	}
	if strings.ContainsAny(id, `/\*?[] 	`+"\r\n") || strings.Contains(id, "..") {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x20 || id[i] == 0x7f {
			return false
		}
	}
	return true
}

// deriveCanonicalDiskSessionID computes the single canonical session ID for a raw
// transcript file on disk, matching the formal indexer's identity rules across
// Codex, Claude Code (including subagents), Claude Cowork (dual-ID metadata + audit.jsonl),
// and Antigravity.
func deriveCanonicalDiskSessionID(ctx context.Context, driver, filePath string) string {
	id, _ := deriveCanonicalDiskSessionIDWithStatus(ctx, driver, filePath)
	return id
}

func deriveCanonicalDiskSessionIDWithStatus(ctx context.Context, driver, filePath string) (string, bool) {
	switch NormalizeDriverName(driver) {
	case "antigravity":
		return antigravityConvIDFromTranscriptPath(filePath), false

	case "codex":
		hdrID, _, unreadable := peekCodexJSONLHeaderCtx(ctx, filePath)
		if hdrID != "" {
			return hdrID, false
		}
		if unreadable {
			return "", true
		}
		return deriveCodexFilenameSessionID(filePath), false

	case "claude-code", "claude-cowork":
		return deriveClaudeDiskSessionIDWithStatus(ctx, filePath)

	case "deepseek-harness":
		if sid := filepath.Base(filepath.Dir(filePath)); sid != "" && sid != "." && sid != "sessions" {
			return sid, false
		}
	}
	return "", false
}

func deriveClaudeDiskSessionID(ctx context.Context, filePath string) string {
	id, _ := deriveClaudeDiskSessionIDWithStatus(ctx, filePath)
	return id
}

func deriveClaudeDiskSessionIDWithStatus(ctx context.Context, filePath string) (string, bool) {
	meta, openErr, unreadable := readClaudeJSONLHeaderFields(ctx, filePath, 12, false)
	if meta.IdentityConflict {
		return "", true
	}
	var lineSID, lineParentID, agentName string
	var isSidechain bool
	if openErr == nil {
		lineSID, lineParentID, agentName, isSidechain = meta.SessionID, meta.ParentID, meta.AgentName, meta.IsSidechain
	}
	isSubagent, subagentID, _, _ := resolveClaudeSubagentLineage(filePath, lineSID, lineParentID, agentName, isSidechain)
	if isSubagent && subagentID != "" {
		return subagentID, unreadable
	}
	if strings.EqualFold(filepath.Base(filePath), "audit.jsonl") {
		metaSID, deskID := deriveCoworkAuditSessionID(filePath)
		if metaSID != "" {
			return metaSID, unreadable
		}
		if lineSID != "" && !strings.EqualFold(lineSID, "audit") {
			return lineSID, unreadable
		}
		if unreadable {
			return "", true
		}
		return deskID, false
	}
	if lineSID != "" {
		return lineSID, unreadable
	}
	if unreadable {
		return "", true
	}
	return deriveSessionIDFromFilename(filePath), false
}

func peekClaudeDiskMeta(ctx context.Context, filePath string) (lineSessionID, lineParentID, agentName string, isSidechain, unreadable bool) {
	meta, openErr, unrd := readClaudeJSONLHeaderFields(ctx, filePath, 12, false)
	if openErr != nil {
		return "", "", "", false, unrd
	}
	return meta.SessionID, meta.ParentID, meta.AgentName, meta.IsSidechain, unrd
}

// LoadTranscriptEventsFromDisk parses a session's raw disk transcript file directly into
// memory WITHOUT writing any rows back to SQLite transcript_events. Used as an on-demand
// fallback when inspecting or handing off an archived session whose SQLite transcript_events
// were pruned by retention.
func LoadTranscriptEventsFromDisk(ctx context.Context, st *store.Store, sess *store.Session) ([]store.TranscriptEvent, error) {
	if sess == nil {
		return nil, nil
	}
	filePath := resolveSessionDiskTranscriptPath(ctx, st, sess)
	if filePath == "" {
		return nil, nil
	}
	fi, err := os.Stat(filePath)
	if err != nil || fi.IsDir() || fi.Size() == 0 {
		return nil, nil
	}

	drv := strings.ToLower(strings.TrimSpace(sess.Driver))
	switch drv {
	case "claude-code", "claude", "claude-cowork":
		return loadClaudeEventsFromDisk(ctx, sess.SessionURI, filePath)
	case "codex":
		return loadCodexEventsFromDisk(ctx, sess.SessionURI, filePath)
	case "antigravity", "agy":
		return loadAntigravityEventsFromDisk(ctx, sess.SessionURI, filePath)
	case "deepseek-harness", "dsh":
		return loadDeepSeekHarnessEventsFromDisk(ctx, sess.SessionURI, filePath)
	default:
		if evs, err := loadClaudeEventsFromDisk(ctx, sess.SessionURI, filePath); err == nil && len(evs) > 0 {
			return evs, nil
		}
		return loadCodexEventsFromDisk(ctx, sess.SessionURI, filePath)
	}
}

func resolveSessionDiskTranscriptPath(ctx context.Context, st *store.Store, sess *store.Session) string {
	caps := parseCapsMap(sess.CapabilitiesJSON)
	for _, key := range []string{"transcriptPath", "rolloutPath", "rawFile"} {
		if p := stringFromMap(caps, key); p != "" {
			if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
				return p
			}
		}
	}
	if st != nil {
		if sources, err := st.ListTranscriptSourcesForSession(ctx, sess.SessionURI); err == nil {
			for _, src := range sources {
				if p := strings.TrimSpace(src.Locator); p != "" {
					if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
						return p
					}
				}
			}
		}
	}
	return ResolveSessionDiskPath(sess.Driver, sess.SessionURI)
}

// ResolveSessionDiskPath locates the raw transcript file on disk for a session URI
// using LAP's standard resolvers (used by CLI/MCP shorthand and disk fallback).
func ResolveSessionDiskPath(provider, canonicalURI string) string {
	switch NormalizeDriverName(provider) {
	case "codex":
		return ResolveCodexRolloutPath(canonicalURI)
	case "claude-code", "claude-cowork":
		return ResolveClaudeTranscriptPath(NormalizeDriverName(provider), canonicalURI)
	case "antigravity":
		p, _ := ResolveAntigravityTranscriptPath(canonicalURI)
		return p
	case "deepseek-harness":
		p, _ := ResolveDeepSeekHarnessTranscriptPath(canonicalURI)
		return p
	default:
		return ""
	}
}

// ResolveExactSessionDiskPath strictly resolves a transcript file on disk for an exact
// (provider, sessionID) pair using deriveCanonicalDiskSessionID, respecting ctx cancellation
// across SQLite probes and directory walks.
func ResolveExactSessionDiskPath(ctx context.Context, provider, sessionID string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	sid := strings.TrimSpace(sessionID)
	if !isSafeExactSessionID(sid) {
		return "", nil
	}
	switch NormalizeDriverName(provider) {
	case "codex":
		return resolveExactCodexRolloutPath(ctx, sid)
	case "claude-code":
		return resolveExactClaudePath(ctx, "claude-code", filepath.Join(ClaudeHome(), "projects"), sid)
	case "claude-cowork":
		return resolveExactClaudePath(ctx, "claude-cowork", filepath.Join(ClaudeAppSupport(), "local-agent-mode-sessions"), sid)
	case "antigravity":
		p, _ := ResolveAntigravityTranscriptPath("lap://antigravity/" + sid)
		return p, nil
	case "deepseek-harness":
		p, _ := ResolveDeepSeekHarnessTranscriptPath(sid)
		return p, nil
	default:
		return "", nil
	}
}

var testOnCodexCanonicalWalk func()

func findCodexStateDBPaths(codexHome string) []string {
	var dbPaths []string
	if newest := findNewestCodexStateDB(codexHome); newest != "" {
		dbPaths = append(dbPaths, newest)
	}
	if globPaths, _ := filepath.Glob(filepath.Join(codexHome, "state_*.sqlite")); len(globPaths) > 0 {
		for _, p := range globPaths {
			if len(dbPaths) == 0 || p != dbPaths[0] {
				dbPaths = append(dbPaths, p)
			}
		}
	}
	return dbPaths
}

func resolveCodexJSONLPathFromSQLite(ctx context.Context, dbPaths []string, threadID string) (string, error) {
	for _, dbPath := range dbPaths {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=busy_timeout(200)", store.EscapeSQLiteURIPath(dbPath))
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			continue
		}
		var rp sql.NullString
		err = db.QueryRowContext(ctx, "SELECT rollout_path FROM threads WHERE id = ? LIMIT 1", threadID).Scan(&rp)
		_ = db.Close()
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if err == nil && rp.Valid {
			cand := strings.TrimSpace(rp.String)
			if fi, sErr := os.Stat(cand); sErr == nil && fi.Mode().IsRegular() {
				if deriveCanonicalDiskSessionID(ctx, "codex", cand) == threadID {
					return cand, nil
				}
				if ctx.Err() != nil {
					return "", ctx.Err()
				}
			}
		}
	}
	return "", nil
}

func scanAllCodexCanonicalPaths(ctx context.Context, codexHome string) (map[string]string, error) {
	if testOnCodexCanonicalWalk != nil {
		testOnCodexCanonicalWalk()
	}
	bestPaths := make(map[string]string)
	bestMtimes := make(map[string]int64)
	for _, sub := range []string{"sessions", "archived_sessions"} {
		sessionsDir := filepath.Join(codexHome, sub)
		if fi, err := os.Stat(sessionsDir); err != nil || !fi.IsDir() {
			continue
		}
		walkErr := filepath.WalkDir(sessionsDir, func(p string, d fs.DirEntry, err error) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil || d.IsDir() {
				return nil
			}
			if !strings.HasSuffix(strings.ToLower(d.Name()), ".jsonl") {
				return nil
			}
			fi, sErr := d.Info()
			if sErr != nil || !fi.Mode().IsRegular() {
				return nil
			}
			cid := deriveCanonicalDiskSessionID(ctx, "codex", p)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if cid == "" {
				return nil
			}
			mt := fi.ModTime().UnixNano()
			if prev, ok := bestMtimes[cid]; !ok || mt > prev {
				bestPaths[cid] = p
				bestMtimes[cid] = mt
			}
			return nil
		})
		if walkErr != nil {
			return nil, walkErr
		}
	}
	return bestPaths, nil
}

func resolveExactCodexRolloutPathCached(ctx context.Context, threadID string, cache *HydrationCache) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	sid := strings.TrimSpace(threadID)
	if !isSafeExactSessionID(sid) {
		return "", nil
	}
	if cache != nil {
		if p, ok := cache.codexCanonicalPath[sid]; ok {
			return p, nil
		}
	}
	codexHome := CodexHome()
	if codexHome == "" {
		return "", nil
	}
	var dbPaths []string
	if cache != nil {
		if !cache.codexStateDBsLoaded {
			cache.codexStateDBPaths = findCodexStateDBPaths(codexHome)
			cache.codexStateDBsLoaded = true
		}
		dbPaths = cache.codexStateDBPaths
	} else {
		dbPaths = findCodexStateDBPaths(codexHome)
	}
	if cand, err := resolveCodexJSONLPathFromSQLite(ctx, dbPaths, sid); err != nil {
		return "", err
	} else if cand != "" {
		if cache != nil {
			cache.codexCanonicalPath[sid] = cand
		}
		return cand, nil
	}
	if cache != nil {
		if !cache.codexWalkLoaded {
			walkMap, err := scanAllCodexCanonicalPaths(ctx, codexHome)
			if err != nil {
				return "", err
			}
			cache.codexWalkPaths = walkMap
			cache.codexWalkLoaded = true
		}
		cand := cache.codexWalkPaths[sid]
		cache.codexCanonicalPath[sid] = cand
		return cand, nil
	}
	// Uncached single-ID fallback walk.
	var bestPath string
	var bestMtime int64
	for _, sub := range []string{"sessions", "archived_sessions"} {
		sessionsDir := filepath.Join(codexHome, sub)
		if fi, err := os.Stat(sessionsDir); err != nil || !fi.IsDir() {
			continue
		}
		walkErr := filepath.WalkDir(sessionsDir, func(p string, d fs.DirEntry, err error) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil || d.IsDir() {
				return nil
			}
			if !strings.HasSuffix(strings.ToLower(d.Name()), ".jsonl") {
				return nil
			}
			fi, sErr := d.Info()
			if sErr != nil || !fi.Mode().IsRegular() {
				return nil
			}
			if deriveCanonicalDiskSessionID(ctx, "codex", p) != sid {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return nil
			}
			if mt := fi.ModTime().UnixNano(); bestPath == "" || mt > bestMtime {
				bestPath = p
				bestMtime = mt
			}
			return nil
		})
		if walkErr != nil {
			return "", walkErr
		}
	}
	return bestPath, nil
}

func resolveExactCodexRolloutPath(ctx context.Context, threadID string) (string, error) {
	return resolveExactCodexRolloutPathCached(ctx, threadID, nil)
}

func resolveExactClaudePath(ctx context.Context, driver, rootDir, sid string) (string, error) {
	if strings.TrimSpace(rootDir) == "" {
		return "", nil
	}
	if fi, err := os.Stat(rootDir); err != nil || !fi.IsDir() {
		return "", nil
	}
	var bestPath string
	var bestMtime int64
	walkErr := filepath.WalkDir(rootDir, func(p string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if driver == "claude-cowork" {
				switch strings.ToLower(d.Name()) {
				case "skills-plugin", "rpm", "fonts", "outputs", "node_modules", ".git":
					return fs.SkipDir
				}
			}
			return nil
		}
		name := d.Name()
		lower := strings.ToLower(name)
		if !strings.HasSuffix(lower, ".jsonl") {
			return nil
		}
		// Fast path for claude-code: filenames always equal <sessionID>.jsonl (including subagents).
		if driver == "claude-code" && lower != strings.ToLower(sid+".jsonl") {
			return nil
		}
		fi, sErr := d.Info()
		if sErr != nil || !fi.Mode().IsRegular() {
			return nil
		}
		if deriveCanonicalDiskSessionID(ctx, driver, p) != sid {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return nil
		}
		if mt := fi.ModTime().UnixNano(); bestPath == "" || mt > bestMtime {
			bestPath = p
			bestMtime = mt
		}
		return nil
	})
	if walkErr != nil {
		return "", walkErr
	}
	return bestPath, nil
}

// LoadTranscriptEventsPageFromDisk strictly resolves and streams a single seq-ordered
// page of untruncated transcript events from disk, stopping as soon as limit+1 events
// past fromSeq are parsed (bounded memory & latency for large JSONL transcripts).
func LoadTranscriptEventsPageFromDisk(ctx context.Context, provider, canonicalURI, sessionID string, fromSeq, limit int) ([]store.TranscriptEvent, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if fromSeq < 1 {
		fromSeq = 1
	}
	if limit < 1 {
		limit = 10
	}

	filePath, resolveErr := ResolveExactSessionDiskPath(ctx, provider, sessionID)
	if resolveErr != nil {
		return nil, false, resolveErr
	}
	if filePath == "" {
		return nil, false, ErrDiskSessionNotFound
	}
	fi, err := os.Stat(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, ErrDiskSessionNotFound
		}
		return nil, false, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, err)
	}
	if !fi.Mode().IsRegular() {
		return nil, false, ErrRawSourceChanged
	}

	f, err := os.Open(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, ErrDiskSessionNotFound
		}
		return nil, false, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, err)
	}
	defer f.Close()

	mtimeMs := fi.ModTime().UnixMilli()
	normProv := NormalizeDriverName(provider)
	isCodex := normProv == "codex"
	var codexMetaCheck *codexSessionMetaChecker
	if isCodex {
		codexMetaCheck = &codexSessionMetaChecker{expectedID: sessionID}
	}
	sc := newJSONLStreamScanner(ctx, f, 0, isCodex, codexMetaCheck)
	var (
		seq     int
		out     []store.TranscriptEvent
		hasMore bool
	)

	for {
		ln, ok := sc.Next()
		if !ok {
			break
		}
		if (normProv == "claude-code" || normProv == "claude-cowork") &&
			!claudeRecordSessionMatches(filePath, sessionID, ln.Data) {
			return nil, false, ErrRawSourceChanged
		}
		parsed, pErr := ParseDiskLineEvents(provider, ln.Data)
		if pErr != nil || len(parsed) == 0 {
			continue
		}
		ts := extractLineTimestampMs(provider, ln.Data, mtimeMs)
		for _, pe := range parsed {
			seq++
			if seq < fromSeq {
				continue
			}
			if len(out) >= limit {
				hasMore = true
				if err := sc.VerifyRemainingCodexIdentity(); err != nil {
					return nil, false, err
				}
				return out, hasMore, nil
			}
			ev := newTranscriptEventFromParsed(canonicalURI, filePath, pe, ln.RawOffset, ln.RawLen, ts)
			ev.Seq = seq
			out = append(out, *ev)
		}
	}

	switch sc.stop {
	case scanStopEOF:
		// clean EOF
	case scanStopIdentityConflict:
		return nil, false, ErrRawSourceChanged
	case scanStopReadErr:
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		return nil, false, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, sc.stopErr)
	case scanStopTruncatedTail, scanStopOversizedIncomplete:
		if codexMetaCheck != nil && !codexMetaCheck.primarySeen {
			return nil, false, ErrRawSourceUnavailable
		}
	case scanStopDrainBudget, scanStopOversizedRejected:
		if codexMetaCheck != nil && !codexMetaCheck.primarySeen {
			return nil, false, ErrRawSourceUnavailable
		}
		// If we already parsed valid events (with verified session_meta) before
		// hitting a rejected oversized record or cumulative drain limit, return
		// the valid page; requesting the next page returns ErrRawSourceUnavailable.
		if len(out) > 0 {
			return out, true, nil
		}
		return nil, false, ErrRawSourceUnavailable
	}
	if out == nil {
		out = []store.TranscriptEvent{}
	}
	return out, hasMore, nil
}

func extractLineTimestampMs(provider string, rawLine []byte, fallback int64) int64 {
	var obj map[string]any
	if json.Unmarshal(rawLine, &obj) != nil {
		return fallback
	}
	switch NormalizeDriverName(provider) {
	case "antigravity":
		return parseAntigravityTime(obj["created_at"], fallback)
	case "claude-code", "claude-cowork":
		return parseTimestampMs(obj["timestamp"], parseTimestampMs(obj["created_at"], fallback))
	case "deepseek-harness":
		return parseTimestampMs(obj["time"], parseTimestampMs(obj["createdAt"], fallback))
	default:
		return parseTimestampMs(obj["timestamp"], fallback)
	}
}

// HydratedTranscriptEvent holds the live-verified untruncated text and file paths
// recovered from the underlying disk transcript record.
type HydratedTranscriptEvent struct {
	Text             string
	FilesTouched     []string
	LegacyProjection bool
}

// HydrateOptions customizes per-event live source hydration.
type HydrateOptions struct {
	// AuthorizedIDs lists additional canonical native session IDs bound to the
	// session via sessions.capabilities_json (e.g. managed Antigravity sessions).
	AuthorizedIDs []string
	// Cache optionally reuses parsed whole-file transcripts (gemini-cli, grok-bot),
	// read-only SQLite handles (opencode), and verified open file handles (codex)
	// across events in a single request.
	Cache *HydrationCache
	// AllowLegacyCodexProjection enables constrained compatibility reading for
	// legacy v1 Codex tool_call / tool_result rows outside any upgraded prefix.
	// Always opt-in; never bypasses file identity, canonical path authorization,
	// or upgraded-prefix strict verification.
	AllowLegacyCodexProjection bool
	// CodexUpgradedThrough, when non-nil, marks the verified continuous byte prefix
	// [0, *CodexUpgradedThrough) for which strict v2 verification is mandatory and
	// legacy v1 projection fallback is forbidden.
	CodexUpgradedThrough *int64
}

type cachedWholeFileDoc struct {
	docSessionID string
	events       []ParsedDiskEvent
}

type codexCanonicalAuthStatus int

const (
	codexCanonicalMismatch codexCanonicalAuthStatus = iota
	codexCanonicalUnresolved
	codexCanonicalMatch
	codexCanonicalConfirmedDuplicate
)

type codexVerifiedFile struct {
	file              *os.File
	info              os.FileInfo
	rawFile           string
	headerID          string
	headerUnreadable  bool
	headerTransient   bool
	headerAncestors   map[string]struct{}
	headerCopiedMetas map[string]struct{}
	canonicalByID     map[string]codexCanonicalAuthStatus
}

func (h *codexVerifiedFile) close() {
	if h != nil && h.file != nil {
		_ = h.file.Close()
		h.file = nil
	}
}

func (h *codexVerifiedFile) resolvedSessionID() string {
	if h == nil || h.headerUnreadable {
		return ""
	}
	if h.headerID != "" {
		return h.headerID
	}
	return deriveCodexFilenameSessionID(h.rawFile)
}

var testCodexAfterUpgradeOpen func(filePath string)

func (h *codexVerifiedFile) classifyAuthorizedCanonical(ctx context.Context, expectedID string, authorizedIDs []string, cache *HydrationCache) (codexCanonicalAuthStatus, error) {
	if h == nil || h.file == nil || h.info == nil || h.headerUnreadable {
		return codexCanonicalMismatch, nil
	}
	actualID := h.resolvedSessionID()
	if actualID == "" {
		return codexCanonicalMismatch, nil
	}
	if expectedID != "" && actualID != expectedID && !idInSet(actualID, authorizedIDs) {
		return codexCanonicalMismatch, nil
	}
	if h.canonicalByID == nil {
		h.canonicalByID = make(map[string]codexCanonicalAuthStatus)
	}
	if st, seen := h.canonicalByID[actualID]; seen {
		return st, nil
	}
	canonPath, err := resolveExactCodexRolloutPathCached(ctx, actualID, cache)
	if err != nil {
		return codexCanonicalUnresolved, err
	}
	if canonPath == "" {
		return codexCanonicalUnresolved, nil
	}
	canonFI, statErr := os.Stat(canonPath)
	if statErr != nil || !canonFI.Mode().IsRegular() {
		return codexCanonicalUnresolved, nil
	}
	if os.SameFile(h.info, canonFI) {
		h.canonicalByID[actualID] = codexCanonicalMatch
		return codexCanonicalMatch, nil
	}
	// Another regular canonical file for actualID is confirmed on disk.
	// Confirm duplicate ONLY when h.rawFile still resolves inside CODEX_HOME,
	// stats as a regular file, AND matches the already-open h.info via os.SameFile
	// (preventing stale-fd authorization after atomic rename/replacement).
	resolvedRaw, managed, unresolved := resolveCodexManagedTranscriptPath(h.rawFile)
	if unresolved {
		return codexCanonicalUnresolved, nil
	}
	if !managed {
		h.canonicalByID[actualID] = codexCanonicalMismatch
		return codexCanonicalMismatch, nil
	}
	rawFI, rawStatErr := os.Stat(resolvedRaw)
	if rawStatErr != nil || !rawFI.Mode().IsRegular() || !os.SameFile(h.info, rawFI) {
		return codexCanonicalUnresolved, nil
	}
	resolvedCanon, cErr := codexEvalSymlinks(filepath.Clean(canonPath))
	if cErr != nil || resolvedCanon == resolvedRaw {
		return codexCanonicalUnresolved, nil
	}
	h.canonicalByID[actualID] = codexCanonicalConfirmedDuplicate
	return codexCanonicalConfirmedDuplicate, nil
}

func (h *codexVerifiedFile) verifyAuthorizedCanonical(ctx context.Context, expectedID string, authorizedIDs []string, cache *HydrationCache) (bool, error) {
	st, err := h.classifyAuthorizedCanonical(ctx, expectedID, authorizedIDs, cache)
	return st == codexCanonicalMatch, err
}

func (h *codexVerifiedFile) readExactSlice(ctx context.Context, offset, length int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if offset < 0 || length <= 0 || offset > h.info.Size()-length {
		return nil, ErrRawSourceChanged
	}
	buf := make([]byte, length)
	n, readErr := h.file.ReadAt(buf, offset)
	if readErr != nil && !errors.Is(readErr, io.EOF) && n == 0 {
		return nil, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, readErr)
	}
	if int64(n) < length {
		return nil, ErrRawSourceChanged
	}
	return buf[:n], nil
}

// verifyLineBoundaries checks on the already-open file descriptor that [offset, offset+length)
// is bounded by BOF/'\n' before and EOF/'\r'/'\n' after, returning the exact byte offset of
// the following JSONL record.
func (h *codexVerifiedFile) verifyLineBoundaries(ctx context.Context, offset, length int64) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	size := h.info.Size()
	if offset < 0 || length <= 0 || offset > size-length {
		return 0, ErrRawSourceChanged
	}
	if offset > 0 {
		var prev [1]byte
		n, err := h.file.ReadAt(prev[:], offset-1)
		if err != nil && !errors.Is(err, io.EOF) && n == 0 {
			return 0, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, err)
		}
		if n != 1 || prev[0] != '\n' {
			return 0, ErrRawSourceChanged
		}
	}
	end := offset + length
	if end == size {
		return end, nil
	}
	var tail [2]byte
	toRead := int64(2)
	if size-end < toRead {
		toRead = size - end
	}
	n, err := h.file.ReadAt(tail[:toRead], end)
	if err != nil && !errors.Is(err, io.EOF) && n == 0 {
		return 0, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, err)
	}
	if n < 1 {
		return 0, ErrRawSourceChanged
	}
	switch tail[0] {
	case '\n':
		return end + 1, nil
	case '\r':
		if n >= 2 && tail[1] == '\n' {
			return end + 2, nil
		}
		return end + 1, nil
	default:
		return 0, ErrRawSourceChanged
	}
}

var testBeforeCodexOpenHook func(rawFile string) error

func openCodexVerifiedFile(ctx context.Context, rawFile string, cache *HydrationCache) (*codexVerifiedFile, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	cleanPath := filepath.Clean(rawFile)
	if cache != nil {
		if h, ok := cache.codexFiles[cleanPath]; ok {
			return h, false, nil
		}
	}
	if testBeforeCodexOpenHook != nil {
		if err := testBeforeCodexOpenHook(rawFile); err != nil {
			return nil, false, err
		}
	}
	f, fi, err := openRegularFileNonBlocking(rawFile)
	if err != nil {
		return nil, false, err
	}
	sr := io.NewSectionReader(f, 0, fi.Size())
	hdr := peekCodexJSONLHeaderMetaFromReader(ctx, sr)
	if ctx != nil && ctx.Err() != nil {
		_ = f.Close()
		return nil, false, ctx.Err()
	}
	h := &codexVerifiedFile{
		file:              f,
		info:              fi,
		rawFile:           rawFile,
		headerID:          hdr.ID,
		headerUnreadable:  hdr.Unreadable,
		headerTransient:   hdr.TransientErr,
		headerAncestors:   hdr.AncestorIDs,
		headerCopiedMetas: hdr.CopiedMetaIDs,
	}
	if cache != nil {
		cache.codexFiles[cleanPath] = h
		return h, false, nil
	}
	return h, true, nil
}

// HydrationCache holds request-scoped parsed whole-file documents, read-only
// SQLite handles, verified open Codex file descriptors, and single-pass Codex
// canonical path discovery maps so paging or multi-source sync never repeats
// O(K*N) directory walks or creates check-vs-read TOCTOU windows.
// Not safe for concurrent use across goroutines; call Close() when finished.
type HydrationCache struct {
	wholeFiles          map[string]cachedWholeFileDoc
	sqliteDBs           map[string]*sql.DB
	codexFiles          map[string]*codexVerifiedFile
	codexCanonicalPath  map[string]string
	codexStateDBsLoaded bool
	codexStateDBPaths   []string
	codexWalkLoaded     bool
	codexWalkPaths      map[string]string
}

// NewHydrationCache allocates a request-scoped HydrationCache.
func NewHydrationCache() *HydrationCache {
	return &HydrationCache{
		wholeFiles:         make(map[string]cachedWholeFileDoc),
		sqliteDBs:          make(map[string]*sql.DB),
		codexFiles:         make(map[string]*codexVerifiedFile),
		codexCanonicalPath: make(map[string]string),
	}
}

// Close releases any cached read-only SQLite handles and open file descriptors.
func (c *HydrationCache) Close() {
	if c == nil {
		return
	}
	for k, db := range c.sqliteDBs {
		if db != nil {
			_ = db.Close()
		}
		delete(c.sqliteDBs, k)
	}
	for k, h := range c.codexFiles {
		h.close()
		delete(c.codexFiles, k)
	}
	for k := range c.codexCanonicalPath {
		delete(c.codexCanonicalPath, k)
	}
	c.codexStateDBsLoaded = false
	c.codexStateDBPaths = nil
	c.codexWalkLoaded = false
	c.codexWalkPaths = nil
}

func (c *HydrationCache) getOpenCodeDB(dbPath string) (*sql.DB, bool, error) {
	if c != nil {
		if db, ok := c.sqliteDBs[dbPath]; ok {
			return db, false, nil
		}
	}
	dsn := fmt.Sprintf("file:%s?mode=ro&_pragma=query_only(ON)&_pragma=busy_timeout(200)", store.EscapeSQLiteURIPath(dbPath))
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, false, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, err)
	}
	db.SetMaxOpenConns(1)
	if c != nil {
		c.sqliteDBs[dbPath] = db
		return db, false, nil
	}
	return db, true, nil
}

// claudeRecordSessionMatches checks whether an individual Claude Code / Cowork JSONL
// record's sessionId field is consistent with expectedID (accounting for legitimate
// path-proven subagent parent-ID inheritance, Cowork desktop/CLI dual-ID pairing,
// and authorized managed-session bindings). Malformed JSON lines return true so
// ParseDiskLineEvents skips them consistently with syncClaudeJSONLFile.
func claudeRecordSessionMatches(filePath, expectedID string, rawLine []byte, authorizedIDs ...string) bool {
	trimmed := bytes.TrimSpace(rawLine)
	if len(trimmed) == 0 {
		return true
	}
	parsed, ok, perr := parseClaudeHeaderObject(json.NewDecoder(bytes.NewReader(trimmed)), nil)
	if errors.Is(perr, errClaudeHeaderIdentityConflict) {
		return false
	}
	if !ok {
		// Only allow ParseDiskLineEvents to skip lines that json.Unmarshal into a
		// JSON object itself rejects (malformed or non-object JSON). Any valid JSON
		// object that parseClaudeHeaderObject declined (e.g. nesting depth > 256)
		// MUST fail closed so it cannot bypass session identity verification.
		var obj map[string]any
		return json.Unmarshal(trimmed, &obj) != nil || obj == nil
	}
	recSID := parsed.SessionID
	if recSID == "" || recSID == expectedID || idInSet(recSID, authorizedIDs) {
		return true
	}
	// Derive subagent lineage ONLY from the trusted filesystem path (never from the
	// untrusted record's own sessionId / isSidechain fields) to prevent circular validation.
	isSubPath, subID, parentID, _ := resolveClaudeSubagentLineage(filePath, "", "", "", false)
	if isSubPath && (subID == expectedID || idInSet(subID, authorizedIDs)) && parentID != "" && recSID == parentID {
		return true
	}
	if strings.EqualFold(filepath.Base(filePath), "audit.jsonl") {
		metaSID, deskID := deriveCoworkAuditSessionID(filePath)
		if (expectedID == metaSID || expectedID == deskID || idInSet(metaSID, authorizedIDs) || idInSet(deskID, authorizedIDs)) &&
			(recSID == metaSID || recSID == deskID) {
			return true
		}
	}
	return false
}

func idInSet(target string, allowed []string) bool {
	if target == "" {
		return false
	}
	for _, id := range allowed {
		if id == target {
			return true
		}
	}
	return false
}

func readBoundedWholeFile(ctx context.Context, path string, maxBytes int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrRawSourceMissing
		}
		return nil, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, err)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, err)
	}
	if !fi.Mode().IsRegular() {
		return nil, ErrRawSourceChanged
	}
	if maxBytes > 0 && fi.Size() > maxBytes {
		return nil, ErrRawSourceUnavailable
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, err)
	}
	if int64(len(data)) > maxBytes {
		return nil, ErrRawSourceUnavailable
	}
	return data, nil
}

func readExactRawSlice(ctx context.Context, rawFile string, offset, length int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := os.Open(rawFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrRawSourceMissing
		}
		return nil, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, err)
	}
	defer f.Close()
	fi, statErr := f.Stat()
	if statErr != nil {
		return nil, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, statErr)
	}
	if !fi.Mode().IsRegular() {
		return nil, ErrRawSourceChanged
	}
	if offset < 0 || length <= 0 || offset > fi.Size()-length {
		return nil, ErrRawSourceChanged
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	buf := make([]byte, length)
	n, readErr := f.ReadAt(buf, offset)
	if readErr != nil && !errors.Is(readErr, io.EOF) && n == 0 {
		return nil, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, readErr)
	}
	if int64(n) < length {
		return nil, ErrRawSourceChanged
	}
	return buf[:n], nil
}

func hydrateOpenCodeSQLiteEvent(ctx context.Context, dbPath string, ev store.TranscriptEvent, cache *HydrationCache) (HydratedTranscriptEvent, error) {
	_, sessionID, ok := ParseExactSessionURI(ev.SessionURI)
	if !ok || strings.TrimSpace(ev.TurnID) == "" {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	db, shouldClose, err := cache.getOpenCodeDB(dbPath)
	if err != nil {
		return HydratedTranscriptEvent{}, err
	}
	if shouldClose {
		defer db.Close()
	}

	var data string
	err = db.QueryRowContext(ctx, `SELECT data FROM session_message WHERE id = ? AND session_id = ? LIMIT 1`, ev.TurnID, sessionID).Scan(&data)
	if err != nil {
		if ctx.Err() != nil {
			return HydratedTranscriptEvent{}, ctx.Err()
		}
		if errors.Is(err, sql.ErrNoRows) {
			return HydratedTranscriptEvent{}, ErrRawSourceChanged
		}
		return HydratedTranscriptEvent{}, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, err)
	}
	full := strings.TrimSpace(extractOpenCodeMessageText(data))
	if full == "" {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	if ev.TextSnippet != full && ev.TextSnippet != TruncateSnippet(full, maxSnippetBytes) {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	return HydratedTranscriptEvent{Text: full}, nil
}

func hydrateGrokBotReplicaEvent(ctx context.Context, blobPath string, ev store.TranscriptEvent, opts HydrateOptions) (HydratedTranscriptEvent, error) {
	if _, expectedID, ok := ParseExactSessionURI(ev.SessionURI); ok {
		if sliceKey, decoded := decodeGrokBotSliceKey(filepath.Base(blobPath)); decoded {
			if idx := strings.Index(sliceKey, ".transcript.replicas."); idx >= 0 {
				blobAgentID := strings.TrimSpace(sliceKey[idx+len(".transcript.replicas."):])
				if blobAgentID != "" && blobAgentID != expectedID && !idInSet(blobAgentID, opts.AuthorizedIDs) {
					return HydratedTranscriptEvent{}, ErrRawSourceChanged
				}
			}
		}
	}
	cacheKey := "grok-bot:" + blobPath
	if opts.Cache != nil {
		if doc, ok := opts.Cache.wholeFiles[cacheKey]; ok {
			return matchWholeFileEvent(ev, doc.events)
		}
	}
	data, err := readBoundedWholeFile(ctx, blobPath, maxWholeFileHydrateBytes)
	if err != nil {
		return HydratedTranscriptEvent{}, err
	}
	events, _, _, parseErr := parseGrokBotReplicaEvents(data, 0, 0)
	if parseErr != nil || len(events) == 0 {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	if opts.Cache != nil {
		opts.Cache.wholeFiles[cacheKey] = cachedWholeFileDoc{events: events}
	}
	return matchWholeFileEvent(ev, events)
}

func hydrateGeminiChatEvent(ctx context.Context, filePath string, ev store.TranscriptEvent, opts HydrateOptions) (HydratedTranscriptEvent, error) {
	cacheKey := "gemini-cli:" + filePath
	var doc cachedWholeFileDoc
	var hit bool
	if opts.Cache != nil {
		doc, hit = opts.Cache.wholeFiles[cacheKey]
	}
	if !hit {
		data, err := readBoundedWholeFile(ctx, filePath, maxWholeFileHydrateBytes)
		if err != nil {
			return HydratedTranscriptEvent{}, err
		}
		docSessionID, _, events, _, parseErr := parseGeminiChatDocument(filePath, data, 0, 0)
		if parseErr != nil || len(events) == 0 {
			return HydratedTranscriptEvent{}, ErrRawSourceChanged
		}
		doc = cachedWholeFileDoc{docSessionID: docSessionID, events: events}
		if opts.Cache != nil {
			opts.Cache.wholeFiles[cacheKey] = doc
		}
	}
	if _, expectedID, ok := ParseExactSessionURI(ev.SessionURI); ok && doc.docSessionID != "" && doc.docSessionID != expectedID && !idInSet(doc.docSessionID, opts.AuthorizedIDs) {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	return matchWholeFileEvent(ev, doc.events)
}

func matchWholeFileEvent(ev store.TranscriptEvent, events []ParsedDiskEvent) (HydratedTranscriptEvent, error) {
	idx := ev.Seq - 1
	if idx < 0 || idx >= len(events) {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	matched := events[idx]
	if ev.Role != "" && matched.Role != "" && ev.Role != matched.Role {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	if ev.Kind != "" && matched.Kind != "" && ev.Kind != matched.Kind {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	if ev.TurnID != "" && matched.TurnID != "" && ev.TurnID != matched.TurnID {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	expectedFull := strings.TrimSpace(matched.Text)
	expectedTruncated := TruncateSnippet(matched.Text, maxSnippetBytes)
	if ev.TextSnippet != expectedFull && ev.TextSnippet != expectedTruncated {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	return HydratedTranscriptEvent{Text: expectedFull}, nil
}

// HydrateTranscriptEventText reads the exact raw disk source referenced by ev,
// verifies file existence, readability, session identity (file-level and per-record
// for Claude), event metadata, snippet consistency, and touched files, and returns
// the untruncated text and verified file list.
func HydrateTranscriptEventText(ctx context.Context, provider string, ev store.TranscriptEvent, siblings []store.TranscriptLineSibling) (HydratedTranscriptEvent, error) {
	return HydrateTranscriptEventTextWithOptions(ctx, provider, ev, siblings, HydrateOptions{})
}

// HydrateTranscriptEventTextWithOptions is the cache- and managed-binding-aware variant
// of HydrateTranscriptEventText.
func HydrateTranscriptEventTextWithOptions(ctx context.Context, provider string, ev store.TranscriptEvent, siblings []store.TranscriptLineSibling, opts HydrateOptions) (HydratedTranscriptEvent, error) {
	if err := ctx.Err(); err != nil {
		return HydratedTranscriptEvent{}, err
	}
	rawFile := strings.TrimSpace(ev.RawFile)
	if rawFile == "" {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	normProvider := NormalizeDriverName(provider)
	if normProvider == "codex" {
		return hydrateCodexJSONLEvent(ctx, rawFile, ev, siblings, opts)
	}

	fi, err := os.Stat(rawFile)
	if err != nil {
		if os.IsNotExist(err) {
			return HydratedTranscriptEvent{}, ErrRawSourceMissing
		}
		return HydratedTranscriptEvent{}, fmt.Errorf("%w: %v", ErrRawSourceUnavailable, err)
	}
	if !fi.Mode().IsRegular() {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}

	switch normProvider {
	case "opencode":
		return hydrateOpenCodeSQLiteEvent(ctx, rawFile, ev, opts.Cache)
	case "grok-bot":
		return hydrateGrokBotReplicaEvent(ctx, rawFile, ev, opts)
	case "gemini-cli":
		return hydrateGeminiChatEvent(ctx, rawFile, ev, opts)
	}

	if ev.RawLen > maxRawHydrateBytes {
		return HydratedTranscriptEvent{}, ErrRawSourceUnavailable
	}
	if ev.RawOffset < 0 || ev.RawLen <= 0 || ev.RawOffset > fi.Size()-ev.RawLen {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}

	switch normProvider {
	case "claude-code", "claude-cowork", "antigravity":
	default:
		rawBytes, readErr := readExactRawSlice(ctx, rawFile, ev.RawOffset, ev.RawLen)
		if readErr != nil {
			return HydratedTranscriptEvent{}, readErr
		}
		if !rawFileContainsIndexedSnippet(rawBytes, ev.TextSnippet) {
			return HydratedTranscriptEvent{}, ErrRawSourceChanged
		}
		return HydratedTranscriptEvent{}, ErrHydrationUnsupported
	}

	// Verify the underlying file's canonical session identity still matches ev.SessionURI
	// (or an authorized native binding for managed sessions) so replacing a file with another
	// session sharing the same offset/prefix cannot leak across sessions.
	_, expectedID, hasExpectedID := ParseExactSessionURI(ev.SessionURI)
	if hasExpectedID {
		actualID := deriveCanonicalDiskSessionID(ctx, normProvider, rawFile)
		if ctx != nil && ctx.Err() != nil {
			return HydratedTranscriptEvent{}, ctx.Err()
		}
		if actualID == "" || (actualID != expectedID && !idInSet(actualID, opts.AuthorizedIDs)) {
			return HydratedTranscriptEvent{}, ErrRawSourceChanged
		}
	}

	rawBytes, readErr := readExactRawSlice(ctx, rawFile, ev.RawOffset, ev.RawLen)
	if readErr != nil {
		return HydratedTranscriptEvent{}, readErr
	}
	trimmed := bytesTrimRightCRLF(rawBytes)
	if len(trimmed) == 0 {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}

	// Per-record sessionId check for Claude Code / Cowork so injecting another session's
	// record into the middle of an existing file is rejected even if line 1 is untouched.
	if hasExpectedID && (normProvider == "claude-code" || normProvider == "claude-cowork") {
		if !claudeRecordSessionMatches(rawFile, expectedID, trimmed, opts.AuthorizedIDs...) {
			return HydratedTranscriptEvent{}, ErrRawSourceChanged
		}
	}

	diskEvents, parseErr := ParseDiskLineEvents(normProvider, trimmed)
	if parseErr != nil || len(diskEvents) == 0 {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}

	matched, ok := matchLineSiblingEvent(ev, siblings, diskEvents)
	if !ok {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}

	// Ensure indexed metadata, raw snippet, and touched files match the exact indexer contract.
	if ev.Role != "" && matched.Role != "" && ev.Role != matched.Role {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	if ev.Kind != "" && matched.Kind != "" && ev.Kind != matched.Kind {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	if ev.ToolName != "" && ev.ToolName != matched.ToolName {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	if ev.TurnID != "" && matched.TurnID != "" && ev.TurnID != matched.TurnID {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	if strings.TrimSpace(ev.FilesTouched) != marshalFilesTouched(matched.FilesTouched) {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	expectedFull := strings.TrimSpace(matched.Text)
	expectedTruncated := TruncateSnippet(matched.Text, maxSnippetBytes)
	if ev.TextSnippet != expectedFull && ev.TextSnippet != expectedTruncated {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	return HydratedTranscriptEvent{
		Text:         expectedFull,
		FilesTouched: matched.FilesTouched,
	}, nil
}

func matchLineSiblingEvent(ev store.TranscriptEvent, siblings []store.TranscriptLineSibling, diskEvents []ParsedDiskEvent) (ParsedDiskEvent, bool) {
	if len(siblings) > 0 {
		if len(siblings) != len(diskEvents) {
			return ParsedDiskEvent{}, false
		}
		pos := -1
		for i, sib := range siblings {
			if ev.ID > 0 && sib.ID > 0 {
				if sib.ID == ev.ID && sib.Seq == ev.Seq {
					pos = i
					break
				}
				continue
			}
			if sib.Seq == ev.Seq {
				pos = i
				break
			}
		}
		if pos < 0 || pos >= len(diskEvents) {
			return ParsedDiskEvent{}, false
		}
		return diskEvents[pos], true
	}
	if len(diskEvents) != 1 {
		return ParsedDiskEvent{}, false
	}
	return diskEvents[0], true
}

// hydrateCodexJSONLEvent performs single-fd verification and hydration for Codex JSONL
// transcript events, enforcing strict v2 matching within any upgraded byte prefix and
// allowing constrained, canonical-source-verified legacy v1 compatibility only outside it.
func hydrateCodexJSONLEvent(ctx context.Context, rawFile string, ev store.TranscriptEvent, siblings []store.TranscriptLineSibling, opts HydrateOptions) (HydratedTranscriptEvent, error) {
	if ev.RawLen > maxRawHydrateBytes {
		return HydratedTranscriptEvent{}, ErrRawSourceUnavailable
	}
	h, shouldClose, err := openCodexVerifiedFile(ctx, rawFile, opts.Cache)
	if err != nil {
		return HydratedTranscriptEvent{}, err
	}
	if shouldClose {
		defer h.close()
	}

	if ev.RawOffset < 0 || ev.RawLen <= 0 || ev.RawOffset > h.info.Size()-ev.RawLen {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}

	_, expectedID, hasExpectedID := ParseExactSessionURI(ev.SessionURI)
	if hasExpectedID {
		actualID := h.headerID
		if actualID == "" && !h.headerUnreadable {
			actualID = deriveCodexFilenameSessionID(rawFile)
		}
		if actualID == "" || (actualID != expectedID && !idInSet(actualID, opts.AuthorizedIDs)) {
			return HydratedTranscriptEvent{}, ErrRawSourceChanged
		}
	}

	rawBytes, readErr := h.readExactSlice(ctx, ev.RawOffset, ev.RawLen)
	if readErr != nil {
		return HydratedTranscriptEvent{}, readErr
	}
	trimmed := bytesTrimRightCRLF(rawBytes)
	if len(trimmed) == 0 {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}

	var obj map[string]any
	if json.Unmarshal(trimmed, &obj) != nil {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	diskEvents := parseCodexLineEvents(obj, 0)
	if len(diskEvents) == 0 {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	for i := range diskEvents {
		diskEvents[i].FilesTouched = normalizeFilesTouched(diskEvents[i].FilesTouched)
	}

	matched, ok := matchLineSiblingEvent(ev, siblings, diskEvents)
	if !ok {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	if ev.Role != "" && matched.Role != "" && ev.Role != matched.Role {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	if ev.Kind != "" && matched.Kind != "" && ev.Kind != matched.Kind {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	if ev.ToolName != "" && ev.ToolName != matched.ToolName {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	if ev.TurnID != "" && matched.TurnID != "" && ev.TurnID != matched.TurnID {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}

	inUpgradedPrefix := false
	if opts.CodexUpgradedThrough != nil {
		upOff := *opts.CodexUpgradedThrough
		evEnd := ev.RawOffset + ev.RawLen
		if ev.RawOffset < upOff && evEnd > upOff {
			return HydratedTranscriptEvent{}, ErrRawSourceChanged
		}
		if evEnd <= upOff {
			inUpgradedPrefix = true
		}
	}

	expectedFull := strings.TrimSpace(matched.Text)
	expectedTruncated := TruncateSnippet(matched.Text, maxSnippetBytes)
	expectedFiles := marshalFilesTouched(matched.FilesTouched)
	storedFiles := strings.TrimSpace(ev.FilesTouched)

	if storedFiles == expectedFiles && (ev.TextSnippet == expectedFull || ev.TextSnippet == expectedTruncated) {
		return HydratedTranscriptEvent{
			Text:             expectedFull,
			FilesTouched:     matched.FilesTouched,
			LegacyProjection: false,
		}, nil
	}

	// Never downgrade to legacy v1 compatibility inside a verified upgraded prefix.
	if inUpgradedPrefix || !opts.AllowLegacyCodexProjection {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}

	// Legacy v1 compatibility requires:
	// 1. Verified identity + canonical path (or fd-bound confirmed same-ID duplicate
	// inside CODEX_HOME) on the same open fd. Unresolved canonical lookups stay
	// retryable (ErrRawSourceUnavailable) rather than reporting source_changed.
	authSt, authErr := h.classifyAuthorizedCanonical(ctx, expectedID, opts.AuthorizedIDs, opts.Cache)
	if authErr != nil {
		return HydratedTranscriptEvent{}, authErr
	}
	if authSt == codexCanonicalUnresolved {
		return HydratedTranscriptEvent{}, ErrRawSourceUnavailable
	}
	if authSt != codexCanonicalMatch && authSt != codexCanonicalConfirmedDuplicate {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}
	// 2. Exact physical JSONL line boundaries on the same open fd.
	if _, bErr := h.verifyLineBoundaries(ctx, ev.RawOffset, ev.RawLen); bErr != nil {
		return HydratedTranscriptEvent{}, bErr
	}
	// 3 & 4. Exact legacy v1 tool projection match + native record identity anchors (shared with in-place upgrade).
	if !verifyCodexLegacyProjectionRow(ev, matched, obj, maxSnippetBytes) {
		return HydratedTranscriptEvent{}, ErrRawSourceChanged
	}

	return HydratedTranscriptEvent{
		Text:             expectedFull,
		FilesTouched:     matched.FilesTouched,
		LegacyProjection: true,
	}, nil
}

// verifyCodexLegacyProjectionRow verifies that an existing DB row matches the exact
// legacy v1 Codex tool projection (differing from v2) AND carries a verified native
// record identity anchor (TurnID and/or strict JSON timestamp). Shared between
// live hydration and in-place upgrade so security checks never diverge.
func verifyCodexLegacyProjectionRow(ev store.TranscriptEvent, matched ParsedDiskEvent, obj map[string]any, maxBytes int) bool {
	legacyEv, affected := codexLegacyV1ToolProjection(obj, maxBytes)
	if !affected {
		return false
	}
	if ev.TextSnippet != legacyEv.Text || strings.TrimSpace(ev.FilesTouched) != marshalFilesTouched(legacyEv.FilesTouched) {
		return false
	}
	if (ev.TurnID != "" || matched.TurnID != "") && ev.TurnID != matched.TurnID {
		return false
	}
	turnAnchored := ev.TurnID != "" && matched.TurnID != "" && ev.TurnID == matched.TurnID
	recTS, hasStrictTS := parseStrictTimestampMs(obj["timestamp"])
	if hasStrictTS && ev.CreatedAt > 0 && ev.CreatedAt != recTS {
		return false
	}
	tsAnchored := hasStrictTS && ev.CreatedAt > 0 && ev.CreatedAt == recTS
	return turnAnchored || tsAnchored
}

func rawFileContainsIndexedSnippet(raw []byte, snippet string) bool {
	s := strings.TrimSpace(snippet)
	if s == "" {
		return true
	}
	if bytes.Contains(raw, []byte(s)) {
		return true
	}
	// JSON-encoded strings escape quotes/newlines/backslashes; check JSON string encoding too.
	if enc, err := json.Marshal(s); err == nil && len(enc) >= 2 {
		if bytes.Contains(raw, enc[1:len(enc)-1]) {
			return true
		}
	}
	return false
}

func loadClaudeEventsFromDisk(ctx context.Context, sessionURI, filePath string) ([]store.TranscriptEvent, error) {
	lines, _, mtimeMs, err := readJSONLLinesIncremental(ctx, filePath, 0)
	if err != nil {
		return nil, err
	}
	var out []store.TranscriptEvent
	seq := 0
	for _, ln := range lines {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var obj map[string]any
		if json.Unmarshal(ln.Data, &obj) != nil {
			continue
		}
		ts := parseTimestampMs(obj["timestamp"], parseTimestampMs(obj["created_at"], mtimeMs))
		turnID := claudeLineTurnID(obj)
		lineType := strings.ToLower(stringFromMap(obj, "type"))
		parsed := parseClaudeLineEvents(obj, lineType, turnID, ln.RawOffset, ln.RawLen, ts)
		for _, pe := range parsed {
			seq++
			out = append(out, store.TranscriptEvent{
				SessionURI:   sessionURI,
				TurnID:       pe.turnID,
				Seq:          seq,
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
	}
	return out, nil
}

func loadCodexEventsFromDisk(ctx context.Context, sessionURI, filePath string) ([]store.TranscriptEvent, error) {
	f, fi, err := openRegularFileNonBlocking(filePath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	mtimeMs := fi.ModTime().UnixMilli()
	_, expectedID, _ := ParseExactSessionURI(sessionURI)
	if expectedID == "" {
		expectedID = deriveCodexFilenameSessionID(filePath)
	}
	sc := newJSONLStreamScanner(ctx, f, 0, true, &codexSessionMetaChecker{expectedID: expectedID})
	var out []store.TranscriptEvent
	seq := 0
	for {
		ln, ok := sc.Next()
		if !ok {
			break
		}
		var obj map[string]any
		if json.Unmarshal(ln.Data, &obj) != nil {
			continue
		}
		ts := parseTimestampMs(obj["timestamp"], mtimeMs)
		for _, pe := range parseCodexLineEvents(obj, maxSnippetBytes) {
			seq++
			ev := newTranscriptEventFromParsed(sessionURI, filePath, pe, ln.RawOffset, ln.RawLen, ts)
			ev.Seq = seq
			out = append(out, *ev)
		}
	}
	switch sc.stop {
	case scanStopEOF:
		return out, nil
	case scanStopIdentityConflict:
		return nil, ErrRawSourceChanged
	case scanStopReadErr:
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, sc.stopErr
	default:
		return nil, ErrRawSourceUnavailable
	}
}

func loadAntigravityEventsFromDisk(ctx context.Context, sessionURI, filePath string) ([]store.TranscriptEvent, error) {
	lines, _, mtimeMs, err := readJSONLLinesIncremental(ctx, filePath, 0)
	if err != nil {
		return nil, err
	}
	var out []store.TranscriptEvent
	seq := 0
	for _, ln := range lines {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var obj map[string]any
		if json.Unmarshal(ln.Data, &obj) != nil {
			continue
		}
		ts := parseAntigravityTime(obj["created_at"], mtimeMs)
		for _, pe := range parseAntigravityLineEvents(obj, maxSnippetBytes) {
			seq++
			ev := newTranscriptEventFromParsed(sessionURI, filePath, pe, ln.RawOffset, ln.RawLen, ts)
			ev.Seq = seq
			out = append(out, *ev)
		}
	}
	return out, nil
}
