package indexer

import (
	"context"
	"encoding/json"
	"os"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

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
	default:
		// Generic JSONL fallback: attempt Claude-style then Codex-style line parsing.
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
	drv := strings.ToLower(strings.TrimSpace(sess.Driver))
	switch drv {
	case "codex":
		if p := ResolveCodexRolloutPath(sess.SessionURI); p != "" {
			return p
		}
	case "claude-code", "claude", "claude-cowork":
		d := drv
		if d == "claude" {
			d = "claude-code"
		}
		if p := ResolveClaudeTranscriptPath(d, sess.SessionURI); p != "" {
			return p
		}
	}
	return ""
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
		ts := parseTimestampMs(obj["timestamp"], mtimeMs)
		for _, pe := range parseCodexLineEvents(obj, maxSnippetBytes) {
			seq++
			ev := newTranscriptEventFromParsed(sessionURI, filePath, pe, ln.RawOffset, ln.RawLen, ts)
			ev.Seq = seq
			out = append(out, *ev)
		}
	}
	return out, nil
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
