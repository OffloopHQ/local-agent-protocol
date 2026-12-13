package indexer

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestLoadTranscriptEventsFromDiskAfterPrune(t *testing.T) {
	ctx := t.Context()
	tmp := t.TempDir()
	st, err := store.Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	jsonlPath := filepath.Join(tmp, "archived-session.jsonl")
	content := strings.Join([]string{
		`{"type":"user","uuid":"u1","sessionId":"arch-1234","timestamp":"2026-11-01T10:00:00Z","message":{"role":"user","content":"Fix the database vacuum bug"}}`,
		`{"type":"assistant","uuid":"a1","sessionId":"arch-1234","timestamp":"2026-11-01T10:01:00Z","message":{"role":"assistant","content":[{"type":"text","text":"Implemented retention pruning and disk fallback."}]}}`,
	}, "\n") + "\n"
	if err := os.WriteFile(jsonlPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	rep := &SyncReport{}
	syncClaudeJSONLFile(ctx, st, jsonlPath, "claude-code", "lap://claude-code/", rep)
	if rep.EventsIndexed < 2 {
		t.Fatalf("expected >=2 indexed events, got %d (warnings=%v)", rep.EventsIndexed, rep.Warnings)
	}

	uri := "lap://claude-code/arch-1234"
	// Make session old & stopped so retention prunes its transcript_events.
	sess, err := st.GetSession(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	sess.Status = "stopped"
	sess.UpdatedAt = time.Now().Add(-30 * 24 * time.Hour).UnixMilli()
	if err := st.UpsertSession(ctx, sess); err != nil {
		t.Fatal(err)
	}

	pruneRep, err := st.PruneTranscriptRetention(ctx, store.RetentionOpts{
		RetentionDays: 14,
		MaxEvents:     1000,
		Vacuum:        false,
	})
	if err != nil || pruneRep.SessionsPruned != 1 {
		t.Fatalf("PruneTranscriptRetention = %+v, %v", pruneRep, err)
	}

	// Re-running sync on the unchanged file must NOT re-insert events because transcript_sources cursor is preserved.
	rep2 := &SyncReport{}
	syncClaudeJSONLFile(ctx, st, jsonlPath, "claude-code", "lap://claude-code/", rep2)
	if rep2.EventsIndexed != 0 {
		t.Fatalf("expected 0 re-indexed events after prune, got %d", rep2.EventsIndexed)
	}

	// On-demand disk read loads events directly from JSONL without writing to SQLite.
	diskEvents, err := LoadTranscriptEventsFromDisk(ctx, st, sess)
	if err != nil {
		t.Fatal(err)
	}
	if len(diskEvents) < 2 {
		t.Fatalf("expected >=2 disk events, got %d", len(diskEvents))
	}
	if diskEvents[0].RawFile != jsonlPath || diskEvents[0].RawLen == 0 {
		t.Fatalf("expected raw file/offset metadata, got %+v", diskEvents[0])
	}

	// InspectTranscriptEvents renders summary & slice cleanly from diskEvents.
	summary, err := st.InspectTranscriptEvents(ctx, sess, diskEvents, store.InspectTranscriptOpts{
		SessionURI: uri,
		View:       "summary",
	})
	if err != nil {
		t.Fatal(err)
	}
	if summary["eventCount"].(int) < 2 {
		t.Fatalf("unexpected summary eventCount: %+v", summary)
	}
	slice, err := st.InspectTranscriptEvents(ctx, sess, diskEvents, store.InspectTranscriptOpts{
		SessionURI: uri,
		View:       "slice",
		TurnStart:  1,
		TurnEnd:    2,
	})
	if err != nil {
		t.Fatal(err)
	}
	items := slice["events"].([]map[string]any)
	if len(items) < 2 || !strings.Contains(items[0]["content"].(string), "vacuum bug") {
		t.Fatalf("unexpected slice content from disk JSONL: %+v", items)
	}

	// SQLite transcript_events must STILL be 0 for this archived session.
	dbEvents, err := st.ListTranscriptEvents(ctx, uri)
	if err != nil || len(dbEvents) != 0 {
		t.Fatalf("expected SQLite transcript_events to remain 0, got %d, %v", len(dbEvents), err)
	}
}
