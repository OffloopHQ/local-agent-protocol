package store

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPruneTranscriptRetentionAndVacuum(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	seedSession := func(uri, status string, updatedAt time.Time, events int, payload string) {
		t.Helper()
		if err := st.UpsertSession(ctx, &Session{
			SessionURI: uri,
			Driver:     "claude-code",
			Status:     status,
			Ownership:  "observed",
			UpdatedAt:  updatedAt.UnixMilli(),
		}); err != nil {
			t.Fatal(err)
		}
		src := &TranscriptSource{
			SourceID:    "src:" + uri,
			Driver:      "claude-code",
			SessionURI:  uri,
			SourceKind:  "jsonl",
			Locator:     "/tmp/" + strings.ReplaceAll(uri, "/", "_") + ".jsonl",
			CursorToken: "4096",
			MtimeMs:     updatedAt.UnixMilli(),
		}
		var evs []*TranscriptEvent
		for i := 0; i < events; i++ {
			evs = append(evs, &TranscriptEvent{
				SessionURI:  uri,
				Role:        "assistant",
				Kind:        "message",
				TextSnippet: payload,
				RawFile:     src.Locator,
				RawOffset:   int64(i * 100),
				RawLen:      100,
				CreatedAt:   updatedAt.UnixMilli(),
			})
		}
		if _, err := st.CommitTranscriptDelta(ctx, nil, src, evs); err != nil {
			t.Fatal(err)
		}
	}

	bigText := strings.Repeat("searchable-old-token ", 120)
	// 1. Active session older than 30d: MUST NEVER be pruned.
	seedSession("lap://claude-code/active-old", "running", now.Add(-40*24*time.Hour), 5, "active-token-keep")
	// 2. Stopped session older than 14d: MUST be pruned by time cutoff.
	seedSession("lap://claude-code/stopped-20d", "stopped", now.Add(-20*24*time.Hour), 30, bigText)
	// 3. Stopped session 5d old: MUST be pruned by MaxEvents budget (oldest first).
	seedSession("lap://claude-code/stopped-5d", "stopped", now.Add(-5*24*time.Hour), 10, "mid-stopped-token")
	// 4. Stopped session 1d old: MUST be retained within MaxEvents budget.
	seedSession("lap://claude-code/stopped-1d", "stopped", now.Add(-24*time.Hour), 4, "recent-stopped-token")

	rep, err := st.PruneTranscriptRetention(ctx, RetentionOpts{
		RetentionDays: 14,
		MaxEvents:     6, // keeps stopped-1d (4 events), evicts stopped-5d (10 events)
		Vacuum:        true,
		Now:           now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if rep.SessionsPruned != 2 || rep.EventsPruned != 40 || !rep.Vacuumed {
		t.Fatalf("unexpected prune report: %+v", rep)
	}
	if rep.EventsRemaining != 9 { // 5 active + 4 recent stopped
		t.Fatalf("EventsRemaining = %d, want 9", rep.EventsRemaining)
	}

	// Active session events intact.
	evs, err := st.ListTranscriptEvents(ctx, "lap://claude-code/active-old")
	if err != nil || len(evs) != 5 {
		t.Fatalf("active session events = %d, %v; want 5", len(evs), err)
	}
	// Recent stopped session events intact.
	evs, err = st.ListTranscriptEvents(ctx, "lap://claude-code/stopped-1d")
	if err != nil || len(evs) != 4 {
		t.Fatalf("recent stopped session events = %d, %v; want 4", len(evs), err)
	}
	// Pruned sessions have 0 transcript_events, but sessions + transcript_sources remain intact!
	for _, uri := range []string{"lap://claude-code/stopped-20d", "lap://claude-code/stopped-5d"} {
		evs, err = st.ListTranscriptEvents(ctx, uri)
		if err != nil || len(evs) != 0 {
			t.Fatalf("%s events = %d, %v; want 0", uri, len(evs), err)
		}
		if _, err := st.GetSession(ctx, uri); err != nil {
			t.Fatalf("%s session metadata should be preserved: %v", uri, err)
		}
		sources, err := st.ListTranscriptSourcesForSession(ctx, uri)
		if err != nil || len(sources) != 1 || sources[0].CursorToken != "4096" {
			t.Fatalf("%s transcript_sources should be preserved: %+v, %v", uri, sources, err)
		}
	}

	// FTS5 index no longer matches pruned token, still matches retained tokens.
	hits, err := st.SearchTranscripts(ctx, "searchable-old-token", 10)
	if err != nil || len(hits) != 0 {
		t.Fatalf("expected 0 FTS hits for pruned token, got %d, %v", len(hits), err)
	}
	hits, err = st.SearchTranscripts(ctx, "active-token-keep", 10)
	if err != nil || len(hits) == 0 {
		t.Fatalf("expected FTS hits for active token, got %d, %v", len(hits), err)
	}
}
