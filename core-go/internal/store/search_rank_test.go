package store

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The most recently updated session can own the oldest transcript rows.
func TestSearchRankedSessionFilters(t *testing.T) {
	ctx := t.Context()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for _, s := range []Session{
		{SessionURI: "lap://codex/a", Driver: "codex", UpdatedAt: 200, Cwd: "/project", CapabilitiesJSON: `{"title":"Active"}`},
		{SessionURI: "lap://codex/b", Driver: "codex", UpdatedAt: 201, Cwd: "/project"},
		{SessionURI: "lap://codex/old", Driver: "codex", UpdatedAt: 199, Cwd: "/project"},
		{SessionURI: "lap://codex/else", Driver: "codex", UpdatedAt: 201, Cwd: "/other"},
		{SessionURI: "lap://claude/c", Driver: "claude", UpdatedAt: 201, Cwd: "/project"},
	} {
		s.Ownership = "observed"
		s.Status = "idle"
		if err := st.UpsertSession(ctx, &s); err != nil {
			t.Fatal(err)
		}
	}
	var rows []*TranscriptEvent
	add := func(session string, created int64, body string) {
		rows = append(rows, &TranscriptEvent{SessionURI: "lap://" + session, Seq: len(rows) + 1, Role: "assistant", Kind: "message", CreatedAt: created, TextSnippet: body})
	}
	add("codex/a", 1, "needle needle needle")
	add("codex/b", 2, "needle")
	add("codex/a", 3, "needle")
	add("codex/b", 3, "needle")
	add("codex/unknown", 4, "orphan")
	for i := 0; i < 80; i++ {
		for _, s := range []string{"codex/old", "codex/else", "claude/c"} {
			add(s, 999, "needle needle needle")
		}
	}
	if err := st.InsertTranscriptEventsBatch(ctx, rows); err != nil {
		t.Fatal(err)
	}
	filters := SearchOpts{Query: "needle", UpdatedAfterMs: 200, Driver: "codex", CwdSubstring: "project", Limit: 4}
	check := func(t *testing.T, opts SearchOpts, want ...int) {
		t.Helper()
		hits, err := st.SearchTranscriptsRich(ctx, opts)
		if err != nil {
			t.Fatal(err)
		}
		var got []int
		for _, hit := range hits {
			got = append(got, hit.Seq)
			if hit.SessionURI == "lap://codex/a" && (hit.Title != "Active" || hit.Cwd != "/project") {
				t.Fatal("missing session metadata")
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%+v: got %v want %v", opts, got, want)
		}
	}
	t.Run("concurrent", func(t *testing.T) {
		for i := range 5 {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				t.Parallel()
				check(t, filters, 1, 3, 4, 2)
			})
		}
	})
	filters.MaxHitsPerSession = 1
	check(t, filters, 1, 4)
	filters.SessionURI = "lap://codex/a"
	check(t, filters, 1, 3)
	filters.UpdatedAfterMs = 201
	check(t, filters)
	check(t, SearchOpts{Query: "orphan"}, 5)
}

func BenchmarkSessionSearchSince(b *testing.B) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(b.TempDir(), "state.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer st.Close()
	var rows []*TranscriptEvent
	for i := 0; i < 200; i++ {
		uri := fmt.Sprintf("lap://codex/%d", i)
		if err := st.UpsertSession(ctx, &Session{SessionURI: uri, Driver: "codex", Status: "idle", Ownership: "observed", UpdatedAt: int64(1 + i), CapabilitiesJSON: `{"title":"` + strings.Repeat("x", 512) + `"}`}); err != nil {
			b.Fatal(err)
		}
	}
	for i := 0; i < 20000; i++ {
		rows = append(rows, &TranscriptEvent{SessionURI: fmt.Sprintf("lap://codex/%d", i%200), Seq: i + 1, Role: "assistant", Kind: "message", TextSnippet: "needle " + strings.Repeat("other ", i%9), CreatedAt: int64(i + 1)})
	}
	if err := st.InsertTranscriptEventsBatch(ctx, rows); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		hits, err := st.SearchTranscriptsRich(ctx, SearchOpts{Query: "needle", UpdatedAfterMs: 197, Limit: 15, MaxHitsPerSession: 3})
		if err != nil || len(hits) != 12 {
			b.Fatalf("hits=%d err=%v", len(hits), err)
		}
	}
}
