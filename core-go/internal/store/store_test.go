package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestStoreMigrationsSessionsTasksAndFTS5(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")

	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// 1. Live session (current process PID) + dead session (stale socket)
	live := &Session{
		SessionURI: "lap://claude/ses_live",
		Driver:     "claude",
		Path:       "/root",
		Ownership:  "attached",
		PID:        os.Getpid(),
		Status:     "idle",
	}
	dead := &Session{
		SessionURI: "lap://codex/thr_dead",
		Driver:     "codex",
		Path:       "/root/reviewer",
		Ownership:  "managed",
		SocketPath: filepath.Join(t.TempDir(), "missing.sock"),
		Status:     "running",
	}
	if err := st.UpsertSession(ctx, live); err != nil {
		t.Fatalf("UpsertSession live: %v", err)
	}
	if err := st.UpsertSession(ctx, dead); err != nil {
		t.Fatalf("UpsertSession dead: %v", err)
	}

	active, err := st.ListSessions(ctx, false)
	if err != nil {
		t.Fatalf("ListSessions active: %v", err)
	}
	if len(active) != 1 || active[0].SessionURI != "lap://claude/ses_live" {
		t.Fatalf("expected only live session, got %+v", active)
	}

	// 2. Mailbox round-trip
	if err := st.SendMessage(ctx, &Message{
		ID:      "m1",
		FromURI: live.SessionURI,
		ToURI:   dead.SessionURI,
		Body:    "Please check JWT refresh race",
	}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	inbox, err := st.InboxMessages(ctx, dead.SessionURI, 10)
	if err != nil || len(inbox) != 1 || inbox[0].Body != "Please check JWT refresh race" {
		t.Fatalf("InboxMessages unexpected: %+v, err=%v", inbox, err)
	}

	// 3. Atomic DAG task claim with blockedBy enforcement
	if err := st.CreateTask(ctx, &Task{ID: "t1", TeamID: "alpha", Subject: "Scan", Description: "Scan files"}); err != nil {
		t.Fatalf("CreateTask t1: %v", err)
	}
	if err := st.CreateTask(ctx, &Task{ID: "t2", TeamID: "alpha", Subject: "Fix", Description: "Fix bugs", BlockedByJSON: `["t1"]`}); err != nil {
		t.Fatalf("CreateTask t2: %v", err)
	}
	ok, err := st.ClaimTask(ctx, "t2", live.SessionURI)
	if err != nil || ok {
		t.Fatalf("expected blocked task t2 not claimable, ok=%v err=%v", ok, err)
	}
	ok, err = st.ClaimTask(ctx, "t1", live.SessionURI)
	if err != nil || !ok {
		t.Fatalf("expected unblocked task t1 claimable, ok=%v err=%v", ok, err)
	}

	// 4. Transcript FTS5 indexing & search
	if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
		SessionURI:   live.SessionURI,
		TurnID:       "turn_1",
		Seq:          1,
		Role:         "assistant",
		Kind:         "message",
		FilesTouched: `["pkg/auth/refresh.go"]`,
		TextSnippet:  "Found missing mutex guard around JWT refresh token rotation.",
		RawFile:      "/tmp/sample.jsonl",
		RawOffset:    128,
		RawLen:       256,
	}); err != nil {
		t.Fatalf("InsertTranscriptEvent: %v", err)
	}
	hits, err := st.SearchTranscripts(ctx, "mutex JWT", 10)
	if err != nil {
		t.Fatalf("SearchTranscripts: %v", err)
	}
	if len(hits) != 1 || hits[0].RawOffset != 128 {
		t.Fatalf("expected 1 FTS5 hit at offset 128, got %+v", hits)
	}

	// 5. GetSession suffix resolution, AckMessages, UpdateTask, ListTasks, TranscriptSource & InspectTranscript
	gotSess, err := st.GetSession(ctx, "ses_live")
	if err != nil || gotSess.SessionURI != live.SessionURI {
		t.Fatalf("GetSession suffix failed: %+v, err=%v", gotSess, err)
	}
	acked, err := st.AckMessages(ctx, []string{"m1"})
	if err != nil || acked != 1 {
		t.Fatalf("AckMessages: acked=%d err=%v", acked, err)
	}
	if err := st.UpdateTask(ctx, "t1", "completed", `{"ok":true}`); err != nil {
		t.Fatalf("UpdateTask: %v", err)
	}
	ok, err = st.ClaimTask(ctx, "t2", live.SessionURI)
	if err != nil || !ok {
		t.Fatalf("expected t2 claimable after t1 completed: ok=%v err=%v", ok, err)
	}
	tasks, err := st.ListTasks(ctx, "alpha", "")
	if err != nil || len(tasks) != 2 {
		t.Fatalf("ListTasks: %+v err=%v", tasks, err)
	}

	rawFile := filepath.Join(t.TempDir(), "raw.jsonl")
	rawLine := `{"role":"assistant","text":"exact raw bytes payload"}` + "\n"
	if err := os.WriteFile(rawFile, []byte(rawLine), 0o644); err != nil {
		t.Fatalf("write raw file: %v", err)
	}
	if err := st.UpsertTranscriptSource(ctx, &TranscriptSource{
		SourceID:    rawFile,
		Driver:      "claude-code",
		SessionURI:  live.SessionURI,
		SourceKind:  "jsonl",
		Locator:     rawFile,
		CursorToken: "55",
		MtimeMs:     1000,
	}); err != nil {
		t.Fatalf("UpsertTranscriptSource: %v", err)
	}
	src, err := st.GetTranscriptSource(ctx, rawFile)
	if err != nil || src.CursorToken != "55" {
		t.Fatalf("GetTranscriptSource: %+v err=%v", src, err)
	}
	if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
		SessionURI:  live.SessionURI,
		Seq:         2,
		Role:        "assistant",
		Kind:        "message",
		TextSnippet: "exact raw bytes payload",
		RawFile:     rawFile,
		RawOffset:   0,
		RawLen:      int64(len(rawLine)),
	}); err != nil {
		t.Fatalf("InsertTranscriptEvent raw: %v", err)
	}
	sliceView, err := st.InspectTranscript(ctx, live.SessionURI, "slice", 2, 2, 4096)
	if err != nil {
		t.Fatalf("InspectTranscript slice: %v", err)
	}
	evs := sliceView["events"].([]map[string]any)
	if len(evs) != 1 || evs[0]["content"].(string) != rawLine {
		t.Fatalf("unexpected slice content: %+v", evs)
	}
}

func TestGetSessionResolutionAndErrors(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	if st.DBPath() == "" {
		t.Fatalf("expected non-empty DBPath")
	}
	if st.HasSessions(ctx) || st.HasTranscriptEvents(ctx) {
		t.Fatalf("expected empty store initially")
	}

	sessions := []*Session{
		{SessionURI: "lap://antigravity/1ce8f80f-42fb-4b0d-a0c4-658db7f1608d", Driver: "antigravity", Ownership: "observed", Status: "stopped"},
		{SessionURI: "lap://codex/shared-id-9999", Driver: "codex", Ownership: "observed", Status: "stopped"},
		{SessionURI: "lap://claude-code/shared-id-9999", Driver: "claude-code", Ownership: "observed", Status: "stopped"},
		{SessionURI: "lap://codex/pref1234-aaa1", Driver: "codex", Ownership: "observed", Status: "stopped"},
		{SessionURI: "lap://codex/pref1234-bbb2", Driver: "codex", Ownership: "observed", Status: "stopped"},
	}
	if err := st.UpsertSessionsBatch(ctx, sessions); err != nil {
		t.Fatalf("UpsertSessionsBatch: %v", err)
	}
	if !st.HasSessions(ctx) {
		t.Fatalf("expected HasSessions=true")
	}

	// Empty selector -> sql.ErrNoRows.
	if _, err := st.GetSession(ctx, "   "); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("empty selector: got %v, want sql.ErrNoRows", err)
	}

	// Exact URI.
	got, err := st.GetSession(ctx, "lap://antigravity/1ce8f80f-42fb-4b0d-a0c4-658db7f1608d")
	if err != nil || got.Driver != "antigravity" {
		t.Fatalf("exact URI failed: %+v err=%v", got, err)
	}

	// Bare full ID.
	got, err = st.GetSession(ctx, "1ce8f80f-42fb-4b0d-a0c4-658db7f1608d")
	if err != nil || got.SessionURI != "lap://antigravity/1ce8f80f-42fb-4b0d-a0c4-658db7f1608d" {
		t.Fatalf("bare full ID failed: %+v err=%v", got, err)
	}

	// >=4-char prefix.
	got, err = st.GetSession(ctx, "1ce8f80f")
	if err != nil || got.SessionURI != "lap://antigravity/1ce8f80f-42fb-4b0d-a0c4-658db7f1608d" {
		t.Fatalf("prefix match failed: %+v err=%v", got, err)
	}

	// >=4-char suffix.
	got, err = st.GetSession(ctx, "658db7f1608d")
	if err != nil || got.SessionURI != "lap://antigravity/1ce8f80f-42fb-4b0d-a0c4-658db7f1608d" {
		t.Fatalf("suffix match failed: %+v err=%v", got, err)
	}

	// SelectorTooShortError (<4 chars).
	var shortErr *SelectorTooShortError
	if _, err := st.GetSession(ctx, "1ce"); !errors.As(err, &shortErr) || shortErr.MinLength != 4 {
		t.Fatalf("expected SelectorTooShortError, got %v", err)
	}

	// AmbiguousSessionError on exact bare ID across two drivers.
	var ambErr *AmbiguousSessionError
	if _, err := st.GetSession(ctx, "shared-id-9999"); !errors.As(err, &ambErr) || len(ambErr.Candidates) != 2 {
		t.Fatalf("expected AmbiguousSessionError (exact bare ID), got %v", err)
	}

	// AmbiguousSessionError on partial prefix.
	ambErr = nil
	if _, err := st.GetSession(ctx, "pref1234"); !errors.As(err, &ambErr) || len(ambErr.Candidates) != 2 {
		t.Fatalf("expected AmbiguousSessionError (partial prefix), got %v", err)
	}

	// Not found (with slash and without slash).
	if _, err := st.GetSession(ctx, "lap://codex/nonexistent"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows for unknown URI, got %v", err)
	}
	if _, err := st.GetSession(ctx, "zzzz9999"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows for unknown ID, got %v", err)
	}
}

func TestListSessionsFilteredAndUpsertBatchPreservation(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	now := time.Now().UnixMilli()
	old := now - int64(48*time.Hour/time.Millisecond)
	pid := os.Getpid()

	batch := []*Session{
		{SessionURI: "lap://codex/active-1", Driver: "codex", Ownership: "managed", PID: pid, Status: "running", Cwd: "/work/alpha", UpdatedAt: old},
		{SessionURI: "lap://codex/stopped-1", Driver: "codex", Ownership: "observed", Status: "stopped", Cwd: "/work/alpha", UpdatedAt: now},
		{SessionURI: "lap://codex/subagent-1", Driver: "codex", Ownership: "observed", Status: "stopped", Cwd: "/work/alpha", CapabilitiesJSON: `{"isSubagent":true}`, UpdatedAt: now},
		{SessionURI: "lap://claude-code/stopped-2", Driver: "claude-code", Ownership: "observed", Status: "stopped", Cwd: "/work/beta", UpdatedAt: now},
	}
	if err := st.UpsertSessionsBatch(ctx, batch); err != nil {
		t.Fatalf("UpsertSessionsBatch: %v", err)
	}

	// Incoming observed row must not clobber managed ownership/status.
	if err := st.UpsertSessionsBatch(ctx, []*Session{
		{SessionURI: "lap://codex/active-1", Driver: "codex", Ownership: "observed", Status: "stopped", Cwd: "/work/alpha", UpdatedAt: old},
	}); err != nil {
		t.Fatalf("UpsertSessionsBatch preserve: %v", err)
	}
	gotActive, err := st.GetSession(ctx, "lap://codex/active-1")
	if err != nil || gotActive.Ownership != "managed" || gotActive.Status != "running" {
		t.Fatalf("expected managed/running preserved, got %+v err=%v", gotActive, err)
	}

	// Default IncludeAll=true, IncludeSubagents=false, PinActiveFirst=true.
	list, total, byDrv, err := st.ListSessionsFiltered(ctx, SessionFilter{
		IncludeAll:     true,
		PinActiveFirst: true,
	})
	if err != nil {
		t.Fatalf("ListSessionsFiltered: %v", err)
	}
	if total != 3 || len(list) != 3 || byDrv["codex"] != 2 || byDrv["claude-code"] != 1 {
		t.Fatalf("unexpected filtered totals: total=%d len=%d byDrv=%v", total, len(list), byDrv)
	}
	if list[0].SessionURI != "lap://codex/active-1" {
		t.Fatalf("expected running session pinned first, got %s", list[0].SessionURI)
	}

	// IncludeSubagents=true.
	_, totalSub, _, err := st.ListSessionsFiltered(ctx, SessionFilter{
		IncludeAll:       true,
		IncludeSubagents: true,
	})
	if err != nil || totalSub != 4 {
		t.Fatalf("expected 4 sessions with subagents, got %d err=%v", totalSub, err)
	}

	// Driver + CwdSubstring + UpdatedAfterMs + Limit.
	list2, total2, _, err := st.ListSessionsFiltered(ctx, SessionFilter{
		IncludeAll:     true,
		Driver:         "codex",
		CwdSubstring:   "alpha",
		UpdatedAfterMs: now - 1000,
		Limit:          1,
	})
	if err != nil || total2 != 1 || len(list2) != 1 || list2[0].SessionURI != "lap://codex/stopped-1" {
		t.Fatalf("unexpected multi-filter result: total=%d list=%+v err=%v", total2, list2, err)
	}
}

func TestParseSinceStrictAndSummarizeSession(t *testing.T) {
	if ms, err := ParseSinceStrict("", 0); err != nil || ms != 0 {
		t.Fatalf("empty since: (%d, %v)", ms, err)
	}
	if ms, err := ParseSinceStrict("", 12); err != nil || ms <= 0 {
		t.Fatalf("sinceHours=12: (%d, %v)", ms, err)
	}
	for _, valid := range []string{"24h", "7d", "2w", "30m", "2026-11-30", "2026-11-30T10:00:00Z", "2026-11-30T10:00:00.123456Z"} {
		if ms, err := ParseSinceStrict(valid, 0); err != nil || ms <= 0 {
			t.Errorf("ParseSinceStrict(%q) failed: ms=%d err=%v", valid, ms, err)
		}
	}
	if _, err := ParseSinceStrict("not-a-date", 0); err == nil {
		t.Fatalf("expected error on invalid since")
	}
	if ParseSince("not-a-date", 0) != 0 {
		t.Fatalf("ParseSince should return 0 on invalid input")
	}

	t.Setenv("LAP_HOME", t.TempDir())
	t.Setenv("LAP_ANTIGRAVITY_HOME", t.TempDir())
	t.Setenv("LAP_GEMINI_HOME", t.TempDir())
	cases := []struct {
		name        string
		sess        Session
		canSteer    bool
		canSendTurn bool
		delivery    string
		wantSurface string
	}{
		{
			name:        "managed socket",
			sess:        Session{SessionURI: "lap://mock/1", Driver: "mock", Ownership: "managed", SocketPath: "/tmp/a.sock", UpdatedAt: 1700000000000},
			canSteer:    true,
			canSendTurn: true,
			delivery:    "live_push",
		},
		{
			name:        "attached codex",
			sess:        Session{SessionURI: "lap://codex/1", Driver: "codex", Ownership: "attached"},
			canSteer:    false,
			canSendTurn: true,
			delivery:    "mailbox_queue",
		},
		{
			name:        "observed claude-code",
			sess:        Session{SessionURI: "lap://claude-code/1", Driver: "claude-code", Ownership: "observed"},
			canSteer:    false,
			canSendTurn: true,
			delivery:    "mailbox_queue",
		},
		{
			name:        "antigravity app without native id",
			sess:        Session{SessionURI: "lap://antigravity/1", Driver: "antigravity", Ownership: "observed", CapabilitiesJSON: `{"surface":"app","title":"Hello"}`},
			canSteer:    false,
			canSendTurn: false,
			delivery:    "mailbox_queue",
			wantSurface: "app",
		},
		{
			name:        "antigravity cli",
			sess:        Session{SessionURI: "lap://antigravity/2", Driver: "antigravity", Ownership: "observed", CapabilitiesJSON: `{"surface":"cli"}`},
			canSteer:    false,
			canSendTurn: true,
			delivery:    "mailbox_queue",
			wantSurface: "cli",
		},
		{
			name:        "antigravity app with nativeConversationId",
			sess:        Session{SessionURI: "lap://antigravity/3", Driver: "antigravity", Ownership: "observed", CapabilitiesJSON: `{"surface":"app","nativeConversationId":"conv-9"}`},
			canSteer:    false,
			canSendTurn: true,
			delivery:    "mailbox_queue",
			wantSurface: "app",
		},
		{
			name:        "unknown driver",
			sess:        Session{SessionURI: "lap://custom/1", Driver: "custom", Ownership: "observed"},
			canSteer:    false,
			canSendTurn: false,
			delivery:    "mailbox_queue",
		},
	}
	for _, tc := range cases {
		sum := SummarizeSession(tc.sess)
		if sum.CanSteer != tc.canSteer || sum.CanSendTurn != tc.canSendTurn || sum.MessageDelivery != tc.delivery || sum.Surface != tc.wantSurface {
			t.Errorf("%s: got %+v, want steer=%v turn=%v deliv=%q surf=%q", tc.name, sum, tc.canSteer, tc.canSendTurn, tc.delivery, tc.wantSurface)
		}
	}
	if len(SummarizeSessions([]Session{cases[0].sess, cases[1].sess})) != 2 {
		t.Fatalf("SummarizeSessions length mismatch")
	}
}

func TestInspectTranscriptAllViewsAndMedia(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	st, err := Open(ctx, filepath.Join(tmp, "state.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	convDir := filepath.Join(tmp, "conv-1")
	transcriptPath := filepath.Join(convDir, ".system_generated", "logs", "transcript.jsonl")
	if err := os.MkdirAll(filepath.Dir(transcriptPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(convDir, ".user_uploaded"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(convDir, "browser_evidence"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Create media & artifact files plus a sensitive file that must be ignored.
	pngBytes := []byte("\x89PNG\r\n\x1a\nfake")
	if err := os.WriteFile(filepath.Join(convDir, ".user_uploaded", "screen.png"), pngBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(convDir, ".user_uploaded", "secret_token.png"), pngBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(convDir, "browser_evidence", "step1.jpg"), []byte("jpg"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(convDir, "plan.md"), []byte("# Plan\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	line1 := `{"message":{"content":[{"text":"User prompt from JSONL"}]}}` + "\n"
	line2 := `{"payload":{"text":"Assistant reply with details"}}` + "\n"
	if err := os.WriteFile(transcriptPath, []byte(line1+line2), 0o644); err != nil {
		t.Fatal(err)
	}

	uri := "lap://antigravity/conv-1"
	caps, _ := json.Marshal(map[string]any{
		"surface":        "app",
		"title":          "Inspect test",
		"transcriptPath": transcriptPath,
	})
	if err := st.UpsertSession(ctx, &Session{
		SessionURI:       uri,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "stopped",
		Cwd:              tmp,
		CapabilitiesJSON: string(caps),
	}); err != nil {
		t.Fatal(err)
	}

	var manyFiles []string
	for i := 0; i < 15; i++ {
		manyFiles = append(manyFiles, fmt.Sprintf("pkg/f%02d.go", i))
	}
	filesJSON, _ := json.Marshal(manyFiles)

	events := []*TranscriptEvent{
		{SessionURI: uri, TurnID: "t1", Seq: 1, Role: "user", Kind: "message", TextSnippet: "User prompt", RawFile: transcriptPath, RawOffset: 0, RawLen: int64(len(line1))},
		{SessionURI: uri, TurnID: "t1", Seq: 2, Role: "assistant", Kind: "tool_call", ToolName: "edit", FilesTouched: string(filesJSON), TextSnippet: "Edited 15 files", RawFile: transcriptPath, RawOffset: int64(len(line1)), RawLen: int64(len(line2))},
		{SessionURI: uri, TurnID: "t1", Seq: 3, Role: "assistant", Kind: "error", TextSnippet: "Minor lint warning"},
	}
	if err := st.InsertTranscriptEventsBatch(ctx, events); err != nil {
		t.Fatal(err)
	}
	nextSeq, err := st.NextTranscriptSeq(ctx, uri)
	if err != nil || nextSeq != 4 {
		t.Fatalf("NextTranscriptSeq = %d, err=%v; want 4", nextSeq, err)
	}

	// Summary view (also test tight maxChars progressive trimming).
	sumView, err := st.InspectTranscriptWithOpts(ctx, InspectTranscriptOpts{SessionURI: uri, View: "summary", MaxChars: 900})
	if err != nil {
		t.Fatalf("summary view: %v", err)
	}
	if sumView["totalFiles"].(int) != 15 || sumView["toolCalls"].(int) != 1 || sumView["errors"].(int) != 1 {
		t.Fatalf("unexpected summary stats: %+v", sumView)
	}

	// Outline view with range & limit.
	outView, err := st.InspectTranscriptWithOpts(ctx, InspectTranscriptOpts{SessionURI: uri, View: "outline", TurnStart: 1, TurnEnd: 3, Limit: 2})
	if err != nil {
		t.Fatalf("outline view: %v", err)
	}
	if !outView["hasMore"].(bool) || len(outView["items"].([]map[string]any)) != 2 {
		t.Fatalf("unexpected outline view: %+v", outView)
	}

	// Slice view (readable mode + truncation).
	slView, err := st.InspectTranscriptWithOpts(ctx, InspectTranscriptOpts{SessionURI: uri, View: "slice", TurnStart: 1, TurnEnd: 2, MaxChars: 12, Raw: false})
	if err != nil {
		t.Fatalf("slice view: %v", err)
	}
	slEvents := slView["events"].([]map[string]any)
	if len(slEvents) != 1 || !slView["hasMore"].(bool) {
		t.Fatalf("expected truncated slice with hasMore=true, got %+v", slView)
	}

	// Files view pagination.
	fView, err := st.InspectTranscriptWithOpts(ctx, InspectTranscriptOpts{SessionURI: uri, View: "files", Offset: 5, Limit: 4})
	if err != nil {
		t.Fatalf("files view: %v", err)
	}
	if fView["totalFiles"].(int) != 15 || len(fView["files"].([]string)) != 4 || !fView["hasMore"].(bool) {
		t.Fatalf("unexpected files view: %+v", fView)
	}

	// Media view (sensitive file excluded, images + md artifact discovered).
	mView, err := st.InspectTranscriptWithOpts(ctx, InspectTranscriptOpts{SessionURI: uri, View: "media"})
	if err != nil {
		t.Fatalf("media view: %v", err)
	}
	mediaItems := mView["items"].([]SessionMediaItem)
	if len(mediaItems) != 3 {
		t.Fatalf("expected 3 safe media items (screen.png, step1.jpg, plan.md), got %+v", mediaItems)
	}
	if data, err := ReadMediaBytes(mediaItems[0], 1024); err != nil || len(data) == 0 {
		t.Fatalf("ReadMediaBytes: %v", err)
	}
	if _, err := ReadMediaBytes(mediaItems[0], 2); err == nil {
		t.Fatalf("expected size cap error from ReadMediaBytes")
	}

	// Unsupported view.
	if _, err := st.InspectTranscript(ctx, uri, "bogus", 0, 0, 1000); err == nil {
		t.Fatalf("expected error for unsupported view")
	}
}

func TestMailboxLifecycleAndFTS5SpecialChars(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	uri := "lap://codex/mail-fts-1"
	if err := st.UpsertSession(ctx, &Session{
		SessionURI:       uri,
		Driver:           "codex",
		Ownership:        "observed",
		Status:           "idle",
		Cwd:              "/work/auth-service",
		CapabilitiesJSON: `{"title":"Auth refactor"}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	// 3-state mailbox lifecycle: queued -> delivered -> acked.
	now := time.Now().UnixMilli()
	if err := st.SendMessage(ctx, &Message{ID: "msg-q", FromURI: "lap://cli/u", ToURI: uri, Body: "queued msg"}); err != nil {
		t.Fatal(err)
	}
	if err := st.SendMessage(ctx, &Message{ID: "msg-d", FromURI: "lap://cli/u", ToURI: uri, Body: "delivered msg", DeliveredAt: &now}); err != nil {
		t.Fatal(err)
	}
	counts, err := st.UnreadInboxCounts(ctx)
	if err != nil || counts[uri] != 2 {
		t.Fatalf("UnreadInboxCounts = %v err=%v; want 2", counts, err)
	}
	allUnread, err := st.ListAllUnreadMessages(ctx, 10)
	if err != nil || len(allUnread) != 2 {
		t.Fatalf("ListAllUnreadMessages = %d err=%v; want 2", len(allUnread), err)
	}
	// Resolve shorthand recipient ID in ListMessages.
	byShort, err := st.ListMessages(ctx, "mail-fts-1", false, "", 10)
	if err != nil || len(byShort) != 2 {
		t.Fatalf("ListMessages shorthand: len=%d err=%v", len(byShort), err)
	}
	acked, err := st.AckMessages(ctx, []string{"msg-q", "msg-d"})
	if err != nil || acked != 2 {
		t.Fatalf("AckMessages = %d err=%v", acked, err)
	}
	withAcked, err := st.ListMessages(ctx, uri, true, "msg-d", 10)
	if err != nil || len(withAcked) != 1 || withAcked[0].DeliveredAt == nil || withAcked[0].AckedAt == nil {
		t.Fatalf("expected delivered+acked message, got %+v err=%v", withAcked, err)
	}
	countsAfter, err := st.UnreadInboxCounts(ctx)
	if err != nil || countsAfter[uri] != 0 {
		t.Fatalf("expected 0 unread after ack, got %v err=%v", countsAfter, err)
	}

	// FTS5 special characters & sanitization + per-session dedup.
	for i := 1; i <= 5; i++ {
		if err := st.InsertTranscriptEvent(ctx, &TranscriptEvent{
			SessionURI:  uri,
			Seq:         i,
			Role:        "assistant",
			Kind:        "message",
			TextSnippet: fmt.Sprintf("Inspecting pkg/auth/refresh.go:42 token-rotation step %d", i),
			RawFile:     "",
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, q := range []string{"pkg/auth/refresh.go:42", "token-rotation", `"refresh.go`} {
		hits, err := st.SearchTranscripts(ctx, q, 10)
		if err != nil || len(hits) == 0 {
			t.Errorf("SearchTranscripts(%q) failed: len=%d err=%v", q, len(hits), err)
		}
	}
	rich, err := st.SearchTranscriptsRich(ctx, SearchOpts{
		Query:             "token-rotation",
		Driver:            "codex",
		CwdSubstring:      "auth-service",
		Limit:             10,
		MaxHitsPerSession: 2,
	})
	if err != nil || len(rich) != 2 || rich[0].Title != "Auth refactor" {
		t.Fatalf("SearchTranscriptsRich dedup/enrichment failed: len=%d rich=%+v err=%v", len(rich), rich, err)
	}
}

func TestUpsertSessionsBatch_SkipsNoOpUpdatesAndAppliesRealChanges(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// Open a second read-only connection to observe SQLite PRAGMA data_version bumps on real writes.
	observer, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open observer: %v", err)
	}
	defer observer.Close()

	readDataVersion := func() int64 {
		var v int64
		if err := observer.sqldb.QueryRowContext(ctx, "PRAGMA data_version").Scan(&v); err != nil {
			t.Fatalf("PRAGMA data_version: %v", err)
		}
		return v
	}

	ts := int64(1700000000000)
	base := &Session{
		SessionURI:       "lap://antigravity/conv-noop-1",
		Driver:           "antigravity",
		Ownership:        "observed",
		Cwd:              "/tmp/repo",
		Status:           "stopped",
		CapabilitiesJSON: `{"surface":"app","title":"Stable"}`,
		UpdatedAt:        ts,
	}
	if err := st.UpsertSessionsBatch(ctx, []*Session{base}); err != nil {
		t.Fatalf("initial UpsertSessionsBatch: %v", err)
	}
	verAfterInsert := readDataVersion()

	// Re-upserting the exact same row (or older timestamp) must execute 0 row updates.
	same := &Session{
		SessionURI:       base.SessionURI,
		Driver:           base.Driver,
		Ownership:        base.Ownership,
		Cwd:              base.Cwd,
		Status:           base.Status,
		CapabilitiesJSON: base.CapabilitiesJSON,
		UpdatedAt:        ts - 1000,
	}
	if err := st.UpsertSessionsBatch(ctx, []*Session{same}); err != nil {
		t.Fatalf("no-op UpsertSessionsBatch: %v", err)
	}
	if verAfterNoOp := readDataVersion(); verAfterNoOp != verAfterInsert {
		t.Fatalf("expected no-op UpsertSessionsBatch not to bump SQLite data_version (%d -> %d)", verAfterInsert, verAfterNoOp)
	}

	// Real status/timestamp change MUST update the row and bump data_version.
	changed := &Session{
		SessionURI:       base.SessionURI,
		Driver:           base.Driver,
		Ownership:        base.Ownership,
		Cwd:              base.Cwd,
		Status:           "running",
		CapabilitiesJSON: `{"surface":"app","title":"Updated"}`,
		UpdatedAt:        ts + 5000,
	}
	if err := st.UpsertSessionsBatch(ctx, []*Session{changed}); err != nil {
		t.Fatalf("changed UpsertSessionsBatch: %v", err)
	}
	if verAfterChange := readDataVersion(); verAfterChange == verAfterInsert {
		t.Fatalf("expected real UpsertSessionsBatch change to bump SQLite data_version")
	}
	got, err := st.GetSession(ctx, base.SessionURI)
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if got.Status != "running" || got.UpdatedAt != ts+5000 {
		t.Fatalf("unexpected updated session: %+v", got)
	}
}
