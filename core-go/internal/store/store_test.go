package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"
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
