package osc7501

import "testing"

func TestEncodeAndParseRoundTrip(t *testing.T) {
	prog := 42
	in := Status{
		State:    "blocked",
		Kind:     "permission",
		App:      "agents",
		ID:       "root/codex-reviewer",
		Progress: &prog,
		Title:    "Approval needed",
		Message:  "Allow git worktree merge?",
	}
	encoded := Encode(in)
	got, err := Parse(encoded)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if got.State != in.State || got.Kind != in.Kind || got.App != in.App || got.ID != in.ID || got.Title != in.Title || got.Message != in.Message {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", got, in)
	}
	if got.Progress == nil || *got.Progress != 42 {
		t.Fatalf("expected progress 42, got %v", got.Progress)
	}
}

func TestExtractAllAndOSC133(t *testing.T) {
	stream := "noise " + Encode(Status{State: "working", App: "codex"}) + " more " + Encode(Status{State: "done", App: "codex"}) + "\x1b]133;A\x1b\\"
	all := ExtractAll(stream)
	if len(all) != 2 {
		t.Fatalf("expected 2 records, got %d", len(all))
	}
	if all[0].State != "working" || all[1].State != "done" {
		t.Fatalf("unexpected states: %+v", all)
	}
	if !HasOSC133Prompt(stream) {
		t.Fatalf("expected OSC 133 prompt mark detection")
	}
}
