package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/klauspost/compress/zstd"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestParseDeepSeekHarnessTranscriptZstdAndPlain(t *testing.T) {
	raw := `{"type":"session","version":4,"id":"dsh-probe-1","createdAt":1798114012580,"cwd":"/tmp/p"}
{"type":"turn/start","seq":1,"time":1798114013000,"data":{"turn":1}}
{"type":"step/start","seq":2,"time":1798114013100,"data":{"turn":1,"step":1}}
{"type":"tool/call","seq":3,"time":1798114013200,"data":{"turn":1,"step":1,"name":"bash","arguments":"{\"cmd\":\"go test\"}"}}
{"type":"assistant/message","seq":4,"time":1798114013500,"data":{"turn":1,"step":1,"message":{"role":"assistant","content":[{"type":"text","text":"Tests passed"}]}}}
{"type":"turn/end","seq":5,"time":1798114013600,"data":{"turn":1,"reason":{"kind":"completed"}}}
{"type":"turn/start","seq":6,"time":1798114014000,"data":{"turn":2}}
{"type":"tool/call","seq":7,"time":1798114014100,"data":{"turn":2,"step":1,"name":"edit_file","arguments":"{}"}}
`
	var zbuf bytes.Buffer
	enc, err := zstd.NewWriter(&zbuf)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = enc.Write([]byte(raw))
	_ = enc.Close()

	// Test zstd stream directly.
	turns, _, err := parseDriverRawFile("deepseek-harness", bytes.NewReader(zbuf.Bytes()))
	if err != nil {
		t.Fatalf("parseDriverRawFile zstd: %v", err)
	}
	if len(turns) != 2 {
		t.Fatalf("expected 2 turns, got %d: %+v", len(turns), turns)
	}
	if turns[0].Status != "completed" || turns[0].EndReason != "dsh_turn_end" || turns[0].Output != "Tests passed" {
		t.Fatalf("unexpected turn 1: %+v", turns[0])
	}
	if turns[1].Status != "running" || turns[1].MilestoneSummary != "tool: edit_file" {
		t.Fatalf("unexpected turn 2: %+v", turns[1])
	}

	// Test ProbeSessionTurnState end-to-end against a .zstd file on disk.
	tmp := t.TempDir()
	dshHome := filepath.Join(tmp, "dsh")
	sessDir := filepath.Join(dshHome, "sessions", "--tmp-p--", "dsh-probe-1")
	if err := os.MkdirAll(sessDir, 0o755); err != nil {
		t.Fatal(err)
	}
	zpath := filepath.Join(sessDir, "session.v4.jsonl.zstd")
	if err := os.WriteFile(zpath, zbuf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAP_DSH_HOME", dshHome)
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))

	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "lap", "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	capsBytes, _ := json.Marshal(map[string]any{"transcriptPath": zpath})
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       "lap://deepseek-harness/dsh-probe-1",
		Driver:           "deepseek-harness",
		Ownership:        "attached",
		Cwd:              "/tmp/p",
		Status:           "running",
		CapabilitiesJSON: string(capsBytes),
	}); err != nil {
		t.Fatal(err)
	}

	snap, err := ProbeSessionTurnState(ctx, st, nil, "lap://deepseek-harness/dsh-probe-1")
	if err != nil {
		t.Fatalf("ProbeSessionTurnState: %v", err)
	}
	if snap.Freshness != "fresh" || snap.Evidence.SourceKind != "deepseek_harness_jsonl" || len(snap.Turns) != 2 {
		t.Fatalf("unexpected probe snapshot: freshness=%q kind=%q turns=%d", snap.Freshness, snap.Evidence.SourceKind, len(snap.Turns))
	}
	if snap.Turns[0].Output != "Tests passed" || snap.Turns[1].MilestoneSummary != "tool: edit_file" {
		t.Fatalf("unexpected probed turns: %+v", snap.Turns)
	}
}
