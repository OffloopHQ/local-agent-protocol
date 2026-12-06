package runtime

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeMockAgyScript(t *testing.T, script string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "mock-agy.sh")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+script), 0o755); err != nil {
		t.Fatalf("write mock agy script: %v", err)
	}
	return p
}

func TestAntigravityBackendMultiTurnAndSchema(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()
	argsLog := filepath.Join(tmpDir, "agy-args.log")

	mockBin := writeMockAgyScript(t, `
echo "$*" >> "`+argsLog+`"
if echo "$*" | grep -q -- "--resume conv-agy-42"; then
  echo '{"conversation_id":"conv-agy-42","result":"{\"ok\":true,\"turn\":2}"}'
else
  echo '{"conversation_id":"conv-agy-42","result":"{\"ok\":true,\"turn\":1}"}'
fi
`)
	t.Setenv("LAP_AGY_BIN", mockBin)

	mgr := NewManager(st)
	defer mgr.CloseAll(ctx)

	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"ok":   map[string]any{"type": "boolean"},
			"turn": map[string]any{"type": "integer"},
		},
	}

	// Spawn via alias "agy" with model override and output schema.
	spawnRes, err := mgr.StartHostedSession(ctx, SpawnRequest{
		Driver:       "agy",
		Cwd:          tmpDir,
		Model:        "gemini-2.5-pro",
		Prompt:       "first prompt",
		OutputSchema: schema,
	})
	if err != nil {
		t.Fatalf("StartHostedSession(agy): %v", err)
	}
	if spawnRes.Driver != "antigravity" {
		t.Fatalf("expected canonical driver antigravity, got %q", spawnRes.Driver)
	}
	if !strings.Contains(spawnRes.Output, `"turn":1`) {
		t.Fatalf("unexpected turn 1 output: %q", spawnRes.Output)
	}
	if spawnRes.StructuredOutput == nil {
		t.Fatalf("expected parsed StructuredOutput on turn 1")
	}

	// Second turn on the same hosted session must pass --resume conv-agy-42.
	turn2, err := mgr.SendTurn(ctx, TurnRequest{
		SessionURI:   spawnRes.SessionURI,
		Prompt:       "second prompt",
		OutputSchema: schema,
	})
	if err != nil {
		t.Fatalf("SendTurn 2: %v", err)
	}
	if !strings.Contains(turn2.Output, `"turn":2`) {
		t.Fatalf("unexpected turn 2 output: %q", turn2.Output)
	}

	loggedBytes, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatalf("read args log: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(loggedBytes)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 invocations, got %d: %q", len(lines), string(loggedBytes))
	}
	for _, flag := range []string{"-p first prompt", "--output-format json", "--dangerously-skip-permissions", "--model gemini-2.5-pro", "--json-schema"} {
		if !strings.Contains(lines[0], flag) {
			t.Fatalf("turn 1 missing flag %q in: %s", flag, lines[0])
		}
	}
	if strings.Contains(lines[0], "--mode ") {
		t.Fatalf("turn 1 should not hardcode --mode unless LAP_AGY_MODE is set, got: %s", lines[0])
	}
	if !strings.Contains(lines[1], "--resume conv-agy-42") {
		t.Fatalf("turn 2 missing --resume conv-agy-42 in: %s", lines[1])
	}
}

func TestAntigravitySkipPermissionsDisabledAndPlainFallback(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()
	argsLog := filepath.Join(tmpDir, "agy-plain-args.log")

	mockBin := writeMockAgyScript(t, `
echo "$*" >> "`+argsLog+`"
echo "plain text response"
`)
	t.Setenv("LAP_AGY_BIN", mockBin)
	t.Setenv("LAP_AGY_SKIP_PERMISSIONS", "0")

	mgr := NewManager(st)
	defer mgr.CloseAll(ctx)

	res, err := mgr.StartHostedSession(ctx, SpawnRequest{
		Driver: "antigravity",
		Cwd:    tmpDir,
		Prompt: "hello plain",
	})
	if err != nil {
		t.Fatalf("StartHostedSession: %v", err)
	}
	if res.Output != "plain text response" {
		t.Fatalf("expected plain text fallback, got %q", res.Output)
	}
	logged, _ := os.ReadFile(argsLog)
	if strings.Contains(string(logged), "--dangerously-skip-permissions") {
		t.Fatalf("did not expect --dangerously-skip-permissions when LAP_AGY_SKIP_PERMISSIONS=0: %s", string(logged))
	}
}

func TestAntigravityAdopt(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()
	argsLog := filepath.Join(tmpDir, "agy-adopt-args.log")

	mockBin := writeMockAgyScript(t, `
echo "$*" >> "`+argsLog+`"
echo '{"conversation_id":"conv-adopt-99","result":"adopted ok"}'
`)
	t.Setenv("LAP_AGY_BIN", mockBin)

	mgr := NewManager(st)
	defer mgr.CloseAll(ctx)

	res, err := mgr.Adopt(ctx, AdoptRequest{
		SessionURI: "lap://antigravity/conv-adopt-99",
		OnConflict: "fork",
		Prompt:     "resume with tests",
	})
	if err != nil {
		t.Fatalf("Adopt failed: %v", err)
	}
	if res.Mode != "forked" || res.Output != "adopted ok" {
		b, _ := json.Marshal(res)
		t.Fatalf("unexpected adopt result: %s", string(b))
	}
	logged, _ := os.ReadFile(argsLog)
	if !strings.Contains(string(logged), "--resume conv-adopt-99 -p resume with tests") {
		t.Fatalf("expected --resume conv-adopt-99 -p resume with tests, got: %s", string(logged))
	}
}
