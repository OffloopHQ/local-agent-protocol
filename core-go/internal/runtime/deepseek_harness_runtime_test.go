package runtime

import (
	"context"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func writeFakeDSHBinary(t *testing.T, dir string) string {
	t.Helper()
	if goruntime.GOOS == "windows" {
		t.Skip("shell script fake dsh binary requires unix")
	}
	p := filepath.Join(dir, "dsh")
	script := `#!/bin/sh
args="$*"
sid="dsh-native-001"
prev=""
for a in "$@"; do
  if [ "$prev" = "--session-id" ]; then
    sid="$a"
  fi
  prev="$a"
done
echo "{\"type\":\"session\",\"sessionId\":\"$sid\",\"cwd\":\"$(pwd)\"}"
echo "{\"type\":\"status\",\"phase\":\"turn_start\",\"turn\":1}"
echo "{\"type\":\"thinking\",\"text\":\"analyzing\"}"
case "$args" in
  *"RETURN_JSON"*)
    echo "{\"type\":\"final\",\"sessionId\":\"$sid\",\"reason\":{\"kind\":\"completed\"},\"text\":\"{\\\"ok\\\":true,\\\"count\\\":3}\"}"
    ;;
  *"FAIL_TURN"*)
    echo "{\"type\":\"final\",\"sessionId\":\"$sid\",\"reason\":{\"kind\":\"error\",\"error\":{\"code\":\"API_ERR\",\"message\":\"boom\"}},\"text\":\"\"}"
    exit 1
    ;;
  *)
    echo "{\"type\":\"text\",\"text\":\"partial \"}"
    echo "{\"type\":\"final\",\"sessionId\":\"$sid\",\"reason\":{\"kind\":\"completed\"},\"text\":\"reply($sid): $args\"}"
    ;;
esac
`
	if err := os.WriteFile(p, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake dsh: %v", err)
	}
	return p
}

func TestDeepSeekHarnessBackendRunTurnResumeAndAdopt(t *testing.T) {
	tmp := t.TempDir()
	fakeDSH := writeFakeDSHBinary(t, tmp)
	t.Setenv("LAP_DSH_BIN", fakeDSH)

	bin, src := ResolveDeepSeekHarnessBinaryDetail()
	if bin != fakeDSH || src != "env" {
		t.Fatalf("ResolveDeepSeekHarnessBinaryDetail = (%q, %q), want (%q, env)", bin, src, fakeDSH)
	}

	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "lap", "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	mgr := NewManager(st)
	defer mgr.CloseAll(context.Background())

	// 1. Spawn managed session via alias "dsh" -> canonical driver "deepseek-harness".
	spawnRes, err := mgr.StartHostedSession(ctx, SpawnRequest{
		Driver: "dsh",
		Cwd:    tmp,
		Prompt: "hello world",
	})
	if err != nil {
		t.Fatalf("StartHostedSession: %v", err)
	}
	if spawnRes.Driver != "deepseek-harness" {
		t.Fatalf("expected canonical driver deepseek-harness, got %q", spawnRes.Driver)
	}
	if !strings.Contains(spawnRes.Output, "reply(dsh-native-001):") || !strings.Contains(spawnRes.Output, "--profile headless --json") {
		t.Fatalf("unexpected first turn output: %q", spawnRes.Output)
	}

	// 2. Second turn on same managed session must pass --session-id dsh-native-001.
	turn2, err := mgr.SendTurn(ctx, TurnRequest{
		SessionURI:   spawnRes.SessionURI,
		Prompt:       "RETURN_JSON",
		OutputSchema: map[string]any{"type": "object"},
	})
	if err != nil {
		t.Fatalf("second SendTurn: %v", err)
	}
	m, ok := turn2.StructuredOutput.(map[string]any)
	if !ok || m["ok"] != true {
		t.Fatalf("expected structured JSON output, got %#v (raw=%q)", turn2.StructuredOutput, turn2.Output)
	}

	// Verify native session binding persisted into session capabilities.
	sess, err := st.GetSession(ctx, spawnRes.SessionURI)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sess.CapabilitiesJSON, "dsh-native-001") {
		t.Fatalf("expected native session id persisted in capabilities: %s", sess.CapabilitiesJSON)
	}

	// 3. Adopt an existing observed deepseek-harness session.
	adoptRes, err := mgr.Adopt(ctx, AdoptRequest{
		SessionURI: "lap://deepseek-harness/dsh-existing-99",
		Prompt:     "continue work",
	})
	if err != nil {
		t.Fatalf("Adopt: %v", err)
	}
	if adoptRes.Mode != "resumed" || !strings.Contains(adoptRes.Output, "--session-id dsh-existing-99") {
		t.Fatalf("unexpected adopt result: %+v", adoptRes)
	}
}
