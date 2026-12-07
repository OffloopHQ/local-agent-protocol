package cli_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func buildAgentsBinaryForTest(t *testing.T) string {
	t.Helper()
	binPath := filepath.Join(t.TempDir(), "agents")
	cmd := exec.Command("go", "build", "-o", binPath, "../../cmd/agents")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build agents: %v\n%s", err, string(out))
	}
	return binPath
}

func runAgentsJSON(t *testing.T, bin string, env []string, args ...string) map[string]any {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("agents %v failed: %v\n%s", args, err, string(out))
	}
	var parsed map[string]any
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("unmarshal agents %v output: %v\nraw: %s", args, err, string(out))
	}
	return parsed
}

func TestCLIAutoSubscribe_SpawnBgSendTurnOptOutAndCleanStop(t *testing.T) {
	bin := buildAgentsBinaryForTest(t)
	lapHome := t.TempDir()
	coordURI := "lap://antigravity/cli-autosub-coord-1"
	env := append(os.Environ(),
		"LAP_HOME="+lapHome,
		"LAP_CALLER_SESSION_URI="+coordURI,
	)

	// 1. CLI spawn --bg auto-subscribes by default without calling `agents wait`!
	spawnOut := runAgentsJSON(t, bin, env,
		"spawn", "--driver", "mock", "--bg", "--cwd", lapHome, "--prompt", "SLEEP:150ms cli autosub turn 1", "--json",
	)
	workerURI, _ := spawnOut["sessionUri"].(string)
	subID, _ := spawnOut["subscriptionId"].(string)
	if workerURI == "" || subID == "" || spawnOut["autoSubscribed"] != true || spawnOut["notifySessionUri"] != coordURI {
		t.Fatalf("expected auto-subscribed CLI spawn receipt, got %+v", spawnOut)
	}
	t.Cleanup(func() {
		cmd := exec.Command(bin, "stop", workerURI, "--json")
		cmd.Env = env
		_ = cmd.Run()
	})

	waitForInboxSubstr := func(substr string, timeout time.Duration) {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			inbox := runAgentsJSON(t, bin, env, "inbox", coordURI, "--json")
			if msgs, ok := inbox["messages"].([]any); ok {
				for _, item := range msgs {
					if m, ok := item.(map[string]any); ok {
						if body, _ := m["body"].(string); strings.Contains(body, substr) {
							return
						}
					}
				}
			}
			time.Sleep(80 * time.Millisecond)
		}
		inbox := runAgentsJSON(t, bin, env, "inbox", coordURI, "--json")
		t.Fatalf("timed out waiting for %q in CLI inbox; got %+v", substr, inbox)
	}

	// Coordinator receives Turn 1 result automatically without calling `agents wait`.
	waitForInboxSubstr("cli autosub turn 1", 6*time.Second)

	// 2. Follow-up `agents send --mode turn --bg` reuses the exact same subscriptionId!
	turn2Out := runAgentsJSON(t, bin, env,
		"send", workerURI, "SLEEP:120ms cli autosub turn 2", "--mode", "turn", "--bg", "--json",
	)
	if turn2Out["autoSubscribed"] != true || turn2Out["subscriptionReused"] != true || turn2Out["subscriptionId"] != subID {
		t.Fatalf("expected single-owner reuse of %q on CLI --mode turn, got %+v", subID, turn2Out)
	}
	waitForInboxSubstr("cli autosub turn 2", 6*time.Second)

	// 3. `agents stop` cleanly closes the active subscription.
	stopOut := runAgentsJSON(t, bin, env, "stop", workerURI, "--json")
	if stopOut["stopped"] != true {
		t.Fatalf("expected stopped=true, got %+v", stopOut)
	}
	subStatus := runAgentsJSON(t, bin, env, "wait", "--sub", subID, "--json")
	subObj, _ := subStatus["subscription"].(map[string]any)
	if subObj == nil || subObj["status"] != "delivered" {
		t.Fatalf("expected subscription status='delivered' after CLI stop, got %+v", subStatus)
	}

	// 4. Explicit opt-out (`--auto-subscribe=false`) + ordinary `agents send` creates zero subscriptions.
	optOutSpawn := runAgentsJSON(t, bin, env,
		"spawn", "--driver", "mock", "--bg", "--cwd", lapHome, "--auto-subscribe=false", "--json",
	)
	optOutURI, _ := optOutSpawn["sessionUri"].(string)
	t.Cleanup(func() {
		cmd := exec.Command(bin, "stop", optOutURI, "--json")
		cmd.Env = env
		_ = cmd.Run()
	})
	if optOutSpawn["autoSubscribed"] != false || optOutSpawn["autoSubscribeOptedOut"] != true {
		t.Fatalf("expected opt-out receipt, got %+v", optOutSpawn)
	}
	_ = runAgentsJSON(t, bin, env, "send", optOutURI, "plain message no subscribe", "--from", coordURI, "--json")
	listed := runAgentsJSON(t, bin, env, "wait", optOutURI, "--list", "--json")
	if count, _ := listed["count"].(float64); count != 0 {
		t.Fatalf("expected 0 subscriptions after opt-out spawn + ordinary send, got %+v", listed)
	}
}
