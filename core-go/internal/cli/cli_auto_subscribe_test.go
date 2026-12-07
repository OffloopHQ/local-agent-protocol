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

	// 2. Follow-up `agents send --mode turn --bg` creates a new task-bound final-only subscription
	// because Turn 1's task-bound subscription already converged and closed as "delivered"!
	sub1Status := runAgentsJSON(t, bin, env, "wait", "--sub", subID, "--json")
	sub1Obj, _ := sub1Status["subscription"].(map[string]any)
	if sub1Obj == nil || sub1Obj["status"] != "delivered" || sub1Obj["once"] != true || sub1Obj["eventFilter"] != "final,blocker" {
		t.Fatalf("expected Turn 1 task-bound subscription delivered with eventFilter=final,blocker, got %+v", sub1Status)
	}

	turn2Out := runAgentsJSON(t, bin, env,
		"send", workerURI, "SLEEP:120ms cli autosub turn 2", "--mode", "turn", "--bg", "--json",
	)
	sub2ID, _ := turn2Out["subscriptionId"].(string)
	if turn2Out["autoSubscribed"] != true || turn2Out["taskBound"] != true || turn2Out["continuous"] != false || turn2Out["eventFilter"] != "final,blocker" || sub2ID == "" || sub2ID == subID {
		t.Fatalf("expected new task-bound final-only subscription on CLI --mode turn after Turn 1 closed, got %+v", turn2Out)
	}
	waitForInboxSubstr("cli autosub turn 2", 6*time.Second)

	// 3. `agents stop` cleanly closes the session; both task-bound subscriptions are "delivered".
	stopOut := runAgentsJSON(t, bin, env, "stop", workerURI, "--json")
	if stopOut["stopped"] != true {
		t.Fatalf("expected stopped=true, got %+v", stopOut)
	}
	subStatus := runAgentsJSON(t, bin, env, "wait", "--sub", sub2ID, "--json")
	subObj, _ := subStatus["subscription"].(map[string]any)
	if subObj == nil || subObj["status"] != "delivered" {
		t.Fatalf("expected subscription status='delivered' after CLI stop, got %+v", subStatus)
	}

	// 3b. Explicit --continuous --events final,blocker,milestone reuses a single subscription across turns!
	contSpawn := runAgentsJSON(t, bin, env,
		"spawn", "--driver", "mock", "--bg", "--cwd", lapHome, "--continuous", "--events", "final,blocker,milestone", "--prompt", "SLEEP:100ms cli cont turn 1", "--json",
	)
	contURI, _ := contSpawn["sessionUri"].(string)
	contSubID, _ := contSpawn["subscriptionId"].(string)
	if contSpawn["continuous"] != true || contSpawn["eventFilter"] != "final,blocker,milestone" || contSubID == "" {
		t.Fatalf("expected explicit continuous+milestone receipt, got %+v", contSpawn)
	}
	t.Cleanup(func() {
		cmd := exec.Command(bin, "stop", contURI, "--json")
		cmd.Env = env
		_ = cmd.Run()
	})
	waitForInboxSubstr("cli cont turn 1", 6*time.Second)
	contTurn2 := runAgentsJSON(t, bin, env,
		"send", contURI, "SLEEP:100ms cli cont turn 2", "--mode", "turn", "--bg", "--continuous", "--events", "final,blocker,milestone", "--json",
	)
	if contTurn2["subscriptionReused"] != true || contTurn2["subscriptionId"] != contSubID {
		t.Fatalf("expected explicit continuous subscription reuse of %q, got %+v", contSubID, contTurn2)
	}
	waitForInboxSubstr("cli cont turn 2", 6*time.Second)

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
