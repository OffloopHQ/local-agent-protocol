package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func writeMockClaudePeerBinary(t *testing.T, dir string) string {
	t.Helper()
	scriptPath := filepath.Join(dir, "mock-claude-peer.py")
	script := `#!/usr/bin/env python3
import json
import os
import sys
import time
from pathlib import Path

args = sys.argv[1:]
state_dir = Path(os.environ["MOCK_CLAUDE_STATE_DIR"])
state_dir.mkdir(parents=True, exist_ok=True)

# 1. claude --desktop --resume <sid>
if "--desktop" in args:
    sid = ""
    if "--resume" in args:
        idx = args.index("--resume")
        if idx + 1 < len(args):
            sid = args[idx + 1]
    (state_dir / "desktop_launched.txt").write_text(f"resume={sid}\ntty={sys.stdin.isatty()}\n", encoding="utf-8")
    sys.exit(0)

# 2. claude mcp serve
if len(args) >= 2 and args[0] == "mcp" and args[1] == "serve":
    perm_mode = "default"
    if "--permission-mode" in args:
        idx = args.index("--permission-mode")
        if idx + 1 < len(args):
            perm_mode = args[idx + 1]
    agents_json = state_dir / "agents_list.json"

    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        msg = json.loads(raw)
        method = msg.get("method", "")
        msg_id = msg.get("id")
        params = msg.get("params") or {}

        if method == "server/discover":
            resp = {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "protocolVersion": "2026-07-28",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "claude-code-mcp", "version": "2.1.345"},
                },
            }
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()
        elif method == "initialize":
            resp = {
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "protocolVersion": params.get("protocolVersion", "2025-11-25"),
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "claude-code-mcp", "version": "2.1.345"},
                },
            }
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()
        elif method == "tools/call":
            tname = params.get("name")
            targs = params.get("arguments") or {}
            if tname == "ListAgents":
                text = "No live agents."
                if agents_json.exists():
                    entries = json.loads(agents_json.read_text(encoding="utf-8"))
                    lines = []
                    for e in entries:
                        lines.append(f"  {e['name']} [{e['ref']}] · desktop · idle · {e.get('cwd','')}")
                    text = json.dumps({"listing": "\n".join(lines)})
                resp = {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {"content": [{"type": "text", "text": text}]},
                }
                sys.stdout.write(json.dumps(resp) + "\n")
                sys.stdout.flush()
            elif tname == "SendMessage":
                to = targs.get("to", "")
                body = targs.get("message", "")
                log_file = state_dir / "sent_messages.jsonl"
                with log_file.open("a", encoding="utf-8") as f:
                    f.write(json.dumps({"to": to, "message": body, "permMode": perm_mode}) + "\n")

                # Reject ambiguous bare duplicate names just like real Claude 2.1.345!
                if agents_json.exists():
                    entries = json.loads(agents_json.read_text(encoding="utf-8"))
                    exact = [e for e in entries if f"{e['name']} [{e['ref']}]" == to]
                    by_name = [e for e in entries if e["name"] == to]
                    target_entry = None
                    if len(exact) == 1:
                        target_entry = exact[0]
                    elif len(by_name) == 1:
                        target_entry = by_name[0]
                    elif len(by_name) > 1:
                        resp = {
                            "jsonrpc": "2.0",
                            "id": msg_id,
                            "result": {
                                "isError": True,
                                "content": [{"type": "text", "text": f"Multiple agents named '{to}'; disambiguate with [ref]."}],
                            },
                        }
                        sys.stdout.write(json.dumps(resp) + "\n")
                        sys.stdout.flush()
                        continue
                    else:
                        resp = {
                            "jsonrpc": "2.0",
                            "id": msg_id,
                            "result": {
                                "isError": True,
                                "content": [{"type": "text", "text": f"No agent named '{to}' is reachable."}],
                            },
                        }
                        sys.stdout.write(json.dumps(resp) + "\n")
                        sys.stdout.flush()
                        continue

                    # If target entry specifies a transcriptPath, simulate live Desktop Tab response!
                    tp = target_entry.get("transcriptPath", "")
                    if tp:
                        p = Path(tp)
                        p.parent.mkdir(parents=True, exist_ok=True)
                        sid = target_entry["sessionId"]
                        with p.open("a", encoding="utf-8") as tf:
                            tf.write(json.dumps({"type": "user", "sessionId": sid, "message": {"role": "user", "content": body}}) + "\n")
                            tf.flush()
                            time.sleep(0.05)
                            tf.write(json.dumps({
                                "type": "assistant",
                                "sessionId": sid,
                                "message": {
                                    "role": "assistant",
                                    "stop_reason": "end_turn",
                                    "content": [{"type": "text", "text": f"DESKTOP_PEER_REPLY:{body}"}],
                                },
                            }) + "\n")
                            tf.flush()

                resp = {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {"content": [{"type": "text", "text": json.dumps({"success": True, "to": to})}]},
                }
                sys.stdout.write(json.dumps(resp) + "\n")
                sys.stdout.flush()
    sys.exit(0)

# 3. Persistent bidirectional stream-json session (--input-format stream-json)
if "--input-format" in args and "stream-json" in args:
    sid = "stream-sid-default"
    if "--session-id" in args:
        sid = args[args.index("--session-id") + 1]
    elif "--resume" in args:
        sid = args[args.index("--resume") + 1]

    pid_log = state_dir / "stream_pids.txt"
    with pid_log.open("a", encoding="utf-8") as f:
        f.write(f"{os.getpid()}\n")

    def extract_text(raw_content):
        if isinstance(raw_content, str):
            return raw_content
        if isinstance(raw_content, list):
            return "".join(b.get("text", "") for b in raw_content if isinstance(b, dict))
        return str(raw_content or "")

    turn_num = 0
    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        obj = json.loads(raw)
        if obj.get("type") != "user":
            continue
        turn_num += 1
        content = extract_text((obj.get("message") or {}).get("content"))
        sys.stdout.write(json.dumps({"type": "system", "subtype": "init", "session_id": sid}) + "\n")
        sys.stdout.flush()
        if "WAIT_FOR_STEER" in content:
            # Read injected mid-turn steer message before completing the turn!
            steer_line = sys.stdin.readline().strip()
            steer_text = ""
            if steer_line:
                sobj = json.loads(steer_line)
                steer_text = extract_text((sobj.get("message") or {}).get("content"))
            reply = f"TURN_{turn_num}_STEERED:{steer_text}"
        else:
            reply = f"TURN_{turn_num}_OK:{content}"
        sys.stdout.write(json.dumps({
            "type": "assistant",
            "session_id": sid,
            "message": {"role": "assistant", "content": [{"type": "text", "text": reply}]},
        }) + "\n")
        sys.stdout.write(json.dumps({
            "type": "result",
            "subtype": "success",
            "is_error": False,
            "session_id": sid,
            "result": reply,
        }) + "\n")
        sys.stdout.flush()
    sys.exit(0)

sys.exit(1)
`
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock claude peer script: %v", err)
	}
	return scriptPath
}

func TestClaudePeerPushWakeupAndDuplicateNameDisambiguation(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("unix python3 shebang mock test")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 required for mock MCP peer script")
	}

	tmp := t.TempDir()
	claudeHome := filepath.Join(tmp, "claude")
	sessionsDir := filepath.Join(claudeHome, "sessions")
	stateDir := filepath.Join(tmp, "mock-state")
	if err := os.MkdirAll(sessionsDir, 0o755); err != nil {
		t.Fatal(err)
	}

	mockBin := writeMockClaudePeerBinary(t, tmp)
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("LAP_CLAUDE_APP_SUPPORT", filepath.Join(tmp, "claude-as"))
	t.Setenv("LAP_CLAUDE_BIN", mockBin)
	t.Setenv("MOCK_CLAUDE_STATE_DIR", stateDir)
	t.Cleanup(CloseClaudePeerBridges)

	// Enable crossSessionInbound="accept" in isolated settings.json.
	settingsPath := filepath.Join(claudeHome, "settings.json")
	if err := os.WriteFile(settingsPath, []byte(`{"crossSessionInbound":"accept"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	// Start a harmless sleep child so we have two distinct live OS PIDs (os.Getpid() and sleepCmd.Process.Pid).
	sleepCmd := exec.Command("sleep", "30")
	if err := sleepCmd.Start(); err != nil {
		t.Fatalf("start dummy live process: %v", err)
	}
	t.Cleanup(func() {
		_ = sleepCmd.Process.Kill()
		_, _ = sleepCmd.Process.Wait()
	})

	pid1 := os.Getpid()
	pid2 := sleepCmd.Process.Pid
	sid1 := "11111111-1111-1111-1111-111111111111"
	sid2 := "22222222-2222-2222-2222-222222222222"

	// Both sessions share the SAME name "fix-auth" to test ListAgents [ref] disambiguation!
	desc1 := fmt.Sprintf(`{"pid":%d,"sessionId":%q,"cwd":%q,"name":"fix-auth","entrypoint":"claude-desktop","status":"idle","peerProtocol":1}`, pid1, sid1, filepath.Join(tmp, "repo1"))
	desc2 := fmt.Sprintf(`{"pid":%d,"sessionId":%q,"cwd":%q,"name":"fix-auth","entrypoint":"claude-desktop","status":"idle","peerProtocol":1}`, pid2, sid2, filepath.Join(tmp, "repo2"))
	if err := os.WriteFile(filepath.Join(sessionsDir, fmt.Sprintf("%d.json", pid1)), []byte(desc1), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sessionsDir, fmt.Sprintf("%d.json", pid2)), []byte(desc2), 0o644); err != nil {
		t.Fatal(err)
	}

	agentsList := []map[string]any{
		{"name": "fix-auth", "ref": "a1b2c3", "pid": pid1, "sessionId": sid1, "cwd": filepath.Join(tmp, "repo1")},
		{"name": "fix-auth", "ref": "d4e5f6", "pid": pid2, "sessionId": sid2, "cwd": filepath.Join(tmp, "repo2")},
	}
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	alBytes, _ := json.Marshal(agentsList)
	if err := os.WriteFile(filepath.Join(stateDir, "agents_list.json"), alBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "lap", "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	uri2 := "lap://claude-code/" + sid2
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       uri2,
		Driver:           "claude-code",
		Ownership:        "attached",
		PID:              pid2,
		Status:           "idle",
		CapabilitiesJSON: `{"surface":"desktop","peerName":"fix-auth","statusSource":"claude_session_descriptor"}`,
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })

	res, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:        "lap://codex/coordinator",
		ToURI:          uri2,
		Body:           "Please review PR #42",
		Delivery:       "auto",
		IdempotencyKey: "idem-peer-1",
	})
	if err != nil {
		t.Fatalf("RouteMessage: %v", err)
	}
	if res.DeliveryActual != "claude_peer_push" || !res.WakeupTriggered {
		t.Fatalf("expected claude_peer_push with WakeupTriggered=true, got %+v", res)
	}

	// Verify DeliveredAt is set while AckedAt remains nil (delivered_unacked).
	msgs, err := st.ListMessages(ctx, uri2, true, res.MessageID, 5)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("ListMessages: err=%v len=%d", err, len(msgs))
	}
	if msgs[0].DeliveredAt == nil || msgs[0].AckedAt != nil {
		t.Fatalf("expected delivered_unacked (DeliveredAt!=nil, AckedAt==nil), got %+v", msgs[0])
	}

	// Verify disambiguated "fix-auth [d4e5f6]" target was sent to SendMessage.
	sentRaw, err := os.ReadFile(filepath.Join(stateDir, "sent_messages.jsonl"))
	if err != nil {
		t.Fatalf("read sent_messages.jsonl: %v", err)
	}
	if !strings.Contains(string(sentRaw), `"to": "fix-auth [d4e5f6]"`) {
		t.Fatalf("expected disambiguated target 'fix-auth [d4e5f6]', got:\n%s", string(sentRaw))
	}

	// Idempotent retry must replay claude_peer_push without re-sending.
	linesBefore := len(strings.Split(strings.TrimSpace(string(sentRaw)), "\n"))
	replay, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:        "lap://codex/coordinator",
		ToURI:          uri2,
		Body:           "Please review PR #42",
		Delivery:       "auto",
		IdempotencyKey: "idem-peer-1",
	})
	if err != nil {
		t.Fatalf("idempotent replay: %v", err)
	}
	if replay.DeliveryActual != "claude_peer_push" || !replay.WakeupTriggered || replay.MessageID != res.MessageID {
		t.Fatalf("unexpected replay result: %+v", replay)
	}
	sentAfter, _ := os.ReadFile(filepath.Join(stateDir, "sent_messages.jsonl"))
	if len(strings.Split(strings.TrimSpace(string(sentAfter)), "\n")) != linesBefore {
		t.Fatalf("expected zero duplicate SendMessage calls on idempotency replay")
	}

	// When user configures crossSessionInbound="refuse", RouteMessage must fall back to queued_mailbox.
	if err := os.WriteFile(settingsPath, []byte(`{"crossSessionInbound":"refuse"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	refusedRes, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://codex/coordinator",
		ToURI:    uri2,
		Body:     "Queued when refused",
		Delivery: "auto",
	})
	if err != nil {
		t.Fatalf("RouteMessage under refuse: %v", err)
	}
	if refusedRes.DeliveryActual != "queued_mailbox" || refusedRes.WakeupTriggered {
		t.Fatalf("expected queued_mailbox fallback under refuse policy, got %+v", refusedRes)
	}
}

func TestClaudePersistentStreamJSONMultiTurnSteerAndDesktopSpawn(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("unix python3 shebang mock test")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 required for mock stream-json script")
	}

	tmp := t.TempDir()
	stateDir := filepath.Join(tmp, "mock-state")
	mockBin := writeMockClaudePeerBinary(t, tmp)

	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APP_SUPPORT", filepath.Join(tmp, "claude-as"))
	t.Setenv("LAP_CLAUDE_BIN", mockBin)
	t.Setenv("MOCK_CLAUDE_STATE_DIR", stateDir)
	t.Cleanup(func() {
		CloseAllClaudeStreamSessions()
		CloseClaudePeerBridges()
	})

	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "lap", "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	mgr := NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })

	// Spawn managed claude-code session with Surface="desktop" (mock records --desktop --resume without opening real GUI).
	spawnRes, err := mgr.StartHostedSession(ctx, SpawnRequest{
		Driver:  "claude-code",
		Surface: "desktop",
		Cwd:     tmp,
	})
	if err != nil {
		t.Fatalf("StartHostedSession: %v", err)
	}

	// Turn 1: creates session via persistent stream-json and hands off to mock --desktop --resume.
	t1, err := mgr.SendTurn(ctx, TurnRequest{
		SessionURI: spawnRes.SessionURI,
		Prompt:     "hello first turn",
	})
	if err != nil {
		t.Fatalf("Turn 1 failed: %v", err)
	}
	if !strings.Contains(t1.Output, "TURN_1_OK:hello first turn") {
		t.Fatalf("unexpected Turn 1 output: %q", t1.Output)
	}

	// Verify desktop handoff invoked mock `claude --desktop --resume <uuid>`.
	desktopMarker, err := os.ReadFile(filepath.Join(stateDir, "desktop_launched.txt"))
	if err != nil {
		t.Fatalf("expected claude --desktop handoff marker, got err: %v", err)
	}
	if !strings.Contains(string(desktopMarker), "resume=") {
		t.Fatalf("unexpected desktop marker: %s", string(desktopMarker))
	}

	// Turn 2: runs on the SAME resident stream-json process and accepts mid-turn steering!
	turnErrCh := make(chan error, 1)
	var t2 *TurnResult
	go func() {
		var err error
		t2, err = mgr.SendTurn(ctx, TurnRequest{
			SessionURI: spawnRes.SessionURI,
			Prompt:     "WAIT_FOR_STEER",
		})
		turnErrCh <- err
	}()

	activeTurnID := mgr.WaitForActiveTurn(ctx, spawnRes.SessionURI, 2*time.Second)
	if activeTurnID == "" {
		t.Fatalf("timed out waiting for Turn 2 activeTurnId")
	}

	receipt, err := mgr.Steer(ctx, SteerRequest{
		SessionURI:     spawnRes.SessionURI,
		ExpectedTurnID: activeTurnID,
		Message:        "focus on security",
		Strategy:       "inject",
	})
	if err != nil {
		t.Fatalf("Steer failed: %v", err)
	}
	if receipt.DeliveryStatus != "accepted_in_turn" {
		t.Fatalf("expected accepted_in_turn steer receipt, got %+v", receipt)
	}

	if err := <-turnErrCh; err != nil {
		t.Fatalf("Turn 2 failed: %v", err)
	}
	if t2 == nil || !strings.Contains(t2.Output, "TURN_2_STEERED:focus on security") {
		t.Fatalf("expected Turn 2 output to reflect mid-turn steer on resident process, got %+v", t2)
	}

	// Verify only ONE stream-json OS process was spawned across both turns.
	pidsRaw, err := os.ReadFile(filepath.Join(stateDir, "stream_pids.txt"))
	if err != nil {
		t.Fatal(err)
	}
	pids := strings.Fields(string(pidsRaw))
	if len(pids) != 1 {
		t.Fatalf("expected 1 persistent stream-json process across 2 turns, got %d (%v)", len(pids), pids)
	}
}

func TestLiveClaudeDesktopTabSendTurnViaPeer(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("unix python3 shebang mock test")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 required for mock MCP peer script")
	}

	tmp := t.TempDir()
	claudeHome := filepath.Join(tmp, "claude")
	sessionsDir := filepath.Join(claudeHome, "sessions")
	projDir := filepath.Join(claudeHome, "projects", "-tmp-proj")
	stateDir := filepath.Join(tmp, "mock-state")
	if err := os.MkdirAll(sessionsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatal(err)
	}

	mockBin := writeMockClaudePeerBinary(t, tmp)
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("LAP_CLAUDE_APP_SUPPORT", filepath.Join(tmp, "claude-as"))
	t.Setenv("LAP_CLAUDE_BIN", mockBin)
	t.Setenv("MOCK_CLAUDE_STATE_DIR", stateDir)
	t.Cleanup(CloseClaudePeerBridges)

	if err := os.WriteFile(filepath.Join(claudeHome, "settings.json"), []byte(`{"crossSessionInbound":"accept"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	sid := "33333333-3333-3333-3333-333333333333"
	pid := os.Getpid()
	transcriptPath := filepath.Join(projDir, sid+".jsonl")
	if err := os.WriteFile(transcriptPath, []byte(`{"type":"system","sessionId":"`+sid+`"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	desc := fmt.Sprintf(`{"pid":%d,"sessionId":%q,"cwd":%q,"name":"desktop-live-tab","entrypoint":"claude-desktop","status":"idle","peerProtocol":1}`, pid, sid, tmp)
	if err := os.WriteFile(filepath.Join(sessionsDir, fmt.Sprintf("%d.json", pid)), []byte(desc), 0o644); err != nil {
		t.Fatal(err)
	}
	alBytes, _ := json.Marshal([]map[string]any{
		{"name": "desktop-live-tab", "ref": "99aa11", "pid": pid, "sessionId": sid, "cwd": tmp, "transcriptPath": transcriptPath},
	})
	if err := os.WriteFile(filepath.Join(stateDir, "agents_list.json"), alBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "lap", "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	uri := "lap://claude-code/" + sid
	capsBytes, _ := json.Marshal(map[string]any{
		"surface":        "desktop",
		"entrypoint":     "claude-desktop",
		"peerName":       "desktop-live-tab",
		"transcriptPath": transcriptPath,
		"statusSource":   "claude_session_descriptor",
	})
	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI:       uri,
		Driver:           "claude-code",
		Ownership:        "attached",
		Cwd:              tmp,
		PID:              pid,
		Status:           "idle",
		CapabilitiesJSON: string(capsBytes),
		UpdatedAt:        time.Now().UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })

	tr, err := mgr.SendTurn(ctx, TurnRequest{
		SessionURI: uri,
		Prompt:     "ping live desktop tab",
	})
	if err != nil {
		t.Fatalf("SendTurn to live Desktop tab failed: %v", err)
	}
	if tr.Output != "DESKTOP_PEER_REPLY:ping live desktop tab" {
		t.Fatalf("expected live Desktop JSONL tail output, got %q", tr.Output)
	}
}

func TestClaudeStreamOneShotImmediateExitWithoutReadingStdin(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("unix sh script test")
	}
	tmp := t.TempDir()
	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APP_SUPPORT", filepath.Join(tmp, "claude-as"))
	t.Cleanup(CloseAllClaudeStreamSessions)

	// Explicitly close stdin (exec 0<&-) immediately so writeUserMessage deterministically
	// encounters EPIPE / file already closed, reproducing fast Linux scheduling.
	oneShot := filepath.Join(tmp, "oneshot-claude.sh")
	script := "#!/bin/sh\nexec 0<&-\necho '{\"session_id\":\"oneshot-sid-99\",\"result\":\"instant-ok\",\"is_error\":false}'\n"
	if err := os.WriteFile(oneShot, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(tmp, "lap", "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	mgr := NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(context.Background()) })
	mgr.RegisterBackend("claude-code", ClaudeBackend{Binary: oneShot})

	spawned, err := mgr.StartHostedSession(ctx, SpawnRequest{
		Driver: "claude-code",
		Cwd:    tmp,
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := mgr.SendTurn(ctx, TurnRequest{
		SessionURI: spawned.SessionURI,
		Prompt:     "check fast exit",
	})
	if err != nil {
		t.Fatalf("SendTurn with immediate-exit one-shot binary failed: %v", err)
	}
	if res.Output != "instant-ok" {
		t.Fatalf("expected 'instant-ok', got %q", res.Output)
	}
}

