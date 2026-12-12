package runtime

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/coder/websocket"
)

func TestFilteredClaudeEnvStripsNestedVarsAndResolvesDesktopBundle(t *testing.T) {
	t.Setenv("CLAUDECODE", "1")
	t.Setenv("CLAUDE_CODE_ENTRYPOINT", "claude-desktop")
	t.Setenv("CLAUDE_CODE_SSE_PORT", "12345")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "sess-parent-1")
	t.Setenv("CLAUDE_SESSION_ID", "sess-parent-1")
	t.Setenv("ANTHROPIC_API_KEY", "sk-ant-should-strip")
	t.Setenv("LAP_ALLOW_ANTHROPIC_API_KEY", "")

	sess := &store.Session{
		SessionURI:       "lap://claude-code/child-1",
		CapabilitiesJSON: `{"delegatedBy":"lap://claude-code/parent-1"}`,
	}
	env := filteredClaudeEnvForSession(sess)
	foundParent := false
	for _, kv := range env {
		for _, forbidden := range []string{
			"CLAUDECODE=",
			"CLAUDE_CODE_ENTRYPOINT=",
			"CLAUDE_CODE_SSE_PORT=",
			"CLAUDE_CODE_SESSION_ID=",
			"CLAUDE_SESSION_ID=",
			"ANTHROPIC_API_KEY=",
		} {
			if strings.HasPrefix(kv, forbidden) {
				t.Fatalf("expected %s to be stripped from filteredClaudeEnvForSession, found %q", forbidden, kv)
			}
		}
		if kv == "LAP_PARENT_SESSION_URI=lap://claude-code/parent-1" {
			foundParent = true
		}
	}
	if !foundParent {
		t.Fatalf("expected LAP_PARENT_SESSION_URI=lap://claude-code/parent-1 in child env")
	}

	// Verify Desktop bundled Claude Code binary fallback discovery when PATH has no claude.
	tmp := t.TempDir()
	bundleBin := filepath.Join(tmp, "claude-code", "2.1.335", "abc123", "claude.app", "Contents", "MacOS", "claude")
	if err := os.MkdirAll(filepath.Dir(bundleBin), 0o755); err != nil {
		t.Fatalf("mkdir bundle: %v", err)
	}
	if err := os.WriteFile(bundleBin, []byte("#!/bin/sh\necho 2.1.335\n"), 0o755); err != nil {
		t.Fatalf("write bundle bin: %v", err)
	}
	t.Setenv("LAP_CLAUDE_BIN", "")
	t.Setenv("LAP_CLAUDE_APP_SUPPORT", tmp)
	t.Setenv("PATH", filepath.Join(tmp, "empty-path"))
	t.Setenv("HOME", filepath.Join(tmp, "empty-home"))

	gotBin, gotSrc := ResolveClaudeBinaryDetail()
	if gotBin != bundleBin || gotSrc != "desktop_bundle" {
		t.Fatalf("ResolveClaudeBinaryDetail() = (%q, %q), want (%q, %q)", gotBin, gotSrc, bundleBin, "desktop_bundle")
	}
}

func TestCodexOwnerSteering(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("Unix socket fixture")
	}
	ctx := context.Background()
	d, err := os.MkdirTemp("", "lap-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(d)
	path := filepath.Join(d, "ws")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var steers []string
	srv := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		for {
			_, raw, err := c.Read(r.Context())
			if err != nil {
				return
			}
			var req struct {
				ID     int
				Method string
				Params struct {
					ThreadID, ExpectedTurnID string
					Input                    []struct{ Text string }
				}
			}
			if err := json.Unmarshal(raw, &req); err != nil {
				t.Error(err)
				return
			}
			result := map[string]any{}
			switch req.Method {
			case "initialize":
			case "initialized":
				continue
			case "thread/loaded/list":
				result["data"] = []string{"live", "idle", "mismatch", "lost"}
			case "thread/turns/list":
				status := "inProgress"
				if req.Params.ThreadID == "idle" {
					status = "completed"
				}
				result["data"] = []map[string]string{{"status": status, "id": "t1"}}
			case "turn/steer":
				if req.Params.ExpectedTurnID != "t1" || len(req.Params.Input) != 1 {
					t.Error("missing turn guard or message")
					return
				}
				mu.Lock()
				steers = append(steers, req.Params.Input[0].Text)
				mu.Unlock()
				switch req.Params.ThreadID {
				case "mismatch":
					result["turnId"] = "wrong"
				case "lost":
					return
				default:
					result["turnId"] = "t1"
				}
			default:
				t.Errorf("unexpected call %s", req.Method)
				return
			}
			b, _ := json.Marshal(map[string]any{"id": req.ID, "result": result})
			if c.Write(r.Context(), websocket.MessageText, b) != nil {
				return
			}
		}
	})}
	go srv.Serve(ln)
	defer srv.Close()
	t.Setenv("LAP_CODEX_CONTROL_SOCK", path)
	bin := filepath.Join(d, "codex")
	log := filepath.Join(d, "log")
	if err = os.WriteFile(bin, []byte("#!/bin/sh\necho \"$*\" >> "+log+"\necho 'Queued and resumed thread'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAP_CODEX_BIN", bin)
	st, err := store.Open(ctx, filepath.Join(d, "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	m := NewManager(st)
	defer m.CloseAll(ctx)
	uri := "lap://codex/live"
	if !CodexControlThreads(ctx)["live"] {
		t.Fatal("missing socket owner")
	}
	for _, channel := range []string{"direct", "watch"} {
		req := RouteMessageRequest{ToURI: uri, Channel: channel, Body: "body-" + channel, IdempotencyKey: channel}
		for _, dup := range []bool{false, true} {
			res, err := m.RouteMessage(ctx, req)
			if err != nil || res.SteeredTurnID != "t1" || res.DeliveryActual != "pushed_live" || res.CodexQueued || res.WakeupTriggered || res.RecipientRead || res.Deduplicated != dup {
				t.Fatalf("send %+v %v", res, err)
			}
		}
	}
	res, err := m.Steer(ctx, SteerRequest{SessionURI: uri, Message: "explicit"})
	if err != nil || res.DeliveryStatus != "accepted_in_turn" || res.TurnID != "t1" {
		t.Fatalf("steer %+v %v", res, err)
	}
	if _, err = m.Steer(ctx, SteerRequest{SessionURI: uri, Message: "stale", ExpectedTurnID: "old"}); err == nil {
		t.Fatal("stale turn accepted")
	}
	for _, id := range []string{"mismatch", "lost"} {
		res, err := m.RouteMessage(ctx, RouteMessageRequest{ToURI: "lap://codex/" + id, Body: "ambiguous"})
		if err != nil || res.DeliveryActual != "queued_mailbox" || res.DeliveryWarning == "" || res.CodexQueued {
			t.Fatalf("unconfirmed steer %+v %v", res, err)
		}
	}
	if _, err = os.Stat(log); !os.IsNotExist(err) {
		t.Fatal("steer fell through to queue")
	}
	if err := st.UpsertSession(ctx, &store.Session{SessionURI: "lap://codex/elsewhere", Driver: "codex", Ownership: "attached", Status: "running"}); err != nil {
		t.Fatal(err)
	}
	progress, err := m.RouteMessage(ctx, RouteMessageRequest{ToURI: "lap://codex/elsewhere", Channel: "watch", Body: "[LAP Lifecycle] Milestone (event=turn_progress, turn=t1)"})
	if err != nil || progress.CodexQueued || progress.DeliveryActual != "queued_mailbox" {
		t.Fatalf("unexpected progress %+v %v", progress, err)
	}
	mu.Lock()
	snapshots := append([]string{}, steers...)
	mu.Unlock()
	if len(snapshots) != 5 || !strings.Contains(snapshots[0], "body-direct") || snapshots[1] != "body-watch" || snapshots[2] != "explicit" {
		t.Fatal(snapshots)
	}
	for _, id := range []string{"idle", "unloaded"} {
		res, err := m.RouteMessage(ctx, RouteMessageRequest{ToURI: "lap://codex/" + id, Channel: "watch", Body: "fallback"})
		if err != nil || res.DeliveryActual != "codex_queue_resume" || !res.CodexQueued || !res.WakeupTriggered {
			t.Fatalf("fallback %+v %v", res, err)
		}
	}
	if _, err = m.Steer(ctx, SteerRequest{SessionURI: uri, Message: "later", Strategy: "queue_next"}); err != nil {
		t.Fatal(err)
	}
	lines, _ := os.ReadFile(log)
	if strings.Count(string(lines), "queue --thread") != 3 || strings.Count(string(lines), "--resume") != 2 {
		t.Fatalf("queue calls: %s", lines)
	}
}
