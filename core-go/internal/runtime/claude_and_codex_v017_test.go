package runtime

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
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

func TestCodexWatchNotificationDeveloperRoleInjectionAndFallback(t *testing.T) {
	if goruntime.GOOS == "windows" {
		t.Skip("unix socket mock codex script test runs on unix")
	}

	ctx := context.Background()
	shortDir, err := os.MkdirTemp("", "lap-cdx-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	defer os.RemoveAll(shortDir)

	sockPath := filepath.Join(shortDir, "ctrl.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer ln.Close()

	var mu sync.Mutex
	var methods []string
	var injectedRole, injectedText string

	go func() {
		for {
			conn, aErr := ln.Accept()
			if aErr != nil {
				return
			}
			go serveMockCodexWS(conn, &mu, &methods, &injectedRole, &injectedText)
		}
	}()

	// Mock codex CLI script that logs `codex queue` invocations.
	queueLog := filepath.Join(shortDir, "queue.log")
	mockCodex := filepath.Join(shortDir, "codex")
	script := "#!/bin/sh\necho \"$*\" >> " + queueLog + "\necho \"Queued and resumed thread\"\n"
	if err := os.WriteFile(mockCodex, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock codex: %v", err)
	}

	t.Setenv("LAP_CODEX_BIN", mockCodex)
	t.Setenv("LAP_CODEX_CONTROL_SOCK", sockPath)

	st, err := store.Open(ctx, filepath.Join(shortDir, "state.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	mgr := NewManager(st)
	defer mgr.CloseAll(context.Background())

	threadID := "01a248c9-eeb9-7150-93b8-37c636446164"
	watchBody := "[LAP Lifecycle] Turn turn-9 (#9) reached completed on lap://claude-code/worker-1"

	// 1. Watch notification (`channel == "watch"`) must inject role="developer" via thread/inject_items
	//    and then wake via `codex queue --resume` with the concise wakeup prompt!
	res, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://watch/notifier",
		ToURI:    "lap://codex/" + threadID,
		Channel:  "watch",
		Body:     watchBody,
		Delivery: "auto",
	})
	if err != nil {
		t.Fatalf("RouteMessage watch: %v", err)
	}
	if res.DeliveryActual != "codex_queue_resume" || !res.WakeupTriggered {
		t.Fatalf("expected codex_queue_resume wakeupTriggered=true, got %+v", res)
	}

	mu.Lock()
	gotMethods := append([]string(nil), methods...)
	gotRole := injectedRole
	gotText := injectedText
	mu.Unlock()

	if gotRole != "developer" {
		t.Fatalf("expected injected item role=developer, got %q (methods=%v)", gotRole, gotMethods)
	}
	if gotText != watchBody {
		t.Fatalf("expected injected item text=%q, got %q", watchBody, gotText)
	}
	foundResume := false
	foundInject := false
	for _, m := range gotMethods {
		if m == "thread/resume" {
			foundResume = true
		}
		if m == "thread/inject_items" {
			foundInject = true
		}
	}
	if !foundResume || !foundInject {
		t.Fatalf("expected thread/resume and thread/inject_items calls, got %v", gotMethods)
	}

	qLogBytes, err := os.ReadFile(queueLog)
	if err != nil {
		t.Fatalf("read queue log: %v", err)
	}
	if !strings.Contains(string(qLogBytes), "[LAP Lifecycle Wakeup]") {
		t.Fatalf("expected concise wakeup prompt in codex queue log, got %q", string(qLogBytes))
	}

	// 2. Non-watch peer message (`channel == "direct"`) must NOT inject as developer role.
	mu.Lock()
	methods = nil
	injectedRole = ""
	injectedText = ""
	mu.Unlock()
	_, err = mgr.RouteMessage(ctx, RouteMessageRequest{
		FromURI:  "lap://antigravity/peer-1",
		ToURI:    "lap://codex/" + threadID,
		Channel:  "direct",
		Body:     "Hello peer",
		Delivery: "auto",
	})
	if err != nil {
		t.Fatalf("RouteMessage direct: %v", err)
	}
	mu.Lock()
	if len(methods) != 0 {
		t.Fatalf("expected non-watch peer message not to call developer inject WS, got %v", methods)
	}
	mu.Unlock()

	// 3. Fallback when control socket is absent: delivers full watch body via `codex queue --resume`.
	t.Setenv("LAP_CODEX_CONTROL_SOCK", filepath.Join(shortDir, "missing.sock"))
	receipt, devInjected, err := CodexDeliverWatchNotificationDetailed(ctx, threadID, watchBody, true)
	if err != nil || receipt == nil || !receipt.Resumed || devInjected {
		t.Fatalf("expected fallback codex queue resume with devInjected=false, got receipt=%+v devInjected=%v err=%v", receipt, devInjected, err)
	}
}

func serveMockCodexWS(conn net.Conn, mu *sync.Mutex, methods *[]string, injectedRole, injectedText *string) {
	defer conn.Close()
	br := bufio.NewReader(conn)
	var wsKey string
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return
		}
		if strings.HasPrefix(strings.ToLower(line), "sec-websocket-key:") {
			wsKey = strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
		}
		if line == "\r\n" || line == "\n" {
			break
		}
	}
	sum := sha1.Sum([]byte(wsKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	accept := base64.StdEncoding.EncodeToString(sum[:])
	_, _ = io.WriteString(conn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: "+accept+"\r\n\r\n")

	writeWS := func(v any) {
		b, _ := json.Marshal(v)
		hdr := []byte{0x81}
		n := len(b)
		if n < 126 {
			hdr = append(hdr, byte(n))
		} else {
			hdr = append(hdr, 126, byte(n>>8), byte(n))
		}
		_, _ = conn.Write(hdr)
		_, _ = conn.Write(b)
	}

	for {
		var hdr [2]byte
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return
		}
		opcode := hdr[0] & 0x0F
		if opcode == 0x8 {
			return
		}
		masked := (hdr[1] & 0x80) != 0
		length := int(hdr[1] & 0x7F)
		if length == 126 {
			var ext [2]byte
			_, _ = io.ReadFull(br, ext[:])
			length = int(binary.BigEndian.Uint16(ext[:]))
		}
		var mask [4]byte
		if masked {
			_, _ = io.ReadFull(br, mask[:])
		}
		payload := make([]byte, length)
		if length > 0 {
			if _, err := io.ReadFull(br, payload); err != nil {
				return
			}
			if masked {
				for i := range payload {
					payload[i] ^= mask[i%4]
				}
			}
		}
		var req struct {
			ID     *int            `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if json.Unmarshal(payload, &req) != nil {
			continue
		}
		mu.Lock()
		*methods = append(*methods, req.Method)
		mu.Unlock()
		if req.ID == nil {
			continue
		}
		switch req.Method {
		case "initialize":
			writeWS(map[string]any{"id": *req.ID, "result": map[string]any{"userAgent": "mock-codex/0.174.0"}})
		case "thread/loaded/list":
			writeWS(map[string]any{"id": *req.ID, "result": map[string]any{"data": []string{}}})
		case "thread/resume":
			writeWS(map[string]any{"id": *req.ID, "result": map[string]any{"thread": map[string]any{"id": "resumed"}}})
		case "thread/inject_items":
			var p struct {
				Items []struct {
					Role    string `json:"role"`
					Content []struct {
						Text string `json:"text"`
					} `json:"content"`
				} `json:"items"`
			}
			if json.Unmarshal(req.Params, &p) == nil && len(p.Items) > 0 {
				mu.Lock()
				*injectedRole = p.Items[0].Role
				if len(p.Items[0].Content) > 0 {
					*injectedText = p.Items[0].Content[0].Text
				}
				mu.Unlock()
			}
			writeWS(map[string]any{"id": *req.ID, "result": map[string]any{}})
		}
	}
}
