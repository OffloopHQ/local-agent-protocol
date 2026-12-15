package runtime

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// ClaudeAuthStatus summarizes the official `claude auth status` CLI output.
type ClaudeAuthStatus struct {
	Checked    bool   `json:"checked"`
	LoggedIn   bool   `json:"loggedIn"`
	AuthMethod string `json:"authMethod,omitempty"`
}

// ResolveClaudeBinary returns the preferred Claude Code executable path across
// LAP_CLAUDE_BIN, PATH, ~/.local/bin/claude, and Claude Desktop's bundled binary.
func ResolveClaudeBinary() string {
	bin, _ := ResolveClaudeBinaryDetail()
	return bin
}

// ResolveClaudeBinaryDetail returns the discovered Claude Code binary path and its source
// ("env" | "path" | "local_bin" | "desktop_bundle" | "").
func ResolveClaudeBinaryDetail() (string, string) {
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_BIN")); v != "" {
		return v, "env"
	}
	if bin, err := exec.LookPath("claude"); err == nil && strings.TrimSpace(bin) != "" {
		return bin, "path"
	}
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		name := "claude"
		if goruntime.GOOS == "windows" {
			name = "claude.exe"
		}
		localBin := filepath.Join(home, ".local", "bin", name)
		if fi, sErr := os.Stat(localBin); sErr == nil && !fi.IsDir() {
			return localBin, "local_bin"
		}
	}
	if bundled := findClaudeDesktopBundledBinary(); bundled != "" {
		return bundled, "desktop_bundle"
	}
	return "", ""
}

func claudeAppSupportBaseDir() string {
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_APP_SUPPORT")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_APPSUPPORT")); v != "" {
		return v
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	switch goruntime.GOOS {
	case "darwin":
		return filepath.Join(home, "Library", "Application Support", "Claude")
	case "windows":
		if appData := strings.TrimSpace(os.Getenv("APPDATA")); appData != "" {
			return filepath.Join(appData, "Claude")
		}
		return filepath.Join(home, "AppData", "Roaming", "Claude")
	default:
		return filepath.Join(home, ".config", "Claude")
	}
}

func findClaudeDesktopBundledBinary() string {
	base := claudeAppSupportBaseDir()
	if base == "" {
		return ""
	}
	patterns := []string{
		filepath.Join(base, "claude-code", "*", "*", "claude.app", "Contents", "MacOS", "claude"),
		filepath.Join(base, "claude-code", "*", "*", "claude"),
		filepath.Join(base, "claude-code", "*", "*", "claude.exe"),
		filepath.Join(base, "claude-code", "*", "claude.app", "Contents", "MacOS", "claude"),
		filepath.Join(base, "claude-code", "*", "claude"),
		filepath.Join(base, "claude-code", "*", "claude.exe"),
		filepath.Join(base, "claude-code-fixed", "*", "claude.app", "Contents", "MacOS", "claude"),
		filepath.Join(base, "claude-code-fixed", "*", "claude"),
		filepath.Join(base, "claude-code-fixed", "*", "claude.exe"),
	}
	type cand struct {
		path  string
		mtime int64
	}
	var cands []cand
	for _, pat := range patterns {
		matches, _ := filepath.Glob(pat)
		for _, p := range matches {
			fi, err := os.Stat(p)
			if err != nil || fi.IsDir() {
				continue
			}
			cands = append(cands, cand{path: p, mtime: fi.ModTime().UnixNano()})
		}
	}
	if len(cands) == 0 {
		return ""
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].mtime != cands[j].mtime {
			return cands[i].mtime > cands[j].mtime
		}
		return cands[i].path > cands[j].path
	})
	return cands[0].path
}

// ProbeClaudeAuthStatus invokes the official `claude auth status` CLI command (strictly non-intrusive;
// never reads credential or key files) with a 1.5s timeout to report standalone headless CLI login state.
func ProbeClaudeAuthStatus(ctx context.Context, binPath string) ClaudeAuthStatus {
	binPath = strings.TrimSpace(binPath)
	if binPath == "" {
		return ClaudeAuthStatus{}
	}
	probeCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(probeCtx, binPath, "auth", "status")
	cmd.Env = filteredClaudeEnv()
	out, _ := cmd.CombinedOutput()
	raw := strings.TrimSpace(string(out))
	if raw == "" {
		return ClaudeAuthStatus{}
	}
	start := strings.IndexByte(raw, '{')
	end := strings.LastIndexByte(raw, '}')
	if start < 0 || end <= start {
		return ClaudeAuthStatus{}
	}
	var parsed struct {
		LoggedIn   *bool  `json:"loggedIn"`
		AuthMethod string `json:"authMethod"`
	}
	if err := json.Unmarshal([]byte(raw[start:end+1]), &parsed); err != nil || parsed.LoggedIn == nil {
		return ClaudeAuthStatus{}
	}
	return ClaudeAuthStatus{
		Checked:    true,
		LoggedIn:   *parsed.LoggedIn,
		AuthMethod: strings.TrimSpace(parsed.AuthMethod),
	}
}

// ClaudeBackend executes turns and session adoption via the official Claude Code CLI,
// supporting persistent bidirectional stream-json sessions, live Claude Desktop Code Tab
// peer driving, and Desktop session attachment.
type ClaudeBackend struct {
	Binary  string
	Model   string
	Surface string
}

func (c ClaudeBackend) Name() string { return "claude-code" }

func (c ClaudeBackend) SupportsInTurnSteer() bool { return true }

func (c ClaudeBackend) bin() string {
	if strings.TrimSpace(c.Binary) != "" {
		return c.Binary
	}
	if resolved := ResolveClaudeBinary(); resolved != "" {
		return resolved
	}
	return "claude"
}

// claudeStreamProc manages a long-lived `claude --output-format stream-json --input-format stream-json`
// subprocess for a managed PeerHost session so multi-turn interactions reuse the live process with
// zero cold start and register a live `~/.claude/sessions/<pid>.json` peer descriptor.
type claudeStreamProc struct {
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	linesCh   chan string
	eofCh     chan struct{}
	stderrBuf bytes.Buffer

	wmu         sync.Mutex
	stdinClosed bool
	mu          sync.Mutex
	sessionID   string
	closed      bool
}

var (
	claudeStreamsMu sync.Mutex
	claudeStreams   = map[string]*claudeStreamProc{}
)

// CloseClaudeStreamSession terminates any persistent stream-json Claude subprocess owned by sessionURI.
func CloseClaudeStreamSession(sessionURI string) {
	sessionURI = strings.TrimSpace(sessionURI)
	if sessionURI == "" {
		return
	}
	claudeStreamsMu.Lock()
	proc := claudeStreams[sessionURI]
	delete(claudeStreams, sessionURI)
	claudeStreamsMu.Unlock()
	if proc != nil {
		proc.close()
	}
}

// CloseAllClaudeStreamSessions shuts down all persistent stream-json Claude subprocesses.
func CloseAllClaudeStreamSessions() {
	claudeStreamsMu.Lock()
	procs := make([]*claudeStreamProc, 0, len(claudeStreams))
	for k, p := range claudeStreams {
		procs = append(procs, p)
		delete(claudeStreams, k)
	}
	claudeStreamsMu.Unlock()
	for _, p := range procs {
		if p != nil {
			p.close()
		}
	}
}

func (p *claudeStreamProc) close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.mu.Unlock()

	p.wmu.Lock()
	if p.stdin != nil && !p.stdinClosed {
		_ = p.stdin.Close()
		p.stdinClosed = true
	}
	p.wmu.Unlock()

	if p.cmd != nil && p.cmd.Process != nil {
		_ = p.cmd.Process.Signal(os.Interrupt)
		select {
		case <-p.eofCh:
		case <-time.After(800 * time.Millisecond):
			_ = p.cmd.Process.Kill()
		}
	}
}

func (p *claudeStreamProc) isAlive() bool {
	if p == nil {
		return false
	}
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return false
	}
	select {
	case <-p.eofCh:
		return false
	default:
		return true
	}
}

func (p *claudeStreamProc) writeUserMessage(text string) error {
	frame := map[string]any{
		"type": "user",
		"message": map[string]any{
			"role": "user",
			"content": []map[string]any{
				{"type": "text", "text": text},
			},
		},
	}
	b, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	p.wmu.Lock()
	defer p.wmu.Unlock()
	if p.stdinClosed || p.stdin == nil {
		return os.ErrClosed
	}
	_, err = p.stdin.Write(b)
	return err
}

func newClaudeUUIDv4() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("00000000-0000-4000-8000-%012x", time.Now().UnixNano()&0xffffffffffff)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func sanitizeClaudePeerRoleName(role string) string {
	raw := strings.TrimSpace(strings.TrimPrefix(role, "/root/"))
	raw = strings.ReplaceAll(raw, "/", "-")
	if raw == "" || raw == "claude-code" || raw == "claude" {
		return ""
	}
	var out strings.Builder
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			out.WriteRune(r)
			if out.Len() >= 48 {
				break
			}
		}
	}
	return strings.Trim(out.String(), "-_")
}

func (c ClaudeBackend) startOrReuseStreamProc(session *store.Session, resumeID string) (*claudeStreamProc, string, error) {
	sessionURI := ""
	if session != nil {
		sessionURI = strings.TrimSpace(session.SessionURI)
	}
	if sessionURI != "" {
		claudeStreamsMu.Lock()
		existing := claudeStreams[sessionURI]
		claudeStreamsMu.Unlock()
		if existing != nil && existing.isAlive() {
			existing.mu.Lock()
			sid := existing.sessionID
			existing.mu.Unlock()
			return existing, sid, nil
		}
		if existing != nil {
			CloseClaudeStreamSession(sessionURI)
		}
	}

	permMode := strings.TrimSpace(os.Getenv("LAP_CLAUDE_PERMISSION_MODE"))
	if permMode == "" {
		permMode = "dontAsk"
	}
	args := []string{
		"--output-format", "stream-json",
		"--verbose",
		"--input-format", "stream-json",
		"--permission-mode", permMode,
		"--exclude-dynamic-system-prompt-sections",
		"--prompt-suggestions=false",
	}
	if permMode == "bypassPermissions" {
		args = append(args, "--allow-dangerously-skip-permissions")
	}
	if m := strings.TrimSpace(c.Model); m != "" {
		args = append(args, "--model", m)
	}

	assignedSID := strings.TrimSpace(resumeID)
	if assignedSID != "" {
		args = append(args, "--resume", assignedSID)
	} else {
		assignedSID = newClaudeUUIDv4()
		args = append(args, "--session-id", assignedSID)
		if session != nil {
			if roleName := sanitizeClaudePeerRoleName(session.Path); roleName != "" {
				args = append(args, "-n", roleName+"-"+assignedSID[:6])
			}
		}
	}

	cmd := exec.Command(c.bin(), args...)
	cmd.Env = filteredClaudeEnvForSession(session)
	if session != nil && strings.TrimSpace(session.Cwd) != "" {
		cmd.Dir = session.Cwd
	}
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return nil, "", fmt.Errorf("claude stream stdin pipe: %w", err)
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, "", fmt.Errorf("claude stream stdout pipe: %w", err)
	}
	proc := &claudeStreamProc{
		cmd:       cmd,
		stdin:     stdinPipe,
		linesCh:   make(chan string, 64),
		eofCh:     make(chan struct{}),
		sessionID: assignedSID,
	}
	cmd.Stderr = &proc.stderrBuf
	if err := cmd.Start(); err != nil {
		return nil, "", fmt.Errorf("start claude stream-json: %w", err)
	}

	go func() {
		defer close(proc.eofCh)
		defer close(proc.linesCh)
		reader := bufio.NewReaderSize(stdoutPipe, 64*1024)
		for {
			line, rErr := reader.ReadString('\n')
			if len(line) > 0 {
				trimmed := strings.TrimSpace(line)
				if trimmed != "" {
					proc.linesCh <- trimmed
				}
			}
			if rErr != nil {
				break
			}
		}
		proc.wmu.Lock()
		if proc.stdin != nil && !proc.stdinClosed {
			_ = proc.stdin.Close()
			proc.stdinClosed = true
		}
		proc.wmu.Unlock()
		_ = cmd.Wait()
	}()

	if sessionURI != "" {
		claudeStreamsMu.Lock()
		claudeStreams[sessionURI] = proc
		claudeStreamsMu.Unlock()
	}
	return proc, assignedSID, nil
}

func (c ClaudeBackend) effectiveSurface(session *store.Session) string {
	if s := strings.ToLower(strings.TrimSpace(c.Surface)); s != "" {
		return s
	}
	if session != nil && session.CapabilitiesJSON != "" && session.CapabilitiesJSON != "{}" {
		var caps map[string]any
		if json.Unmarshal([]byte(session.CapabilitiesJSON), &caps) == nil {
			if s, ok := caps["requestedSurface"].(string); ok && strings.TrimSpace(s) != "" {
				return strings.ToLower(strings.TrimSpace(s))
			}
			if s, ok := caps["surface"].(string); ok && strings.TrimSpace(s) != "" {
				return strings.ToLower(strings.TrimSpace(s))
			}
		}
	}
	return "cli"
}

func (c ClaudeBackend) RunTurn(ctx context.Context, session *store.Session, prompt string, outputSchema map[string]any, steerCh <-chan string) (*TurnResult, error) {
	var resumeID string
	if session != nil {
		resumeID = claudeNativeSessionID(session)
		if resumeID == "" && (session.Ownership == "attached" || session.Ownership == "observed") {
			_, id := ParseSessionURI(session.SessionURI)
			if !strings.HasPrefix(id, "sess-") {
				resumeID = id
			}
		}
	}

	// 1. Live Claude Desktop Code Tab (`entrypoint == "claude-desktop"` with alive PID):
	// Drive natively via official `claude mcp serve` `SendMessage` so there is zero double-writer
	// conflict and Desktop-injected session auth/tools are preserved, then observe the tab's JSONL
	// transcript until the turn converges!
	if session != nil && isLiveClaudeDesktopSession(session) {
		if outputSchema == nil && IsClaudePeerPushAvailable(session, resumeID) {
			return runLiveClaudeDesktopTurnViaPeer(ctx, session, resumeID, prompt, steerCh)
		}
		return nil, fmt.Errorf("session %q is an active Claude Desktop Code tab (pid=%d); headless `claude -p --resume` cannot safely drive a live Desktop tab directly. recoveryHint: set `\"crossSessionInbound\": \"accept\"` in `~/.claude/settings.json` for live peer wakeup, use `agent_send(mode='message')` (injected via `~/.claude/settings.json` hooks installed by `agents setup --claude`), or `agents adopt %s --desktop`", session.SessionURI, session.PID, session.SessionURI)
	}

	// 2. Managed persistent `stream-json` execution (zero cold start across turns, live mid-turn
	// steering, and optional handoff into Claude.app when surface == "desktop").
	isManagedSession := session != nil && (session.Ownership == "managed" || strings.TrimSpace(session.SocketPath) != "")
	if isManagedSession && outputSchema == nil {
		res, nativeSID, err := c.runManagedStreamTurn(ctx, session, resumeID, prompt, steerCh)
		if err != nil {
			return nil, err
		}
		if c.effectiveSurface(session) == "desktop" && nativeSID != "" && !claudeDesktopAlreadyHandedOff(session) {
			// First turn of a desktop-targeted spawn: hand off the newly created native session
			// to Claude.app via PTY-wrapped `claude --desktop --resume <nativeSID>`.
			if err := OpenClaudeSessionInDesktopApp(ctx, c.bin(), session.Cwd, nativeSID); err == nil {
				markClaudeDesktopHandedOff(session)
			}
		}
		return res, nil
	}

	// 3. One-shot headless `claude -p` execution (for JSON Schema turns or external stopped resume).
	return c.runOneShotPrintTurn(ctx, session, resumeID, prompt, outputSchema)
}

func (c ClaudeBackend) runManagedStreamTurn(ctx context.Context, session *store.Session, resumeID, prompt string, steerCh <-chan string) (*TurnResult, string, error) {
	proc, initialSID, err := c.startOrReuseStreamProc(session, resumeID)
	if err != nil {
		return nil, "", err
	}

	surf := "cli"
	if c.effectiveSurface(session) == "desktop" {
		surf = "desktop"
	}
	bindSession := func(sid string) {
		sid = strings.TrimSpace(sid)
		if sid == "" {
			return
		}
		proc.mu.Lock()
		proc.sessionID = sid
		proc.mu.Unlock()
		tp := findClaudeTranscriptForSession(sid)
		if session != nil {
			storeClaudeNativeSessionIDWithSurface(session, sid, tp, surf)
		}
		NotifyNativeSessionBinding(ctx, NativeSessionBinding{
			NativeID:       sid,
			NativeURI:      "lap://claude-code/" + sid,
			Surface:        surf,
			TranscriptPath: tp,
		})
	}
	// Write prompt before disk transcript lookup, and if a one-shot mock binary already emitted
	// its JSON result and exited before reading stdin, still drain proc.linesCh rather than
	// failing early on EPIPE / ErrClosed.
	writeErr := proc.writeUserMessage(prompt)

	if initialSID != "" {
		bindSession(initialSID)
	}

	var lastAssistantText string
	var finalOutput string
	var isError bool
	gotTurnResult := false
	activeSID := initialSID

	for !gotTurnResult {
		select {
		case <-ctx.Done():
			if session != nil {
				CloseClaudeStreamSession(session.SessionURI)
			} else {
				proc.close()
			}
			return nil, activeSID, ctx.Err()

		case steerMsg, ok := <-steerCh:
			if !ok {
				steerCh = nil
				continue
			}
			if trimmed := strings.TrimSpace(steerMsg); trimmed != "" {
				_ = proc.writeUserMessage(trimmed)
			}

		case line, ok := <-proc.linesCh:
			if !ok {
				// Subprocess exited (either a one-shot mock binary in tests or an error exit).
				if session != nil {
					CloseClaudeStreamSession(session.SessionURI)
				}
				if finalOutput != "" || lastAssistantText != "" {
					gotTurnResult = true
					break
				}
				stderrStr := strings.TrimSpace(proc.stderrBuf.String())
				cause := errors.New("process exited before result")
				if writeErr != nil {
					cause = fmt.Errorf("write claude stream-json prompt: %w", writeErr)
				}
				return nil, activeSID, wrapClaudeCLIError("claude stream-json", cause, "", stderrStr, session)
			}

			if !strings.HasPrefix(line, "{") {
				continue
			}
			var ev struct {
				Type             string          `json:"type"`
				Subtype          string          `json:"subtype"`
				SessionID        string          `json:"session_id"`
				SessionIDCamel   string          `json:"sessionId"`
				Result           string          `json:"result"`
				IsError          bool            `json:"is_error"`
				StructuredOutput any             `json:"structured_output"`
				Message          json.RawMessage `json:"message"`
			}
			if json.Unmarshal([]byte(line), &ev) != nil {
				continue
			}
			sid := firstNonEmptyStr(ev.SessionID, ev.SessionIDCamel)
			if sid != "" {
				activeSID = sid
				bindSession(sid)
			}

			switch ev.Type {
			case "assistant":
				if txt := extractClaudeAssistantText(ev.Message); txt != "" {
					lastAssistantText = txt
				}
			case "result":
				finalOutput = ev.Result
				if finalOutput == "" {
					finalOutput = lastAssistantText
				}
				isError = ev.IsError
				gotTurnResult = true
			case "":
				// Compatibility with one-shot mock binaries that emit `{"session_id":"...","result":"..."}` without `type`.
				if ev.Result != "" || sid != "" {
					finalOutput = ev.Result
					isError = ev.IsError
					gotTurnResult = true
				}
			}
		}
	}

	if activeSID != "" {
		bindSession(activeSID)
	}
	outText := strings.TrimSpace(finalOutput)
	if outText == "" {
		outText = strings.TrimSpace(lastAssistantText)
	}
	status := "completed"
	if isError {
		status = "failed"
	}
	return &TurnResult{
		Status: status,
		Output: outText,
	}, activeSID, nil
}

func extractClaudeAssistantText(rawMsg json.RawMessage) string {
	if len(rawMsg) == 0 {
		return ""
	}
	var msg struct {
		Content json.RawMessage `json:"content"`
	}
	if json.Unmarshal(rawMsg, &msg) != nil || len(msg.Content) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(msg.Content, &s) == nil {
		return strings.TrimSpace(s)
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal(msg.Content, &blocks) != nil {
		return ""
	}
	var parts []string
	for _, b := range blocks {
		if b.Type == "text" && strings.TrimSpace(b.Text) != "" {
			parts = append(parts, strings.TrimSpace(b.Text))
		}
	}
	return strings.Join(parts, "\n")
}

func (c ClaudeBackend) runOneShotPrintTurn(ctx context.Context, session *store.Session, resumeID, prompt string, outputSchema map[string]any) (*TurnResult, error) {
	permMode := strings.TrimSpace(os.Getenv("LAP_CLAUDE_PERMISSION_MODE"))
	if permMode == "" {
		permMode = "dontAsk"
	}
	args := []string{
		"-p",
		"--output-format", "json",
		"--permission-mode", permMode,
		"--exclude-dynamic-system-prompt-sections",
		"--prompt-suggestions=false",
	}
	if permMode == "bypassPermissions" {
		args = append(args, "--allow-dangerously-skip-permissions")
	}
	if m := strings.TrimSpace(c.Model); m != "" {
		args = append(args, "--model", m)
	}
	if outputSchema != nil {
		b, err := json.Marshal(outputSchema)
		if err != nil {
			return nil, fmt.Errorf("marshal claude json schema: %w", err)
		}
		args = append(args, "--json-schema", string(b))
	}
	if resumeID != "" {
		args = append(args, "--resume", resumeID)
		NotifyNativeSessionBinding(ctx, NativeSessionBinding{
			NativeID:       resumeID,
			NativeURI:      "lap://claude-code/" + resumeID,
			Surface:        "cli",
			TranscriptPath: findClaudeTranscriptForSession(resumeID),
		})
	}
	args = append(args, prompt)

	cmd := exec.CommandContext(ctx, c.bin(), args...)
	cmd.Env = filteredClaudeEnvForSession(session)
	if session != nil && strings.TrimSpace(session.Cwd) != "" {
		cmd.Dir = session.Cwd
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, wrapClaudeCLIError("claude -p", err, stdout.String(), stderr.String(), session)
	}

	raw := strings.TrimSpace(stdout.String())
	res := &TurnResult{
		Status: "completed",
		Output: raw,
	}

	var payload struct {
		SessionID        string `json:"session_id"`
		Result           string `json:"result"`
		StructuredOutput any    `json:"structured_output"`
		IsError          bool   `json:"is_error"`
	}
	if err := json.Unmarshal([]byte(raw), &payload); err == nil {
		if payload.SessionID != "" {
			tp := findClaudeTranscriptForSession(payload.SessionID)
			if session != nil {
				storeClaudeNativeSessionID(session, payload.SessionID, tp)
			}
			NotifyNativeSessionBinding(ctx, NativeSessionBinding{
				NativeID:       payload.SessionID,
				NativeURI:      "lap://claude-code/" + payload.SessionID,
				Surface:        "cli",
				TranscriptPath: tp,
			})
		}
		if payload.Result != "" {
			res.Output = payload.Result
		}
		if payload.StructuredOutput != nil {
			res.StructuredOutput = payload.StructuredOutput
			if res.Output == raw {
				if b, err := json.Marshal(payload.StructuredOutput); err == nil {
					res.Output = string(b)
				}
			}
		} else if outputSchema != nil && res.Output != "" {
			var parsed any
			if err := json.Unmarshal([]byte(res.Output), &parsed); err == nil {
				res.StructuredOutput = parsed
			}
		}
		if payload.IsError {
			res.Status = "failed"
		}
	}
	return res, nil
}

// runLiveClaudeDesktopTurnViaPeer sends prompt to a live Claude Desktop Code Tab via official
// `claude mcp serve` `SendMessage` and observes the tab's JSONL transcript until the turn finishes.
func runLiveClaudeDesktopTurnViaPeer(ctx context.Context, session *store.Session, sessionID, prompt string, steerCh <-chan string) (*TurnResult, error) {
	if sessionID == "" && session != nil {
		_, sessionID = ParseSessionURI(session.SessionURI)
	}
	tp := resolveSessionTranscriptPath(session, sessionID)
	var preOffset int64
	if tp != "" {
		if fi, err := os.Stat(tp); err == nil && !fi.IsDir() {
			preOffset = fi.Size()
		}
	}

	if _, err := ClaudePeerSend(ctx, session, sessionID, prompt); err != nil {
		return nil, err
	}

	var watcher *fsnotify.Watcher
	var watchEvents <-chan fsnotify.Event
	if w, err := fsnotify.NewWatcher(); err == nil {
		watcher = w
		defer watcher.Close()
		if tp != "" {
			_ = w.Add(filepath.Dir(tp))
		}
		watchEvents = w.Events
	}

	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	sawNewActivity := false
	for {
		if tp == "" {
			tp = resolveSessionTranscriptPath(session, sessionID)
			if tp != "" && watcher != nil {
				_ = watcher.Add(filepath.Dir(tp))
			}
		}
		if tp != "" {
			done, reply, active := inspectClaudeTranscriptDelta(tp, preOffset)
			if active {
				sawNewActivity = true
			}
			if done {
				// Confirm descriptor is not still busy executing another step.
				descBusy := false
				if d, _, dErr := LookupLiveClaudePeerDescriptor(session, sessionID); dErr == nil && d != nil {
					st := strings.ToLower(strings.TrimSpace(d.Status))
					if st == "busy" || st == "running" || st == "working" {
						descBusy = true
					}
				}
				if !descBusy {
					return &TurnResult{
						Status: "completed",
						Output: reply,
					}, nil
				}
			}
		} else if d, _, dErr := LookupLiveClaudePeerDescriptor(session, sessionID); dErr == nil && d != nil {
			st := strings.ToLower(strings.TrimSpace(d.Status))
			if st == "busy" || st == "running" {
				sawNewActivity = true
			} else if sawNewActivity && st == "idle" {
				return &TurnResult{Status: "completed"}, nil
			}
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case steerMsg, ok := <-steerCh:
			if !ok {
				steerCh = nil
				continue
			}
			if trimmed := strings.TrimSpace(steerMsg); trimmed != "" {
				_, _ = ClaudePeerSend(ctx, session, sessionID, trimmed)
			}
		case <-watchEvents:
		case <-ticker.C:
		}
	}
}

func resolveSessionTranscriptPath(session *store.Session, sessionID string) string {
	if session != nil && session.CapabilitiesJSON != "" && session.CapabilitiesJSON != "{}" {
		var caps map[string]any
		if json.Unmarshal([]byte(session.CapabilitiesJSON), &caps) == nil {
			if p, ok := caps["transcriptPath"].(string); ok && strings.TrimSpace(p) != "" {
				if fi, err := os.Stat(strings.TrimSpace(p)); err == nil && !fi.IsDir() {
					return strings.TrimSpace(p)
				}
			}
		}
	}
	return findClaudeTranscriptForSession(sessionID)
}

func inspectClaudeTranscriptDelta(filePath string, startOffset int64) (turnDone bool, lastAssistantReply string, sawActivity bool) {
	f, err := os.Open(filePath)
	if err != nil {
		return false, "", false
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || fi.Size() <= startOffset {
		return false, "", false
	}
	if _, err := f.Seek(startOffset, io.SeekStart); err != nil {
		return false, "", false
	}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	state := ""
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || !strings.HasPrefix(line, "{") {
			continue
		}
		sawActivity = true
		var row struct {
			Type       string          `json:"type"`
			Subtype    string          `json:"subtype"`
			StopReason string          `json:"stop_reason"`
			Message    json.RawMessage `json:"message"`
		}
		if json.Unmarshal([]byte(line), &row) != nil {
			continue
		}
		switch row.Type {
		case "user", "api-request":
			state = "running"
		case "assistant":
			var msg struct {
				StopReason string          `json:"stop_reason"`
				Content    json.RawMessage `json:"content"`
			}
			_ = json.Unmarshal(row.Message, &msg)
			sr := firstNonEmptyStr(msg.StopReason, row.StopReason)
			txt := extractClaudeAssistantText(row.Message)
			if txt != "" {
				lastAssistantReply = txt
			}
			hasToolUse := strings.Contains(string(msg.Content), `"type":"tool_use"`) || strings.Contains(string(msg.Content), `"type": "tool_use"`)
			if sr == "tool_use" || hasToolUse {
				state = "running"
			} else if sr == "end_turn" || sr == "stop_sequence" || sr == "max_tokens" || txt != "" {
				state = "done"
			}
		case "system":
			if row.Subtype == "stop_hook_summary" && lastAssistantReply != "" {
				state = "done"
			}
		case "error":
			state = "done"
		}
	}
	return state == "done", lastAssistantReply, sawActivity
}

// OpenClaudeSessionInDesktopApp hands an existing native Claude session ID off to Claude Desktop App,
// wrapping non-TTY callers with `/usr/bin/script` on Unix so `claude --desktop --resume <id>` never
// aborts with `stdin_not_tty`.
func OpenClaudeSessionInDesktopApp(ctx context.Context, claudeBin, cwd, sessionID string) error {
	if os.Getenv("LAP_CLAUDE_SKIP_DESKTOP_LAUNCH") == "1" {
		return nil
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return errors.New("session ID is required for Claude Desktop handoff")
	}
	if strings.TrimSpace(claudeBin) == "" {
		claudeBin = ResolveClaudeBinary()
		if claudeBin == "" {
			claudeBin = "claude"
		}
	}
	var cmd *exec.Cmd
	switch goruntime.GOOS {
	case "darwin":
		if scriptBin, err := exec.LookPath("script"); err == nil && scriptBin != "" {
			cmd = exec.CommandContext(ctx, scriptBin, "-q", "/dev/null", claudeBin, "--desktop", "--resume", sessionID)
		}
	case "linux":
		if scriptBin, err := exec.LookPath("script"); err == nil && scriptBin != "" {
			quoted := fmt.Sprintf("%q --desktop --resume %q", claudeBin, sessionID)
			cmd = exec.CommandContext(ctx, scriptBin, "-q", "-e", "-c", quoted, "/dev/null")
		}
	}
	if cmd == nil {
		cmd = exec.CommandContext(ctx, claudeBin, "--desktop", "--resume", sessionID)
	}
	cmd.Env = filteredClaudeEnv()
	if strings.TrimSpace(cwd) != "" {
		cmd.Dir = cwd
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return wrapClaudeCLIError("claude --desktop --resume", err, stdout.String(), stderr.String(), nil)
	}
	return nil
}

// FilteredClaudeEnv returns os.Environ() with ANTHROPIC_API_KEY (unless opted in)
// and nested Claude Code session guard variables removed.
func FilteredClaudeEnv() []string {
	return filteredClaudeEnv()
}

func filteredClaudeEnv() []string {
	return filteredClaudeEnvForSession(nil)
}

func filteredClaudeEnvForSession(session *store.Session) []string {
	env := os.Environ()
	allowAPIKey := os.Getenv("LAP_ALLOW_ANTHROPIC_API_KEY") == "1"
	out := make([]string, 0, len(env)+1)
	for _, kv := range env {
		if !allowAPIKey && strings.HasPrefix(kv, "ANTHROPIC_API_KEY=") {
			continue
		}
		if isClaudeNestingEnvVar(kv) {
			continue
		}
		out = append(out, kv)
	}
	if parentURI := claudeParentURIFromSession(session); parentURI != "" {
		out = append(out, "LAP_PARENT_SESSION_URI="+parentURI)
	}
	return out
}

func isClaudeNestingEnvVar(kv string) bool {
	prefixes := []string{
		"CLAUDECODE=",
		"CLAUDE_CODE=",
		"CLAUDE_CODE_ENTRYPOINT=",
		"CLAUDE_CODE_SSE_PORT=",
		"CLAUDE_CODE_SESSION_ID=",
		"CLAUDE_SESSION_ID=",
		"CLAUDE_CODE_PARENT_SESSION_ID=",
		"CLAUDE_CODE_HOST_SESSION_ID=",
	}
	for _, p := range prefixes {
		if strings.HasPrefix(kv, p) {
			return true
		}
	}
	return false
}

func claudeParentURIFromSession(session *store.Session) string {
	if session == nil || strings.TrimSpace(session.CapabilitiesJSON) == "" || session.CapabilitiesJSON == "{}" {
		return ""
	}
	var caps struct {
		ParentURI   string `json:"parentUri"`
		DelegatedBy string `json:"delegatedBy"`
	}
	if json.Unmarshal([]byte(session.CapabilitiesJSON), &caps) != nil {
		return ""
	}
	if strings.TrimSpace(caps.ParentURI) != "" {
		return strings.TrimSpace(caps.ParentURI)
	}
	return strings.TrimSpace(caps.DelegatedBy)
}

func isLiveClaudeDesktopSession(session *store.Session) bool {
	if session == nil || session.PID <= 0 || session.Ownership == "managed" || strings.TrimSpace(session.SocketPath) != "" {
		return false
	}
	if !store.IsPIDAlive(session.PID) {
		return false
	}
	sum := store.SummarizeSession(*session)
	return strings.EqualFold(strings.TrimSpace(sum.Surface), "desktop")
}

func wrapClaudeCLIError(op string, err error, stdout, stderr string, session *store.Session) error {
	detail := strings.TrimSpace(stderr)
	if detail == "" {
		detail = strings.TrimSpace(stdout)
	}
	lower := strings.ToLower(detail)
	if strings.Contains(lower, "not logged in") || strings.Contains(lower, "please run /login") || strings.Contains(lower, "auth login") {
		hint := "Claude Desktop injects session auth only into Desktop-hosted tabs; run `claude auth login` for standalone headless `mode='turn'` / `agent_spawn(driver='claude-code')`, or use `agent_send(mode='message')` (wakes live Claude sessions directly via `claude mcp serve` when `crossSessionInbound='accept'`, or injects via `~/.claude/settings.json` hooks)."
		if session != nil && session.SessionURI != "" {
			hint = fmt.Sprintf("Claude Desktop injects session auth only into Desktop-hosted tabs; run `claude auth login` for standalone headless `mode='turn'`, or use `agent_send(mode='message')` / `agents adopt %s --desktop`.", session.SessionURI)
		}
		return fmt.Errorf("%s failed: %w: %s (recoveryHint: %s)", op, err, detail, hint)
	}
	return fmt.Errorf("%s failed: %w: %s", op, err, detail)
}

func resolveClaudeHomeDir() string {
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_HOME")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); v != "" {
		return v
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	return filepath.Join(home, ".claude")
}

func findClaudeTranscriptForSession(sessionID string) string {
	sessionID = strings.TrimSpace(sessionID)
	home := resolveClaudeHomeDir()
	if home == "" || sessionID == "" {
		return ""
	}
	matches, _ := filepath.Glob(filepath.Join(home, "projects", "*", sessionID+".jsonl"))
	for _, p := range matches {
		if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
			return p
		}
	}
	subMatches, _ := filepath.Glob(filepath.Join(home, "projects", "*", "*", "subagents", sessionID+".jsonl"))
	for _, p := range subMatches {
		if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
			return p
		}
	}
	return ""
}

func claudeNativeSessionID(session *store.Session) string {
	if session == nil || strings.TrimSpace(session.CapabilitiesJSON) == "" {
		return ""
	}
	var caps struct {
		NativeSessionID      string `json:"nativeSessionId"`
		NativeConversationID string `json:"nativeConversationId"`
	}
	if json.Unmarshal([]byte(session.CapabilitiesJSON), &caps) == nil {
		if strings.TrimSpace(caps.NativeSessionID) != "" {
			return strings.TrimSpace(caps.NativeSessionID)
		}
		if strings.TrimSpace(caps.NativeConversationID) != "" {
			return strings.TrimSpace(caps.NativeConversationID)
		}
	}
	return ""
}

func storeClaudeNativeSessionID(session *store.Session, id, transcriptPath string) {
	storeClaudeNativeSessionIDWithSurface(session, id, transcriptPath, "")
}

func storeClaudeNativeSessionIDWithSurface(session *store.Session, id, transcriptPath, surface string) {
	caps := map[string]any{}
	if session.CapabilitiesJSON != "" {
		_ = json.Unmarshal([]byte(session.CapabilitiesJSON), &caps)
	}
	caps["nativeSessionId"] = id
	caps["nativeSessionUri"] = "lap://claude-code/" + id
	if strings.TrimSpace(transcriptPath) != "" {
		caps["transcriptPath"] = strings.TrimSpace(transcriptPath)
	}
	if strings.TrimSpace(surface) != "" {
		caps["surface"] = strings.TrimSpace(surface)
	}
	if b, err := json.Marshal(caps); err == nil {
		session.CapabilitiesJSON = string(b)
	}
}

func claudeDesktopAlreadyHandedOff(session *store.Session) bool {
	if session == nil || session.CapabilitiesJSON == "" || session.CapabilitiesJSON == "{}" {
		return false
	}
	var caps map[string]any
	if json.Unmarshal([]byte(session.CapabilitiesJSON), &caps) != nil {
		return false
	}
	v, _ := caps["desktopHandedOff"].(bool)
	return v
}

func markClaudeDesktopHandedOff(session *store.Session) {
	if session == nil {
		return
	}
	caps := map[string]any{}
	if session.CapabilitiesJSON != "" && session.CapabilitiesJSON != "{}" {
		_ = json.Unmarshal([]byte(session.CapabilitiesJSON), &caps)
	}
	caps["desktopHandedOff"] = true
	if b, err := json.Marshal(caps); err == nil {
		session.CapabilitiesJSON = string(b)
	}
}

// ClaudeAdopt adopts an existing Claude Code or Desktop Code session.
func ClaudeAdopt(ctx context.Context, req AdoptRequest) (*AdoptResult, error) {
	onConflict, err := NormalizeOnConflict(req.OnConflict)
	if err != nil {
		return nil, err
	}
	_, sessionID := ParseSessionURI(req.SessionURI)
	if sessionID == "" {
		return nil, fmt.Errorf("invalid claude-code session URI %q", req.SessionURI)
	}

	claudeBin := ResolveClaudeBinary()
	if claudeBin == "" {
		claudeBin = "claude"
	}

	if req.Desktop {
		if err := OpenClaudeSessionInDesktopApp(ctx, claudeBin, "", sessionID); err != nil {
			return nil, err
		}
		if strings.TrimSpace(req.Prompt) != "" && IsClaudePeerPushAvailable(nil, sessionID) {
			_, _ = ClaudePeerSend(ctx, nil, sessionID, req.Prompt)
		}
		return &AdoptResult{
			SessionURI: req.SessionURI,
			Mode:       "desktop",
		}, nil
	}

	var args []string
	mode := "resumed"
	headless := false
	switch {
	case req.Background:
		mode = "background"
		args = []string{"--bg", "--resume", sessionID}
		if strings.TrimSpace(req.Prompt) != "" {
			args = append(args, req.Prompt)
		}
	case onConflict == "fork":
		mode = "forked"
		headless = true
		args = []string{
			"-p",
			"--output-format", "json",
			"--permission-mode", "dontAsk",
			"--exclude-dynamic-system-prompt-sections",
			"--prompt-suggestions=false",
			"--resume", sessionID,
			"--fork-session",
		}
		if strings.TrimSpace(req.Prompt) != "" {
			args = append(args, req.Prompt)
		}
	default:
		headless = true
		args = []string{
			"-p",
			"--output-format", "json",
			"--permission-mode", "dontAsk",
			"--exclude-dynamic-system-prompt-sections",
			"--prompt-suggestions=false",
			"--resume", sessionID,
		}
		if strings.TrimSpace(req.Prompt) != "" {
			args = append(args, req.Prompt)
		}
	}

	cmd := exec.CommandContext(ctx, claudeBin, args...)
	cmd.Env = filteredClaudeEnv()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, wrapClaudeCLIError("claude adopt ("+mode+")", err, stdout.String(), stderr.String(), nil)
	}
	output := strings.TrimSpace(stdout.String())
	if headless && output != "" {
		var payload struct {
			Result string `json:"result"`
		}
		if json.Unmarshal([]byte(output), &payload) == nil && payload.Result != "" {
			output = payload.Result
		}
	}
	return &AdoptResult{
		SessionURI: req.SessionURI,
		Mode:       mode,
		Output:     output,
	}, nil
}
