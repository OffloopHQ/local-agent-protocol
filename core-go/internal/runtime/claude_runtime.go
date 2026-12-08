package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"sort"
	"strings"
	"time"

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

// ClaudeBackend executes turns and session adoption via the official Claude Code CLI.
type ClaudeBackend struct {
	Binary string
}

func (c ClaudeBackend) Name() string { return "claude-code" }

func (c ClaudeBackend) bin() string {
	if strings.TrimSpace(c.Binary) != "" {
		return c.Binary
	}
	if resolved := ResolveClaudeBinary(); resolved != "" {
		return resolved
	}
	return "claude"
}

func (c ClaudeBackend) RunTurn(ctx context.Context, session *store.Session, prompt string, outputSchema map[string]any, _ <-chan string) (*TurnResult, error) {
	args := []string{
		"-p",
		"--output-format", "json",
		"--permission-mode", "dontAsk",
		"--exclude-dynamic-system-prompt-sections",
		"--prompt-suggestions=false",
	}
	if outputSchema != nil {
		b, err := json.Marshal(outputSchema)
		if err != nil {
			return nil, fmt.Errorf("marshal claude json schema: %w", err)
		}
		args = append(args, "--json-schema", string(b))
	}
	var resumeID string
	if session != nil {
		resumeID = claudeNativeSessionID(session)
		if resumeID == "" && session.Ownership == "attached" {
			_, resumeID = ParseSessionURI(session.SessionURI)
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
	}
	args = append(args, prompt)

	if session != nil && isLiveClaudeDesktopSession(session) {
		return nil, fmt.Errorf("session %q is an active Claude Desktop Code tab (pid=%d); headless `claude -p --resume` cannot safely drive a live Desktop tab directly. recoveryHint: use `agent_send(mode='message')` (injected automatically into Desktop tabs via `~/.claude/settings.json` hooks installed by `agents setup --claude`), or `agents adopt %s --desktop`", session.SessionURI, session.PID, session.SessionURI)
	}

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

// filteredClaudeEnv strips ANTHROPIC_API_KEY (unless LAP_ALLOW_ANTHROPIC_API_KEY=1) and
// host Claude Code nested-session guard/instance variables so nested `claude -p` / `agent_spawn`
// invocations inside an active Claude Code or Claude Desktop session execute cleanly without
// crashing or colliding with the parent session.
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
		hint := "Claude Desktop injects session auth only into Desktop-hosted tabs; run `claude auth login` for standalone headless `mode='turn'` / `agent_spawn(driver='claude-code')`, or use `agent_send(mode='message')` (delivered to Desktop tabs via `~/.claude/settings.json` hooks installed by `agents setup --claude`)."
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
	caps := map[string]any{}
	if session.CapabilitiesJSON != "" {
		_ = json.Unmarshal([]byte(session.CapabilitiesJSON), &caps)
	}
	caps["nativeSessionId"] = id
	caps["nativeSessionUri"] = "lap://claude-code/" + id
	if strings.TrimSpace(transcriptPath) != "" {
		caps["transcriptPath"] = strings.TrimSpace(transcriptPath)
	}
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

	var args []string
	mode := "resumed"
	headless := false
	switch {
	case req.Desktop:
		mode = "desktop"
		args = []string{"--desktop", "--resume", sessionID}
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

	claudeBin := ResolveClaudeBinary()
	if claudeBin == "" {
		claudeBin = "claude"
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
