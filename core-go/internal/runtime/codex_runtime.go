package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// CodexBackend executes turns and lifecycle operations via the official codex CLI.
type CodexBackend struct {
	Binary string
	Model  string
}

func (c CodexBackend) Name() string { return "codex" }

// ResolveCodexBinary returns the preferred OpenAI Codex executable path across
// LAP_CODEX_BIN, PATH, ~/.local/bin/codex, ~/.codex/packages/*, and ChatGPT/Codex desktop app bundles.
func ResolveCodexBinary() string {
	bin, _ := ResolveCodexBinaryDetail()
	return bin
}

// ResolveCodexBinaryDetail returns the discovered Codex executable path and its source
// ("env" | "path" | "local_bin" | "codex_package" | "chatgpt_bundle" | "desktop_bundle" | "").
func ResolveCodexBinaryDetail() (string, string) {
	if v := strings.TrimSpace(os.Getenv("LAP_CODEX_BIN")); v != "" {
		return v, "env"
	}
	if bin, err := exec.LookPath("codex"); err == nil && strings.TrimSpace(bin) != "" {
		return bin, "path"
	}
	binName := "codex"
	if goruntime.GOOS == "windows" {
		binName = "codex.exe"
	}
	if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		localBin := filepath.Join(home, ".local", "bin", binName)
		if isExecutableFile(localBin) {
			return localBin, "local_bin"
		}
	}
	if pkgBin := findCodexPackageBinary(binName); pkgBin != "" {
		return pkgBin, "codex_package"
	}
	if appBin, source := findCodexDesktopAppBinary(binName); appBin != "" {
		return appBin, source
	}
	return "", ""
}

func isExecutableFile(p string) bool {
	if strings.TrimSpace(p) == "" {
		return false
	}
	fi, err := os.Stat(p)
	if err != nil || fi.IsDir() {
		return false
	}
	if goruntime.GOOS == "windows" {
		return true
	}
	return fi.Mode()&0o111 != 0
}

func findCodexPackageBinary(binName string) string {
	codexHome := resolveCodexHomeDir()
	if codexHome == "" {
		return ""
	}
	direct := []string{
		filepath.Join(codexHome, "packages", "standalone", "current", "bin", binName),
		filepath.Join(codexHome, "packages", "standalone", "current", binName),
		filepath.Join(codexHome, "packages", "app-server-daemon", "current", "bin", binName),
		filepath.Join(codexHome, "packages", "app-server-daemon", "current", binName),
	}
	for _, p := range direct {
		if isExecutableFile(p) {
			return p
		}
	}
	patterns := []string{
		filepath.Join(codexHome, "packages", "standalone", "releases", "*", "bin", binName),
		filepath.Join(codexHome, "packages", "standalone", "releases", "*", binName),
		filepath.Join(codexHome, "packages", "app-server-daemon", "releases", "*", "bin", binName),
		filepath.Join(codexHome, "packages", "app-server-daemon", "releases", "*", binName),
	}
	type cand struct {
		path  string
		mtime int64
	}
	var cands []cand
	for _, pat := range patterns {
		matches, _ := filepath.Glob(pat)
		for _, p := range matches {
			if !isExecutableFile(p) {
				continue
			}
			if fi, err := os.Stat(p); err == nil {
				cands = append(cands, cand{path: p, mtime: fi.ModTime().UnixNano()})
			}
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

func findCodexDesktopAppBinary(binName string) (string, string) {
	if os.Getenv("LAP_CODEX_SKIP_APP_BUNDLE") == "1" {
		return "", ""
	}
	var roots []string
	if custom := strings.TrimSpace(os.Getenv("LAP_CODEX_APP_SEARCH_DIRS")); custom != "" {
		for _, dir := range filepath.SplitList(custom) {
			if d := strings.TrimSpace(dir); d != "" {
				roots = append(roots, d)
			}
		}
	} else if goruntime.GOOS == "darwin" {
		roots = append(roots, "/Applications")
		if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
			roots = append(roots, filepath.Join(home, "Applications"))
		}
	}
	if len(roots) == 0 {
		return "", ""
	}
	type relCand struct {
		rel    []string
		source string
	}
	rels := []relCand{
		{[]string{"ChatGPT.app", "Contents", "Resources", "codex-cli", "bin", binName}, "chatgpt_bundle"},
		{[]string{"ChatGPT.app", "Contents", "Resources", "codex-cli", "CodexCLI.app", "Contents", "MacOS", binName}, "chatgpt_bundle"},
		{[]string{"Codex.app", "Contents", "Resources", "codex-cli", "bin", binName}, "desktop_bundle"},
		{[]string{"Codex.app", "Contents", "Resources", "codex-cli", "CodexCLI.app", "Contents", "MacOS", binName}, "desktop_bundle"},
		{[]string{"Codex.app", "Contents", "Resources", binName}, "desktop_bundle"},
	}
	for _, root := range roots {
		for _, rc := range rels {
			p := filepath.Join(append([]string{root}, rc.rel...)...)
			if isExecutableFile(p) {
				return p, rc.source
			}
		}
	}
	return "", ""
}

func (c CodexBackend) bin() string {
	if strings.TrimSpace(c.Binary) != "" {
		return c.Binary
	}
	if resolved := ResolveCodexBinary(); resolved != "" {
		return resolved
	}
	return "codex"
}

func codexNativeThreadID(session *store.Session) string {
	if session == nil || strings.TrimSpace(session.CapabilitiesJSON) == "" {
		return ""
	}
	var caps struct {
		NativeThreadID       string `json:"nativeThreadId"`
		NativeConversationID string `json:"nativeConversationId"`
	}
	if json.Unmarshal([]byte(session.CapabilitiesJSON), &caps) == nil {
		if strings.TrimSpace(caps.NativeThreadID) != "" {
			return strings.TrimSpace(caps.NativeThreadID)
		}
		if strings.TrimSpace(caps.NativeConversationID) != "" {
			return strings.TrimSpace(caps.NativeConversationID)
		}
	}
	return ""
}

func resolveCodexHomeDir() string {
	if v := strings.TrimSpace(os.Getenv("CODEX_HOME")); v != "" {
		return v
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return ""
	}
	return filepath.Join(home, ".codex")
}

func findCodexRolloutForThread(codexHome, threadID string) string {
	threadID = strings.TrimSpace(threadID)
	if codexHome == "" || threadID == "" {
		return ""
	}
	sessionsDir := filepath.Join(codexHome, "sessions")
	if fi, err := os.Stat(sessionsDir); err != nil || !fi.IsDir() {
		return ""
	}
	var bestPath string
	var bestMtime int64
	_ = filepath.WalkDir(sessionsDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		name := d.Name()
		if !strings.HasSuffix(strings.ToLower(name), ".jsonl") || !strings.Contains(name, threadID) {
			return nil
		}
		if fi, sErr := d.Info(); sErr == nil {
			if mt := fi.ModTime().UnixNano(); bestPath == "" || mt > bestMtime {
				bestPath = p
				bestMtime = mt
			}
		}
		return nil
	})
	return bestPath
}

func (c CodexBackend) RunTurn(ctx context.Context, session *store.Session, prompt string, outputSchema map[string]any, _ <-chan string) (*TurnResult, error) {
	var args []string
	resumeThreadID := codexNativeThreadID(session)
	if resumeThreadID != "" {
		// Turn 2+: resume the existing native Codex thread so prior turn context is preserved.
		// Note: `codex exec resume` does not accept `--full-auto` or `-C`; working directory is
		// inherited via cmd.Dir and options precede positional [SESSION_ID] [PROMPT].
		args = []string{"exec", "resume", "--json", "--skip-git-repo-check"}
	} else {
		args = []string{"exec", "--json", "--skip-git-repo-check", "-s", "workspace-write"}
		if session != nil && strings.TrimSpace(session.Cwd) != "" {
			args = append(args, "-C", session.Cwd)
		}
	}
	if strings.TrimSpace(c.Model) != "" {
		args = append(args, "-m", c.Model)
	}

	var tmpSchemaPath string
	if outputSchema != nil {
		normalized := normalizeOpenAISchema(outputSchema)
		b, err := json.Marshal(normalized)
		if err != nil {
			return nil, fmt.Errorf("marshal codex output schema: %w", err)
		}
		f, err := os.CreateTemp("", "lap-codex-schema-*.json")
		if err != nil {
			return nil, fmt.Errorf("create temp codex schema file: %w", err)
		}
		tmpSchemaPath = f.Name()
		defer os.Remove(tmpSchemaPath)
		if _, err := f.Write(b); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("write codex schema file: %w", err)
		}
		_ = f.Close()
		args = append(args, "--output-schema", tmpSchemaPath)
	}

	if resumeThreadID != "" {
		args = append(args, resumeThreadID)
	}
	args = append(args, prompt)

	cmd := exec.CommandContext(ctx, c.bin(), args...)
	if session != nil && strings.TrimSpace(session.Cwd) != "" {
		cmd.Dir = session.Cwd
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("codex stdout pipe: %w", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("codex exec failed: %w: %s", err, strings.TrimSpace(stderr.String()))
	}

	codexHome := resolveCodexHomeDir()
	bindCtx, cancelBind := context.WithCancel(ctx)
	defer cancelBind()

	var boundMu sync.Mutex
	var boundID, boundPath string
	emitBinding := func(tid, rolloutPath string) {
		tid = strings.TrimSpace(tid)
		rolloutPath = strings.TrimSpace(rolloutPath)
		if tid == "" && rolloutPath == "" {
			return
		}
		boundMu.Lock()
		if boundID == tid && (rolloutPath == "" || boundPath == rolloutPath) {
			boundMu.Unlock()
			return
		}
		if tid != "" {
			boundID = tid
		}
		if rolloutPath != "" {
			boundPath = rolloutPath
		}
		finalID := boundID
		finalPath := boundPath
		boundMu.Unlock()

		uri := ""
		if finalID != "" {
			uri = "lap://codex/" + finalID
		}
		NotifyNativeSessionBinding(ctx, NativeSessionBinding{
			NativeID:       finalID,
			NativeURI:      uri,
			Surface:        "cli",
			TranscriptPath: finalPath,
		})
	}

	if resumeThreadID != "" {
		emitBinding(resumeThreadID, findCodexRolloutForThread(codexHome, resumeThreadID))
	}

	rolloutDone := make(chan struct{})
	go func() {
		defer close(rolloutDone)
		if codexHome == "" {
			return
		}
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			boundMu.Lock()
			tid := boundID
			havePath := boundPath != ""
			boundMu.Unlock()
			if tid != "" && !havePath {
				if p := findCodexRolloutForThread(codexHome, tid); p != "" {
					emitBinding(tid, p)
					return
				}
			} else if havePath {
				return
			}
			select {
			case <-bindCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()

	// Stream stdout line-by-line so thread_id is bound mid-turn as soon as Codex emits it.
	var stdout bytes.Buffer
	reader := bufio.NewReaderSize(stdoutPipe, 64*1024)
	for {
		chunk, readErr := reader.ReadBytes('\n')
		if len(chunk) > 0 {
			stdout.Write(chunk)
			trimmed := bytes.TrimSpace(chunk)
			if len(trimmed) > 0 && trimmed[0] == '{' {
				var ev struct {
					ThreadID string `json:"thread_id"`
				}
				if json.Unmarshal(trimmed, &ev) == nil && strings.TrimSpace(ev.ThreadID) != "" {
					tid := strings.TrimSpace(ev.ThreadID)
					emitBinding(tid, findCodexRolloutForThread(codexHome, tid))
				}
			}
		}
		if readErr != nil {
			if readErr != io.EOF {
				break
			}
			break
		}
	}

	waitErr := cmd.Wait()
	cancelBind()
	<-rolloutDone
	if waitErr != nil {
		return nil, fmt.Errorf("codex exec failed: %w: %s", waitErr, strings.TrimSpace(stderr.String()))
	}

	output, nativeThreadID := parseCodexExecJSONL(stdout.Bytes())
	if nativeThreadID == "" {
		nativeThreadID = resumeThreadID
	}
	if nativeThreadID != "" {
		rolloutPath := findCodexRolloutForThread(codexHome, nativeThreadID)
		if session != nil {
			caps := map[string]any{}
			if session.CapabilitiesJSON != "" {
				_ = json.Unmarshal([]byte(session.CapabilitiesJSON), &caps)
			}
			caps["nativeThreadId"] = nativeThreadID
			caps["nativeSessionUri"] = "lap://codex/" + nativeThreadID
			if rolloutPath != "" {
				caps["rolloutPath"] = rolloutPath
				caps["transcriptPath"] = rolloutPath
			}
			if b, err := json.Marshal(caps); err == nil {
				session.CapabilitiesJSON = string(b)
			}
		}
		emitBinding(nativeThreadID, rolloutPath)
	}
	res := &TurnResult{
		Status: "completed",
		Output: output,
	}
	if outputSchema != nil && output != "" {
		var parsed any
		if err := json.Unmarshal([]byte(output), &parsed); err == nil {
			res.StructuredOutput = parsed
		}
	}
	return res, nil
}

// normalizeOpenAISchema clones a JSON Schema and ensures every object node sets
// additionalProperties: false as required by OpenAI Structured Outputs.
func normalizeOpenAISchema(schema map[string]any) map[string]any {
	out := make(map[string]any, len(schema)+1)
	for k, v := range schema {
		switch sub := v.(type) {
		case map[string]any:
			if k == "properties" {
				props := make(map[string]any, len(sub))
				for pk, pv := range sub {
					if pm, ok := pv.(map[string]any); ok {
						props[pk] = normalizeOpenAISchema(pm)
					} else {
						props[pk] = pv
					}
				}
				out[k] = props
			} else {
				out[k] = normalizeOpenAISchema(sub)
			}
		default:
			out[k] = v
		}
	}
	if t, _ := out["type"].(string); t == "object" {
		if _, exists := out["additionalProperties"]; !exists {
			out["additionalProperties"] = false
		}
	}
	return out
}

// extractCodexFinalMessage parses JSONL events from `codex exec --json` and returns the
// final assistant message, falling back to trimmed raw stdout when not JSONL.
func extractCodexFinalMessage(raw []byte) string {
	msg, _ := parseCodexExecJSONL(raw)
	return msg
}

func parseCodexExecJSONL(raw []byte) (string, string) {
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	var lastMsg, threadID string
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var ev map[string]any
		if err := json.Unmarshal(line, &ev); err != nil {
			continue
		}
		if tid, ok := ev["thread_id"].(string); ok && tid != "" && threadID == "" {
			threadID = tid
		}
		if item, ok := ev["item"].(map[string]any); ok {
			itemType, _ := item["type"].(string)
			if itemType == "agent_message" || itemType == "assistant_message" || itemType == "message" {
				if text := extractTextField(item); text != "" {
					lastMsg = text
				}
			}
		}
		if msg, ok := ev["message"].(string); ok && msg != "" {
			lastMsg = msg
		}
		if text, ok := ev["output_text"].(string); ok && text != "" {
			lastMsg = text
		}
		if res, ok := ev["result"].(string); ok && res != "" {
			lastMsg = res
		}
	}
	if lastMsg != "" {
		return lastMsg, threadID
	}
	return strings.TrimSpace(string(raw)), threadID
}

func extractTextField(m map[string]any) string {
	if s, ok := m["text"].(string); ok && s != "" {
		return s
	}
	if s, ok := m["content"].(string); ok && s != "" {
		return s
	}
	if arr, ok := m["content"].([]any); ok {
		var parts []string
		for _, elem := range arr {
			if em, ok := elem.(map[string]any); ok {
				if s, ok := em["text"].(string); ok && s != "" {
					parts = append(parts, s)
				}
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	return ""
}

// CodexQueue enqueues a follow-up message into a Codex thread via `codex queue`.
func CodexQueue(ctx context.Context, threadID, message string, resume bool) error {
	_, err := CodexQueueDetailed(ctx, threadID, message, resume)
	return err
}

// CodexQueueDetailed enqueues a follow-up message via `codex queue` and inspects the CLI output
// to truthfully report whether `--resume` actually woke the thread or emitted a resume warning.
func CodexQueueDetailed(ctx context.Context, threadID, message string, resume bool) (*CodexQueueReceipt, error) {
	args := []string{"queue", "--thread", threadID, "--message", message}
	if resume {
		args = append(args, "--resume")
	}
	codexBin := ResolveCodexBinary()
	if codexBin == "" {
		codexBin = "codex"
	}
	cmd := exec.CommandContext(ctx, codexBin, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("codex queue failed: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return parseCodexQueueOutput(string(out), resume), nil
}

func parseCodexQueueOutput(out string, resume bool) *CodexQueueReceipt {
	receipt := &CodexQueueReceipt{
		Queued:    true,
		Resumed:   false,
		RawOutput: out,
	}
	if !resume {
		return receipt
	}
	lower := strings.ToLower(out)
	warningPhrases := []string{
		"warning",
		"failed to resume",
		"could not resume",
		"daemon not running",
		"no local daemon",
		"unable to resume",
		"not running",
	}
	for _, phrase := range warningPhrases {
		if strings.Contains(lower, phrase) {
			receipt.Warning = strings.TrimSpace(out)
			return receipt
		}
	}
	receipt.Resumed = true
	return receipt
}

// CodexAdopt adopts an existing Codex thread via resume, queue, or fork.
func CodexAdopt(ctx context.Context, req AdoptRequest) (*AdoptResult, error) {
	onConflict, err := NormalizeOnConflict(req.OnConflict)
	if err != nil {
		return nil, err
	}
	_, threadID := ParseSessionURI(req.SessionURI)
	if threadID == "" {
		return nil, fmt.Errorf("invalid codex session URI %q", req.SessionURI)
	}

	switch onConflict {
	case "queue":
		if err := CodexQueue(ctx, threadID, req.Prompt, true); err != nil {
			return nil, err
		}
		return &AdoptResult{
			SessionURI: req.SessionURI,
			Mode:       "queued",
		}, nil

	case "fork":
		args := []string{"exec", "fork", threadID, "--json", "--skip-git-repo-check"}
		if strings.TrimSpace(req.Prompt) != "" {
			args = append(args, req.Prompt)
		}
		codexBin := ResolveCodexBinary()
		if codexBin == "" {
			codexBin = "codex"
		}
		cmd := exec.CommandContext(ctx, codexBin, args...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return nil, fmt.Errorf("codex exec fork failed: %w: %s", err, strings.TrimSpace(stderr.String()))
		}
		msg, _ := parseCodexExecJSONL(stdout.Bytes())
		return &AdoptResult{
			SessionURI: req.SessionURI,
			Mode:       "forked",
			Output:     msg,
		}, nil

	default:
		args := []string{"exec", "resume", threadID, "--json", "--skip-git-repo-check"}
		if strings.TrimSpace(req.Prompt) != "" {
			args = append(args, req.Prompt)
		}
		codexBin := ResolveCodexBinary()
		if codexBin == "" {
			codexBin = "codex"
		}
		cmd := exec.CommandContext(ctx, codexBin, args...)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return nil, fmt.Errorf("codex exec resume failed: %w: %s", err, strings.TrimSpace(stderr.String()))
		}
		msg, _ := parseCodexExecJSONL(stdout.Bytes())
		return &AdoptResult{
			SessionURI: req.SessionURI,
			Mode:       "resumed",
			Output:     msg,
		}, nil
	}
}

// CodexAppServerProxySteer sends a JSON-RPC `turn/steer` request via `codex app-server proxy`.
func CodexAppServerProxySteer(ctx context.Context, sockPath, threadID, expectedTurnID, message string) (*SteerReceipt, error) {
	args := []string{"app-server", "proxy"}
	if strings.TrimSpace(sockPath) != "" {
		args = append(args, "--sock", sockPath)
	}

	params := map[string]any{
		"threadId": threadID,
		"input": []map[string]any{
			{"type": "text", "text": message},
		},
	}
	if expectedTurnID != "" {
		params["expectedTurnId"] = expectedTurnID
	}
	rawParams, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	reqBytes, err := json.Marshal(rpc.Request{
		JSONRPC: "2.0",
		ID:      1,
		Method:  "turn/steer",
		Params:  rawParams,
	})
	if err != nil {
		return nil, err
	}

	codexBin := ResolveCodexBinary()
	if codexBin == "" {
		codexBin = "codex"
	}
	cmd := exec.CommandContext(ctx, codexBin, args...)
	cmd.Stdin = bytes.NewReader(append(reqBytes, '\n'))
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("codex app-server proxy steer failed: %w: %s", err, strings.TrimSpace(stderr.String()))
	}

	var resp struct {
		Result struct {
			TurnID string `json:"turnId"`
		} `json:"result"`
		Error *rpc.Error `json:"error"`
	}
	line := bytes.TrimSpace(stdout.Bytes())
	if idx := bytes.IndexByte(line, '\n'); idx >= 0 {
		line = bytes.TrimSpace(line[:idx])
	}
	if len(line) > 0 {
		if err := json.Unmarshal(line, &resp); err == nil {
			if resp.Error != nil {
				return &SteerReceipt{
					TurnID:            expectedTurnID,
					DeliveryStatus:    "rejected_turn_ended",
					EffectiveStrategy: "inject",
				}, resp.Error
			}
			turnID := resp.Result.TurnID
			if turnID == "" {
				turnID = expectedTurnID
			}
			return &SteerReceipt{
				TurnID:            turnID,
				DeliveryStatus:    "accepted_in_turn",
				EffectiveStrategy: "inject",
			}, nil
		}
	}

	return &SteerReceipt{
		TurnID:            expectedTurnID,
		DeliveryStatus:    "accepted_in_turn",
		EffectiveStrategy: "inject",
	}, nil
}

// CodexCloud wraps `codex cloud list|status|diff|apply|exec`.
func CodexCloud(ctx context.Context, subcmd string, args ...string) (string, error) {
	switch subcmd {
	case "list", "status", "diff", "apply", "exec":
	default:
		return "", fmt.Errorf("unsupported codex cloud subcommand %q (expected list|status|diff|apply|exec)", subcmd)
	}
	cmdArgs := append([]string{"cloud", subcmd}, args...)
	codexBin := ResolveCodexBinary()
	if codexBin == "" {
		codexBin = "codex"
	}
	cmd := exec.CommandContext(ctx, codexBin, cmdArgs...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("codex cloud %s failed: %w: %s", subcmd, err, strings.TrimSpace(string(out)))
	}
	return strings.TrimSpace(string(out)), nil
}
