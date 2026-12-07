package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// AntigravityBackend executes headless turns and session adoption via the official `agy` CLI.
type AntigravityBackend struct {
	Binary string
	Model  string
}

func (a AntigravityBackend) Name() string { return "antigravity" }

func resolveAntigravityBin(override string) string {
	if v := strings.TrimSpace(override); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("LAP_AGY_BIN")); v != "" {
		return v
	}
	if bin, err := exec.LookPath("agy"); err == nil {
		return bin
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		fallback := filepath.Join(home, ".local", "bin", "agy")
		if _, err := os.Stat(fallback); err == nil {
			return fallback
		}
	}
	return "agy"
}

func (a AntigravityBackend) bin() string {
	return resolveAntigravityBin(a.Binary)
}

func (a AntigravityBackend) RunTurn(ctx context.Context, session *store.Session, prompt string, outputSchema map[string]any, _ <-chan string) (*TurnResult, error) {
	args := []string{
		"-p", prompt,
		"--output-format", "json",
	}
	if mode := strings.TrimSpace(os.Getenv("LAP_AGY_MODE")); mode != "" {
		args = append(args, "--mode", mode)
	}
	if os.Getenv("LAP_AGY_SKIP_PERMISSIONS") != "0" {
		args = append(args, "--dangerously-skip-permissions")
	}
	if m := strings.TrimSpace(a.Model); m != "" {
		args = append(args, "--model", m)
	}
	if outputSchema != nil {
		b, err := json.Marshal(outputSchema)
		if err != nil {
			return nil, fmt.Errorf("marshal antigravity json schema: %w", err)
		}
		args = append(args, "--json-schema", string(b))
	}
	var resumeID string
	if session != nil {
		resumeID = antigravityNativeConversationID(session)
		if resumeID == "" && (session.Ownership == "attached" || session.Ownership == "observed") && antigravitySurface(session) == "cli" {
			_, id := ParseSessionURI(session.SessionURI)
			if !strings.HasPrefix(id, "sess-") {
				resumeID = id
			}
		}
		if resumeID != "" {
			args = append(args, "--resume", resumeID)
		}
	}

	cliRoot := resolveAntigravityCLIRoot()
	startTime := time.Now().Add(-2 * time.Second)
	var preExisting map[string]struct{}
	if cliRoot != "" && resumeID == "" {
		preExisting = snapshotAntigravityBrainDirs(cliRoot)
	}

	cmd := exec.CommandContext(ctx, a.bin(), args...)
	if session != nil && strings.TrimSpace(session.Cwd) != "" {
		cmd.Dir = session.Cwd
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("agy -p failed: %w: %s", err, strings.TrimSpace(stderr.String()))
	}

	bindCtx, cancelBind := context.WithCancel(ctx)
	defer cancelBind()

	var boundMu sync.Mutex
	var boundID string
	var boundPath string
	emitBinding := func(convID, transcriptPath string) {
		convID = strings.TrimSpace(convID)
		transcriptPath = strings.TrimSpace(transcriptPath)
		if convID == "" && transcriptPath == "" {
			return
		}
		boundMu.Lock()
		if boundID == convID && (transcriptPath == "" || boundPath == transcriptPath) {
			boundMu.Unlock()
			return
		}
		if convID != "" {
			boundID = convID
		}
		if transcriptPath != "" {
			boundPath = transcriptPath
		}
		finalID := boundID
		finalPath := boundPath
		boundMu.Unlock()

		uri := ""
		if finalID != "" {
			uri = "lap://antigravity/" + finalID
		}
		NotifyNativeSessionBinding(ctx, NativeSessionBinding{
			NativeID:       finalID,
			NativeURI:      uri,
			Surface:        "cli",
			TranscriptPath: finalPath,
		})
	}

	bindDone := make(chan struct{})
	go func() {
		defer close(bindDone)
		if cliRoot == "" {
			return
		}
		pollOnce := func() bool {
			if resumeID != "" {
				p := antigravityTranscriptPathForConv(cliRoot, resumeID)
				if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
					emitBinding(resumeID, p)
					return true
				}
				return false
			}
			if convID, p := discoverAntigravityCLITranscript(cliRoot, preExisting, startTime, prompt); convID != "" && p != "" {
				emitBinding(convID, p)
				return true
			}
			return false
		}
		if pollOnce() {
			return
		}
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-bindCtx.Done():
				return
			case <-ticker.C:
				if pollOnce() {
					return
				}
			}
		}
	}()

	waitErr := cmd.Wait()
	cancelBind()
	<-bindDone
	if waitErr != nil {
		combined := strings.TrimSpace(stderr.String() + " " + stdout.String())
		if isTrajectoryNotFoundOutput(combined) && resumeID != "" {
			return nil, antigravitySurfaceUnsupportedError(sessionURIOrID(session, resumeID), "app/ide")
		}
		return nil, fmt.Errorf("agy -p failed: %w: %s", waitErr, strings.TrimSpace(stderr.String()))
	}

	raw := strings.TrimSpace(stdout.String())
	res, convID := parseAntigravityJSONOutput(raw, outputSchema != nil)
	if convID != "" {
		if session != nil {
			storeAntigravityNativeConversationID(session, convID)
		}
		transcriptPath := ""
		if cliRoot != "" {
			p := antigravityTranscriptPathForConv(cliRoot, convID)
			if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
				transcriptPath = p
			}
		}
		emitBinding(convID, transcriptPath)
	}
	return res, nil
}

func resolveAntigravityCLIRoot() string {
	if v := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CLI_HOME")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("LAP_ANTIGRAVITY_HOME")); v != "" {
		return filepath.Join(v, "antigravity-cli")
	}
	if v := strings.TrimSpace(os.Getenv("LAP_GEMINI_HOME")); v != "" {
		return filepath.Join(v, "antigravity-cli")
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		home = strings.TrimSpace(os.Getenv("HOME"))
	}
	if home == "" {
		return ""
	}
	return filepath.Join(home, ".gemini", "antigravity-cli")
}

func antigravityTranscriptPathForConv(cliRoot, convID string) string {
	return filepath.Join(cliRoot, "brain", convID, ".system_generated", "logs", "transcript.jsonl")
}

func snapshotAntigravityBrainDirs(cliRoot string) map[string]struct{} {
	entries, err := os.ReadDir(filepath.Join(cliRoot, "brain"))
	if err != nil {
		return nil
	}
	out := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if entry.IsDir() && !strings.HasPrefix(entry.Name(), ".") {
			out[entry.Name()] = struct{}{}
		}
	}
	return out
}

func discoverAntigravityCLITranscript(cliRoot string, preExisting map[string]struct{}, startTime time.Time, prompt string) (string, string) {
	brainDir := filepath.Join(cliRoot, "brain")
	entries, err := os.ReadDir(brainDir)
	if err != nil {
		return "", ""
	}

	wantPrompt := strings.TrimSpace(prompt)
	var bestID, bestPath string
	var bestMtime time.Time

	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		convID := entry.Name()
		p := antigravityTranscriptPathForConv(cliRoot, convID)
		fi, err := os.Stat(p)
		if err != nil || fi.IsDir() {
			continue
		}
		if fi.ModTime().Before(startTime) {
			continue
		}
		_, existed := preExisting[convID]
		firstUserInput, hasUserLine := readFirstAntigravityUserInput(p)
		if wantPrompt != "" {
			if hasUserLine {
				if !matchesAntigravityPrompt(firstUserInput, wantPrompt) {
					continue
				}
			} else if existed || fi.Size() == 0 {
				continue
			}
		} else if existed {
			continue
		}

		if bestPath == "" || fi.ModTime().After(bestMtime) {
			bestID = convID
			bestPath = p
			bestMtime = fi.ModTime()
		}
	}
	return bestID, bestPath
}

func readFirstAntigravityUserInput(transcriptPath string) (string, bool) {
	f, err := os.Open(transcriptPath)
	if err != nil {
		return "", false
	}
	defer f.Close()

	lr := io.LimitReader(f, 64*1024)
	scanner := bufio.NewScanner(lr)
	scanner.Buffer(make([]byte, 0, 8*1024), 64*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || !strings.HasPrefix(line, "{") {
			continue
		}
		var obj map[string]any
		if json.Unmarshal([]byte(line), &obj) != nil {
			continue
		}
		evType, _ := obj["type"].(string)
		if strings.EqualFold(strings.TrimSpace(evType), "USER_INPUT") {
			content, _ := obj["content"].(string)
			return strings.TrimSpace(content), true
		}
	}
	return "", false
}

func matchesAntigravityPrompt(observed, expected string) bool {
	obs := strings.TrimSpace(observed)
	exp := strings.TrimSpace(expected)
	if obs == "" || exp == "" {
		return false
	}
	const maxPrefix = 120
	if len(exp) > maxPrefix {
		exp = exp[:maxPrefix]
	}
	if len(obs) > maxPrefix {
		obsPrefix := obs[:maxPrefix]
		if strings.HasPrefix(obsPrefix, exp) || strings.HasPrefix(exp, obsPrefix) {
			return true
		}
	}
	return strings.HasPrefix(obs, exp) || strings.Contains(obs, exp) || strings.HasPrefix(exp, obs)
}

func parseAntigravityJSONOutput(raw string, hasSchema bool) (*TurnResult, string) {
	res := &TurnResult{
		Status: "completed",
		Output: raw,
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(raw), &payload); err != nil || payload == nil {
		return res, ""
	}

	convID := firstNonEmptyString(payload, "conversation_id", "conversationId", "session_id", "sessionId", "trajectory_id", "trajectoryId")
	if text := firstNonEmptyString(payload, "result", "output", "response", "text", "content"); text != "" {
		res.Output = text
	}
	if so, ok := payload["structured_output"]; ok && so != nil {
		res.StructuredOutput = so
		if res.Output == raw {
			if b, err := json.Marshal(so); err == nil {
				res.Output = string(b)
			}
		}
	} else if so, ok := payload["structuredOutput"]; ok && so != nil {
		res.StructuredOutput = so
		if res.Output == raw {
			if b, err := json.Marshal(so); err == nil {
				res.Output = string(b)
			}
		}
	} else if hasSchema && res.Output != "" {
		var parsed any
		if err := json.Unmarshal([]byte(res.Output), &parsed); err == nil {
			res.StructuredOutput = parsed
		}
	}
	if isErr, _ := payload["is_error"].(bool); isErr {
		res.Status = "failed"
	} else if isErr, _ := payload["isError"].(bool); isErr {
		res.Status = "failed"
	}
	return res, convID
}

func firstNonEmptyString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func antigravityNativeConversationID(session *store.Session) string {
	if session == nil || strings.TrimSpace(session.CapabilitiesJSON) == "" {
		return ""
	}
	var caps struct {
		NativeConversationID string `json:"nativeConversationId"`
		NativeSessionID      string `json:"nativeSessionId"`
	}
	if json.Unmarshal([]byte(session.CapabilitiesJSON), &caps) == nil {
		if strings.TrimSpace(caps.NativeConversationID) != "" {
			return strings.TrimSpace(caps.NativeConversationID)
		}
		if strings.TrimSpace(caps.NativeSessionID) != "" {
			return strings.TrimSpace(caps.NativeSessionID)
		}
	}
	return ""
}

func storeAntigravityNativeConversationID(session *store.Session, id string) {
	caps := map[string]any{}
	if session.CapabilitiesJSON != "" {
		_ = json.Unmarshal([]byte(session.CapabilitiesJSON), &caps)
	}
	caps["nativeConversationId"] = id
	if b, err := json.Marshal(caps); err == nil {
		session.CapabilitiesJSON = string(b)
	}
}

func antigravitySurface(session *store.Session) string {
	if session == nil || strings.TrimSpace(session.CapabilitiesJSON) == "" {
		return ""
	}
	var caps struct {
		Surface string `json:"surface"`
	}
	if json.Unmarshal([]byte(session.CapabilitiesJSON), &caps) == nil {
		return strings.ToLower(strings.TrimSpace(caps.Surface))
	}
	return ""
}

func sessionURIOrID(session *store.Session, fallbackID string) string {
	if session != nil && strings.TrimSpace(session.SessionURI) != "" {
		return session.SessionURI
	}
	if strings.HasPrefix(fallbackID, "lap://") {
		return fallbackID
	}
	return "lap://antigravity/" + fallbackID
}

// detectAntigravitySurfaceOnDisk checks Antigravity's three isolated roots on disk
// (~/.gemini/antigravity-cli, ~/.gemini/antigravity, ~/.gemini/antigravity-ide) to classify
// an unindexed or surface-less conversation UUID before invoking `agy --resume`.
func detectAntigravitySurfaceOnDisk(convID string) string {
	convID = strings.TrimSpace(convID)
	if convID == "" || strings.HasPrefix(convID, "sess-") {
		return ""
	}
	if cliRoot := resolveAntigravityCLIRoot(); cliRoot != "" {
		if _, err := os.Stat(filepath.Join(cliRoot, "brain", convID)); err == nil {
			return "cli"
		}
	}
	geminiBase := ""
	if v := strings.TrimSpace(os.Getenv("LAP_GEMINI_HOME")); v != "" {
		geminiBase = v
	} else if v := strings.TrimSpace(os.Getenv("LAP_ANTIGRAVITY_HOME")); v != "" {
		if _, err := os.Stat(filepath.Join(v, "brain", convID)); err == nil {
			return "app"
		}
		geminiBase = v
	} else if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
		geminiBase = filepath.Join(home, ".gemini")
	}
	if geminiBase == "" {
		return ""
	}
	if _, err := os.Stat(filepath.Join(geminiBase, "antigravity", "brain", convID)); err == nil {
		return "app"
	}
	if _, err := os.Stat(filepath.Join(geminiBase, "antigravity-ide", "brain", convID)); err == nil {
		return "ide"
	}
	return ""
}

func isTrajectoryNotFoundOutput(text string) bool {
	lower := strings.ToLower(text)
	return strings.Contains(lower, "trajectory not found") || strings.Contains(lower, "conversation not found")
}

func antigravitySurfaceUnsupportedError(sessionURI, surface string) *rpc.Error {
	surf := strings.ToLower(strings.TrimSpace(surface))
	if surf == "" {
		surf = "app/ide"
	}
	switch surf {
	case "app":
		return &rpc.Error{
			Code: rpc.ErrCapabilityUnsupported,
			Message: fmt.Sprintf("session %q is an Antigravity App GUI session (~/.gemini/antigravity); `agy --resume`/`--conversation` only accesses `~/.gemini/antigravity-cli` and cannot resume App UUIDs (`trajectory not found`). Supported recovery routes: (1) enable `LAP Peer Wakeup Bridge` Sidecar in Antigravity App and send via agent_send(mode='message') (`antigravity_sidecar_push`); (2) reopen the conversation in Antigravity App (`hooks.json` injects queued mail on next turn); or (3) run session_read(view='handoff') + agent_spawn(driver='antigravity') to continue in a managed CLI session", sessionURI),
		}
	case "ide":
		return &rpc.Error{
			Code: rpc.ErrCapabilityUnsupported,
			Message: fmt.Sprintf("session %q is an Antigravity IDE session (~/.gemini/antigravity-ide); Antigravity IDE does not support Sidecars and `agy --resume`/`--conversation` cannot access IDE UUIDs (`trajectory not found`). Supported recovery routes: (1) reopen the conversation in Antigravity IDE (`hooks.json` injects queued mail on next turn); or (2) run session_read(view='handoff') + agent_spawn(driver='antigravity') to continue in a managed CLI session", sessionURI),
		}
	default:
		return &rpc.Error{
			Code: rpc.ErrCapabilityUnsupported,
			Message: fmt.Sprintf("session %q cannot be resumed via `agy --resume`/`--conversation` (trajectory not found in `~/.gemini/antigravity-cli`; App `~/.gemini/antigravity` and IDE `~/.gemini/antigravity-ide` UUIDs are isolated from `agy` CLI). Supported recovery routes: agent_send(mode='message') with opt-in App Sidecar (`surface='app'`), reopening in App/IDE (`hooks.json`), or session_read(view='handoff') + agent_spawn", sessionURI),
		}
	}
}

// AntigravityAdopt adopts an existing Antigravity CLI conversation via `agy --resume <id> -p <prompt>`.
func AntigravityAdopt(ctx context.Context, req AdoptRequest) (*AdoptResult, error) {
	return antigravityAdoptWithConvID(ctx, req, "")
}

func antigravityAdoptWithConvID(ctx context.Context, req AdoptRequest, explicitConvID string) (*AdoptResult, error) {
	onConflict, err := NormalizeOnConflict(req.OnConflict)
	if err != nil {
		return nil, err
	}
	convID := strings.TrimSpace(explicitConvID)
	if convID == "" {
		_, convID = ParseSessionURI(req.SessionURI)
	}
	if convID == "" {
		return nil, fmt.Errorf("invalid antigravity session URI %q", req.SessionURI)
	}
	if strings.HasPrefix(convID, "sess-") {
		return nil, &rpc.Error{
			Code:    rpc.ErrCapabilityUnsupported,
			Message: fmt.Sprintf("managed session %q has no bound Antigravity CLI nativeConversationId to resume via `agy --resume`; use session_read(view='handoff') + agent_spawn", req.SessionURI),
		}
	}
	if diskSurf := detectAntigravitySurfaceOnDisk(convID); diskSurf == "app" || diskSurf == "ide" {
		return nil, antigravitySurfaceUnsupportedError(req.SessionURI, diskSurf)
	}

	mode := "resumed"
	if onConflict == "fork" {
		mode = "forked"
	}

	prompt := strings.TrimSpace(req.Prompt)
	if prompt == "" {
		prompt = "Continue the conversation."
	}

	args := []string{
		"--resume", convID,
		"-p", prompt,
		"--output-format", "json",
	}
	if agyMode := strings.TrimSpace(os.Getenv("LAP_AGY_MODE")); agyMode != "" {
		args = append(args, "--mode", agyMode)
	}
	if os.Getenv("LAP_AGY_SKIP_PERMISSIONS") != "0" {
		args = append(args, "--dangerously-skip-permissions")
	}

	cmd := exec.CommandContext(ctx, resolveAntigravityBin(""), args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		combined := strings.TrimSpace(stderr.String() + " " + stdout.String())
		if isTrajectoryNotFoundOutput(combined) {
			return nil, antigravitySurfaceUnsupportedError(req.SessionURI, "app/ide")
		}
		return nil, fmt.Errorf("antigravity adopt (%s) failed: %w: %s", mode, err, strings.TrimSpace(stderr.String()))
	}

	raw := strings.TrimSpace(stdout.String())
	parsed, _ := parseAntigravityJSONOutput(raw, false)
	return &AdoptResult{
		SessionURI: req.SessionURI,
		Mode:       mode,
		Output:     parsed.Output,
	}, nil
}
