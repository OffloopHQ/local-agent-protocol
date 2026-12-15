package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

const defaultClaudePeerBridgeIdleTTL = 30 * time.Second

// LiveClaudePeerDescriptor captures public metadata from ~/.claude/sessions/<pid>.json.
// Security invariant: strictly reads regular *.json files ONLY — never opens *.key files
// or connects directly to internal messagingSocketPath sockets.
type LiveClaudePeerDescriptor struct {
	PID             int      `json:"pid"`
	SessionID       string   `json:"sessionId"`
	Cwd             string   `json:"cwd"`
	StartedAt       int64    `json:"startedAt"`
	Version         string   `json:"version"`
	PeerProtocol    int      `json:"peerProtocol"`
	PeerFeatures    []string `json:"peerFeatures"`
	Kind            string   `json:"kind"`
	Entrypoint      string   `json:"entrypoint"`
	HostSessionID   string   `json:"hostSessionId"`
	Name            string   `json:"name"`
	Status          string   `json:"status"`
	UpdatedAt       int64    `json:"updatedAt"`
	StatusUpdatedAt int64    `json:"statusUpdatedAt"`
}

// ClaudePeerSendReceipt records a verified cross-session message delivery via official `claude mcp serve`.
type ClaudePeerSendReceipt struct {
	OK          bool   `json:"ok"`
	PeerName    string `json:"peerName"`
	NativeMsgID string `json:"nativeMsgId,omitempty"`
	Detail      string `json:"detail,omitempty"`
	HeldNotice  bool   `json:"heldNotice,omitempty"`
}

// ClaudeCrossSessionInboundPolicy reads the public `crossSessionInbound` key ("accept" | "hold" | "refuse" | "")
// from ~/.claude/settings.json strictly read-only.
func ClaudeCrossSessionInboundPolicy() string {
	home := resolveClaudeHomeDir()
	if home == "" {
		return ""
	}
	data, err := os.ReadFile(filepath.Join(home, "settings.json"))
	if err != nil || len(data) == 0 {
		return ""
	}
	var root struct {
		CrossSessionInbound string `json:"crossSessionInbound"`
	}
	if json.Unmarshal(data, &root) != nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(root.CrossSessionInbound))
}

// ClaudeCrossSessionInboundAllowed reports whether cross-session peer messages are permitted
// (not explicitly set to "refuse" in ~/.claude/settings.json).
func ClaudeCrossSessionInboundAllowed() bool {
	return ClaudeCrossSessionInboundPolicy() != "refuse"
}

func readPublicClaudeSessionJSON(path string) (*LiveClaudePeerDescriptor, bool) {
	if !strings.EqualFold(filepath.Ext(path), ".json") {
		return nil, false
	}
	fi, err := os.Lstat(path)
	if err != nil || !fi.Mode().IsRegular() {
		return nil, false
	}
	data, err := os.ReadFile(path)
	if err != nil || len(data) == 0 {
		return nil, false
	}
	var d LiveClaudePeerDescriptor
	if json.Unmarshal(data, &d) != nil {
		return nil, false
	}
	d.SessionID = strings.TrimSpace(d.SessionID)
	d.HostSessionID = strings.TrimSpace(d.HostSessionID)
	d.Name = strings.TrimSpace(d.Name)
	if d.PID <= 0 || d.SessionID == "" || !store.IsPIDAlive(d.PID) {
		return nil, false
	}
	return &d, true
}

// LookupLiveClaudePeerDescriptor finds the live OS-PID-verified Claude session descriptor for
// session or sessionID and reports whether another live session shares the exact same peer Name.
func LookupLiveClaudePeerDescriptor(sess *store.Session, sessionID string) (desc *LiveClaudePeerDescriptor, nameAmbiguous bool, err error) {
	claudeHome := resolveClaudeHomeDir()
	if claudeHome == "" {
		return nil, false, errors.New("claude config directory not found")
	}
	sessDir := filepath.Join(claudeHome, "sessions")
	entries, rErr := os.ReadDir(sessDir)
	if rErr != nil {
		return nil, false, fmt.Errorf("claude live sessions directory unavailable: %w", rErr)
	}

	wantSID := strings.TrimSpace(sessionID)
	var wantPID int
	var wantHostID, wantPeerName string
	if sess != nil {
		wantPID = sess.PID
		if wantSID == "" {
			wantSID = claudeNativeSessionID(sess)
		}
		if wantSID == "" {
			_, wantSID = ParseSessionURI(sess.SessionURI)
		}
		if sess.CapabilitiesJSON != "" && sess.CapabilitiesJSON != "{}" {
			var caps map[string]any
			if json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps) == nil {
				if v, ok := caps["desktopSessionId"].(string); ok && strings.TrimSpace(v) != "" {
					wantHostID = strings.TrimSpace(v)
				} else if v, ok := caps["hostSessionId"].(string); ok && strings.TrimSpace(v) != "" {
					wantHostID = strings.TrimSpace(v)
				}
				if v, ok := caps["peerName"].(string); ok && strings.TrimSpace(v) != "" {
					wantPeerName = strings.TrimSpace(v)
				}
			}
		}
	}
	if strings.HasPrefix(wantSID, "local_") && wantHostID == "" {
		wantHostID = wantSID
	}

	var live []*LiveClaudePeerDescriptor
	for _, entry := range entries {
		if entry.IsDir() || !strings.EqualFold(filepath.Ext(entry.Name()), ".json") {
			continue
		}
		if d, ok := readPublicClaudeSessionJSON(filepath.Join(sessDir, entry.Name())); ok {
			live = append(live, d)
		}
	}

	var matched *LiveClaudePeerDescriptor
	// 1. Exact PID + SessionID match.
	if wantPID > 0 {
		for _, d := range live {
			if d.PID == wantPID && (wantSID == "" || d.SessionID == wantSID || d.HostSessionID == wantSID || (wantHostID != "" && d.HostSessionID == wantHostID)) {
				matched = d
				break
			}
		}
	}
	// 2. Match by SessionID or Desktop HostSessionID ("local_...").
	if matched == nil && (wantSID != "" || wantHostID != "") {
		for _, d := range live {
			if (wantSID != "" && (d.SessionID == wantSID || d.HostSessionID == wantSID)) ||
				(wantHostID != "" && (d.HostSessionID == wantHostID || d.SessionID == wantHostID)) {
				matched = d
				break
			}
		}
	}
	// 3. Fallback match by recorded peerName when unique.
	if matched == nil && wantPeerName != "" {
		var byName []*LiveClaudePeerDescriptor
		for _, d := range live {
			if d.Name == wantPeerName {
				byName = append(byName, d)
			}
		}
		if len(byName) == 1 {
			matched = byName[0]
		}
	}

	if matched == nil {
		return nil, false, fmt.Errorf("claude session %q has no active live peer process", firstNonEmptyStr(wantSID, wantHostID))
	}

	dupCount := 0
	if matched.Name != "" {
		for _, d := range live {
			if d.Name == matched.Name {
				dupCount++
			}
		}
	}
	return matched, dupCount > 1, nil
}

// IsClaudePeerPushAvailable reports whether target session currently has an alive Claude peer
// process reachable via `claude mcp serve` `SendMessage`.
func IsClaudePeerPushAvailable(sess *store.Session, sessionID string) bool {
	if !shouldAutoNegotiateClaudePeerPush() {
		return false
	}
	if !ClaudeCrossSessionInboundAllowed() {
		return false
	}
	d, _, err := LookupLiveClaudePeerDescriptor(sess, sessionID)
	return err == nil && d != nil
}

func shouldAutoNegotiateClaudePeerPush() bool {
	if os.Getenv("LAP_DISABLE_CLAUDE_PEER_PUSH") == "1" {
		return false
	}
	if strings.TrimSpace(os.Getenv("LAP_CLAUDE_BIN")) != "" || strings.TrimSpace(os.Getenv("LAP_CLAUDE_HOME")) != "" {
		return ResolveClaudeBinary() != ""
	}
	// In isolated test environments setting LAP_HOME without LAP_CLAUDE_BIN/LAP_CLAUDE_HOME,
	// never shell out to the developer's host claude binary.
	if strings.TrimSpace(os.Getenv("LAP_HOME")) != "" {
		return false
	}
	return ResolveClaudeBinary() != ""
}

func resolveClaudeTargetPermissionMode(sess *store.Session, desc *LiveClaudePeerDescriptor) string {
	var raw string
	if sess != nil && sess.CapabilitiesJSON != "" && sess.CapabilitiesJSON != "{}" {
		var caps map[string]any
		if json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps) == nil {
			if v, ok := caps["permissionMode"].(string); ok {
				raw = strings.TrimSpace(v)
			}
		}
	}
	if raw == "" && desc != nil && strings.HasPrefix(desc.HostSessionID, "local_") {
		if appSup := claudeAppSupportBaseDir(); appSup != "" {
			matches, _ := filepath.Glob(filepath.Join(appSup, "claude-code-sessions", "*", "*", desc.HostSessionID+".json"))
			for _, p := range matches {
				if data, err := os.ReadFile(p); err == nil && len(data) > 0 {
					var meta struct {
						PermissionMode string `json:"permissionMode"`
					}
					if json.Unmarshal(data, &meta) == nil && strings.TrimSpace(meta.PermissionMode) != "" {
						raw = strings.TrimSpace(meta.PermissionMode)
						break
					}
				}
			}
		}
	}
	switch raw {
	case "bypassPermissions", "acceptEdits", "auto", "dontAsk", "plan", "manual":
		return raw
	default:
		return ""
	}
}

type claudeMCPServeHandle struct {
	key       string
	cs        *mcp.ClientSession
	mu        sync.Mutex
	inFlight  int
	closed    bool
	idleTimer *time.Timer
}

var (
	claudePeerPoolMu sync.Mutex
	claudePeerPool   = map[string]*claudeMCPServeHandle{}
)

// CloseClaudePeerBridges shuts down any cached idle `claude mcp serve` subprocesses cleanly.
func CloseClaudePeerBridges() {
	claudePeerPoolMu.Lock()
	handles := make([]*claudeMCPServeHandle, 0, len(claudePeerPool))
	for k, h := range claudePeerPool {
		handles = append(handles, h)
		delete(claudePeerPool, k)
	}
	claudePeerPoolMu.Unlock()

	for _, h := range handles {
		h.closeNow()
	}
}

func (h *claudeMCPServeHandle) closeNow() {
	if h == nil {
		return
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	if h.idleTimer != nil {
		h.idleTimer.Stop()
		h.idleTimer = nil
	}
	cs := h.cs
	h.mu.Unlock()
	if cs != nil {
		_ = cs.Close()
	}
}

func acquireClaudeMCPServe(ctx context.Context, permMode string) (*claudeMCPServeHandle, error) {
	bin := ResolveClaudeBinary()
	if bin == "" {
		return nil, errors.New("claude CLI binary not found")
	}
	key := bin + "|" + permMode

	claudePeerPoolMu.Lock()
	if existing, ok := claudePeerPool[key]; ok && existing != nil {
		existing.mu.Lock()
		if !existing.closed && existing.cs != nil {
			existing.inFlight++
			if existing.idleTimer != nil {
				existing.idleTimer.Stop()
				existing.idleTimer = nil
			}
			existing.mu.Unlock()
			claudePeerPoolMu.Unlock()
			return existing, nil
		}
		existing.mu.Unlock()
		delete(claudePeerPool, key)
	}
	claudePeerPoolMu.Unlock()

	var args []string
	if permMode != "" {
		args = append(args, "--permission-mode", permMode)
		if permMode == "bypassPermissions" {
			args = append(args, "--allow-dangerously-skip-permissions")
		}
	}
	args = append(args, "mcp", "serve")

	cmd := exec.Command(bin, args...)
	cmd.Env = filteredClaudeEnv()

	client := mcp.NewClient(&mcp.Implementation{
		Name:    "lap-claude-peer-bridge",
		Version: buildinfo.Version(),
	}, nil)
	connCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	cs, err := client.Connect(connCtx, &mcp.CommandTransport{Command: cmd}, nil)
	if err != nil {
		return nil, fmt.Errorf("connect claude mcp serve: %w", err)
	}

	handle := &claudeMCPServeHandle{
		key:      key,
		cs:       cs,
		inFlight: 1,
	}
	claudePeerPoolMu.Lock()
	if raced, ok := claudePeerPool[key]; ok && raced != nil {
		// Another goroutine connected concurrently; keep theirs or ours cleanly without leaking.
		claudePeerPoolMu.Unlock()
		return handle, nil
	}
	claudePeerPool[key] = handle
	claudePeerPoolMu.Unlock()
	return handle, nil
}

func releaseClaudeMCPServe(h *claudeMCPServeHandle, broken bool) {
	if h == nil {
		return
	}
	if broken {
		claudePeerPoolMu.Lock()
		if cur, ok := claudePeerPool[h.key]; ok && cur == h {
			delete(claudePeerPool, h.key)
		}
		claudePeerPoolMu.Unlock()
		h.closeNow()
		return
	}

	h.mu.Lock()
	if h.inFlight > 0 {
		h.inFlight--
	}
	if h.closed || h.inFlight > 0 {
		h.mu.Unlock()
		return
	}
	if h.idleTimer != nil {
		h.idleTimer.Stop()
	}
	h.idleTimer = time.AfterFunc(defaultClaudePeerBridgeIdleTTL, func() {
		h.mu.Lock()
		if h.inFlight > 0 || h.closed {
			h.mu.Unlock()
			return
		}
		h.mu.Unlock()
		claudePeerPoolMu.Lock()
		if cur, ok := claudePeerPool[h.key]; ok && cur == h {
			delete(claudePeerPool, h.key)
		}
		claudePeerPoolMu.Unlock()
		h.closeNow()
	})
	h.mu.Unlock()
}

var listAgentsRowRe = regexp.MustCompile(`^\s*(.+?)\s+\[([0-9a-fA-F]{4,12})\](?:\s+·\s+|\s+)([^\n]+)$`)

func disambiguateClaudePeerViaListAgents(ctx context.Context, cs *mcp.ClientSession, desc *LiveClaudePeerDescriptor) string {
	if cs == nil || desc == nil {
		return ""
	}
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	res, err := cs.CallTool(callCtx, &mcp.CallToolParams{
		Name:      "ListAgents",
		Arguments: map[string]any{},
	})
	if err != nil || res == nil || res.IsError {
		return ""
	}
	rawText := extractMCPCallText(res)
	var envelope struct {
		Listing string `json:"listing"`
	}
	listing := rawText
	if json.Unmarshal([]byte(rawText), &envelope) == nil && envelope.Listing != "" {
		listing = envelope.Listing
	}

	wantDesktop := strings.Contains(strings.ToLower(desc.Entrypoint), "desktop")
	wantStatus := strings.ToLower(strings.TrimSpace(desc.Status))
	bestAddr := ""
	bestScore := -1
	for _, line := range strings.Split(listing, "\n") {
		m := listAgentsRowRe.FindStringSubmatch(line)
		if len(m) != 4 {
			continue
		}
		rowName := strings.TrimSpace(m[1])
		rowRef := strings.TrimSpace(m[2])
		rowMetaRaw := strings.TrimSpace(m[3])
		rowMeta := strings.ToLower(rowMetaRaw)
		if desc.Name != "" && rowName != desc.Name {
			continue
		}
		score := 0
		if desc.SessionID != "" && strings.Contains(rowMeta, strings.ToLower(desc.SessionID)) {
			score += 100
		}
		if desc.PID > 0 && strings.Contains(rowMeta, strconv.Itoa(desc.PID)) {
			score += 50
		}
		if desc.Cwd != "" {
			if strings.Contains(rowMetaRaw, desc.Cwd) {
				score += 25
			} else if base := filepath.Base(desc.Cwd); base != "" && base != "." && strings.Contains(rowMetaRaw, base) {
				score += 15
			}
		}
		isDesktopRow := strings.Contains(rowMeta, "desktop")
		if wantDesktop == isDesktopRow {
			score += 10
		}
		if wantStatus != "" && strings.Contains(rowMeta, wantStatus) {
			score += 5
		}
		addr := rowName + " [" + rowRef + "]"
		if score > bestScore {
			bestScore = score
			bestAddr = addr
		}
	}
	return bestAddr
}

func extractMCPCallText(res *mcp.CallToolResult) string {
	if res == nil {
		return ""
	}
	var parts []string
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok && tc != nil && strings.TrimSpace(tc.Text) != "" {
			parts = append(parts, strings.TrimSpace(tc.Text))
		}
	}
	return strings.Join(parts, "\n")
}

// ClaudePeerSend delivers message directly to an active Claude Desktop Code Tab or Claude Code CLI
// session via the official `claude mcp serve` `SendMessage` tool, waking idle sessions immediately.
func ClaudePeerSend(ctx context.Context, sess *store.Session, sessionID, message string) (*ClaudePeerSendReceipt, error) {
	message = strings.TrimSpace(message)
	if message == "" {
		return nil, errors.New("message is required")
	}
	if policy := ClaudeCrossSessionInboundPolicy(); policy == "refuse" {
		return nil, errors.New("Claude crossSessionInbound is set to 'refuse' in ~/.claude/settings.json")
	}

	desc, ambiguous, err := LookupLiveClaudePeerDescriptor(sess, sessionID)
	if err != nil {
		return nil, err
	}

	permMode := resolveClaudeTargetPermissionMode(sess, desc)
	policy := ClaudeCrossSessionInboundPolicy()
	// When user settings explicitly set crossSessionInbound="accept", default non-bypassing
	// `claude mcp serve` delivers cleanly to every target without privilege escalation flags.
	if policy == "accept" {
		permMode = ""
	}

	handle, err := acquireClaudeMCPServe(ctx, permMode)
	if err != nil {
		return nil, err
	}
	broken := false
	defer func() { releaseClaudeMCPServe(handle, broken) }()

	target := desc.Name
	if target == "" || ambiguous {
		if resolved := disambiguateClaudePeerViaListAgents(ctx, handle.cs, desc); resolved != "" {
			target = resolved
		}
	}
	if target == "" {
		return nil, fmt.Errorf("claude session %q (pid=%d) has no addressable peer name in ListAgents", desc.SessionID, desc.PID)
	}

	trySend := func(toAddr string) (*ClaudePeerSendReceipt, bool, error) {
		callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		res, cErr := handle.cs.CallTool(callCtx, &mcp.CallToolParams{
			Name: "SendMessage",
			Arguments: map[string]any{
				"to":      toAddr,
				"message": message,
			},
		})
		if cErr != nil {
			broken = true
			return nil, false, fmt.Errorf("claude mcp serve SendMessage failed: %w", cErr)
		}
		raw := extractMCPCallText(res)
		if res != nil && res.IsError {
			return nil, false, fmt.Errorf("claude SendMessage error: %s", raw)
		}
		var payload struct {
			Success bool   `json:"success"`
			Message string `json:"message"`
			Display string `json:"display"`
			MsgID   string `json:"msg_id"`
		}
		if json.Unmarshal([]byte(raw), &payload) != nil {
			return nil, false, fmt.Errorf("unexpected claude SendMessage response: %s", raw)
		}
		if !payload.Success {
			needRef := strings.Contains(strings.ToLower(payload.Message), "disambiguate") ||
				strings.Contains(payload.Message, "[") ||
				strings.Contains(strings.ToLower(payload.Message), "multiple")
			return nil, needRef, fmt.Errorf("claude SendMessage rejected for %q: %s", toAddr, firstNonEmptyStr(payload.Message, payload.Display))
		}
		return &ClaudePeerSendReceipt{
			OK:          true,
			PeerName:    toAddr,
			NativeMsgID: strings.TrimSpace(payload.MsgID),
			Detail:      strings.TrimSpace(payload.Message),
		}, false, nil
	}

	receipt, needRefRetry, sendErr := trySend(target)
	if sendErr != nil && (needRefRetry || !strings.Contains(target, " [")) {
		if resolved := disambiguateClaudePeerViaListAgents(ctx, handle.cs, desc); resolved != "" && resolved != target {
			if retryReceipt, _, retryErr := trySend(resolved); retryErr == nil {
				return retryReceipt, nil
			}
		}
	}
	if sendErr != nil {
		return nil, sendErr
	}
	return receipt, nil
}

// DeliverClaudePeerMessage persists msg idempotently and attempts live wakeup/delivery via
// official `claude mcp serve` `SendMessage`, falling back honestly to queued_mailbox if unavailable.
func DeliverClaudePeerMessage(ctx context.Context, st *store.Store, sess *store.Session, sessionID string, msg *store.Message) (*RouteMessageResult, error) {
	inserted, err := st.SendMessageIdempotent(ctx, msg)
	if err != nil {
		return nil, err
	}
	if !inserted {
		rows, lErr := st.ListMessages(ctx, msg.ToURI, true, msg.ID, 1)
		if lErr != nil {
			return nil, lErr
		}
		if len(rows) == 1 {
			m0 := rows[0]
			actual := "queued_mailbox"
			if m0.DeliveredAt != nil {
				actual = "claude_peer_push"
			}
			return &RouteMessageResult{
				MessageID:       m0.ID,
				DeliveryActual:  actual,
				WakeupTriggered: m0.DeliveredAt != nil,
				RecipientRead:   m0.AckedAt != nil,
				Deduplicated:    true,
			}, nil
		}
	}

	text := msg.Body
	if !strings.EqualFold(msg.Channel, "watch") {
		text = fmt.Sprintf("[LAP Peer Message %s from %s]\n%s\n\n(After handling, acknowledge via agent_send({sessionUri: %q, mode: \"ack\", messageIds: [%q]}))",
			msg.ID, msg.FromURI, msg.Body, msg.ToURI, msg.ID)
	}

	_, sendErr := ClaudePeerSend(ctx, sess, sessionID, text)
	if sendErr == nil {
		now := time.Now().UnixMilli()
		_, _ = st.MarkMessagesDelivered(context.WithoutCancel(ctx), []string{msg.ID}, now)
		return &RouteMessageResult{
			MessageID:       msg.ID,
			DeliveryActual:  "claude_peer_push",
			WakeupTriggered: true,
			RecipientRead:   false,
		}, nil
	}

	hint := "Claude message queued in LAP mailbox (injected automatically on busy/next turn via `~/.claude/settings.json` hooks). Set `\"crossSessionInbound\": \"accept\"` in `~/.claude/settings.json` to wake live Claude Desktop & CLI sessions immediately from idle."
	return &RouteMessageResult{
		MessageID:       msg.ID,
		DeliveryActual:  "queued_mailbox",
		WakeupTriggered: false,
		RecipientRead:   false,
		DeliveryWarning: sendErr.Error(),
		RecoveryHint:    hint,
	}, nil
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func formatPIDStr(pid int) string {
	if pid <= 0 {
		return ""
	}
	return strconv.Itoa(pid)
}
