package runtime

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const codexWatchWakeupPrompt = "[LAP Lifecycle Wakeup] A developer-role `[LAP Lifecycle]` notification was injected into this thread's history above; inspect it and continue if action is needed."

func resolveCodexControlSocketPath() string {
	if v := strings.TrimSpace(os.Getenv("LAP_CODEX_CONTROL_SOCK")); v != "" {
		if _, err := os.Stat(v); err == nil {
			return v
		}
		return ""
	}
	if !shouldAutoNegotiateCodexPush() {
		return ""
	}
	home := resolveCodexHomeDir()
	if home == "" {
		return ""
	}
	sockPath := filepath.Join(home, "app-server-control", "app-server-control.sock")
	if resolved, err := filepath.EvalSymlinks(sockPath); err == nil && strings.TrimSpace(resolved) != "" {
		if _, statErr := os.Stat(resolved); statErr == nil {
			return resolved
		}
	}
	if _, err := os.Stat(sockPath); err == nil {
		return sockPath
	}
	return ""
}

// CodexInjectDeveloperItem appends a Responses API `role: "developer"` message item directly
// into an OpenAI Codex thread's model-visible history via the official Codex app-server
// control WebSocket (`thread/inject_items`).
func CodexInjectDeveloperItem(ctx context.Context, threadID, developerText string) error {
	threadID = strings.TrimSpace(threadID)
	developerText = strings.TrimSpace(developerText)
	if threadID == "" || developerText == "" {
		return errors.New("threadID and developerText are required")
	}
	sockPath := resolveCodexControlSocketPath()
	if sockPath == "" {
		return errors.New("codex app-server control socket not available")
	}

	wsCtx, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
	defer cancel()

	client, err := dialCodexUnixWS(wsCtx, sockPath)
	if err != nil {
		return err
	}
	defer client.Close()

	// 1. JSON-RPC initialize + initialized handshake (experimentalApi enables thread/inject_items).
	if _, err := client.call(1, "initialize", map[string]any{
		"clientInfo": map[string]any{
			"name":    "lap",
			"version": "0.1.7",
		},
		"capabilities": map[string]any{
			"experimentalApi": true,
		},
	}); err != nil {
		return fmt.Errorf("codex ws initialize: %w", err)
	}
	if err := client.notify("initialized", nil); err != nil {
		return fmt.Errorf("codex ws initialized: %w", err)
	}

	// 2. Ensure target thread is loaded in the app-server daemon before injecting.
	loadedRaw, err := client.call(2, "thread/loaded/list", map[string]any{})
	loaded := false
	if err == nil && len(loadedRaw) > 0 {
		var listRes struct {
			Data []string `json:"data"`
		}
		if json.Unmarshal(loadedRaw, &listRes) == nil {
			for _, id := range listRes.Data {
				if strings.TrimSpace(id) == threadID {
					loaded = true
					break
				}
			}
		}
	}
	if !loaded {
		if _, err := client.call(3, "thread/resume", map[string]any{
			"threadId":     threadID,
			"excludeTurns": true,
		}); err != nil {
			return fmt.Errorf("codex ws thread/resume: %w", err)
		}
	}

	// 3. Append the watch notification as a `role: "developer"` Responses API item.
	if _, err := client.call(4, "thread/inject_items", map[string]any{
		"threadId": threadID,
		"items": []map[string]any{
			{
				"type": "message",
				"role": "developer",
				"content": []map[string]any{
					{
						"type": "input_text",
						"text": developerText,
					},
				},
			},
		},
	}); err != nil {
		return fmt.Errorf("codex ws thread/inject_items: %w", err)
	}

	return nil
}

// CodexDeliverWatchNotificationDetailed delivers a `[LAP Lifecycle]` watch notification to an
// OpenAI Codex thread by first injecting the full notification payload as a `role: "developer"`
// Responses API item via `thread/inject_items` on the official Codex app-server control socket,
// then triggering thread wakeup/continuation via `codex queue --resume`.
// If the control socket is unavailable, it transparently falls back to `CodexQueueDetailed`.
func CodexDeliverWatchNotificationDetailed(ctx context.Context, threadID, watchBody string, resume bool) (*CodexQueueReceipt, bool, error) {
	if err := CodexInjectDeveloperItem(ctx, threadID, watchBody); err == nil {
		receipt, qErr := CodexQueueDetailed(ctx, threadID, codexWatchWakeupPrompt, resume)
		return receipt, true, qErr
	}
	receipt, qErr := CodexQueueDetailed(ctx, threadID, watchBody, resume)
	return receipt, false, qErr
}

// codexUnixWSClient is a minimal, zero-dependency RFC 6455 client over an AF_UNIX socket.
type codexUnixWSClient struct {
	conn net.Conn
	br   *bufio.Reader
}

func dialCodexUnixWS(ctx context.Context, sockPath string) (*codexUnixWSClient, error) {
	dialer := net.Dialer{Timeout: 1500 * time.Millisecond}
	conn, err := dialer.DialContext(ctx, "unix", sockPath)
	if err != nil {
		return nil, fmt.Errorf("dial codex control socket %s: %w", sockPath, err)
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	} else {
		_ = conn.SetDeadline(time.Now().Add(2500 * time.Millisecond))
	}

	var keyBytes [16]byte
	if _, err := rand.Read(keyBytes[:]); err != nil {
		_ = conn.Close()
		return nil, err
	}
	wsKey := base64.StdEncoding.EncodeToString(keyBytes[:])
	upgradeReq := fmt.Sprintf(
		"GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n",
		wsKey,
	)
	if _, err := io.WriteString(conn, upgradeReq); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("write ws upgrade: %w", err)
	}

	br := bufio.NewReaderSize(conn, 16*1024)
	statusLine, err := br.ReadString('\n')
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("read ws upgrade status: %w", err)
	}
	if !strings.Contains(statusLine, " 101 ") {
		_ = conn.Close()
		return nil, fmt.Errorf("unexpected ws upgrade status: %s", strings.TrimSpace(statusLine))
	}
	for {
		hdr, err := br.ReadString('\n')
		if err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("read ws upgrade headers: %w", err)
		}
		if hdr == "\r\n" || hdr == "\n" {
			break
		}
	}

	return &codexUnixWSClient{conn: conn, br: br}, nil
}

func (c *codexUnixWSClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	// Best-effort RFC 6455 masked close frame (opcode 0x8, 0-byte payload).
	_ = c.writeFrame(0x88, nil)
	return c.conn.Close()
}

func (c *codexUnixWSClient) writeFrame(finOpcode byte, payload []byte) error {
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	n := len(payload)
	hdr := make([]byte, 0, 14)
	hdr = append(hdr, finOpcode)
	switch {
	case n < 126:
		hdr = append(hdr, 0x80|byte(n))
	case n < 65536:
		hdr = append(hdr, 0x80|126, byte(n>>8), byte(n))
	default:
		hdr = append(hdr, 0x80|127)
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		hdr = append(hdr, ext[:]...)
	}
	hdr = append(hdr, mask[:]...)

	masked := make([]byte, n)
	for i := 0; i < n; i++ {
		masked[i] = payload[i] ^ mask[i%4]
	}
	if _, err := c.conn.Write(hdr); err != nil {
		return err
	}
	if n > 0 {
		if _, err := c.conn.Write(masked); err != nil {
			return err
		}
	}
	return nil
}

func (c *codexUnixWSClient) readTextMessage() ([]byte, error) {
	var msg []byte
	for {
		var hdr [2]byte
		if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
			return nil, err
		}
		fin := (hdr[0] & 0x80) != 0
		opcode := hdr[0] & 0x0F
		masked := (hdr[1] & 0x80) != 0
		length := uint64(hdr[1] & 0x7F)
		switch length {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(c.br, ext[:]); err != nil {
				return nil, err
			}
			length = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(c.br, ext[:]); err != nil {
				return nil, err
			}
			length = binary.BigEndian.Uint64(ext[:])
		}
		if length > 8*1024*1024 {
			return nil, fmt.Errorf("ws frame too large: %d", length)
		}
		var maskKey [4]byte
		if masked {
			if _, err := io.ReadFull(c.br, maskKey[:]); err != nil {
				return nil, err
			}
		}
		payload := make([]byte, length)
		if length > 0 {
			if _, err := io.ReadFull(c.br, payload); err != nil {
				return nil, err
			}
			if masked {
				for i := range payload {
					payload[i] ^= maskKey[i%4]
				}
			}
		}

		switch opcode {
		case 0x8: // Close
			return nil, io.EOF
		case 0x9: // Ping -> reply Pong
			_ = c.writeFrame(0x8A, payload)
			continue
		case 0xA: // Pong
			continue
		case 0x0, 0x1, 0x2:
			msg = append(msg, payload...)
			if fin {
				return msg, nil
			}
		}
	}
}

func (c *codexUnixWSClient) notify(method string, params any) error {
	req := map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
	}
	if params != nil {
		req["params"] = params
	}
	b, err := json.Marshal(req)
	if err != nil {
		return err
	}
	return c.writeFrame(0x81, b)
}

func (c *codexUnixWSClient) call(id int, method string, params any) (json.RawMessage, error) {
	req := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	b, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	if err := c.writeFrame(0x81, b); err != nil {
		return nil, err
	}

	for {
		raw, err := c.readTextMessage()
		if err != nil {
			return nil, err
		}
		var resp struct {
			ID     *int            `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  *struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(raw, &resp) != nil || resp.ID == nil || *resp.ID != id {
			// Skip interleaved server notifications.
			continue
		}
		if resp.Error != nil {
			return nil, fmt.Errorf("rpc %s error (%d): %s", method, resp.Error.Code, resp.Error.Message)
		}
		return resp.Result, nil
	}
}
