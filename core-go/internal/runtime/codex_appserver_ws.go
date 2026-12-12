package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/coder/websocket"
)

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

// An explicit control socket is an isolation boundary, never a discovery hint.
func codexControlPaths() []string {
	var sockets []string
	if os.Getenv("LAP_CODEX_CONTROL_SOCK") == "" {
		if home, err := paths.HomeDir(); err == nil {
			entries, _ := os.ReadDir(home)
			for _, entry := range entries {
				if entry.IsDir() && strings.HasPrefix(entry.Name(), "desktop-") {
					p := filepath.Join(home, entry.Name(), "control.sock")
					if st, err := os.Stat(p); err == nil && st.Mode()&os.ModeSocket != 0 {
						sockets = append(sockets, p)
					}
				}
			}
		}
	}
	if p := resolveCodexControlSocketPath(); p != "" {
		sockets = append(sockets, p)
	}
	return sockets
}

type codexUnixWSClient struct {
	ctx context.Context
	ws  *websocket.Conn
}

func dialCodexUnixWS(ctx context.Context, path string) (*codexUnixWSClient, error) {
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}
	ws, _, err := websocket.Dial(ctx, "ws://localhost/rpc", &websocket.DialOptions{HTTPClient: &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}})
	if err != nil {
		return nil, err
	}
	ws.SetReadLimit(8 << 20)
	return &codexUnixWSClient{ctx: ctx, ws: ws}, nil
}
func (c *codexUnixWSClient) Close() { _ = c.ws.CloseNow() }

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
	return c.ws.Write(c.ctx, websocket.MessageText, b)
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
	if err := c.ws.Write(c.ctx, websocket.MessageText, b); err != nil {
		return nil, err
	}

	for {
		_, raw, err := c.ws.Read(c.ctx)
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
