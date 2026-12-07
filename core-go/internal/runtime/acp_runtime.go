package runtime

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// ACPBackend implements a generic Agent Client Protocol (ACP) JSON-RPC 2.0 NDJSON stdio driver.
type ACPBackend struct {
	ID      string
	Command []string
}

func (a ACPBackend) Name() string {
	if strings.TrimSpace(a.ID) != "" {
		return a.ID
	}
	return "acp-generic"
}

func (a ACPBackend) SupportsInTurnSteer() bool { return true }

// ACPClient manages a single JSON-RPC 2.0 NDJSON stdio connection to an ACP agent process.
type ACPClient struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Scanner
	wmu    sync.Mutex
	nextID atomic.Int64
}

// StartACPClient launches an ACP subprocess with NDJSON stdio pipes.
func StartACPClient(ctx context.Context, command []string, cwd string) (*ACPClient, error) {
	if len(command) == 0 {
		return nil, errors.New("acp command is empty")
	}
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	if strings.TrimSpace(cwd) != "" {
		cmd.Dir = cwd
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	return &ACPClient{
		cmd:    cmd,
		stdin:  stdin,
		stdout: sc,
	}, nil
}

func (c *ACPClient) writeMessage(msg any) error {
	b, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_, err = c.stdin.Write(append(b, '\n'))
	return err
}

func (c *ACPClient) Notify(method string, params any) error {
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		raw = b
	}
	return c.writeMessage(rpc.Request{
		JSONRPC: "2.0",
		Method:  method,
		Params:  raw,
	})
}

// Call sends a JSON-RPC request and reads lines until the matching response ID arrives,
// invoking onNotify for any interleaved notifications (such as `session/update`).
func (c *ACPClient) Call(method string, params any, onNotify func(method string, params json.RawMessage)) (json.RawMessage, error) {
	id := c.nextID.Add(1)
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return nil, err
		}
		raw = b
	}
	if err := c.writeMessage(rpc.Request{
		JSONRPC: "2.0",
		ID:      id,
		Method:  method,
		Params:  raw,
	}); err != nil {
		return nil, err
	}

	for c.stdout.Scan() {
		line := strings.TrimSpace(c.stdout.Text())
		if line == "" {
			continue
		}
		var env struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
			Result json.RawMessage `json:"result"`
			Error  *rpc.Error      `json:"error"`
		}
		if err := json.Unmarshal([]byte(line), &env); err != nil {
			continue
		}
		if len(env.ID) == 0 && env.Method != "" {
			if onNotify != nil {
				onNotify(env.Method, env.Params)
			}
			continue
		}
		var respID int64
		if err := json.Unmarshal(env.ID, &respID); err == nil && respID == id {
			if env.Error != nil {
				return nil, env.Error
			}
			return env.Result, nil
		}
	}
	if err := c.stdout.Err(); err != nil {
		return nil, err
	}
	return nil, io.EOF
}

func (c *ACPClient) Close() error {
	_ = c.stdin.Close()
	if c.cmd != nil && c.cmd.Process != nil {
		return c.cmd.Wait()
	}
	return nil
}

func (a ACPBackend) RunTurn(ctx context.Context, session *store.Session, prompt string, outputSchema map[string]any, steerCh <-chan string) (*TurnResult, error) {
	if len(a.Command) == 0 {
		return nil, &rpc.Error{Code: rpc.ErrCapabilityUnsupported, Message: "acp-generic requires a configured Command"}
	}
	cwd := ""
	if session != nil {
		cwd = session.Cwd
	}
	client, err := StartACPClient(ctx, a.Command, cwd)
	if err != nil {
		return nil, fmt.Errorf("start acp client: %w", err)
	}
	defer client.Close()

	// 1. initialize
	if _, err := client.Call("initialize", map[string]any{
		"protocolVersion": 1,
		"clientCapabilities": map[string]any{
			"steering": true,
		},
	}, nil); err != nil {
		return nil, fmt.Errorf("acp initialize: %w", err)
	}

	// 2. session/new
	newResRaw, err := client.Call("session/new", map[string]any{
		"cwd": cwd,
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("acp session/new: %w", err)
	}
	var newRes struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(newResRaw, &newRes)
	if sid := strings.TrimSpace(newRes.SessionID); sid != "" {
		NotifyNativeSessionBinding(ctx, NativeSessionBinding{
			NativeID:  sid,
			NativeURI: fmt.Sprintf("lap://%s/%s", a.Name(), sid),
			Surface:   "acp",
		})
	}

	// 3. Bridge steerCh -> _session/steering and ctx.Done() -> session/cancel while session/prompt runs.
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			case msg, ok := <-steerCh:
				if !ok {
					steerCh = nil
					continue
				}
				_ = client.Notify("_session/steering", map[string]any{
					"sessionId": newRes.SessionID,
					"message":   msg,
				})
			case <-ctx.Done():
				_ = client.Notify("session/cancel", map[string]any{
					"sessionId": newRes.SessionID,
				})
				return
			}
		}
	}()

	var chunks []string
	promptResRaw, promptErr := client.Call("session/prompt", map[string]any{
		"sessionId": newRes.SessionID,
		"prompt": []map[string]any{
			{"type": "text", "text": prompt},
		},
	}, func(method string, params json.RawMessage) {
		if method == "session/update" {
			var upd struct {
				Text    string `json:"text"`
				Content struct {
					Text string `json:"text"`
				} `json:"content"`
			}
			if json.Unmarshal(params, &upd) == nil {
				if upd.Text != "" {
					chunks = append(chunks, upd.Text)
				} else if upd.Content.Text != "" {
					chunks = append(chunks, upd.Content.Text)
				}
			}
		}
	})
	close(done)

	if promptErr != nil {
		return nil, fmt.Errorf("acp session/prompt: %w", promptErr)
	}

	output := strings.Join(chunks, "")
	if output == "" && len(promptResRaw) > 0 {
		var pr struct {
			Output string `json:"output"`
			Text   string `json:"text"`
		}
		if json.Unmarshal(promptResRaw, &pr) == nil {
			if pr.Output != "" {
				output = pr.Output
			} else if pr.Text != "" {
				output = pr.Text
			}
		}
		if output == "" {
			output = strings.TrimSpace(string(promptResRaw))
		}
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
