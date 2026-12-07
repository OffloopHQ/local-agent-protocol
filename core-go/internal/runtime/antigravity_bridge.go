package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/validate"
)

// AntigravitySidecarSendRequest is the JSON-RPC 2.0 payload accepted by `bridge.send_message`
// over the local 0600 Antigravity App sidecar bridge socket.
type AntigravitySidecarSendRequest struct {
	ConversationID string `json:"conversationId"`
	Message        string `json:"message"`
}

// AntigravitySidecarSendResult is returned by `bridge.send_message` ONLY when
// `agentapi send-message <conversationId> <message>` exits 0.
type AntigravitySidecarSendResult struct {
	OK              bool   `json:"ok"`
	WakeupTriggered bool   `json:"wakeupTriggered"`
	Output          string `json:"output,omitempty"`
}

// ResolveAgentAPIBin locates the official Antigravity App sidecar `agentapi` CLI
// (automatically placed on PATH by Antigravity App for user-enabled sidecars;
// overridable via LAP_AGENTAPI_BIN in hermetic tests).
func ResolveAgentAPIBin() (string, error) {
	if v := strings.TrimSpace(os.Getenv("LAP_AGENTAPI_BIN")); v != "" {
		if _, err := os.Stat(v); err != nil {
			return "", fmt.Errorf("LAP_AGENTAPI_BIN %q not accessible: %w", v, err)
		}
		return v, nil
	}
	bin, err := exec.LookPath("agentapi")
	if err != nil {
		return "", fmt.Errorf("agentapi CLI not found on PATH (antigravity-sidecar must be launched as an enabled Antigravity App Sidecar; see https://antigravity.google/docs/sidecars#agentapi): %w", err)
	}
	return bin, nil
}

// ServeAntigravitySidecar runs the optional Antigravity App Sidecar bridge (`0600` UDS)
// until ctx is cancelled. Its lifecycle is bound strictly to Antigravity App (zero global OS daemon).
func ServeAntigravitySidecar(ctx context.Context) error {
	agentapiBin, err := ResolveAgentAPIBin()
	if err != nil {
		return err
	}
	sockPath := paths.AntigravityBridgeSocketPath()
	ln, err := rpc.ListenUnix(sockPath, func(reqCtx context.Context, req rpc.Request) (any, *rpc.Error) {
		switch req.Method {
		case "bridge.ping":
			return map[string]any{
				"ok":      true,
				"surface": "app",
				"pid":     os.Getpid(),
			}, nil
		case "bridge.send_message":
			var p AntigravitySidecarSendRequest
			if err := json.Unmarshal(req.Params, &p); err != nil {
				return nil, &rpc.Error{Code: errInvalidParams, Message: fmt.Sprintf("invalid params: %v", err)}
			}
			convID := strings.TrimSpace(p.ConversationID)
			if _, err := validate.ValidateSessionSelector(convID); err != nil || strings.HasPrefix(convID, "lap://") {
				return nil, &rpc.Error{Code: errInvalidParams, Message: fmt.Sprintf("invalid conversationId %q", p.ConversationID)}
			}
			msg := strings.TrimSpace(p.Message)
			if msg == "" {
				return nil, &rpc.Error{Code: errInvalidParams, Message: "message is required"}
			}
			callCtx, cancel := context.WithTimeout(reqCtx, 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(callCtx, agentapiBin, "send-message", convID, msg)
			out, runErr := cmd.CombinedOutput()
			if runErr != nil {
				detail := strings.TrimSpace(string(out))
				if detail == "" {
					detail = runErr.Error()
				}
				return nil, &rpc.Error{
					Code:    rpc.ErrCapabilityUnsupported,
					Message: fmt.Sprintf("agentapi send-message failed: %s", detail),
				}
			}
			return AntigravitySidecarSendResult{
				OK:              true,
				WakeupTriggered: true,
				Output:          strings.TrimSpace(string(out)),
			}, nil
		default:
			return nil, &rpc.Error{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)}
		}
	})
	if err != nil {
		return fmt.Errorf("listen antigravity sidecar bridge %s: %w", sockPath, err)
	}
	defer func() {
		_ = ln.Close()
		_ = os.Remove(sockPath)
	}()

	<-ctx.Done()
	return nil
}

// IsAntigravitySidecarAlive probes the local 0600 Antigravity App Sidecar bridge via `bridge.ping`.
func IsAntigravitySidecarAlive(ctx context.Context) bool {
	sockPath := paths.AntigravityBridgeSocketPath()
	if !paths.IsSocketAlive(sockPath, 60*time.Millisecond) {
		return false
	}
	pingCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	raw, err := rpc.CallUnix(pingCtx, sockPath, "bridge.ping", nil)
	if err != nil {
		return false
	}
	var resp struct {
		OK bool `json:"ok"`
	}
	return json.Unmarshal(raw, &resp) == nil && resp.OK
}

// CallAntigravitySidecarSend sends a message to an existing Antigravity App conversation via
// the user-enabled Antigravity App Sidecar (`agentapi send-message <conversationId> <message>`).
func CallAntigravitySidecarSend(ctx context.Context, conversationID, message string) error {
	sockPath := paths.AntigravityBridgeSocketPath()
	callCtx, cancel := context.WithTimeout(ctx, 18*time.Second)
	defer cancel()
	raw, err := rpc.CallUnix(callCtx, sockPath, "bridge.send_message", AntigravitySidecarSendRequest{
		ConversationID: strings.TrimSpace(conversationID),
		Message:        message,
	})
	if err != nil {
		return err
	}
	var res AntigravitySidecarSendResult
	if err := json.Unmarshal(raw, &res); err != nil {
		return fmt.Errorf("decode antigravity sidecar response: %w", err)
	}
	if !res.OK || !res.WakeupTriggered {
		return fmt.Errorf("antigravity sidecar did not confirm wakeup")
	}
	return nil
}
