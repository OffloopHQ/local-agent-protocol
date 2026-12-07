package driver

import (
	"context"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
)

// ClaudeDriver adapts Claude Code CLI and Claude Desktop App (Code Tab + Cowork) strictly via official interfaces.
// It never reads private credential .key files under ~/.claude/daemon/ or ~/.claude/sessions/.
type ClaudeDriver struct{}

func (ClaudeDriver) ID() string { return "claude-code" }

func (ClaudeDriver) Probe(ctx context.Context) ProbeResult {
	res := ProbeResult{
		ID:           "claude-code",
		DisplayName:  "Claude Code (CLI / Desktop Code Tab & Cowork)",
		Steering:     "queue_next",
		OutputSchema: "native",
		Channels:     []string{"claude agents --json", "stream-json", "hooks", "mcp-channels", "--desktop --resume"},
	}
	if bin := runtime.ResolveClaudeBinary(); bin != "" {
		res.Installed = true
		res.BinaryPath = bin
		res.Version = runVersion(ctx, bin, "--version")
	}
	for _, rel := range [][]string{
		{".claude", "projects"},
		{"Library", "Application Support", "Claude", "claude-code-sessions"},
		{"Library", "Application Support", "Claude", "local-agent-mode-sessions"},
	} {
		if p := expandHome(rel...); pathExists(p) {
			res.Transcripts = append(res.Transcripts, p)
		}
	}
	return res
}
