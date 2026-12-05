package driver

import (
	"context"
	"os/exec"
)

// CodexDriver adapts OpenAI Codex CLI, Codex/ChatGPT Desktop (shared ~/.codex + app-server daemon), and Codex Cloud.
type CodexDriver struct{}

func (CodexDriver) ID() string { return "codex" }

func (CodexDriver) Probe(ctx context.Context) ProbeResult {
	res := ProbeResult{
		ID:           "codex",
		DisplayName:  "OpenAI Codex (CLI / Desktop / Cloud)",
		Steering:     "native_in_turn",
		OutputSchema: "native",
		Channels:     []string{"app-server proxy", "codex queue", "codex cloud"},
	}
	if bin, err := exec.LookPath("codex"); err == nil {
		res.Installed = true
		res.BinaryPath = bin
		res.Version = runVersion(ctx, bin, "--version")
	}
	if p := expandHome(".codex", "sessions"); pathExists(p) {
		res.Transcripts = append(res.Transcripts, p)
	}
	if p := expandHome(".codex", "archived_sessions"); pathExists(p) {
		res.Transcripts = append(res.Transcripts, p)
	}
	if p := expandHome(".codex", "app-server-daemon"); pathExists(p) {
		res.Channels = append(res.Channels, "app-server-daemon:present")
	}
	return res
}
