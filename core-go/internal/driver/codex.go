package driver

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	lapruntime "github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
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
	if bin, source := lapruntime.ResolveCodexBinaryDetail(); bin != "" {
		res.Installed = true
		res.BinaryPath = bin
		res.Version = runVersion(ctx, bin, "--version")
		if source != "" && source != "path" {
			res.Channels = append(res.Channels, "binary:"+source)
		}
	}
	codexHome := strings.TrimSpace(os.Getenv("CODEX_HOME"))
	if codexHome == "" {
		codexHome = expandHome(".codex")
	}
	if codexHome != "" {
		if p := filepath.Join(codexHome, "sessions"); pathExists(p) {
			res.Transcripts = append(res.Transcripts, p)
		}
		if p := filepath.Join(codexHome, "archived_sessions"); pathExists(p) {
			res.Transcripts = append(res.Transcripts, p)
		}
		hasDaemon := pathExists(filepath.Join(codexHome, "app-server-daemon"))
		if hasDaemon {
			res.Channels = append(res.Channels, "app-server-daemon:present")
		}
		stateDBs, _ := filepath.Glob(filepath.Join(codexHome, "state_*.sqlite"))
		if !res.Installed && (len(res.Transcripts) > 0 || hasDaemon || len(stateDBs) > 0) {
			res.Installed = true
			res.Version = "desktop-data-only"
		}
	}
	return res
}
