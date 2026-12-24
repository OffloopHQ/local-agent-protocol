package driver

import (
	"context"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"

	lapruntime "github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
)

// DeepSeekHarnessDriver detects DeepSeek Harness (`dsh` CLI, Desktop app, and `~/.dsh` session store).
// Security invariant: strictly inspects binary presence and allowlisted session/projection directories;
// NEVER reads `~/.dsh/.credentials.yaml`, `~/.dsh/.env*`, `~/.config/deepseek/api_key`, or Cookies.
type DeepSeekHarnessDriver struct{}

func (DeepSeekHarnessDriver) ID() string { return "deepseek-harness" }

func deepSeekHarnessHomeDir() string {
	if v := strings.TrimSpace(os.Getenv("LAP_DSH_HOME")); v != "" {
		return filepath.Clean(v)
	}
	if v := strings.TrimSpace(os.Getenv("DSH_HOME")); v != "" {
		return filepath.Clean(v)
	}
	if strings.TrimSpace(os.Getenv("LAP_HOME")) != "" {
		return ""
	}
	return expandHome(".dsh")
}

func (DeepSeekHarnessDriver) Probe(ctx context.Context) ProbeResult {
	res := ProbeResult{
		ID:           "deepseek-harness",
		DisplayName:  "DeepSeek Harness (dsh CLI / Desktop / ACP)",
		Steering:     "queue_next",
		OutputSchema: "prompt_enforced",
		Channels:     []string{"dsh --profile headless --json", "dsh --profile acp"},
	}

	if bin, source := lapruntime.ResolveDeepSeekHarnessBinaryDetail(); bin != "" {
		res.Installed = true
		res.BinaryPath = bin
		res.Version = runVersion(ctx, bin, "--version")
		if source != "" && source != "path" {
			res.Channels = append(res.Channels, "binary:"+source)
		}
	}

	if dshHome := deepSeekHarnessHomeDir(); dshHome != "" {
		if p := filepath.Join(dshHome, "sessions"); pathExists(p) {
			res.Installed = true
			res.Transcripts = append(res.Transcripts, p)
		}
		if p := filepath.Join(dshHome, "storages", "session_projcache", "sessions"); pathExists(p) {
			res.Transcripts = append(res.Transcripts, p)
		}
		if pathExists(filepath.Join(dshHome, "profiles", "desktop")) {
			res.Channels = append(res.Channels, "desktop-profile:present")
		}
	}

	if goruntime.GOOS == "darwin" && os.Getenv("LAP_DSH_SKIP_APP_BUNDLE") != "1" && strings.TrimSpace(os.Getenv("LAP_HOME")) == "" {
		for _, candidate := range []string{
			"/Applications/DeepSeek Harness.app",
			expandHome("Applications", "DeepSeek Harness.app"),
		} {
			if candidate != "" && pathExists(candidate) {
				res.Installed = true
				res.Channels = append(res.Channels, "desktop-app:present")
				break
			}
		}
	}

	if res.Installed && res.Version == "" {
		res.Version = "data-only"
	}
	return res
}
