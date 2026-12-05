package driver

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// AntigravityDriver adapts Google Antigravity (App, IDE, and agy CLI) strictly via
// read-only metadata/transcript discovery and official agy CLI interfaces.
// It never reads private OAuth credentials or key files.
type AntigravityDriver struct{}

func (AntigravityDriver) ID() string { return "antigravity" }

func (AntigravityDriver) Probe(ctx context.Context) ProbeResult {
	res := ProbeResult{
		ID:           "antigravity",
		DisplayName:  "Google Antigravity (App, IDE & agy CLI)",
		Steering:     "Peer UDS + --resume",
		OutputSchema: "native (--json-schema)",
		Channels:     []string{"cli", "app", "ide"},
	}

	binFound := false
	if bin, err := exec.LookPath("agy"); err == nil {
		binFound = true
		res.BinaryPath = bin
		res.Version = runVersion(ctx, bin, "--version")
	} else if fallback := expandHome(".local", "bin", "agy"); fallback != "" && pathExists(fallback) {
		binFound = true
		res.BinaryPath = fallback
		res.Version = runVersion(ctx, fallback, "--version")
	}

	base := strings.TrimSpace(os.Getenv("LAP_ANTIGRAVITY_HOME"))
	if base == "" {
		base = expandHome(".gemini")
	}

	dirFound := false
	if base != "" {
		for _, sub := range []string{"antigravity", "antigravity-cli", "antigravity-ide"} {
			root := filepath.Join(base, sub)
			if !pathExists(root) {
				continue
			}
			dirFound = true
			dbPath := filepath.Join(root, "conversation_summaries.db")
			if pathExists(dbPath) {
				res.Transcripts = append(res.Transcripts, dbPath)
			}
			brainDir := filepath.Join(root, "brain")
			if pathExists(brainDir) {
				res.Transcripts = append(res.Transcripts, brainDir)
			}
		}
	}

	res.Installed = binFound || dirFound
	return res
}
