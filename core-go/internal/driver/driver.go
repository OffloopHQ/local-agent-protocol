package driver

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// ProbeResult describes a detected local harness and its official LAP capabilities.
type ProbeResult struct {
	ID           string   `json:"id"`
	DisplayName  string   `json:"displayName"`
	Installed    bool     `json:"installed"`
	BinaryPath   string   `json:"binaryPath,omitempty"`
	Version      string   `json:"version,omitempty"`
	Steering     string   `json:"steering"`
	OutputSchema string   `json:"outputSchema"`
	Transcripts  []string `json:"transcripts,omitempty"`
	Channels     []string `json:"channels,omitempty"`
}

// PresenceDriver discovers local harness binaries, versions, and storage paths.
type PresenceDriver interface {
	ID() string
	Probe(ctx context.Context) ProbeResult
}

// Manifest represents a Level 1 declarative ACP driver YAML file under drivers/manifests/.
type Manifest struct {
	ID          string `yaml:"id"`
	DisplayName string `yaml:"displayName"`
	Runtime     struct {
		Base    string   `yaml:"base"`
		Command []string `yaml:"command"`
	} `yaml:"runtime"`
	Presence struct {
		DetectBinary  string `yaml:"detectBinary"`
		MCPConfigPath string `yaml:"mcpConfigPath"`
	} `yaml:"presence"`
}

func LoadManifest(path string) (*Manifest, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := yaml.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

// DefaultProbes returns live host probes for Phase 1 built-in harnesses.
func DefaultProbes(ctx context.Context) []ProbeResult {
	drivers := []PresenceDriver{
		CodexDriver{},
		ClaudeDriver{},
		OpenCodeDriver{},
		AntigravityDriver{},
		ACPDriver{id: "gemini-cli", displayName: "Gemini CLI (ACP)", binary: "gemini"},
		GrokBotDriver{},
		DeepSeekHarnessDriver{},
	}
	out := make([]ProbeResult, 0, len(drivers))
	for _, d := range drivers {
		out = append(out, d.Probe(ctx))
	}
	return out
}

func runVersion(ctx context.Context, bin string, args ...string) string {
	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	out, err := exec.CommandContext(cctx, bin, args...).CombinedOutput()
	if err != nil {
		return ""
	}
	line, _, _ := strings.Cut(strings.TrimSpace(string(out)), "\n")
	return strings.TrimSpace(line)
}

func pathExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

func expandHome(rel ...string) string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	parts := append([]string{home}, rel...)
	return filepath.Join(parts...)
}
