package driver

import (
	"context"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"

	lapruntime "github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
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
	if bin, source := lapruntime.ResolveClaudeBinaryDetail(); bin != "" {
		res.Installed = true
		res.BinaryPath = bin
		res.Version = runVersion(ctx, bin, "--version")
		if source != "" && source != "path" {
			res.Channels = append(res.Channels, "binary:"+source)
		}
	}

	claudeHome := strings.TrimSpace(os.Getenv("LAP_CLAUDE_HOME"))
	if claudeHome == "" {
		claudeHome = strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR"))
	}
	if claudeHome == "" {
		claudeHome = expandHome(".claude")
	}
	if claudeHome != "" {
		if p := filepath.Join(claudeHome, "projects"); pathExists(p) {
			res.Transcripts = append(res.Transcripts, p)
		}
	}

	var appSupportDirs []string
	if envDir := strings.TrimSpace(os.Getenv("LAP_CLAUDE_APP_SUPPORT")); envDir != "" {
		appSupportDirs = append(appSupportDirs, envDir)
	} else if envDir := strings.TrimSpace(os.Getenv("LAP_CLAUDE_APPSUPPORT")); envDir != "" {
		appSupportDirs = append(appSupportDirs, envDir)
	} else {
		switch goruntime.GOOS {
		case "darwin":
			appSupportDirs = append(appSupportDirs, expandHome("Library", "Application Support", "Claude"))
		case "windows":
			if appData := strings.TrimSpace(os.Getenv("APPDATA")); appData != "" {
				appSupportDirs = append(appSupportDirs, filepath.Join(appData, "Claude"))
			} else {
				appSupportDirs = append(appSupportDirs, expandHome("AppData", "Roaming", "Claude"))
			}
			appSupportDirs = append(appSupportDirs, expandHome("Library", "Application Support", "Claude"))
		default:
			appSupportDirs = append(appSupportDirs,
				expandHome(".config", "Claude"),
				expandHome("Library", "Application Support", "Claude"),
			)
		}
	}
	seenTranscript := map[string]struct{}{}
	for _, baseDir := range appSupportDirs {
		if baseDir == "" {
			continue
		}
		for _, sub := range []string{"claude-code-sessions", "local-agent-mode-sessions"} {
			if p := filepath.Join(baseDir, sub); pathExists(p) {
				if _, dup := seenTranscript[p]; !dup {
					seenTranscript[p] = struct{}{}
					res.Transcripts = append(res.Transcripts, p)
				}
			}
		}
	}

	if !res.Installed {
		hasDesktopApp := false
		if goruntime.GOOS == "darwin" && os.Getenv("LAP_CLAUDE_SKIP_APP_BUNDLE") != "1" {
			if pathExists("/Applications/Claude.app") || pathExists(expandHome("Applications", "Claude.app")) {
				hasDesktopApp = true
			}
		}
		if len(res.Transcripts) > 0 || hasDesktopApp {
			res.Installed = true
			res.Version = "desktop-app"
		}
	}
	return res
}
