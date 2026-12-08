package driver

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// GrokBotDriver detects the Grok Bot desktop app (observed-only client replica + local-exec-daemon).
// Security invariant: strictly reads non-secret status metadata and allowlisted client persistence dirs;
// NEVER reads sand-secrets.json, local-exec-daemon-credential.json, Cookies, or any credential files.
type GrokBotDriver struct{}

func (GrokBotDriver) ID() string { return "grok-bot" }

func grokBotAppSupportDir() string {
	if v := strings.TrimSpace(os.Getenv("LAP_GROKBOT_APP_SUPPORT")); v != "" {
		return filepath.Clean(v)
	}
	if strings.TrimSpace(os.Getenv("LAP_HOME")) != "" {
		return ""
	}
	switch goruntime.GOOS {
	case "darwin":
		return expandHome("Library", "Application Support", "Grok Bot")
	case "windows":
		if appData := strings.TrimSpace(os.Getenv("APPDATA")); appData != "" {
			return filepath.Join(appData, "Grok Bot")
		}
		return expandHome("AppData", "Roaming", "Grok Bot")
	default:
		return expandHome(".config", "Grok Bot")
	}
}

func grokBotHomeDir() string {
	if v := strings.TrimSpace(os.Getenv("LAP_GROKBOT_HOME")); v != "" {
		return filepath.Clean(v)
	}
	if strings.TrimSpace(os.Getenv("LAP_HOME")) != "" {
		return ""
	}
	return expandHome(".grokbot")
}

func (GrokBotDriver) Probe(_ context.Context) ProbeResult {
	res := ProbeResult{
		ID:           "grok-bot",
		DisplayName:  "Grok Bot (Desktop App — Observed)",
		Steering:     "none",
		OutputSchema: "none",
		Channels:     []string{"client-replica", "local-exec-cli"},
	}

	appSupport := grokBotAppSupportDir()
	grokHome := grokBotHomeDir()

	if appSupport != "" {
		statusPath := filepath.Join(appSupport, "desktop-status.json")
		if data, err := os.ReadFile(statusPath); err == nil && len(data) > 0 {
			var st struct {
				PID        int    `json:"pid"`
				AppVersion string `json:"appVersion"`
				SignedIn   bool   `json:"signedIn"`
			}
			if json.Unmarshal(data, &st) == nil {
				res.Installed = true
				if v := strings.TrimSpace(st.AppVersion); v != "" {
					res.Version = v
				}
				if st.PID > 0 && store.IsPIDAlive(st.PID) {
					res.Channels = append(res.Channels, "desktop-app:running")
				}
			}
		}
		if p := filepath.Join(appSupport, "sand-client-persistence"); pathExists(p) {
			res.Installed = true
			res.Transcripts = append(res.Transcripts, p)
		}
	}

	if grokHome != "" {
		daemonPath := filepath.Join(grokHome, "local-exec-daemon.json")
		if data, err := os.ReadFile(daemonPath); err == nil && len(data) > 0 {
			res.Installed = true
			var dm struct {
				PID int `json:"pid"`
			}
			if json.Unmarshal(data, &dm) == nil && dm.PID > 0 && store.IsPIDAlive(dm.PID) {
				res.Channels = append(res.Channels, "local-exec-daemon:running")
			} else {
				res.Channels = append(res.Channels, "local-exec-daemon:present")
			}
		}
	}

	if goruntime.GOOS == "darwin" && os.Getenv("LAP_GROKBOT_SKIP_APP_BUNDLE") != "1" {
		for _, candidate := range []string{
			"/Applications/Grok Bot.app",
			expandHome("Applications", "Grok Bot.app"),
		} {
			if candidate != "" && pathExists(candidate) {
				res.Installed = true
				if res.BinaryPath == "" {
					res.BinaryPath = candidate
				}
				break
			}
		}
	}

	if res.Installed && res.Version == "" {
		res.Version = "desktop-app"
	}
	return res
}
