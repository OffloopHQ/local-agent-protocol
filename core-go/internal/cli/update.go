package cli

import (
	"fmt"
	"os"
	"runtime"
	"strings"

	"github.com/Masterminds/semver/v3"
	"github.com/creativeprojects/go-selfupdate"
	"github.com/spf13/cobra"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo"
)

const (
	releaseRepoSlug = "OffloopHQ/local-agent-protocol"
)

func newUpdateCmd() *cobra.Command {
	var checkOnly, prerelease, asJSON bool
	cmd := &cobra.Command{
		Use:   "update",
		Short: "Check for or apply signed/checksummed GitHub releases via go-selfupdate",
		RunE: func(cmd *cobra.Command, _ []string) error {
			token := strings.TrimSpace(os.Getenv("GITHUB_TOKEN"))
			if token == "" {
				token = strings.TrimSpace(os.Getenv("GH_TOKEN"))
			}
			source, err := selfupdate.NewGitHubSource(selfupdate.GitHubConfig{
				APIToken: token,
			})
			if err != nil {
				return fmt.Errorf("init github release source: %w", err)
			}
			curVer := buildinfo.Version()
			includePre := prerelease || strings.Contains(curVer, "-")
			updater, err := selfupdate.NewUpdater(selfupdate.Config{
				Source:     source,
				Validator:  &selfupdate.ChecksumValidator{UniqueFilename: "checksums.txt"},
				OS:         runtime.GOOS,
				Arch:       runtime.GOARCH,
				Prerelease: includePre,
			})
			if err != nil {
				return fmt.Errorf("init updater: %w", err)
			}

			latest, found, err := updater.DetectLatest(cmd.Context(), selfupdate.ParseSlug(releaseRepoSlug))
			if err != nil {
				return fmt.Errorf("check latest release: %w", err)
			}

			result := map[string]any{
				"currentVersion": curVer,
				"repository":     releaseRepoSlug,
				"found":          found,
				"updated":        false,
			}
			if !found {
				if wantsJSON(cmd, asJSON) {
					return printJSON(result)
				}
				newTerminalUI(os.Stdout).linef("No published release found for %s/%s.", runtime.GOOS, runtime.GOARCH)
				return nil
			}

			result["latestVersion"] = latest.Version()
			result["releaseUrl"] = latest.URL

			upToDate := false
			if curSV, err1 := semver.NewVersion(curVer); err1 == nil {
				if latSV, err2 := semver.NewVersion(latest.Version()); err2 == nil {
					upToDate = !latSV.GreaterThan(curSV)
				}
			}
			result["upToDate"] = upToDate

			if checkOnly || upToDate {
				if wantsJSON(cmd, asJSON) {
					return printJSON(result)
				}
				ui := newTerminalUI(os.Stdout)
				if upToDate {
					ui.linef("%s agents %s is already up to date", ui.style(ui.ok, "✓"), curVer)
				} else {
					ui.linef("Update available: %s -> %s (%s)", curVer, ui.style(ui.ok, latest.Version()), latest.URL)
				}
				return nil
			}

			exe, err := selfupdate.ExecutablePath()
			if err != nil {
				return fmt.Errorf("locate executable: %w", err)
			}
			if err := updater.UpdateTo(cmd.Context(), latest, exe); err != nil {
				return fmt.Errorf("apply update to %s: %w", latest.Version(), err)
			}
			refreshed := refreshInstalledIntegrations(exe, false)
			result["updated"] = true
			result["refreshedIntegrations"] = refreshed
			if wantsJSON(cmd, asJSON) {
				return printJSON(result)
			}
			ui := newTerminalUI(os.Stdout)
			ui.linef("%s Updated agents from %s to %s", ui.style(ui.ok, "✓"), curVer, latest.Version())
			return nil
		},
	}
	cmd.Flags().BoolVar(&checkOnly, "check", false, "Only check for updates without modifying the installed binary")
	cmd.Flags().BoolVar(&prerelease, "prerelease", false, "Include beta/prerelease tags when checking for updates (auto-enabled on prerelease builds)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}
