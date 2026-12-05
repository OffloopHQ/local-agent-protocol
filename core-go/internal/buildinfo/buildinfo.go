package buildinfo

import (
	"fmt"
	"runtime/debug"
	"strings"
)

// Stamped at link time by GoReleaser / Makefile (-ldflags "-X ...").
var (
	version = "0.1.0-dev"
	commit  = "dev"
	date    = "unknown"
)

// Version returns the semantic version string.
func Version() string {
	if v := strings.TrimSpace(version); v != "" && v != "0.1.0-dev" {
		return v
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		mv := strings.TrimSpace(bi.Main.Version)
		if mv != "" && mv != "(devel)" && !strings.HasPrefix(mv, "v0.0.0-") && !strings.HasPrefix(mv, "0.0.0-") {
			return strings.TrimPrefix(mv, "v")
		}
	}
	return version
}

// Commit returns the short VCS commit hash.
func Commit() string {
	if c := strings.TrimSpace(commit); c != "" && c != "dev" {
		return c
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "vcs.revision" && len(s.Value) >= 7 {
				return s.Value[:7]
			}
		}
	}
	return commit
}

// Date returns the build timestamp.
func Date() string {
	if d := strings.TrimSpace(date); d != "" && d != "unknown" {
		return d
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "vcs.time" && s.Value != "" {
				return s.Value
			}
		}
	}
	return date
}

// Summary returns a single-line human build summary.
func Summary(protocolVersion string) string {
	return fmt.Sprintf("%s (LAP v%s, commit %s, built %s)", Version(), protocolVersion, Commit(), Date())
}
