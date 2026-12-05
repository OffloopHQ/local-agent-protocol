package paths

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// HomeDir returns the single isolated LAP namespace (~/.agents/lap or $LAP_HOME).
func HomeDir() (string, error) {
	if v := strings.TrimSpace(os.Getenv("LAP_HOME")); v != "" {
		return filepath.Clean(v), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve user home dir: %w", err)
	}
	return filepath.Join(home, ".agents", "lap"), nil
}

// RuntimeDir returns the OS runtime/temp directory for transient Peer Unix sockets (0700).
func RuntimeDir() string {
	if v := strings.TrimSpace(os.Getenv("XDG_RUNTIME_DIR")); v != "" {
		return filepath.Join(filepath.Clean(v), "lap")
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("lap-%d", os.Getuid()))
}

// StateDBPath returns the path to SQLite state.db inside HomeDir.
func StateDBPath() (string, error) {
	dir, err := HomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "state.db"), nil
}

// SocketPath returns the transient Unix Domain Socket path for a peer session.
func SocketPath(sessionID string) string {
	safe := strings.NewReplacer("/", "_", ":", "_", " ", "_").Replace(sessionID)
	return filepath.Join(RuntimeDir(), safe+".sock")
}

// SkillStubPath returns ~/.agents/skills/agents/SKILL.md (overridable via $LAP_SKILL_PATH).
func SkillStubPath() (string, error) {
	if v := strings.TrimSpace(os.Getenv("LAP_SKILL_PATH")); v != "" {
		return filepath.Clean(v), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve user home dir: %w", err)
	}
	return filepath.Join(home, ".agents", "skills", "agents", "SKILL.md"), nil
}

// EnsureDir creates a directory lazily with mode 0700.
func EnsureDir(dir string) error {
	return os.MkdirAll(dir, 0o700)
}
