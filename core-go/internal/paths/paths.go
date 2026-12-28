package paths

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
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
	if uid := os.Getuid(); uid >= 0 {
		return filepath.Join(os.TempDir(), fmt.Sprintf("lap-%d", uid))
	}
	user := strings.TrimSpace(os.Getenv("USERNAME"))
	if user == "" {
		user = strings.TrimSpace(os.Getenv("USER"))
	}
	if user == "" {
		user = "local"
	}
	user = strings.NewReplacer("/", "_", "\\", "_", ":", "_", " ", "_").Replace(user)
	return filepath.Join(os.TempDir(), "lap-"+user)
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

// AntigravityBridgeSocketPath returns the local 0600 Unix Domain Socket path for the optional
// Antigravity App sidecar bridge (`agents __internal antigravity-sidecar`).
// Isolated per explicit LAP_HOME (via a short hash suffix) so hermetic tests never collide
// with a live host sidecar while staying well under macOS sun_path length limits.
func AntigravityBridgeSocketPath() string {
	if v := strings.TrimSpace(os.Getenv("LAP_ANTIGRAVITY_BRIDGE_SOCK")); v != "" {
		return filepath.Clean(v)
	}
	if lapHome := strings.TrimSpace(os.Getenv("LAP_HOME")); lapHome != "" {
		sum := sha1.Sum([]byte(filepath.Clean(lapHome)))
		return filepath.Join(RuntimeDir(), "agy-bridge-"+hex.EncodeToString(sum[:4])+".sock")
	}
	return filepath.Join(RuntimeDir(), "agy-app-bridge.sock")
}

// MCPBrokerSocketPath returns the Unix Domain Socket path for the on-demand shared MCP broker.
// Isolated per explicit LAP_HOME (via a short hash suffix) so tests and separate homes never
// collide while staying well under macOS sun_path (104-byte) length limits.
func MCPBrokerSocketPath() (string, error) {
	if v := strings.TrimSpace(os.Getenv("LAP_MCP_BROKER_SOCK")); v != "" {
		return filepath.Clean(v), nil
	}
	if lapHome := strings.TrimSpace(os.Getenv("LAP_HOME")); lapHome != "" {
		sum := sha1.Sum([]byte(filepath.Clean(lapHome)))
		return filepath.Join(RuntimeDir(), "mcp-broker-"+hex.EncodeToString(sum[:4])+".sock"), nil
	}
	homeDir, err := HomeDir()
	if err != nil {
		return "", err
	}
	candidate := filepath.Join(homeDir, "mcp.sock")
	if len(candidate) <= 96 {
		return candidate, nil
	}
	return filepath.Join(RuntimeDir(), "mcp-broker.sock"), nil
}

// MCPBrokerSocketCandidatesForDB returns deduplicated Unix Domain Socket paths where an
// MCP broker serving dbPath may be listening. Candidates are strictly scoped to dbPath's
// directory so isolated or private databases never collide with the host's default broker.
func MCPBrokerSocketCandidatesForDB(dbPath string) []string {
	if strings.TrimSpace(dbPath) == "" || dbPath == ":memory:" {
		return nil
	}
	dir := filepath.Clean(filepath.Dir(dbPath))
	seen := make(map[string]struct{}, 3)
	var out []string
	add := func(p string) {
		p = strings.TrimSpace(p)
		if p == "" {
			return
		}
		p = filepath.Clean(p)
		if _, ok := seen[p]; ok {
			return
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}

	if envSock := strings.TrimSpace(os.Getenv("LAP_MCP_BROKER_SOCK")); envSock != "" {
		if activeDB, err := StateDBPath(); err == nil && filepath.Clean(activeDB) == filepath.Clean(dbPath) {
			add(envSock)
		}
	}

	sum := sha1.Sum([]byte(dir))
	add(filepath.Join(RuntimeDir(), "mcp-broker-"+hex.EncodeToString(sum[:4])+".sock"))

	direct := filepath.Join(dir, "mcp.sock")
	if len(direct) <= 96 {
		add(direct)
	} else if home, err := os.UserHomeDir(); err == nil && dir == filepath.Clean(filepath.Join(home, ".agents", "lap")) {
		add(filepath.Join(RuntimeDir(), "mcp-broker.sock"))
	}
	return out
}

// IsSocketAlive reports whether a local Unix Domain Socket accepts connections within timeout.
func IsSocketAlive(sockPath string, timeout time.Duration) bool {
	if strings.TrimSpace(sockPath) == "" {
		return false
	}
	if timeout <= 0 {
		timeout = 80 * time.Millisecond
	}
	conn, err := net.DialTimeout("unix", sockPath, timeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}
