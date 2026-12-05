package paths

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestHomeAndSkillOverrides(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("LAP_HOME", filepath.Join(tmp, "custom-lap"))
	t.Setenv("LAP_SKILL_PATH", filepath.Join(tmp, "skills", "SKILL.md"))

	home, err := HomeDir()
	if err != nil {
		t.Fatalf("HomeDir: %v", err)
	}
	if home != filepath.Join(tmp, "custom-lap") {
		t.Fatalf("unexpected HomeDir: %s", home)
	}

	db, err := StateDBPath()
	if err != nil {
		t.Fatalf("StateDBPath: %v", err)
	}
	if db != filepath.Join(tmp, "custom-lap", "state.db") {
		t.Fatalf("unexpected StateDBPath: %s", db)
	}

	skill, err := SkillStubPath()
	if err != nil {
		t.Fatalf("SkillStubPath: %v", err)
	}
	if skill != filepath.Join(tmp, "skills", "SKILL.md") {
		t.Fatalf("unexpected SkillStubPath: %s", skill)
	}
}

func TestSocketPathSanitization(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "/tmp/xdg-test")
	sock := SocketPath("lap://codex/thr_1")
	if !strings.HasPrefix(sock, "/tmp/xdg-test/lap/") || !strings.HasSuffix(sock, ".sock") {
		t.Fatalf("unexpected socket path: %s", sock)
	}
	if strings.Contains(filepath.Base(sock), "/") {
		t.Fatalf("socket filename must not contain slashes: %s", sock)
	}
}
