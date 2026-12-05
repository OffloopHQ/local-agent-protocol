package worktree

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func initTestRepo(t *testing.T) string {
	t.Helper()
	repoDir := t.TempDir()
	runGit(t, repoDir, "init")
	runGit(t, repoDir, "config", "user.name", "LAP Test")
	runGit(t, repoDir, "config", "user.email", "test@offloop.dev")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("# test repo\n"), 0o644); err != nil {
		t.Fatalf("write README: %v", err)
	}
	runGit(t, repoDir, "add", "README.md")
	runGit(t, repoDir, "commit", "-m", "initial commit")
	return repoDir
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func TestWorktreeCleanAutoPrune(t *testing.T) {
	ctx := context.Background()
	repoDir := initTestRepo(t)
	wtRoot := filepath.Join(t.TempDir(), "worktrees")

	h, err := Create(ctx, repoDir, wtRoot, "sess/clean:01", "")
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	if h.Branch != "lap/sess-clean-01" {
		t.Fatalf("unexpected branch: %s", h.Branch)
	}
	if _, err := os.Stat(h.Path); err != nil {
		t.Fatalf("expected worktree path to exist: %v", err)
	}

	artifact, pruned, err := Finalize(ctx, h, "auto")
	if err != nil {
		t.Fatalf("Finalize failed: %v", err)
	}
	if !pruned {
		t.Fatalf("expected clean worktree to be pruned")
	}
	if artifact != nil {
		t.Fatalf("expected nil artifact when pruned, got %+v", artifact)
	}
	if _, err := os.Stat(h.Path); !os.IsNotExist(err) {
		t.Fatalf("expected worktree directory to be removed, stat err=%v", err)
	}
	branches := runGit(t, repoDir, "branch", "--list", h.Branch)
	if branches != "" {
		t.Fatalf("expected temp branch to be deleted, found: %s", branches)
	}
}

func TestWorktreeDirtyPreservation(t *testing.T) {
	ctx := context.Background()
	repoDir := initTestRepo(t)
	wtRoot := filepath.Join(t.TempDir(), "worktrees")

	h, err := Create(ctx, repoDir, wtRoot, "sess-dirty-01", "lap-test/")
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	// Modify tracked file and add untracked file.
	if err := os.WriteFile(filepath.Join(h.Path, "README.md"), []byte("# updated\n"), 0o644); err != nil {
		t.Fatalf("modify README: %v", err)
	}
	if err := os.WriteFile(filepath.Join(h.Path, "notes.txt"), []byte("untracked\n"), 0o644); err != nil {
		t.Fatalf("write notes: %v", err)
	}

	artifact, pruned, err := Finalize(ctx, h, "auto")
	if err != nil {
		t.Fatalf("Finalize failed: %v", err)
	}
	if pruned {
		t.Fatalf("expected dirty worktree to be preserved")
	}
	if artifact == nil {
		t.Fatalf("expected non-nil artifact")
	}
	if artifact.Path != h.Path || artifact.Branch != h.Branch || artifact.BaseCommit != h.BaseCommit {
		t.Fatalf("unexpected artifact metadata: %+v", artifact)
	}
	if !slices.Contains(artifact.ChangedFiles, "README.md") || !slices.Contains(artifact.ChangedFiles, "notes.txt") {
		t.Fatalf("expected README.md and notes.txt in ChangedFiles, got %v", artifact.ChangedFiles)
	}
	if !strings.Contains(artifact.DiffStat, "README.md") {
		t.Fatalf("expected DiffStat to mention README.md, got %q", artifact.DiffStat)
	}
	if _, err := os.Stat(h.Path); err != nil {
		t.Fatalf("expected preserved worktree to still exist: %v", err)
	}

	// Verify force policy still prunes a dirty worktree.
	artifact2, pruned2, err := Finalize(ctx, h, "force")
	if err != nil {
		t.Fatalf("Finalize force failed: %v", err)
	}
	if !pruned2 || artifact2 != nil {
		t.Fatalf("expected force finalize to prune, got pruned=%v artifact=%+v", pruned2, artifact2)
	}
}

func TestWorktreeCommittedAheadPreservation(t *testing.T) {
	ctx := context.Background()
	repoDir := initTestRepo(t)
	wtRoot := filepath.Join(t.TempDir(), "worktrees")

	h, err := Create(ctx, repoDir, wtRoot, "sess-committed", "")
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(h.Path, "feature.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatalf("write feature.go: %v", err)
	}
	runGit(t, h.Path, "add", "feature.go")
	runGit(t, h.Path, "commit", "-m", "add feature")

	artifact, pruned, err := Finalize(ctx, h, "auto")
	if err != nil {
		t.Fatalf("Finalize failed: %v", err)
	}
	if pruned || artifact == nil {
		t.Fatalf("expected committed worktree to be preserved, pruned=%v artifact=%+v", pruned, artifact)
	}
	if !slices.Contains(artifact.ChangedFiles, "feature.go") {
		t.Fatalf("expected feature.go in ChangedFiles, got %v", artifact.ChangedFiles)
	}
	if !strings.Contains(artifact.DiffStat, "feature.go") {
		t.Fatalf("expected feature.go in DiffStat, got %q", artifact.DiffStat)
	}
}
