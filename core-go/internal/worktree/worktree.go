package worktree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Handle references an isolated git worktree created for an agent session.
type Handle struct {
	RepoDir    string `json:"repoDir"`
	Path       string `json:"path"`
	Branch     string `json:"branch"`
	BaseCommit string `json:"baseCommit"`
}

// Artifact summarizes preserved worktree state when a session leaves changes or commits behind.
type Artifact struct {
	Path         string   `json:"path"`
	Branch       string   `json:"branch"`
	BaseCommit   string   `json:"baseCommit"`
	ChangedFiles []string `json:"changedFiles"`
	DiffStat     string   `json:"diffStat"`
}

// InspectSummary reports non-destructive live worktree status (branch, dirty/commit counts, changed files).
type InspectSummary struct {
	Path         string   `json:"path"`
	Branch       string   `json:"branch"`
	BaseCommit   string   `json:"baseCommit"`
	Dirty        bool     `json:"dirty"`
	CommitsAhead int      `json:"commitsAhead"`
	ChangedFiles []string `json:"changedFiles,omitempty"`
	DiffStat     string   `json:"diffStat,omitempty"`
}

// Inspect reads the live git status of a worktree without modifying or pruning it.
func Inspect(ctx context.Context, h *Handle) (*InspectSummary, error) {
	if h == nil {
		return nil, errors.New("worktree: handle is nil")
	}
	statusOut, err := gitOutput(ctx, h.Path, "status", "--porcelain")
	if err != nil {
		return nil, fmt.Errorf("worktree: git status: %w", err)
	}
	dirty := strings.TrimSpace(statusOut) != ""

	commitsAhead := 0
	if h.BaseCommit != "" {
		if revCountOut, err := gitOutput(ctx, h.Path, "rev-list", "--count", fmt.Sprintf("%s..HEAD", h.BaseCommit)); err == nil {
			commitsAhead, _ = strconv.Atoi(strings.TrimSpace(revCountOut))
		}
	}

	fileSet := make(map[string]struct{})
	for _, f := range parsePorcelainFiles(statusOut) {
		fileSet[f] = struct{}{}
	}
	if h.BaseCommit != "" {
		if diffNamesOut, err := gitOutput(ctx, h.Path, "diff", "--name-only", h.BaseCommit); err == nil {
			for _, line := range strings.Split(diffNamesOut, "\n") {
				if f := strings.TrimSpace(line); f != "" {
					fileSet[f] = struct{}{}
				}
			}
		}
	}
	changedFiles := make([]string, 0, len(fileSet))
	for f := range fileSet {
		changedFiles = append(changedFiles, f)
	}
	sort.Strings(changedFiles)

	diffStat := ""
	if h.BaseCommit != "" {
		if out, err := gitOutput(ctx, h.Path, "diff", "--stat", h.BaseCommit); err == nil {
			diffStat = strings.TrimSpace(out)
		}
	}
	return &InspectSummary{
		Path:         h.Path,
		Branch:       h.Branch,
		BaseCommit:   h.BaseCommit,
		Dirty:        dirty,
		CommitsAhead: commitsAhead,
		ChangedFiles: changedFiles,
		DiffStat:     diffStat,
	}, nil
}

// Create provisions a new git worktree and branch for sessionID rooted under worktreeRoot.
func Create(ctx context.Context, repoDir, worktreeRoot, sessionID, branchPrefix string) (*Handle, error) {
	if repoDir == "" {
		return nil, errors.New("worktree: repoDir is required")
	}
	if worktreeRoot == "" {
		return nil, errors.New("worktree: worktreeRoot is required")
	}
	if branchPrefix == "" {
		branchPrefix = "lap/"
	}

	repoRoot, err := gitOutput(ctx, repoDir, "rev-parse", "--show-toplevel")
	if err != nil {
		return nil, fmt.Errorf("worktree: resolve repo root: %w", err)
	}
	repoRoot = strings.TrimSpace(repoRoot)

	baseCommit, err := gitOutput(ctx, repoRoot, "rev-parse", "HEAD")
	if err != nil {
		return nil, fmt.Errorf("worktree: resolve HEAD: %w", err)
	}
	baseCommit = strings.TrimSpace(baseCommit)

	sanitized := sanitizeID(sessionID)
	branch := branchPrefix + sanitized

	absRoot, err := filepath.Abs(worktreeRoot)
	if err != nil {
		return nil, fmt.Errorf("worktree: resolve worktreeRoot: %w", err)
	}
	if err := os.MkdirAll(absRoot, 0o755); err != nil {
		return nil, fmt.Errorf("worktree: mkdir %s: %w", absRoot, err)
	}
	wtPath := filepath.Join(absRoot, sanitized)

	if _, err := gitOutput(ctx, repoRoot, "worktree", "add", "-b", branch, wtPath, baseCommit); err != nil {
		return nil, fmt.Errorf("worktree: git worktree add: %w", err)
	}

	return &Handle{
		RepoDir:    repoRoot,
		Path:       wtPath,
		Branch:     branch,
		BaseCommit: baseCommit,
	}, nil
}

// Finalize either prunes or preserves a worktree according to policy ("auto", "force", or "keep").
// Under "auto" (default), clean worktrees with 0 commits ahead of BaseCommit are pruned,
// while dirty or committed worktrees are preserved and returned as an Artifact.
func Finalize(ctx context.Context, h *Handle, policy string) (*Artifact, bool, error) {
	if h == nil {
		return nil, false, errors.New("worktree: handle is nil")
	}
	if policy == "" {
		policy = "auto"
	}
	switch policy {
	case "auto", "force", "keep":
	default:
		return nil, false, fmt.Errorf("worktree: unknown finalize policy %q", policy)
	}

	statusOut, err := gitOutput(ctx, h.Path, "status", "--porcelain")
	if err != nil {
		return nil, false, fmt.Errorf("worktree: git status: %w", err)
	}
	hasUncommitted := strings.TrimSpace(statusOut) != ""

	revCountOut, err := gitOutput(ctx, h.Path, "rev-list", "--count", fmt.Sprintf("%s..HEAD", h.BaseCommit))
	if err != nil {
		return nil, false, fmt.Errorf("worktree: git rev-list: %w", err)
	}
	commitsAhead, err := strconv.Atoi(strings.TrimSpace(revCountOut))
	if err != nil {
		return nil, false, fmt.Errorf("worktree: parse rev-list count %q: %w", revCountOut, err)
	}

	shouldPrune := policy == "force" || (policy == "auto" && !hasUncommitted && commitsAhead == 0)
	if shouldPrune {
		if _, err := gitOutput(ctx, h.RepoDir, "worktree", "remove", "--force", h.Path); err != nil {
			return nil, false, fmt.Errorf("worktree: git worktree remove: %w", err)
		}
		if _, err := gitOutput(ctx, h.RepoDir, "branch", "-D", h.Branch); err != nil {
			return nil, false, fmt.Errorf("worktree: git branch -D: %w", err)
		}
		return nil, true, nil
	}

	fileSet := make(map[string]struct{})
	for _, f := range parsePorcelainFiles(statusOut) {
		fileSet[f] = struct{}{}
	}
	diffNamesOut, err := gitOutput(ctx, h.Path, "diff", "--name-only", h.BaseCommit)
	if err != nil {
		return nil, false, fmt.Errorf("worktree: git diff --name-only: %w", err)
	}
	for _, line := range strings.Split(diffNamesOut, "\n") {
		f := strings.TrimSpace(line)
		if f != "" {
			fileSet[f] = struct{}{}
		}
	}

	changedFiles := make([]string, 0, len(fileSet))
	for f := range fileSet {
		changedFiles = append(changedFiles, f)
	}
	sort.Strings(changedFiles)

	diffStatOut, err := gitOutput(ctx, h.Path, "diff", "--stat", h.BaseCommit)
	if err != nil {
		return nil, false, fmt.Errorf("worktree: git diff --stat: %w", err)
	}

	return &Artifact{
		Path:         h.Path,
		Branch:       h.Branch,
		BaseCommit:   h.BaseCommit,
		ChangedFiles: changedFiles,
		DiffStat:     strings.TrimSpace(diffStatOut),
	}, false, nil
}

func parsePorcelainFiles(out string) []string {
	var files []string
	for _, rawLine := range strings.Split(out, "\n") {
		line := strings.TrimRight(rawLine, "\r")
		if len(line) < 4 {
			continue
		}
		// Porcelain v1 format: XY <path> (or XY <old> -> <new>)
		entry := strings.TrimSpace(line[3:])
		if idx := strings.Index(entry, " -> "); idx >= 0 {
			entry = strings.TrimSpace(entry[idx+4:])
		}
		entry = strings.Trim(entry, `"`)
		if entry != "" {
			files = append(files, entry)
		}
	}
	return files
}

func sanitizeID(id string) string {
	var b strings.Builder
	for _, r := range id {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	s := strings.Trim(b.String(), "-_")
	if s == "" {
		return "session"
	}
	return s
}

func gitOutput(ctx context.Context, dir string, args ...string) (string, error) {
	fullArgs := append([]string{"-C", dir}, args...)
	cmd := exec.CommandContext(ctx, "git", fullArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = strings.TrimSpace(stdout.String())
		}
		return "", fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, msg)
	}
	return stdout.String(), nil
}
