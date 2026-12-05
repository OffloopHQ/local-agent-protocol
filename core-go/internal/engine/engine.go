package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/workflow"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/worktree"
)

// WorktreeMeta is stored inside session.capabilities_json so `agents stop` can finalize worktrees cleanly.
type WorktreeMeta struct {
	RepoDir    string `json:"repoDir"`
	Path       string `json:"path"`
	Branch     string `json:"branch"`
	BaseCommit string `json:"baseCommit"`
}

// StepExecutor adapts runtime.Manager + worktree into workflow.Executor.
type StepExecutor struct {
	Store   *store.Store
	Manager *runtime.Manager
}

func (e *StepExecutor) RunStep(ctx context.Context, req workflow.StepRequest) (*workflow.StepResult, error) {
	cwd := req.Cwd
	if cwd == "" {
		var err error
		cwd, err = os.Getwd()
		if err != nil {
			cwd = "."
		}
	}

	var wtHandle *worktree.Handle
	if req.WorkspaceMode == "git_worktree" || req.WorkspaceMode == "worktree" {
		home, err := paths.HomeDir()
		if err != nil {
			return nil, err
		}
		wtRoot := filepath.Join(home, "worktrees")
		wtID := fmt.Sprintf("step-%d", os.Getpid())
		if req.Role != "" {
			wtID = req.Role + "-" + wtID
		}
		h, err := worktree.Create(ctx, cwd, wtRoot, wtID, "lap/")
		if err != nil {
			return nil, fmt.Errorf("create worktree: %w", err)
		}
		wtHandle = h
		cwd = h.Path
	}

	spawnRes, err := e.Manager.StartHostedSession(ctx, runtime.SpawnRequest{
		Driver:       req.Driver,
		Role:         req.Role,
		Cwd:          cwd,
		Prompt:       req.Prompt,
		OutputSchema: req.OutputSchema,
	})
	if err != nil {
		if wtHandle != nil {
			_, _, _ = worktree.Finalize(ctx, wtHandle, "auto")
		}
		return nil, err
	}

	_ = e.Manager.Stop(ctx, spawnRes.SessionURI)

	var wtArtifact *worktree.Artifact
	if wtHandle != nil {
		art, _, fErr := worktree.Finalize(ctx, wtHandle, "auto")
		if fErr != nil {
			return nil, fmt.Errorf("finalize worktree: %w", fErr)
		}
		wtArtifact = art
	}

	return &workflow.StepResult{
		SessionURI:       spawnRes.SessionURI,
		Output:           spawnRes.Output,
		StructuredOutput: spawnRes.StructuredOutput,
		WorkspaceDir:     cwd,
		WorktreeArtifact: wtArtifact,
	}, nil
}

// AttachWorktreeMeta persists worktree metadata inside the session's capabilities_json.
func AttachWorktreeMeta(ctx context.Context, st *store.Store, sessionURI string, h *worktree.Handle) error {
	sess, err := st.GetSession(ctx, sessionURI)
	if err != nil {
		return err
	}
	caps := map[string]any{}
	if sess.CapabilitiesJSON != "" {
		_ = json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps)
	}
	caps["worktree"] = WorktreeMeta{
		RepoDir:    h.RepoDir,
		Path:       h.Path,
		Branch:     h.Branch,
		BaseCommit: h.BaseCommit,
	}
	b, err := json.Marshal(caps)
	if err != nil {
		return err
	}
	sess.CapabilitiesJSON = string(b)
	return st.UpsertSession(ctx, sess)
}

// ExtractWorktreeMeta reads optional worktree metadata from a session's capabilities_json.
func ExtractWorktreeMeta(sess *store.Session) *worktree.Handle {
	if sess == nil || strings.TrimSpace(sess.CapabilitiesJSON) == "" {
		return nil
	}
	var caps struct {
		Worktree *WorktreeMeta `json:"worktree"`
	}
	if err := json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps); err != nil || caps.Worktree == nil {
		return nil
	}
	if caps.Worktree.Path == "" || caps.Worktree.RepoDir == "" {
		return nil
	}
	return &worktree.Handle{
		RepoDir:    caps.Worktree.RepoDir,
		Path:       caps.Worktree.Path,
		Branch:     caps.Worktree.Branch,
		BaseCommit: caps.Worktree.BaseCommit,
	}
}

// ParseGateArg parses either a JSON GateSpec string or a plain shell command string.
func ParseGateArg(raw string) (*workflow.GateSpec, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	if strings.HasPrefix(raw, "{") {
		var g workflow.GateSpec
		if err := json.Unmarshal([]byte(raw), &g); err != nil {
			return nil, fmt.Errorf("parse --gate json: %w", err)
		}
		return &g, nil
	}
	return &workflow.GateSpec{Command: raw, MaxRetries: 2}, nil
}

// ParseSchemaArg parses a JSON schema string into map[string]any.
func ParseSchemaArg(raw string) (map[string]any, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, fmt.Errorf("parse schema json: %w", err)
	}
	return out, nil
}
