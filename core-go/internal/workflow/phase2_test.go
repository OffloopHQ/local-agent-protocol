package workflow

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/worktree"
)

type statefulMockExecutor struct {
	calls          []StepRequest
	finalizedURIs  []string
	createdDir     string
	passOnAttempt  int
	attemptCounter int
}

func (e *statefulMockExecutor) RunStep(_ context.Context, req StepRequest) (*StepResult, error) {
	e.calls = append(e.calls, req)
	e.attemptCounter++
	uri := req.SessionURI
	if uri == "" {
		uri = "lap://mock/stateful-1"
	}
	dir := req.Cwd
	if dir == "" {
		dir = e.createdDir
	}
	if e.attemptCounter >= e.passOnAttempt {
		_ = os.WriteFile(filepath.Join(dir, "ok.flag"), []byte("1"), 0o644)
	}
	return &StepResult{
		SessionURI:   uri,
		Output:       "attempt-done",
		WorkspaceDir: dir,
	}, nil
}

func (e *statefulMockExecutor) FinalizeStep(_ context.Context, sessionURI string) (*worktree.Artifact, error) {
	e.finalizedURIs = append(e.finalizedURIs, sessionURI)
	return &worktree.Artifact{Branch: "lap/step-reused"}, nil
}

func TestGateRetryPreservesSameSessionAndWorktree(t *testing.T) {
	dir := t.TempDir()
	exec := &statefulMockExecutor{
		createdDir:    dir,
		passOnAttempt: 2,
	}
	res, err := ExecuteWithControls(context.Background(), exec, StepRequest{
		Driver:        "mock",
		Cwd:           dir,
		Prompt:        "fix tests",
		WorkspaceMode: "git_worktree",
		Gate:          &GateSpec{Command: "test -f ok.flag", MaxRetries: 2},
	})
	if err != nil {
		t.Fatalf("ExecuteWithControls: %v", err)
	}
	if len(exec.calls) != 2 {
		t.Fatalf("expected 2 attempts, got %d", len(exec.calls))
	}
	if !exec.calls[0].KeepAlive || exec.calls[0].SessionURI != "" {
		t.Fatalf("first call should set KeepAlive=true and empty SessionURI, got %+v", exec.calls[0])
	}
	if exec.calls[1].SessionURI != "lap://mock/stateful-1" || exec.calls[1].WorkspaceMode != "shared" {
		t.Fatalf("retry must reuse same SessionURI and existing worktree, got %+v", exec.calls[1])
	}
	if len(exec.finalizedURIs) != 1 || exec.finalizedURIs[0] != "lap://mock/stateful-1" {
		t.Fatalf("expected FinalizeStep called once, got %v", exec.finalizedURIs)
	}
	if res.WorktreeArtifact == nil || res.WorktreeArtifact.Branch != "lap/step-reused" {
		t.Fatalf("expected finalized WorktreeArtifact attached, got %+v", res.WorktreeArtifact)
	}
}
