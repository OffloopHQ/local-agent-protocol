package workflow

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type mockExecutor struct {
	fn func(ctx context.Context, req StepRequest) (*StepResult, error)
}

func (m *mockExecutor) RunStep(ctx context.Context, req StepRequest) (*StepResult, error) {
	return m.fn(ctx, req)
}

func TestValidateJSONSchema(t *testing.T) {
	schema := map[string]any{
		"type":     "object",
		"required": []any{"status", "score", "tags"},
		"properties": map[string]any{
			"status": map[string]any{
				"type": "string",
				"enum": []any{"pass", "fail"},
			},
			"score": map[string]any{
				"type": "integer",
			},
			"ratio": map[string]any{
				"type": "number",
			},
			"ok": map[string]any{
				"type": "boolean",
			},
			"tags": map[string]any{
				"type":  "array",
				"items": map[string]any{"type": "string"},
			},
		},
	}

	raw := "```json\n{\"status\":\"pass\",\"score\":42,\"ratio\":0.95,\"ok\":true,\"tags\":[\"a\",\"b\"]}\n```"
	parsed, err := ExtractAndValidateJSON(raw, schema)
	if err != nil {
		t.Fatalf("expected valid JSON, got error: %v", err)
	}
	obj, ok := parsed.(map[string]any)
	if !ok || obj["status"] != "pass" {
		t.Fatalf("unexpected parsed result: %#v", parsed)
	}

	// Missing required property
	if _, err := ExtractAndValidateJSON(`{"status":"pass","score":1}`, schema); err == nil {
		t.Fatalf("expected error for missing required property")
	}

	// Non-integer for integer type
	if _, err := ExtractAndValidateJSON(`{"status":"pass","score":1.5,"tags":[]}`, schema); err == nil {
		t.Fatalf("expected error for float where integer is required")
	}

	// Enum violation
	if _, err := ExtractAndValidateJSON(`{"status":"unknown","score":1,"tags":[]}`, schema); err == nil {
		t.Fatalf("expected error for enum violation")
	}

	// Array item type mismatch
	if _, err := ExtractAndValidateJSON(`{"status":"pass","score":1,"tags":[123]}`, schema); err == nil {
		t.Fatalf("expected error for array item type mismatch")
	}
}

func TestExecuteWithControls_SchemaRetryAndFailure(t *testing.T) {
	ctx := context.Background()
	schema := map[string]any{
		"type":     "object",
		"required": []any{"answer"},
		"properties": map[string]any{
			"answer": map[string]any{"type": "string"},
		},
	}

	// Case 1: invalid first turn, valid retry turn.
	var calls int
	exec := &mockExecutor{
		fn: func(_ context.Context, req StepRequest) (*StepResult, error) {
			calls++
			if calls == 1 {
				return &StepResult{Output: "not json at all"}, nil
			}
			if !strings.Contains(req.Prompt, "Schema Validation Retry") {
				t.Fatalf("expected retry feedback in prompt, got %q", req.Prompt)
			}
			return &StepResult{Output: `{"answer":"fixed"}`}, nil
		},
	}

	res, err := ExecuteWithControls(ctx, exec, StepRequest{
		Driver:       "codex",
		Prompt:       "give json",
		OutputSchema: schema,
	})
	if err != nil {
		t.Fatalf("expected schema retry to succeed, got %v", err)
	}
	if calls != 2 {
		t.Fatalf("expected 2 calls, got %d", calls)
	}
	obj, ok := res.StructuredOutput.(map[string]any)
	if !ok || obj["answer"] != "fixed" {
		t.Fatalf("unexpected structured output: %#v", res.StructuredOutput)
	}

	// Case 2: fails both turns -> SchemaValidationError (-32008).
	alwaysBad := &mockExecutor{
		fn: func(_ context.Context, _ StepRequest) (*StepResult, error) {
			return &StepResult{Output: `{"wrong":123}`}, nil
		},
	}
	_, err = ExecuteWithControls(ctx, alwaysBad, StepRequest{
		Driver:       "codex",
		Prompt:       "give json",
		OutputSchema: schema,
	})
	var schemaErr *SchemaValidationError
	if !errors.As(err, &schemaErr) {
		t.Fatalf("expected SchemaValidationError, got %T: %v", err, err)
	}
	if schemaErr.RPCCode() != -32008 {
		t.Fatalf("expected code -32008, got %d", schemaErr.RPCCode())
	}
}

func TestExecuteWithControls_GateRepairAndExhaustion(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	marker := filepath.Join(tmpDir, "repaired.flag")

	// Case 1: Gate blocks first turn via JSON decision, agent creates marker on repair turn, gate allows.
	var attempts int
	exec := &mockExecutor{
		fn: func(_ context.Context, req StepRequest) (*StepResult, error) {
			attempts++
			if attempts == 2 {
				if !strings.Contains(req.Prompt, "missing repaired.flag") {
					t.Fatalf("expected gate block reason in repair prompt, got %q", req.Prompt)
				}
				if err := os.WriteFile(marker, []byte("ok"), 0o644); err != nil {
					return nil, err
				}
			}
			return &StepResult{
				Output:       fmt.Sprintf("attempt-%d", attempts),
				WorkspaceDir: tmpDir,
			}, nil
		},
	}

	gateCmd := fmt.Sprintf(`if [ -f %q ]; then echo '{"decision":"allow"}'; else echo '{"decision":"block","reason":"missing repaired.flag"}'; fi`, marker)
	res, err := ExecuteWithControls(ctx, exec, StepRequest{
		Driver: "claude-code",
		Cwd:    tmpDir,
		Prompt: "implement feature",
		Gate: &GateSpec{
			Command:    gateCmd,
			MaxRetries: 2,
			TimeoutSec: 10,
		},
	})
	if err != nil {
		t.Fatalf("expected gate repair to succeed, got %v", err)
	}
	if attempts != 2 || res.Output != "attempt-2" {
		t.Fatalf("expected 2 attempts and attempt-2 output, got attempts=%d output=%q", attempts, res.Output)
	}

	// Case 2: Gate always blocks -> GateBlockedError (-32007).
	var blockedCalls int
	alwaysBlockExec := &mockExecutor{
		fn: func(_ context.Context, _ StepRequest) (*StepResult, error) {
			blockedCalls++
			return &StepResult{Output: "still broken", WorkspaceDir: tmpDir}, nil
		},
	}
	_, err = ExecuteWithControls(ctx, alwaysBlockExec, StepRequest{
		Driver: "claude-code",
		Cwd:    tmpDir,
		Prompt: "fix tests",
		Gate: &GateSpec{
			Command:    `echo "unit test failed" >&2; exit 1`,
			MaxRetries: 1,
		},
	})
	var gateErr *GateBlockedError
	if !errors.As(err, &gateErr) {
		t.Fatalf("expected GateBlockedError, got %T: %v", err, err)
	}
	if gateErr.RPCCode() != -32007 {
		t.Fatalf("expected code -32007, got %d", gateErr.RPCCode())
	}
	if gateErr.Attempts != 2 || blockedCalls != 2 {
		t.Fatalf("expected 2 total attempts (1 initial + 1 repair), got gateErr.Attempts=%d calls=%d", gateErr.Attempts, blockedCalls)
	}
	if !strings.Contains(gateErr.Reason, "unit test failed") {
		t.Fatalf("expected stderr reason, got %q", gateErr.Reason)
	}
}

func TestRunFanout_InlineCSVAndPolicies(t *testing.T) {
	ctx := context.Background()

	// 1. Inline JSON items with concurrency bound and order preservation.
	var active, maxActive atomic.Int32
	exec := &mockExecutor{
		fn: func(_ context.Context, req StepRequest) (*StepResult, error) {
			cur := active.Add(1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			active.Add(-1)
			return &StepResult{Output: "done:" + req.Prompt}, nil
		},
	}

	items := []map[string]any{
		{"id": "a", "name": "alpha"},
		{"id": "b", "name": "beta"},
		{"id": "c", "name": "gamma"},
		{"id": "d", "name": "delta"},
		{"id": "e", "name": "epsilon"},
	}
	res, err := RunFanout(ctx, exec, FanoutSpec{
		Items:          items,
		PromptTemplate: "process {name}",
		MaxConcurrency: 2,
	})
	if err != nil {
		t.Fatalf("RunFanout inline failed: %v", err)
	}
	if res.Total != 5 || res.Succeeded != 5 || res.Failed != 0 {
		t.Fatalf("unexpected counts: %+v", res)
	}
	if maxActive.Load() > 2 {
		t.Fatalf("concurrency bound exceeded: maxActive=%d", maxActive.Load())
	}
	for i, item := range items {
		if res.Results[i].ID != item["id"] || res.Results[i].Output != "done:process "+item["name"].(string) {
			t.Fatalf("order or output mismatch at %d: %+v", i, res.Results[i])
		}
	}

	// 2. CSV file input with partial_ok.
	csvPath := filepath.Join(t.TempDir(), "tasks.csv")
	csvData := "task_id,target\nt1,ok-one\nt2,boom\nt3,ok-three\n"
	if err := os.WriteFile(csvPath, []byte(csvData), 0o644); err != nil {
		t.Fatalf("write csv: %v", err)
	}

	csvExec := &mockExecutor{
		fn: func(_ context.Context, req StepRequest) (*StepResult, error) {
			if strings.Contains(req.Prompt, "boom") {
				return nil, errors.New("intentional failure")
			}
			return &StepResult{Output: req.Prompt}, nil
		},
	}

	partialRes, err := RunFanout(ctx, csvExec, FanoutSpec{
		CSVPath:        csvPath,
		IDColumn:       "task_id",
		PromptTemplate: "run {target}",
		FailurePolicy:  "partial_ok",
		MaxConcurrency: 2,
	})
	if err != nil {
		t.Fatalf("partial_ok should not return error, got %v", err)
	}
	if partialRes.Total != 3 || partialRes.Succeeded != 2 || partialRes.Failed != 1 {
		t.Fatalf("unexpected partial_ok counts: %+v", partialRes)
	}
	if partialRes.Results[1].ID != "t2" || partialRes.Results[1].Error == "" {
		t.Fatalf("expected t2 failure recorded, got %+v", partialRes.Results[1])
	}

	// 3. fail_fast cancels remaining items and returns an error.
	var started atomic.Int32
	failFastExec := &mockExecutor{
		fn: func(ctx context.Context, req StepRequest) (*StepResult, error) {
			started.Add(1)
			if strings.Contains(req.Prompt, "boom") {
				return nil, errors.New("fatal boom")
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(150 * time.Millisecond):
				return &StepResult{Output: req.Prompt}, nil
			}
		},
	}

	ffRes, err := RunFanout(ctx, failFastExec, FanoutSpec{
		Items: []map[string]any{
			{"id": "1", "val": "boom"},
			{"id": "2", "val": "slow-1"},
			{"id": "3", "val": "slow-2"},
			{"id": "4", "val": "slow-3"},
		},
		PromptTemplate: "{val}",
		FailurePolicy:  "fail_fast",
		MaxConcurrency: 2,
	})
	if err == nil {
		t.Fatalf("expected fail_fast to return an error")
	}
	if ffRes == nil || ffRes.Failed == 0 {
		t.Fatalf("expected failed count > 0 in fail_fast result: %+v", ffRes)
	}
}

func TestRunYAML_TopologicalParallelDAGAndRunFile(t *testing.T) {
	ctx := context.Background()

	yamlDoc := `
name: review-pipeline
steps:
  - id: plan
    driver: codex
    prompt: "Plan for ${args.repo}"
  - id: audit-a
    dependsOn: [plan]
    driver: claude-code
    prompt: "Audit A using ${steps.plan.output}"
  - id: audit-b
    dependsOn: [plan]
    driver: codex
    prompt: "Audit B using ${steps.plan.output}"
  - id: synthesize
    dependsOn: [audit-a, audit-b]
    driver: claude-code
    prompt: "Combine ${steps.audit-a.output} + ${steps.audit-b.output}"
`

	var (
		mu             sync.Mutex
		parallelActive int
		maxParallel    int
	)
	exec := &mockExecutor{
		fn: func(_ context.Context, req StepRequest) (*StepResult, error) {
			if strings.HasPrefix(req.Prompt, "Audit ") {
				mu.Lock()
				parallelActive++
				if parallelActive > maxParallel {
					maxParallel = parallelActive
				}
				mu.Unlock()
				time.Sleep(40 * time.Millisecond)
				mu.Lock()
				parallelActive--
				mu.Unlock()
			}
			return &StepResult{Output: "[" + req.Prompt + "]"}, nil
		},
	}

	yamlPath := filepath.Join(t.TempDir(), "workflow.yaml")
	if err := os.WriteFile(yamlPath, []byte(yamlDoc), 0o644); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	rawRes, err := RunFile(ctx, exec, yamlPath, map[string]any{"repo": "lap"}, "agents")
	if err != nil {
		t.Fatalf("RunFile yaml failed: %v", err)
	}
	dagRes, ok := rawRes.(*DAGResult)
	if !ok {
		t.Fatalf("expected *DAGResult, got %T", rawRes)
	}
	if dagRes.Name != "review-pipeline" {
		t.Fatalf("unexpected workflow name: %q", dagRes.Name)
	}
	if maxParallel < 2 {
		t.Fatalf("expected audit-a and audit-b to execute in parallel wave, maxParallel=%d", maxParallel)
	}
	synth := dagRes.Steps["synthesize"].Output
	if !strings.Contains(synth, "Audit A using [Plan for lap]") || !strings.Contains(synth, "Audit B using [Plan for lap]") {
		t.Fatalf("unexpected synthesized output: %q", synth)
	}

	// Cycle detection
	cyclicYAML := `
name: cycle
steps:
  - id: a
    dependsOn: [b]
    prompt: "a"
  - id: b
    dependsOn: [a]
    prompt: "b"
`
	if _, err := RunYAML(ctx, exec, []byte(cyclicYAML), nil); err == nil {
		t.Fatalf("expected error on cyclic DAG")
	}

	// Python script dispatch via RunFile
	pyPath := filepath.Join(t.TempDir(), "echo_args.py")
	pyScript := `import json, os
print(json.dumps({"bin": os.environ.get("LAP_AGENTS_BIN"), "args": json.loads(os.environ.get("LAP_WORKFLOW_ARGS", "{}"))}))
`
	if err := os.WriteFile(pyPath, []byte(pyScript), 0o644); err != nil {
		t.Fatalf("write py script: %v", err)
	}
	pyRes, err := RunFile(ctx, exec, pyPath, map[string]any{"target": "demo"}, "/usr/local/bin/agents")
	if err != nil {
		t.Fatalf("RunFile py failed: %v", err)
	}
	pyMap, ok := pyRes.(map[string]any)
	if !ok || pyMap["bin"] != "/usr/local/bin/agents" {
		t.Fatalf("unexpected python script result: %#v", pyRes)
	}
}
