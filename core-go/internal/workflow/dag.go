package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

// WorkflowSpec defines a declarative YAML DAG workflow.
type WorkflowSpec struct {
	Name  string    `json:"name" yaml:"name"`
	Steps []DAGStep `json:"steps" yaml:"steps"`
}

// DAGStep is a single node in a declarative YAML workflow DAG.
type DAGStep struct {
	ID            string         `json:"id" yaml:"id"`
	DependsOn     []string       `json:"dependsOn,omitempty" yaml:"dependsOn,omitempty"`
	Driver        string         `json:"driver,omitempty" yaml:"driver,omitempty"`
	Role          string         `json:"role,omitempty" yaml:"role,omitempty"`
	Cwd           string         `json:"cwd,omitempty" yaml:"cwd,omitempty"`
	Prompt        string         `json:"prompt,omitempty" yaml:"prompt,omitempty"`
	WorkspaceMode string         `json:"workspaceMode,omitempty" yaml:"workspaceMode,omitempty"`
	Workspace     string         `json:"workspace,omitempty" yaml:"workspace,omitempty"`
	OutputSchema  map[string]any `json:"outputSchema,omitempty" yaml:"outputSchema,omitempty"`
	Gate          *GateSpec      `json:"gate,omitempty" yaml:"gate,omitempty"`
	Fanout        *FanoutSpec    `json:"fanout,omitempty" yaml:"fanout,omitempty"`
}

func (s DAGStep) effectiveWorkspaceMode() string {
	if strings.TrimSpace(s.WorkspaceMode) != "" {
		return s.WorkspaceMode
	}
	return s.Workspace
}

func validateWorkspaceMode(raw string) error {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "shared", "git_worktree", "worktree", "readonly":
		return nil
	default:
		return fmt.Errorf("workflow: invalid workspaceMode %q (expected shared|git_worktree|readonly)", raw)
	}
}

func validateFailurePolicy(raw string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return "partial_ok", nil
	}
	if v == "partial_ok" || v == "fail_fast" {
		return v, nil
	}
	return "", fmt.Errorf("workflow: invalid fanout failurePolicy %q (expected partial_ok|fail_fast)", raw)
}

// DAGStepResult captures the completed output of a single DAG step.
type DAGStepResult struct {
	ID               string        `json:"id"`
	Output           string        `json:"output,omitempty"`
	StructuredOutput any           `json:"structuredOutput,omitempty"`
	Fanout           *FanoutResult `json:"fanout,omitempty"`
}

// DAGResult captures the full execution outcome of a declarative YAML workflow.
type DAGResult struct {
	Name  string                    `json:"name"`
	Steps map[string]*DAGStepResult `json:"steps"`
}

var (
	interpolationPattern      = regexp.MustCompile(`\$\{(steps|args)\.([a-zA-Z0-9_.-]+)\}`)
	mustacheInterpolationExpr = regexp.MustCompile(`\{\{\s*(steps|args)\.([a-zA-Z0-9_.-]+)\s*\}\}`)
)

// RunYAML parses a YAML workflow document and executes its DAG.
func RunYAML(ctx context.Context, exec Executor, raw []byte, args map[string]any) (*DAGResult, error) {
	var spec WorkflowSpec
	if err := yaml.Unmarshal(raw, &spec); err != nil {
		return nil, fmt.Errorf("workflow: parse yaml: %w", err)
	}
	return RunDAG(ctx, exec, spec, args)
}

// RunDAG executes a WorkflowSpec in parallel topological waves.
func RunDAG(ctx context.Context, exec Executor, spec WorkflowSpec, args map[string]any) (*DAGResult, error) {
	if exec == nil {
		return nil, errors.New("workflow: executor is nil")
	}

	stepByID := make(map[string]DAGStep, len(spec.Steps))
	for _, s := range spec.Steps {
		if strings.TrimSpace(s.ID) == "" {
			return nil, errors.New("workflow: step id is required")
		}
		if _, dup := stepByID[s.ID]; dup {
			return nil, fmt.Errorf("workflow: duplicate step id %q", s.ID)
		}
		if err := validateWorkspaceMode(s.effectiveWorkspaceMode()); err != nil {
			return nil, fmt.Errorf("workflow step %q: %w", s.ID, err)
		}
		if s.Fanout != nil {
			if err := validateWorkspaceMode(s.Fanout.WorkspaceMode); err != nil {
				return nil, fmt.Errorf("workflow step %q fanout: %w", s.ID, err)
			}
			if _, err := validateFailurePolicy(s.Fanout.FailurePolicy); err != nil {
				return nil, fmt.Errorf("workflow step %q fanout: %w", s.ID, err)
			}
		}
		stepByID[s.ID] = s
	}
	for _, s := range spec.Steps {
		for _, dep := range s.DependsOn {
			if _, ok := stepByID[dep]; !ok {
				return nil, fmt.Errorf("workflow: step %q depends on unknown step %q", s.ID, dep)
			}
		}
	}

	waves, err := topoWaves(spec.Steps)
	if err != nil {
		return nil, err
	}

	result := &DAGResult{
		Name:  spec.Name,
		Steps: make(map[string]*DAGStepResult, len(spec.Steps)),
	}

	for _, wave := range waves {
		waveCtx, cancel := context.WithCancel(ctx)
		var (
			mu       sync.Mutex
			firstErr error
			wg       sync.WaitGroup
		)

		for _, step := range wave {
			wg.Add(1)
			go func(st DAGStep) {
				defer wg.Done()
				stepRes, runErr := executeDAGStep(waveCtx, exec, st, result.Steps, args)
				mu.Lock()
				defer mu.Unlock()
				if runErr != nil {
					if firstErr == nil {
						firstErr = fmt.Errorf("workflow step %q: %w", st.ID, runErr)
					}
					cancel()
					return
				}
				result.Steps[st.ID] = stepRes
			}(step)
		}

		wg.Wait()
		cancel()
		if firstErr != nil {
			return result, firstErr
		}
	}

	return result, nil
}

func topoWaves(steps []DAGStep) ([][]DAGStep, error) {
	remaining := make(map[string]DAGStep, len(steps))
	order := make([]string, 0, len(steps))
	for _, s := range steps {
		remaining[s.ID] = s
		order = append(order, s.ID)
	}

	done := make(map[string]bool, len(steps))
	var waves [][]DAGStep

	for len(remaining) > 0 {
		var wave []DAGStep
		for _, id := range order {
			s, ok := remaining[id]
			if !ok {
				continue
			}
			ready := true
			for _, dep := range s.DependsOn {
				if !done[dep] {
					ready = false
					break
				}
			}
			if ready {
				wave = append(wave, s)
			}
		}
		if len(wave) == 0 {
			return nil, errors.New("workflow: cyclic dependency detected in DAG")
		}
		for _, s := range wave {
			done[s.ID] = true
			delete(remaining, s.ID)
		}
		waves = append(waves, wave)
	}
	return waves, nil
}

func executeDAGStep(
	ctx context.Context,
	exec Executor,
	step DAGStep,
	completed map[string]*DAGStepResult,
	args map[string]any,
) (*DAGStepResult, error) {
	if step.Fanout != nil {
		fSpec := *step.Fanout
		if fSpec.Driver == "" {
			fSpec.Driver = step.Driver
		}
		if fSpec.Cwd == "" {
			fSpec.Cwd = step.Cwd
		}
		if fSpec.WorkspaceMode == "" {
			fSpec.WorkspaceMode = step.effectiveWorkspaceMode()
		}
		if len(fSpec.OutputSchema) == 0 && len(step.OutputSchema) > 0 {
			fSpec.OutputSchema = step.OutputSchema
		}
		if fSpec.Gate == nil && step.Gate != nil {
			fSpec.Gate = step.Gate
		}
		fSpec.PromptTemplate = interpolate(fSpec.PromptTemplate, completed, args)
		fSpec.Cwd = interpolate(fSpec.Cwd, completed, args)
		fSpec.CSVPath = interpolate(fSpec.CSVPath, completed, args)

		fRes, err := RunFanout(ctx, exec, fSpec)
		if err != nil {
			return nil, err
		}
		b, _ := json.Marshal(fRes)
		return &DAGStepResult{
			ID:     step.ID,
			Output: string(b),
			Fanout: fRes,
		}, nil
	}

	req := StepRequest{
		Driver:        step.Driver,
		Role:          step.Role,
		Cwd:           interpolate(step.Cwd, completed, args),
		Prompt:        interpolate(step.Prompt, completed, args),
		WorkspaceMode: step.effectiveWorkspaceMode(),
		OutputSchema:  step.OutputSchema,
		Gate:          step.Gate,
	}
	res, err := ExecuteWithControls(ctx, exec, req)
	if err != nil {
		return nil, err
	}
	return &DAGStepResult{
		ID:               step.ID,
		Output:           res.Output,
		StructuredOutput: res.StructuredOutput,
	}, nil
}

func interpolate(input string, completed map[string]*DAGStepResult, args map[string]any) string {
	if input == "" {
		return ""
	}
	replace := func(re *regexp.Regexp, s string) string {
		return re.ReplaceAllStringFunc(s, func(match string) string {
			parts := re.FindStringSubmatch(match)
			if len(parts) != 3 {
				return match
			}
			scope, path := parts[1], parts[2]
			switch scope {
			case "steps":
				if strings.HasSuffix(path, ".output") {
					stepID := strings.TrimSuffix(path, ".output")
					if st, ok := completed[stepID]; ok && st != nil {
						return st.Output
					}
				}
			case "args":
				if args != nil {
					if val, ok := args[path]; ok {
						return fmt.Sprint(val)
					}
				}
			}
			return match
		})
	}
	out := replace(interpolationPattern, input)
	return replace(mustacheInterpolationExpr, out)
}

// RunFile dispatches a workflow file by extension:
//   - .yaml / .yml -> YAML DAG runner
//   - .py -> python3 subprocess with LAP_AGENTS_BIN, LAP_WORKFLOW_ARGS, and PYTHONPATH
//   - .mjs / .js -> node subprocess with LAP_AGENTS_BIN and LAP_WORKFLOW_ARGS
func RunFile(ctx context.Context, exec Executor, path string, args map[string]any, agentsBin string) (any, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("workflow: file path is required")
	}
	ext := strings.ToLower(filepath.Ext(path))
	switch ext {
	case ".yaml", ".yml":
		raw, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("workflow: read %s: %w", path, err)
		}
		return RunYAML(ctx, exec, raw, args)
	case ".py":
		return runScript(ctx, "python3", path, args, agentsBin, true)
	case ".mjs", ".js":
		return runScript(ctx, "node", path, args, agentsBin, false)
	default:
		return nil, fmt.Errorf("workflow: unsupported workflow file extension %q", ext)
	}
}

func runScript(ctx context.Context, interpreter, scriptPath string, args map[string]any, agentsBin string, addPythonSDK bool) (any, error) {
	if agentsBin == "" {
		agentsBin = "agents"
	}
	argsJSON := "{}"
	if args != nil {
		b, err := json.Marshal(args)
		if err != nil {
			return nil, fmt.Errorf("workflow: marshal args: %w", err)
		}
		argsJSON = string(b)
	}

	cmd := exec.CommandContext(ctx, interpreter, scriptPath)
	env := append([]string{}, os.Environ()...)
	env = append(env,
		"LAP_AGENTS_BIN="+agentsBin,
		"LAP_WORKFLOW_ARGS="+argsJSON,
	)

	if addPythonSDK {
		if sdkDir := findAdjacentPythonSDK(scriptPath); sdkDir != "" {
			existing := os.Getenv("PYTHONPATH")
			if existing != "" {
				env = append(env, "PYTHONPATH="+sdkDir+string(os.PathListSeparator)+existing)
			} else {
				env = append(env, "PYTHONPATH="+sdkDir)
			}
		}
	}
	cmd.Env = env

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = strings.TrimSpace(stdout.String())
		}
		return nil, fmt.Errorf("workflow: %s %s failed: %w (%s)", interpreter, scriptPath, err, msg)
	}

	out := strings.TrimSpace(stdout.String())
	if out == "" {
		return map[string]any{}, nil
	}
	var parsed any
	if err := json.Unmarshal([]byte(out), &parsed); err == nil {
		return parsed, nil
	}
	return out, nil
}

func findAdjacentPythonSDK(scriptPath string) string {
	candidates := []string{}
	if abs, err := filepath.Abs(scriptPath); err == nil {
		dir := filepath.Dir(abs)
		for range 6 {
			candidates = append(candidates, filepath.Join(dir, "sdk", "python"))
			parent := filepath.Dir(dir)
			if parent == dir {
				break
			}
			dir = parent
		}
	}
	if wd, err := os.Getwd(); err == nil {
		candidates = append(candidates, filepath.Join(wd, "sdk", "python"))
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && info.IsDir() {
			return c
		}
	}
	return ""
}
