package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

// RunGate executes a deterministic shell verification command in cwd.
// If stdout parses as JSON with {"decision":"allow"|"block","reason":"..."}, that decision wins;
// otherwise exit code 0 means allowed and non-zero means blocked with output as reason.
func RunGate(ctx context.Context, cwd string, gate GateSpec) (bool, string, error) {
	if strings.TrimSpace(gate.Command) == "" {
		return true, "", nil
	}

	runCtx := ctx
	var cancel context.CancelFunc
	if gate.TimeoutSec > 0 {
		runCtx, cancel = context.WithTimeout(ctx, time.Duration(gate.TimeoutSec)*time.Second)
		defer cancel()
	}

	cmd := exec.CommandContext(runCtx, "sh", "-c", gate.Command)
	if cwd != "" {
		cmd.Dir = cwd
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	runErr := cmd.Run()

	// If parent context was canceled, propagate the cancellation error.
	if ctx.Err() != nil {
		return false, "", ctx.Err()
	}

	outStr := strings.TrimSpace(stdout.String())
	if outStr != "" {
		var decision struct {
			Decision string `json:"decision"`
			Reason   string `json:"reason"`
		}
		if err := json.Unmarshal([]byte(outStr), &decision); err == nil && decision.Decision != "" {
			switch strings.ToLower(strings.TrimSpace(decision.Decision)) {
			case "allow":
				return true, "", nil
			case "block":
				reason := strings.TrimSpace(decision.Reason)
				if reason == "" {
					reason = "gate returned decision=block"
				}
				return false, reason, nil
			}
		}
	}

	if runErr == nil {
		return true, "", nil
	}

	if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
		return false, fmt.Sprintf("gate command timed out after %ds", gate.TimeoutSec), nil
	}

	reason := strings.TrimSpace(strings.TrimSpace(stdout.String()) + "\n" + strings.TrimSpace(stderr.String()))
	if reason == "" {
		reason = runErr.Error()
	}
	return false, reason, nil
}

// ExecuteWithControls executes a step through exec, enforcing OutputSchema (with 1 auto-retry)
// and Gate (with up to gate.MaxRetries repair turns). When exec implements StepFinalizer,
// the same session and worktree are preserved across all schema/gate retries and finalized once.
func ExecuteWithControls(ctx context.Context, exec Executor, req StepRequest) (*StepResult, error) {
	if exec == nil {
		return nil, errors.New("workflow: executor is nil")
	}

	finalizer, hasFinalizer := exec.(StepFinalizer)
	needsControls := (req.Gate != nil && strings.TrimSpace(req.Gate.Command) != "") || len(req.OutputSchema) > 0
	if hasFinalizer && needsControls {
		req.KeepAlive = true
	}

	var activeSessionURI string
	finalize := func(res *StepResult) {
		if !hasFinalizer || !req.KeepAlive || activeSessionURI == "" {
			return
		}
		art, _ := finalizer.FinalizeStep(context.Background(), activeSessionURI)
		activeSessionURI = ""
		if res != nil && art != nil {
			res.WorktreeArtifact = art
		}
	}
	defer func() {
		finalize(nil)
	}()

	res, err := runWithSchema(ctx, exec, req)
	if err != nil {
		return nil, err
	}
	if res.SessionURI != "" {
		activeSessionURI = res.SessionURI
	}

	if req.Gate == nil || strings.TrimSpace(req.Gate.Command) == "" {
		finalize(res)
		return res, nil
	}

	maxRetries := req.Gate.MaxRetries
	if maxRetries < 0 {
		maxRetries = 0
	}

	for attempt := 0; ; attempt++ {
		gateCwd := res.WorkspaceDir
		if gateCwd == "" {
			gateCwd = req.Cwd
		}
		allowed, reason, err := RunGate(ctx, gateCwd, *req.Gate)
		if err != nil {
			return nil, err
		}
		if allowed {
			finalize(res)
			return res, nil
		}
		if attempt >= maxRetries {
			return nil, &GateBlockedError{
				Code:     ErrCodeGateBlocked,
				Command:  req.Gate.Command,
				Reason:   reason,
				Attempts: attempt + 1,
			}
		}

		repairReq := req
		if activeSessionURI != "" {
			repairReq.SessionURI = activeSessionURI
		}
		if res.WorkspaceDir != "" {
			repairReq.Cwd = res.WorkspaceDir
			repairReq.WorkspaceMode = "shared"
		}
		repairReq.Prompt = fmt.Sprintf(
			"%s\n\n[Gate Repair Attempt %d/%d]\nThe verification gate blocked completion with reason:\n%s\nPlease fix the issue and try again.",
			req.Prompt,
			attempt+1,
			maxRetries,
			reason,
		)
		res, err = runWithSchema(ctx, exec, repairReq)
		if err != nil {
			return nil, err
		}
		if res.SessionURI != "" {
			activeSessionURI = res.SessionURI
		}
	}
}

func runWithSchema(ctx context.Context, exec Executor, req StepRequest) (*StepResult, error) {
	res, err := exec.RunStep(ctx, req)
	if err != nil {
		return nil, err
	}
	if len(req.OutputSchema) == 0 {
		return res, nil
	}

	structured, valErr := validateStepOutput(res, req.OutputSchema)
	if valErr == nil {
		res.StructuredOutput = structured
		return res, nil
	}

	// Single auto-retry with schema validation feedback on the same session/worktree.
	retryReq := req
	if res.SessionURI != "" {
		retryReq.SessionURI = res.SessionURI
	}
	if res.WorkspaceDir != "" {
		retryReq.Cwd = res.WorkspaceDir
		retryReq.WorkspaceMode = "shared"
	}
	retryReq.Prompt = fmt.Sprintf(
		"%s\n\n[Schema Validation Retry]\nYour previous output did not satisfy the required JSON schema: %v\nRespond with ONLY valid JSON matching the required schema.",
		req.Prompt,
		valErr,
	)
	retryRes, err := exec.RunStep(ctx, retryReq)
	if err != nil {
		return nil, err
	}
	structured, retryValErr := validateStepOutput(retryRes, req.OutputSchema)
	if retryValErr != nil {
		return nil, &SchemaValidationError{
			Code:      ErrCodeSchemaValidationFailed,
			Message:   retryValErr.Error(),
			RawOutput: retryRes.Output,
			Cause:     retryValErr,
		}
	}
	retryRes.StructuredOutput = structured
	return retryRes, nil
}

func validateStepOutput(res *StepResult, schema map[string]any) (any, error) {
	if res == nil {
		return nil, errors.New("step returned nil result")
	}
	if strings.TrimSpace(res.Output) != "" {
		return ExtractAndValidateJSON(res.Output, schema)
	}
	if res.StructuredOutput != nil {
		if err := ValidateJSONSchema(res.StructuredOutput, schema); err != nil {
			return nil, err
		}
		return res.StructuredOutput, nil
	}
	return nil, errors.New("empty step output")
}
