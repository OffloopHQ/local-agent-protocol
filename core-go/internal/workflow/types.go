package workflow

import (
	"context"
	"fmt"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/worktree"
)

const (
	// ErrCodeGateBlocked matches LAP RPC error code -32007.
	ErrCodeGateBlocked = -32007
	// ErrCodeSchemaValidationFailed matches LAP RPC error code -32008.
	ErrCodeSchemaValidationFailed = -32008
)

// Executor abstracts a single agent turn execution without coupling workflow logic to runtime.
type Executor interface {
	RunStep(ctx context.Context, req StepRequest) (*StepResult, error)
}

// StepFinalizer is optionally implemented by Executors that keep a session/worktree
// alive across schema/gate repair retries and finalize it once controls complete.
type StepFinalizer interface {
	FinalizeStep(ctx context.Context, sessionURI string) (*worktree.Artifact, error)
}

// StepRequest describes a single step execution request.
type StepRequest struct {
	Driver        string         `json:"driver" yaml:"driver"`
	Role          string         `json:"role,omitempty" yaml:"role,omitempty"`
	Cwd           string         `json:"cwd,omitempty" yaml:"cwd,omitempty"`
	Prompt        string         `json:"prompt" yaml:"prompt"`
	WorkspaceMode string         `json:"workspaceMode,omitempty" yaml:"workspaceMode,omitempty"`
	OutputSchema  map[string]any `json:"outputSchema,omitempty" yaml:"outputSchema,omitempty"`
	Gate          *GateSpec      `json:"gate,omitempty" yaml:"gate,omitempty"`
	SessionURI    string         `json:"sessionUri,omitempty" yaml:"-"`
	KeepAlive     bool           `json:"-" yaml:"-"`
}

// StepResult is returned by an Executor for a single step execution.
type StepResult struct {
	SessionURI       string             `json:"sessionUri,omitempty"`
	Output           string             `json:"output"`
	StructuredOutput any                `json:"structuredOutput,omitempty"`
	WorkspaceDir     string             `json:"workspaceDir,omitempty"`
	WorktreeArtifact *worktree.Artifact `json:"worktreeArtifact,omitempty"`
}

// GateSpec defines a deterministic shell verification gate executed after a step.
type GateSpec struct {
	Command    string `json:"command" yaml:"command"`
	MaxRetries int    `json:"maxRetries,omitempty" yaml:"maxRetries,omitempty"`
	TimeoutSec int    `json:"timeoutSec,omitempty" yaml:"timeoutSec,omitempty"`
}

// GateBlockedError indicates a deterministic gate blocked completion after exhausting retries.
type GateBlockedError struct {
	Code     int
	Command  string
	Reason   string
	Attempts int
}

func (e *GateBlockedError) Error() string {
	code := e.Code
	if code == 0 {
		code = ErrCodeGateBlocked
	}
	return fmt.Sprintf("gate blocked (code %d, attempts=%d): %s", code, e.Attempts, e.Reason)
}

// RPCCode returns the LAP JSON-RPC error code (-32007).
func (e *GateBlockedError) RPCCode() int {
	if e.Code == 0 {
		return ErrCodeGateBlocked
	}
	return e.Code
}

// SchemaValidationError indicates agent output failed JSON schema validation.
type SchemaValidationError struct {
	Code      int
	Message   string
	RawOutput string
	Cause     error
}

func (e *SchemaValidationError) Error() string {
	code := e.Code
	if code == 0 {
		code = ErrCodeSchemaValidationFailed
	}
	if e.Message != "" {
		return fmt.Sprintf("schema validation failed (code %d): %s", code, e.Message)
	}
	if e.Cause != nil {
		return fmt.Sprintf("schema validation failed (code %d): %v", code, e.Cause)
	}
	return fmt.Sprintf("schema validation failed (code %d)", code)
}

func (e *SchemaValidationError) Unwrap() error {
	return e.Cause
}

// RPCCode returns the LAP JSON-RPC error code (-32008).
func (e *SchemaValidationError) RPCCode() int {
	if e.Code == 0 {
		return ErrCodeSchemaValidationFailed
	}
	return e.Code
}
