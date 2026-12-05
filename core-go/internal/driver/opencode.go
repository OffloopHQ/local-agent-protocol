package driver

import (
	"context"
	"os/exec"
)

// OpenCodeDriver adapts OpenCode via `opencode serve` OpenAPI and ACP.
type OpenCodeDriver struct{}

func (OpenCodeDriver) ID() string { return "opencode" }

func (OpenCodeDriver) Probe(ctx context.Context) ProbeResult {
	res := ProbeResult{
		ID:           "opencode",
		DisplayName:  "OpenCode (ACP / HTTP Serve)",
		Steering:     "queue_next",
		OutputSchema: "prompt_enforced",
		Channels:     []string{"opencode acp", "opencode serve"},
	}
	if bin, err := exec.LookPath("opencode"); err == nil {
		res.Installed = true
		res.BinaryPath = bin
		res.Version = runVersion(ctx, bin, "--version")
	}
	return res
}

// ACPDriver is the generic probe/adapter for any ACP-compatible coding harness.
type ACPDriver struct {
	id          string
	displayName string
	binary      string
}

func (d ACPDriver) ID() string { return d.id }

func (d ACPDriver) Probe(ctx context.Context) ProbeResult {
	res := ProbeResult{
		ID:           d.id,
		DisplayName:  d.displayName,
		Steering:     "queue_next",
		OutputSchema: "prompt_enforced",
		Channels:     []string{"acp-generic"},
	}
	if bin, err := exec.LookPath(d.binary); err == nil {
		res.Installed = true
		res.BinaryPath = bin
		res.Version = runVersion(ctx, bin, "--version")
	}
	return res
}
