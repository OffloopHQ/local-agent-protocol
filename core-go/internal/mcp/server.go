package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/spec"
)

type emptyInput struct{}

type listInput struct {
	IncludeArchived bool `json:"includeArchived,omitempty"`
}

type searchInput struct {
	Query string `json:"query"`
	Limit int    `json:"limit,omitempty"`
}

type describeInput struct {
	Method string `json:"method"`
}

type sessionTargetInput struct {
	SessionURI string `json:"sessionUri"`
	Message    string `json:"message,omitempty"`
}

type spawnInput struct {
	Driver    string `json:"driver"`
	Cwd       string `json:"cwd,omitempty"`
	Prompt    string `json:"prompt"`
	Workspace string `json:"workspace,omitempty"`
}

type steerInput struct {
	SessionURI     string `json:"sessionUri"`
	ExpectedTurnID string `json:"expectedTurnId,omitempty"`
	Message        string `json:"message"`
	Strategy       string `json:"strategy,omitempty"`
}

// ServeStdio runs the compact LAP MCP server over stdio using the official Go MCP SDK.
func ServeStdio(ctx context.Context, version string) error {
	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "agents",
		Version: version,
	}, nil)

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "agents_list",
		Description: "List active (and optionally archived) local agent sessions across harnesses.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in listInput) (*mcp.CallToolResult, map[string]any, error) {
		dbPath, err := paths.StateDBPath()
		if err != nil {
			return nil, nil, err
		}
		st, err := store.Open(ctx, dbPath)
		if err != nil {
			return nil, nil, err
		}
		defer st.Close()
		sessions, err := st.ListSessions(ctx, in.IncludeArchived)
		if err != nil {
			return nil, nil, err
		}
		return nil, map[string]any{"sessions": sessions}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "sessions_search",
		Description: "Search normalized cross-harness transcripts using SQLite FTS5.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in searchInput) (*mcp.CallToolResult, map[string]any, error) {
		dbPath, err := paths.StateDBPath()
		if err != nil {
			return nil, nil, err
		}
		st, err := store.Open(ctx, dbPath)
		if err != nil {
			return nil, nil, err
		}
		defer st.Close()
		hits, err := st.SearchTranscripts(ctx, in.Query, in.Limit)
		if err != nil {
			return nil, nil, err
		}
		return nil, map[string]any{"hits": hits}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "lap_api_describe",
		Description: "Inspect the exact LAP v0.1 RPC schema for any method (e.g. turn.steer, session.spawn, session.adopt).",
	}, func(_ context.Context, _ *mcp.CallToolRequest, in describeInput) (*mcp.CallToolResult, map[string]any, error) {
		var catalog struct {
			Methods []map[string]any `json:"methods"`
		}
		if err := json.Unmarshal(spec.MethodsV01JSON, &catalog); err != nil {
			return nil, nil, err
		}
		for _, m := range catalog.Methods {
			if m["method"] == in.Method {
				return nil, m, nil
			}
		}
		return nil, nil, fmt.Errorf("unknown LAP method: %s", in.Method)
	})

	// Compact core orchestration surface (8-9 tools total)
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "agent_spawn",
		Description: "Spawn a managed subagent or peer session with optional git worktree isolation.",
	}, func(_ context.Context, _ *mcp.CallToolRequest, in spawnInput) (*mcp.CallToolResult, map[string]any, error) {
		return nil, map[string]any{
			"status":  "not_implemented_in_skeleton",
			"method":  "session.spawn",
			"driver":  in.Driver,
			"message": "Driver runtime execution is scheduled for Phase 1 milestone 2.",
		}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "agent_send",
		Description: "Send an asynchronous peer message or start a new turn on a target session.",
	}, func(_ context.Context, _ *mcp.CallToolRequest, in sessionTargetInput) (*mcp.CallToolResult, map[string]any, error) {
		return nil, map[string]any{
			"status":     "not_implemented_in_skeleton",
			"method":     "message.send",
			"sessionUri": in.SessionURI,
		}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "agent_steer",
		Description: "Steer a running turn mid-flight with expectedTurnId optimistic locking.",
	}, func(_ context.Context, _ *mcp.CallToolRequest, in steerInput) (*mcp.CallToolResult, map[string]any, error) {
		return nil, map[string]any{
			"status":         "not_implemented_in_skeleton",
			"method":         "turn.steer",
			"sessionUri":     in.SessionURI,
			"expectedTurnId": in.ExpectedTurnID,
		}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "agent_wait",
		Description: "Wait for one or more sessions/turns to complete or enter a blocked state.",
	}, func(_ context.Context, _ *mcp.CallToolRequest, in sessionTargetInput) (*mcp.CallToolResult, map[string]any, error) {
		return nil, map[string]any{"status": "not_implemented_in_skeleton", "method": "turn.wait"}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "agent_stop",
		Description: "Stop a managed session and preserve dirty worktrees automatically.",
	}, func(_ context.Context, _ *mcp.CallToolRequest, in sessionTargetInput) (*mcp.CallToolResult, map[string]any, error) {
		return nil, map[string]any{"status": "not_implemented_in_skeleton", "method": "session.stop"}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "session_read",
		Description: "Inspect a session transcript at summary, outline, or byte-range slice granularity.",
	}, func(_ context.Context, _ *mcp.CallToolRequest, in sessionTargetInput) (*mcp.CallToolResult, map[string]any, error) {
		return nil, map[string]any{"status": "not_implemented_in_skeleton", "method": "transcript.inspect"}, nil
	})

	return srv.Run(ctx, &mcp.StdioTransport{})
}
