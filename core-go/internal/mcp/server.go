package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/engine"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/workflow"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/worktree"
	"github.com/OffloopHQ/local-agent-protocol/spec"
)

type listInput struct {
	IncludeArchived bool `json:"includeArchived,omitempty"`
	NoSync          bool `json:"noSync,omitempty"`
	IncludeCloud    bool `json:"includeCloud,omitempty"`
}

type searchInput struct {
	Query  string `json:"query"`
	Limit  int    `json:"limit,omitempty"`
	NoSync bool   `json:"noSync,omitempty"`
}

type describeInput struct {
	Method string `json:"method"`
}

type spawnInput struct {
	Driver       string         `json:"driver"`
	Role         string         `json:"role,omitempty"`
	Cwd          string         `json:"cwd,omitempty"`
	Model        string         `json:"model,omitempty"`
	Prompt       string         `json:"prompt,omitempty"`
	Workspace    string         `json:"workspace,omitempty"`
	OutputSchema map[string]any `json:"outputSchema,omitempty"`
	GateCommand  string         `json:"gateCommand,omitempty"`
}

type sendInput struct {
	SessionURI string `json:"sessionUri"`
	FromURI    string `json:"fromUri,omitempty"`
	Message    string `json:"message"`
	Mode       string `json:"mode,omitempty"` // "turn" | "message"
	Delivery   string `json:"delivery,omitempty"`
}

type steerInput struct {
	SessionURI     string `json:"sessionUri"`
	ExpectedTurnID string `json:"expectedTurnId,omitempty"`
	Message        string `json:"message"`
	Strategy       string `json:"strategy,omitempty"`
}

type waitInput struct {
	SessionURI string `json:"sessionUri"`
	TimeoutMs  int    `json:"timeoutMs,omitempty"`
}

type stopInput struct {
	SessionURI      string `json:"sessionUri"`
	CleanupWorktree string `json:"cleanupWorktree,omitempty"`
}

type readInput struct {
	SessionURI string `json:"sessionUri"`
	View       string `json:"view,omitempty"` // summary | outline | slice
	TurnStart  int    `json:"turnStart,omitempty"`
	TurnEnd    int    `json:"turnEnd,omitempty"`
	MaxChars   int    `json:"maxChars,omitempty"`
}

// ServeStdio runs the compact LAP MCP server over stdio using the official Go MCP SDK.
func ServeStdio(ctx context.Context, version string) error {
	dbPath, err := paths.StateDBPath()
	if err != nil {
		return err
	}
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		return err
	}
	defer st.Close()

	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "agents",
		Version: version,
	}, nil)

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "agents_list",
		Description: "List active (and optionally archived) local agent sessions across harnesses.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in listInput) (*mcp.CallToolResult, map[string]any, error) {
		if !in.NoSync {
			_, _ = indexer.SyncAll(ctx, st, indexer.SyncOptions{IncludeCloud: in.IncludeCloud})
		}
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
		if !in.NoSync {
			_, _ = indexer.SyncAll(ctx, st, indexer.SyncOptions{})
		}
		hits, err := st.SearchTranscripts(ctx, in.Query, in.Limit)
		if err != nil {
			return nil, nil, err
		}
		return nil, map[string]any{"hits": hits}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "session_read",
		Description: "Inspect a session transcript at summary, outline, or byte-range slice granularity.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in readInput) (*mcp.CallToolResult, map[string]any, error) {
		_ = indexer.EnsureSessionIndexed(ctx, st, in.SessionURI)
		out, err := st.InspectTranscript(ctx, in.SessionURI, in.View, in.TurnStart, in.TurnEnd, in.MaxChars)
		if err != nil {
			return nil, nil, err
		}
		return nil, out, nil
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

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "agent_spawn",
		Description: "Spawn a managed subagent or peer session with optional git worktree isolation, schema validation, and deterministic gate.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in spawnInput) (*mcp.CallToolResult, map[string]any, error) {
		cwd := in.Cwd
		if cwd == "" {
			cwd, _ = os.Getwd()
		}
		if in.GateCommand != "" || in.OutputSchema != nil {
			exec := &engine.StepExecutor{Store: st, Manager: mgr}
			var gate *workflow.GateSpec
			if in.GateCommand != "" {
				gate = &workflow.GateSpec{Command: in.GateCommand, MaxRetries: 2}
			}
			res, err := workflow.ExecuteWithControls(ctx, exec, workflow.StepRequest{
				Driver:        in.Driver,
				Role:          in.Role,
				Cwd:           cwd,
				Prompt:        in.Prompt,
				WorkspaceMode: in.Workspace,
				OutputSchema:  in.OutputSchema,
				Gate:          gate,
			})
			if err != nil {
				return nil, nil, err
			}
			return nil, map[string]any{
				"sessionUri":       res.SessionURI,
				"output":           res.Output,
				"structuredOutput": res.StructuredOutput,
				"workspaceDir":     res.WorkspaceDir,
				"worktreeArtifact": res.WorktreeArtifact,
			}, nil
		}

		var wtHandle *worktree.Handle
		if in.Workspace == "git_worktree" || in.Workspace == "worktree" {
			home, err := paths.HomeDir()
			if err != nil {
				return nil, nil, err
			}
			h, err := worktree.Create(ctx, cwd, filepath.Join(home, "worktrees"), fmt.Sprintf("mcp-%d", time.Now().UnixNano()), "lap/")
			if err != nil {
				return nil, nil, err
			}
			wtHandle = h
			cwd = h.Path
		}

		res, err := mgr.StartHostedSession(ctx, runtime.SpawnRequest{
			Driver: in.Driver,
			Role:   in.Role,
			Cwd:    cwd,
			Model:  in.Model,
			Prompt: in.Prompt,
		})
		if err != nil {
			if wtHandle != nil {
				_, _, _ = worktree.Finalize(ctx, wtHandle, "auto")
			}
			return nil, nil, err
		}
		if wtHandle != nil {
			_ = engine.AttachWorktreeMeta(ctx, st, res.SessionURI, wtHandle)
		}
		return nil, map[string]any{
			"sessionUri":   res.SessionURI,
			"driver":       res.Driver,
			"ownership":    res.Ownership,
			"workspaceDir": res.WorkspaceDir,
			"socketPath":   res.SocketPath,
			"turnId":       res.TurnID,
			"output":       res.Output,
		}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "agent_send",
		Description: "Send an asynchronous peer message or run a turn on a target session over Peer UDS / mailbox.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in sendInput) (*mcp.CallToolResult, map[string]any, error) {
		if in.Mode == "turn" {
			res, err := mgr.SendTurn(ctx, runtime.TurnRequest{
				SessionURI: in.SessionURI,
				Prompt:     in.Message,
			})
			if err != nil {
				return nil, nil, err
			}
			return nil, map[string]any{
				"turnId":           res.TurnID,
				"status":           res.Status,
				"output":           res.Output,
				"structuredOutput": res.StructuredOutput,
			}, nil
		}
		from := in.FromURI
		if from == "" {
			from = "lap://mcp/client"
		}
		res, err := mgr.RouteMessage(ctx, runtime.RouteMessageRequest{
			FromURI:  from,
			ToURI:    in.SessionURI,
			Body:     in.Message,
			Delivery: in.Delivery,
		})
		if err != nil {
			return nil, nil, err
		}
		return nil, map[string]any{
			"messageId":      res.MessageID,
			"deliveryActual": res.DeliveryActual,
		}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "agent_steer",
		Description: "Steer a running turn mid-flight with expectedTurnId optimistic locking over Peer UDS.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in steerInput) (*mcp.CallToolResult, map[string]any, error) {
		receipt, err := mgr.Steer(ctx, runtime.SteerRequest{
			SessionURI:     in.SessionURI,
			ExpectedTurnID: in.ExpectedTurnID,
			Message:        in.Message,
			Strategy:       in.Strategy,
		})
		if err != nil {
			return nil, nil, err
		}
		return nil, map[string]any{
			"turnId":            receipt.TurnID,
			"deliveryStatus":    receipt.DeliveryStatus,
			"effectiveStrategy": receipt.EffectiveStrategy,
			"messageId":         receipt.MessageID,
		}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "agent_wait",
		Description: "Wait for a session to reach idle, stopped, or crashed state.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in waitInput) (*mcp.CallToolResult, map[string]any, error) {
		timeout := 30 * time.Second
		if in.TimeoutMs > 0 {
			timeout = time.Duration(in.TimeoutMs) * time.Millisecond
		}
		deadline := time.Now().Add(timeout)
		for {
			sess, err := st.GetSession(ctx, in.SessionURI)
			if err != nil {
				return nil, nil, err
			}
			if sess.Status != "running" && sess.Status != "starting" {
				return nil, map[string]any{"session": sess, "timedOut": false}, nil
			}
			if time.Now().After(deadline) {
				return nil, map[string]any{"session": sess, "timedOut": true}, nil
			}
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "agent_stop",
		Description: "Stop a managed session and finalize its git worktree (auto prunes clean, preserves dirty).",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in stopInput) (*mcp.CallToolResult, map[string]any, error) {
		sess, _ := st.GetSession(ctx, in.SessionURI)
		wt := engine.ExtractWorktreeMeta(sess)
		if err := mgr.Stop(ctx, in.SessionURI); err != nil {
			return nil, nil, err
		}
		var art *worktree.Artifact
		var pruned bool
		if wt != nil {
			var err error
			art, pruned, err = worktree.Finalize(ctx, wt, in.CleanupWorktree)
			if err != nil {
				return nil, nil, err
			}
		}
		return nil, map[string]any{
			"stopped":          true,
			"pruned":           pruned,
			"worktreeArtifact": art,
		}, nil
	})

	return srv.Run(ctx, &mcp.StdioTransport{})
}
