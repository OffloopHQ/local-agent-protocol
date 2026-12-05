package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/driver"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/engine"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	mcpserver "github.com/OffloopHQ/local-agent-protocol/core-go/internal/mcp"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/skill"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/substrate"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/workflow"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/worktree"
	"github.com/OffloopHQ/local-agent-protocol/spec"
)

var version = "0.1.0-dev"

func main() {
	root := newRootCmd()
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:     "agents",
		Short:   "Local Agent Protocol (LAP) reference CLI — coordinate local coding agents without a global daemon",
		Version: fmt.Sprintf("%s (LAP v%s)", version, spec.ProtocolVersion),
	}
	root.SetVersionTemplate("agents {{.Version}}\n")

	root.AddCommand(
		newDoctorCmd(),
		newInitCmd(),
		newSyncCmd(),
		newListCmd(),
		newSearchCmd(),
		newInspectCmd(),
		newHandoffCmd(),
		newRunCmd(),
		newSpawnCmd(),
		newSendCmd(),
		newSteerCmd(),
		newInterruptCmd(),
		newStopCmd(),
		newAdoptCmd(),
		newInboxCmd(),
		newTaskCmd(),
		newWorkflowCmd(),
		newHookCheckCmd(),
		newSkillCmd(),
		newSetupCmd(),
		newAPICmd(),
		newMCPCmd(),
		newInternalCmd(),
	)
	return root
}

func openStore(ctx context.Context) (*store.Store, error) {
	dbPath, err := paths.StateDBPath()
	if err != nil {
		return nil, err
	}
	return store.Open(ctx, dbPath)
}

func newDoctorCmd() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "doctor",
		Short: "Diagnose installed harnesses, terminal substrates, and LAP state health",
		RunE: func(cmd *cobra.Command, _ []string) error {
			home, err := paths.HomeDir()
			if err != nil {
				return err
			}
			dbPath, err := paths.StateDBPath()
			if err != nil {
				return err
			}
			_, dbErr := os.Stat(dbPath)
			report := map[string]any{
				"cliVersion":      version,
				"protocolVersion": spec.ProtocolVersion,
				"lapHome":         home,
				"runtimeDir":      paths.RuntimeDir(),
				"stateDbExists":   dbErr == nil,
				"substrate":       substrate.Detect(),
				"drivers":         driver.DefaultProbes(cmd.Context()),
			}
			if asJSON {
				return printJSON(report)
			}
			fmt.Printf("agents %s (LAP v%s)\n", version, spec.ProtocolVersion)
			fmt.Printf("LAP Home   : %s (state.db exists: %v)\n", home, dbErr == nil)
			fmt.Printf("Runtime Dir: %s\n", paths.RuntimeDir())
			sub := report["substrate"].(substrate.Info)
			fmt.Printf("Substrate  : active=%s available=%v\n", sub.Active, sub.Available)
			fmt.Println("Drivers    :")
			for _, d := range report["drivers"].([]driver.ProbeResult) {
				status := "missing"
				if d.Installed {
					status = d.Version
					if status == "" {
						status = "installed"
					}
				}
				fmt.Printf("  - %-12s %-28s steering=%s outputSchema=%s\n", d.ID, status, d.Steering, d.OutputSchema)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newInitCmd() *cobra.Command {
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "init",
		Short: "Initialize ~/.agents/lap/state.db (lazy) and install the version-synced Skill stub",
		RunE: func(cmd *cobra.Command, _ []string) error {
			dbPath, err := paths.StateDBPath()
			if err != nil {
				return err
			}
			skillPath, err := paths.SkillStubPath()
			if err != nil {
				return err
			}
			if dryRun {
				fmt.Printf("[dry-run] would initialize SQLite WAL store at %s\n", dbPath)
				fmt.Printf("[dry-run] would write Skill stub at %s\n", skillPath)
				return nil
			}
			st, err := store.Open(cmd.Context(), dbPath)
			if err != nil {
				return err
			}
			if err := st.Close(); err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Dir(skillPath), 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(skillPath, []byte(skill.StubMarkdown()), 0o644); err != nil {
				return err
			}
			fmt.Printf("Initialized LAP state at %s\n", dbPath)
			fmt.Printf("Installed Skill stub at %s\n", skillPath)
			return nil
		},
	}
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Preview actions without writing files")
	return cmd
}

func newSyncCmd() *cobra.Command {
	var asJSON bool
	var includeCloud bool
	var fullScan bool
	var maxFiles int
	cmd := &cobra.Command{
		Use:   "sync",
		Short: "Incrementally discover and index sessions and transcripts across local harnesses",
		RunE: func(cmd *cobra.Command, _ []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			rep, err := indexer.SyncAll(cmd.Context(), st, indexer.SyncOptions{
				IncludeCloud:      includeCloud,
				FullScan:          fullScan,
				MaxFilesPerDriver: maxFiles,
			})
			if err != nil {
				return err
			}
			if asJSON {
				return printJSON(rep)
			}
			fmt.Printf("Synced %d sources, %d sessions, %d events\n", rep.SourcesScanned, rep.SessionsUpserted, rep.EventsIndexed)
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	cmd.Flags().BoolVar(&includeCloud, "cloud", false, "Also query Codex Cloud tasks via `codex cloud list --json`")
	cmd.Flags().BoolVar(&fullScan, "full", false, "Scan all historical transcript files and SQLite threads without default cap")
	cmd.Flags().IntVar(&maxFiles, "max-files", 50, "Maximum newest transcript files to scan per driver source (ignored when --full is set)")
	return cmd
}

func newListCmd() *cobra.Command {
	var asJSON bool
	var includeAll bool
	var includeSubagents bool
	var noSync bool
	var includeCloud bool
	var driverFilter string
	var cwdFilter string
	var limit int
	cmd := &cobra.Command{
		Use:   "ls",
		Short: "List active (and optionally archived) sessions across harnesses",
		RunE: func(cmd *cobra.Command, _ []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			if !noSync {
				_, _ = indexer.SyncAll(cmd.Context(), st, indexer.SyncOptions{IncludeCloud: includeCloud})
			}
			effectiveLimit := limit
			if !asJSON && includeAll && effectiveLimit < 0 {
				effectiveLimit = 100
			} else if effectiveLimit < 0 {
				effectiveLimit = 0
			}
			sessions, totalMatched, byDriver, err := st.ListSessionsFiltered(cmd.Context(), store.SessionFilter{
				IncludeAll:       includeAll,
				IncludeSubagents: includeSubagents,
				Driver:           driverFilter,
				CwdSubstring:     cwdFilter,
				Limit:            effectiveLimit,
			})
			if err != nil {
				return err
			}
			if asJSON {
				return printJSON(map[string]any{
					"sessions":       sessions,
					"totalMatched":   totalMatched,
					"countsByDriver": byDriver,
				})
			}
			if len(sessions) == 0 {
				fmt.Println("No sessions registered yet.")
				return nil
			}
			for _, s := range sessions {
				fmt.Printf("%-44s %-10s %-9s %s\n", s.SessionURI, s.Ownership, s.Status, s.Cwd)
			}
			if totalMatched > len(sessions) {
				fmt.Printf("Showing %d of %d matching sessions (use --limit 0 for all, --driver <name>, --cwd <dir>, or --include-subagents)\n", len(sessions), totalMatched)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	cmd.Flags().BoolVar(&includeAll, "all", false, "Include stopped, crashed, and observed archived sessions")
	cmd.Flags().BoolVar(&includeSubagents, "include-subagents", false, "Include child/subagent sessions when listing with --all")
	cmd.Flags().BoolVar(&noSync, "no-sync", false, "Skip incremental host transcript discovery")
	cmd.Flags().BoolVar(&includeCloud, "cloud", false, "Include Codex Cloud tasks")
	cmd.Flags().StringVar(&driverFilter, "driver", "", "Filter by driver (codex | claude-code | claude-cowork | opencode | gemini-cli)")
	cmd.Flags().StringVar(&cwdFilter, "cwd", "", "Filter sessions whose cwd contains this substring")
	cmd.Flags().IntVar(&limit, "limit", -1, "Maximum rows to return (default: 100 for text --all, 0/unlimited for --json)")
	return cmd
}

func newSearchCmd() *cobra.Command {
	var asJSON bool
	var noSync bool
	var limit int
	cmd := &cobra.Command{
		Use:   "search <query>",
		Short: "Search normalized cross-harness transcripts via SQLite FTS5",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			if !noSync {
				_, _ = indexer.SyncAll(cmd.Context(), st, indexer.SyncOptions{})
			}
			hits, err := st.SearchTranscripts(cmd.Context(), args[0], limit)
			if err != nil {
				return err
			}
			if asJSON {
				return printJSON(map[string]any{"hits": hits})
			}
			if len(hits) == 0 {
				fmt.Println("No matching transcript events.")
				return nil
			}
			for _, h := range hits {
				fmt.Printf("[%s #%d] %s\n", h.SessionURI, h.Seq, h.TextSnippet)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	cmd.Flags().BoolVar(&noSync, "no-sync", false, "Skip incremental host transcript discovery")
	cmd.Flags().IntVar(&limit, "limit", 20, "Maximum hits to return")
	return cmd
}

func newInspectCmd() *cobra.Command {
	var view string
	var turns string
	var maxChars int
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "inspect <session-uri>",
		Short: "Inspect a session transcript progressively (summary | outline | slice)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			_ = indexer.EnsureSessionIndexed(cmd.Context(), st, args[0])
			start, end := 0, 0
			if turns != "" {
				a, b, ok := strings.Cut(turns, ":")
				if ok {
					start, _ = strconv.Atoi(a)
					end, _ = strconv.Atoi(b)
				} else {
					start, _ = strconv.Atoi(turns)
					end = start
				}
			}
			out, err := st.InspectTranscript(cmd.Context(), args[0], view, start, end, maxChars)
			if err != nil {
				return err
			}
			if asJSON {
				return printJSON(out)
			}
			return printJSON(out)
		},
	}
	cmd.Flags().StringVar(&view, "view", "summary", "Granularity: summary | outline | slice")
	cmd.Flags().StringVar(&turns, "turns", "", "Sequence range start:end for slice view")
	cmd.Flags().IntVar(&maxChars, "max-chars", 16384, "Max characters for slice view")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newHandoffCmd() *cobra.Command {
	var targetDriver string
	var budget int
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "handoff <session-uri>",
		Short: "Build a token-budgeted structured handoff packet for another harness",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			_ = indexer.EnsureSessionIndexed(cmd.Context(), st, args[0])
			pkt, err := indexer.BuildHandoff(cmd.Context(), st, args[0], targetDriver, budget)
			if err != nil {
				return err
			}
			if asJSON {
				return printJSON(pkt)
			}
			fmt.Println(pkt.MarkdownPrompt)
			return nil
		},
	}
	cmd.Flags().StringVar(&targetDriver, "driver", "", "Target harness driver (alias: --to)")
	cmd.Flags().StringVar(&targetDriver, "to", "", "Target harness driver")
	cmd.Flags().IntVar(&budget, "budget", 4000, "Approximate token budget")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

// newRunCmd powers Python/TS Workflow SDKs (`agents run --json --driver ... <prompt>`).
func newRunCmd() *cobra.Command {
	var driverName, sessionURI, workspaceMode, role, model, schemaStr, gateStr, cwd string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "run <prompt>",
		Short: "Run a single turn (or gated/schema-validated step) against a driver or existing session",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			schema, err := engine.ParseSchemaArg(schemaStr)
			if err != nil {
				return err
			}
			gate, err := engine.ParseGateArg(gateStr)
			if err != nil {
				return err
			}

			if sessionURI != "" {
				res, err := mgr.SendTurn(cmd.Context(), runtime.TurnRequest{
					SessionURI:   sessionURI,
					Prompt:       args[0],
					OutputSchema: schema,
				})
				if err != nil {
					return err
				}
				if asJSON {
					return printJSON(map[string]any{
						"sessionUri":       sessionURI,
						"turnId":           res.TurnID,
						"status":           res.Status,
						"output":           res.Output,
						"structuredOutput": res.StructuredOutput,
					})
				}
				fmt.Println(res.Output)
				return nil
			}

			exec := &engine.StepExecutor{Store: st, Manager: mgr}
			res, err := workflow.ExecuteWithControls(cmd.Context(), exec, workflow.StepRequest{
				Driver:        driverName,
				Role:          role,
				Cwd:           cwd,
				Prompt:        args[0],
				WorkspaceMode: workspaceMode,
				OutputSchema:  schema,
				Gate:          gate,
			})
			if err != nil {
				return err
			}
			if asJSON {
				return printJSON(res)
			}
			fmt.Println(res.Output)
			return nil
		},
	}
	cmd.Flags().StringVar(&driverName, "driver", "codex", "Target harness driver")
	cmd.Flags().StringVar(&sessionURI, "session", "", "Existing session URI to continue")
	cmd.Flags().StringVar(&workspaceMode, "workspace", "shared", "Workspace mode: shared | git_worktree | readonly")
	cmd.Flags().StringVar(&role, "role", "", "Optional logical role name")
	cmd.Flags().StringVar(&model, "model", "", "Optional model override")
	cmd.Flags().StringVar(&schemaStr, "output-schema", "", "JSON Schema string for structured output validation")
	cmd.Flags().StringVar(&gateStr, "gate", "", "Deterministic gate command or JSON GateSpec")
	cmd.Flags().StringVar(&cwd, "cwd", "", "Working directory")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newSpawnCmd() *cobra.Command {
	var driverName, role, cwd, model, prompt, schemaStr, gateStr string
	var useWorktree, bg, asJSON bool
	cmd := &cobra.Command{
		Use:   "spawn",
		Short: "Spawn a managed session with optional git worktree isolation and background .sock Peer UDS hosting",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if cwd == "" {
				var err error
				cwd, err = os.Getwd()
				if err != nil {
					return err
				}
			}
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()

			var wtHandle *worktree.Handle
			runCwd := cwd
			if useWorktree {
				home, err := paths.HomeDir()
				if err != nil {
					return err
				}
				wtID := fmt.Sprintf("%s-%d", driverName, time.Now().UnixNano())
				if role != "" {
					wtID = role + "-" + wtID
				}
				h, err := worktree.Create(cmd.Context(), cwd, filepath.Join(home, "worktrees"), wtID, "lap/")
				if err != nil {
					return err
				}
				wtHandle = h
				runCwd = h.Path
			}

			if bg {
				exe, err := os.Executable()
				if err != nil {
					return err
				}
				readyFile := filepath.Join(paths.RuntimeDir(), fmt.Sprintf("ready-%d.json", time.Now().UnixNano()))
				if err := paths.EnsureDir(filepath.Dir(readyFile)); err != nil {
					return err
				}
				defer os.Remove(readyFile)

				childArgs := []string{
					"__internal", "serve-session",
					"--driver", driverName,
					"--cwd", runCwd,
					"--ready-file", readyFile,
				}
				if role != "" {
					childArgs = append(childArgs, "--role", role)
				}
				if model != "" {
					childArgs = append(childArgs, "--model", model)
				}
				if prompt != "" {
					childArgs = append(childArgs, "--prompt", prompt)
				}
				if wtHandle != nil {
					b, _ := json.Marshal(engine.WorktreeMeta{
						RepoDir:    wtHandle.RepoDir,
						Path:       wtHandle.Path,
						Branch:     wtHandle.Branch,
						BaseCommit: wtHandle.BaseCommit,
					})
					childArgs = append(childArgs, "--worktree-meta", string(b))
				}

				child := exec.Command(exe, childArgs...)
				child.Env = os.Environ()
				child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
				if err := child.Start(); err != nil {
					return fmt.Errorf("start background session host: %w", err)
				}

				// Wait up to 5s for the detached Peer UDS .sock host to signal readiness.
				deadline := time.Now().Add(5 * time.Second)
				var ready map[string]any
				for time.Now().Before(deadline) {
					if data, err := os.ReadFile(readyFile); err == nil && len(data) > 0 {
						if json.Unmarshal(data, &ready) == nil && ready["sessionUri"] != nil {
							break
						}
					}
					time.Sleep(25 * time.Millisecond)
				}
				if ready == nil {
					_ = child.Process.Kill()
					return fmt.Errorf("timed out waiting for background session host readiness")
				}
				if asJSON {
					return printJSON(ready)
				}
				fmt.Printf("Spawned %s (sock=%s)\n", ready["sessionUri"], ready["socketPath"])
				return nil
			}

			// Foreground synchronous spawn
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			schema, err := engine.ParseSchemaArg(schemaStr)
			if err != nil {
				return err
			}
			gate, err := engine.ParseGateArg(gateStr)
			if err != nil {
				return err
			}

			if gate != nil || schema != nil {
				exec := &engine.StepExecutor{Store: st, Manager: mgr}
				wsMode := "shared"
				if useWorktree {
					// Already created worktree above; run directly inside runCwd and finalize below.
					wsMode = "shared"
				}
				res, err := workflow.ExecuteWithControls(cmd.Context(), exec, workflow.StepRequest{
					Driver:        driverName,
					Role:          role,
					Cwd:           runCwd,
					Prompt:        prompt,
					WorkspaceMode: wsMode,
					OutputSchema:  schema,
					Gate:          gate,
				})
				if err != nil {
					if wtHandle != nil {
						_, _, _ = worktree.Finalize(cmd.Context(), wtHandle, "auto")
					}
					return err
				}
				if wtHandle != nil {
					art, _, _ := worktree.Finalize(cmd.Context(), wtHandle, "auto")
					res.WorktreeArtifact = art
				}
				if asJSON {
					return printJSON(res)
				}
				fmt.Println(res.Output)
				return nil
			}

			res, err := mgr.StartHostedSession(cmd.Context(), runtime.SpawnRequest{
				Driver: driverName,
				Role:   role,
				Cwd:    runCwd,
				Model:  model,
				Prompt: prompt,
			})
			if err != nil {
				if wtHandle != nil {
					_, _, _ = worktree.Finalize(cmd.Context(), wtHandle, "auto")
				}
				return err
			}
			if wtHandle != nil {
				_ = engine.AttachWorktreeMeta(cmd.Context(), st, res.SessionURI, wtHandle)
			}
			if asJSON {
				return printJSON(res)
			}
			fmt.Printf("%s\n%s\n", res.SessionURI, res.Output)
			return nil
		},
	}
	cmd.Flags().StringVar(&driverName, "driver", "codex", "Target harness driver (codex|claude-code|opencode|acp-generic|mock)")
	cmd.Flags().StringVar(&role, "role", "", "Logical role / path segment")
	cmd.Flags().StringVar(&cwd, "cwd", "", "Working directory (defaults to current dir)")
	cmd.Flags().StringVar(&model, "model", "", "Optional model override")
	cmd.Flags().StringVar(&prompt, "prompt", "", "Initial turn prompt")
	cmd.Flags().StringVar(&schemaStr, "schema", "", "Optional JSON Schema for structured output")
	cmd.Flags().StringVar(&gateStr, "gate", "", "Optional deterministic verification gate command or JSON")
	cmd.Flags().BoolVar(&useWorktree, "worktree", false, "Isolate session inside a dedicated Git worktree")
	cmd.Flags().BoolVar(&bg, "bg", false, "Host session in a detached per-session .sock Peer UDS process")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newSendCmd() *cobra.Command {
	var fromURI, delivery, mode string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "send <target-uri> <message>",
		Short: "Send a peer message (over Peer .sock or SQLite mailbox) or execute a turn",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			if mode == "turn" {
				res, err := mgr.SendTurn(cmd.Context(), runtime.TurnRequest{
					SessionURI: args[0],
					Prompt:     args[1],
				})
				if err != nil {
					return err
				}
				if asJSON {
					return printJSON(res)
				}
				fmt.Println(res.Output)
				return nil
			}
			if fromURI == "" {
				fromURI = "lap://cli/user"
			}
			res, err := mgr.RouteMessage(cmd.Context(), runtime.RouteMessageRequest{
				FromURI:  fromURI,
				ToURI:    args[0],
				Body:     args[1],
				Delivery: delivery,
			})
			if err != nil {
				return err
			}
			if asJSON {
				return printJSON(res)
			}
			fmt.Printf("Sent %s (%s)\n", res.MessageID, res.DeliveryActual)
			return nil
		},
	}
	cmd.Flags().StringVar(&fromURI, "from", "", "Sender session URI")
	cmd.Flags().StringVar(&delivery, "delivery", "push", "Delivery preference: push | mailbox")
	cmd.Flags().StringVar(&mode, "mode", "message", "Mode: message | turn")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newSteerCmd() *cobra.Command {
	var expectedTurn, strategy string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "steer <target-uri> <message>",
		Short: "Steer a running turn mid-flight via Peer .sock with expectedTurnId optimistic locking",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			receipt, err := mgr.Steer(cmd.Context(), runtime.SteerRequest{
				SessionURI:     args[0],
				ExpectedTurnID: expectedTurn,
				Message:        args[1],
				Strategy:       strategy,
			})
			if err != nil {
				return err
			}
			if asJSON {
				return printJSON(receipt)
			}
			fmt.Printf("Steer %s (strategy=%s turn=%s)\n", receipt.DeliveryStatus, receipt.EffectiveStrategy, receipt.TurnID)
			return nil
		},
	}
	cmd.Flags().StringVar(&expectedTurn, "turn", "", "Expected active turnId for optimistic locking")
	cmd.Flags().StringVar(&strategy, "strategy", "inject", "Strategy: inject | queue_next | interrupt_and_replace")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newInterruptCmd() *cobra.Command {
	var turnID string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "interrupt <target-uri>",
		Short: "Interrupt an active turn without destroying the session",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			if err := mgr.Interrupt(cmd.Context(), args[0], turnID); err != nil {
				return err
			}
			if asJSON {
				return printJSON(map[string]any{"interrupted": true, "sessionUri": args[0]})
			}
			fmt.Printf("Interrupted %s\n", args[0])
			return nil
		},
	}
	cmd.Flags().StringVar(&turnID, "turn", "", "Optional specific turnId")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newStopCmd() *cobra.Command {
	var cleanup string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "stop <target-uri>",
		Short: "Stop a managed session and finalize its git worktree (auto prunes clean, preserves dirty)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			sess, _ := st.GetSession(cmd.Context(), args[0])
			wt := engine.ExtractWorktreeMeta(sess)

			_ = mgr.Stop(cmd.Context(), args[0])

			var art *worktree.Artifact
			var pruned bool
			if wt != nil {
				art, pruned, err = worktree.Finalize(cmd.Context(), wt, cleanup)
				if err != nil {
					return err
				}
			}
			out := map[string]any{
				"stopped":          true,
				"sessionUri":       args[0],
				"pruned":           pruned,
				"worktreeArtifact": art,
			}
			if asJSON {
				return printJSON(out)
			}
			if art != nil {
				fmt.Printf("Stopped %s (preserved dirty worktree %s on branch %s)\n", args[0], art.Path, art.Branch)
			} else if pruned {
				fmt.Printf("Stopped %s (pruned clean worktree)\n", args[0])
			} else {
				fmt.Printf("Stopped %s\n", args[0])
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&cleanup, "cleanup", "auto", "Worktree cleanup policy: auto | force | keep")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newAdoptCmd() *cobra.Command {
	var onConflict, prompt string
	var desktop, bg, asJSON bool
	cmd := &cobra.Command{
		Use:   "adopt <session-uri>",
		Short: "Adopt a legacy/desktop session (resume, queue, fork, or hand off to Claude Desktop)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			res, err := mgr.Adopt(cmd.Context(), runtime.AdoptRequest{
				SessionURI: args[0],
				OnConflict: onConflict,
				Prompt:     prompt,
				Desktop:    desktop,
				Background: bg,
			})
			if err != nil {
				return err
			}
			if asJSON {
				return printJSON(res)
			}
			fmt.Printf("Adopted %s (%s)\n%s\n", res.SessionURI, res.Mode, res.Output)
			return nil
		},
	}
	cmd.Flags().StringVar(&onConflict, "on-conflict", "fork", "Conflict policy on active writer: fork | queue | error")
	cmd.Flags().StringVar(&prompt, "prompt", "", "Optional prompt to send upon adoption")
	cmd.Flags().BoolVar(&desktop, "desktop", false, "Open Claude session in Claude Desktop App Code Tab")
	cmd.Flags().BoolVar(&bg, "bg", false, "Resume Claude session in background")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newInboxCmd() *cobra.Command {
	var ack, asJSON bool
	var limit int
	cmd := &cobra.Command{
		Use:   "inbox <recipient-uri>",
		Short: "Read unacknowledged mailbox messages for a peer session",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			msgs, err := st.InboxMessages(cmd.Context(), args[0], limit)
			if err != nil {
				return err
			}
			if ack && len(msgs) > 0 {
				ids := make([]string, 0, len(msgs))
				for _, m := range msgs {
					ids = append(ids, m.ID)
				}
				_, _ = st.AckMessages(cmd.Context(), ids)
			}
			if asJSON {
				return printJSON(map[string]any{"messages": msgs})
			}
			for _, m := range msgs {
				fmt.Printf("[%s from %s] %s\n", m.ID, m.FromURI, m.Body)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&ack, "ack", false, "Mark fetched messages as acknowledged")
	cmd.Flags().IntVar(&limit, "limit", 50, "Maximum messages to fetch")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newTaskCmd() *cobra.Command {
	taskCmd := &cobra.Command{
		Use:   "task",
		Short: "Shared SQLite DAG task board (create | claim | update | list)",
	}

	var teamID, subject, desc, blockedBy, status, ownerURI, resultJSON string
	var asJSON bool

	createCmd := &cobra.Command{
		Use:   "create",
		Short: "Create a task in the shared task board",
		RunE: func(cmd *cobra.Command, _ []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			id := fmt.Sprintf("task-%d", time.Now().UnixNano())
			t := &store.Task{
				ID:            id,
				TeamID:        teamID,
				Subject:       subject,
				Description:   desc,
				Status:        "pending",
				BlockedByJSON: blockedBy,
			}
			if err := st.CreateTask(cmd.Context(), t); err != nil {
				return err
			}
			if asJSON {
				return printJSON(t)
			}
			fmt.Printf("Created task %s\n", t.ID)
			return nil
		},
	}
	createCmd.Flags().StringVar(&teamID, "team", "default", "Team ID")
	createCmd.Flags().StringVar(&subject, "subject", "", "Task subject")
	createCmd.Flags().StringVar(&desc, "description", "", "Task description")
	createCmd.Flags().StringVar(&blockedBy, "blocked-by", "[]", "JSON array of prerequisite task IDs")
	createCmd.Flags().BoolVar(&asJSON, "json", false, "Emit JSON")
	_ = createCmd.MarkFlagRequired("subject")

	claimCmd := &cobra.Command{
		Use:   "claim <task-id>",
		Short: "Atomically claim an unblocked pending task",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			ok, err := st.ClaimTask(cmd.Context(), args[0], ownerURI)
			if err != nil {
				return err
			}
			return printJSON(map[string]any{"taskId": args[0], "claimed": ok})
		},
	}
	claimCmd.Flags().StringVar(&ownerURI, "owner", "lap://cli/user", "Claiming session URI")

	updateCmd := &cobra.Command{
		Use:   "update <task-id>",
		Short: "Update a task status and optional result JSON",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			if err := st.UpdateTask(cmd.Context(), args[0], status, resultJSON); err != nil {
				return err
			}
			return printJSON(map[string]any{"taskId": args[0], "status": status})
		},
	}
	updateCmd.Flags().StringVar(&status, "status", "completed", "New status")
	updateCmd.Flags().StringVar(&resultJSON, "result", "", "Optional result JSON")

	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List tasks in the shared task board",
		RunE: func(cmd *cobra.Command, _ []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			tasks, err := st.ListTasks(cmd.Context(), teamID, status)
			if err != nil {
				return err
			}
			return printJSON(map[string]any{"tasks": tasks})
		},
	}
	listCmd.Flags().StringVar(&teamID, "team", "", "Filter by team ID")
	listCmd.Flags().StringVar(&status, "status", "", "Filter by status")

	taskCmd.AddCommand(createCmd, claimCmd, updateCmd, listCmd)
	return taskCmd
}

func newWorkflowCmd() *cobra.Command {
	wfCmd := &cobra.Command{
		Use:   "workflow",
		Short: "Run pooled batch fan-outs or declarative/code-driven dynamic workflows",
	}

	var csvPath, idCol, driverName, promptTpl, wsMode, failPolicy, schemaStr, gateStr, cwd string
	var maxConc int
	var asJSON bool
	fanoutCmd := &cobra.Command{
		Use:   "fanout",
		Short: "Execute pooled parallel subagents over CSV or JSON items",
		RunE: func(cmd *cobra.Command, _ []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			schema, err := engine.ParseSchemaArg(schemaStr)
			if err != nil {
				return err
			}
			gate, err := engine.ParseGateArg(gateStr)
			if err != nil {
				return err
			}
			exec := &engine.StepExecutor{Store: st, Manager: mgr}
			res, err := workflow.RunFanout(cmd.Context(), exec, workflow.FanoutSpec{
				CSVPath:        csvPath,
				IDColumn:       idCol,
				Driver:         driverName,
				Cwd:            cwd,
				PromptTemplate: promptTpl,
				WorkspaceMode:  wsMode,
				FailurePolicy:  failPolicy,
				MaxConcurrency: maxConc,
				OutputSchema:   schema,
				Gate:           gate,
			})
			if err != nil {
				return err
			}
			if asJSON {
				return printJSON(res)
			}
			fmt.Printf("Fanout finished: total=%d succeeded=%d failed=%d\n", res.Total, res.Succeeded, res.Failed)
			return nil
		},
	}
	fanoutCmd.Flags().StringVar(&csvPath, "csv", "", "Path to CSV file of items")
	fanoutCmd.Flags().StringVar(&idCol, "id-column", "id", "CSV column used as item ID")
	fanoutCmd.Flags().StringVar(&driverName, "driver", "codex", "Target harness driver")
	fanoutCmd.Flags().StringVar(&promptTpl, "prompt", "", "Prompt template with {column} placeholders")
	fanoutCmd.Flags().StringVar(&wsMode, "workspace", "shared", "Workspace mode: shared | git_worktree | readonly")
	fanoutCmd.Flags().StringVar(&failPolicy, "failure-policy", "partial_ok", "fail_fast | partial_ok")
	fanoutCmd.Flags().IntVar(&maxConc, "max-concurrency", 4, "Max parallel workers")
	fanoutCmd.Flags().StringVar(&schemaStr, "schema", "", "Optional JSON Schema")
	fanoutCmd.Flags().StringVar(&gateStr, "gate", "", "Optional deterministic gate command")
	fanoutCmd.Flags().StringVar(&cwd, "cwd", "", "Working directory")
	fanoutCmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	_ = fanoutCmd.MarkFlagRequired("prompt")

	var argsJSON string
	runWfCmd := &cobra.Command{
		Use:   "run <workflow.yaml|workflow.py|workflow.mjs>",
		Short: "Execute a declarative YAML DAG or code-driven Python/JS workflow script",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			wfArgs := map[string]any{}
			if strings.TrimSpace(argsJSON) != "" {
				if err := json.Unmarshal([]byte(argsJSON), &wfArgs); err != nil {
					return fmt.Errorf("parse --args: %w", err)
				}
			}
			exe, _ := os.Executable()
			exec := &engine.StepExecutor{Store: st, Manager: mgr}
			res, err := workflow.RunFile(cmd.Context(), exec, args[0], wfArgs, exe)
			if err != nil {
				return err
			}
			return printJSON(res)
		},
	}
	runWfCmd.Flags().StringVar(&argsJSON, "args", "", "JSON object of workflow input arguments")
	runWfCmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")

	wfCmd.AddCommand(fanoutCmd, runWfCmd)
	return wfCmd
}

func newHookCheckCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "hook-check",
		Short: "Claude Code / Desktop Code Tab lifecycle hook handler (registers peer & injects unread LAP messages)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			return runtime.HandleHookCheck(cmd.Context(), st, os.Stdin, os.Stdout)
		},
	}
}

func newAPICmd() *cobra.Command {
	apiCmd := &cobra.Command{
		Use:   "api",
		Short: "Self-documenting LAP v0.1 RPC catalog (list / describe)",
	}

	var listJSON bool
	listCmd := &cobra.Command{
		Use:   "list",
		Short: "List all LAP v0.1 RPC methods and notifications",
		RunE: func(_ *cobra.Command, _ []string) error {
			if listJSON {
				_, err := os.Stdout.Write(spec.MethodsV01JSON)
				return err
			}
			var cat struct {
				Methods []struct {
					Method  string `json:"method"`
					Kind    string `json:"kind"`
					Summary string `json:"summary"`
				} `json:"methods"`
			}
			if err := json.Unmarshal(spec.MethodsV01JSON, &cat); err != nil {
				return err
			}
			for _, m := range cat.Methods {
				fmt.Printf("%-22s %-12s %s\n", m.Method, m.Kind, m.Summary)
			}
			return nil
		},
	}
	listCmd.Flags().BoolVar(&listJSON, "json", false, "Emit machine-readable JSON")

	describeCmd := &cobra.Command{
		Use:   "describe <method>",
		Short: "Print the exact JSON schema contract for a LAP RPC method",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			var cat struct {
				Methods []map[string]any `json:"methods"`
			}
			if err := json.Unmarshal(spec.MethodsV01JSON, &cat); err != nil {
				return err
			}
			for _, m := range cat.Methods {
				if m["method"] == args[0] {
					return printJSON(m)
				}
			}
			return fmt.Errorf("unknown LAP method: %s", args[0])
		},
	}

	apiCmd.AddCommand(listCmd, describeCmd)
	return apiCmd
}

func newMCPCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "mcp",
		Short: "Run the compact LAP stdio MCP server",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return mcpserver.ServeStdio(cmd.Context(), version)
		},
	}
}

func newInternalCmd() *cobra.Command {
	internalCmd := &cobra.Command{
		Use:    "__internal",
		Hidden: true,
	}
	skillCmd := &cobra.Command{
		Use:   "skill",
		Short: "Print the version-synced Agent Skill guide",
		Run: func(_ *cobra.Command, _ []string) {
			fmt.Print(skill.FullGuide(version))
		},
	}

	var driverName, cwd, role, model, prompt, readyFile, wtMetaJSON string
	serveSessionCmd := &cobra.Command{
		Use:   "serve-session",
		Short: "Host a single managed session over its Peer Unix Domain Socket (.sock) until stopped",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stopSig := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, syscall.SIGINT)
			defer stopSig()

			st, err := openStore(ctx)
			if err != nil {
				return err
			}
			defer st.Close()

			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			res, err := mgr.StartHostedSession(ctx, runtime.SpawnRequest{
				Driver:      driverName,
				Role:        role,
				Cwd:         cwd,
				Model:       model,
				EmitOSC7501: os.Getenv("LAP_EMIT_OSC7501") == "1",
			})
			if err != nil {
				return err
			}
			if wtMetaJSON != "" {
				var wm engine.WorktreeMeta
				if json.Unmarshal([]byte(wtMetaJSON), &wm) == nil {
					_ = engine.AttachWorktreeMeta(ctx, st, res.SessionURI, &worktree.Handle{
						RepoDir:    wm.RepoDir,
						Path:       wm.Path,
						Branch:     wm.Branch,
						BaseCommit: wm.BaseCommit,
					})
				}
			}

			turnDone := make(chan struct{})
			initialTurnID := ""
			if prompt != "" {
				go func() {
					defer close(turnDone)
					_, _ = mgr.SendTurn(ctx, runtime.TurnRequest{
						SessionURI: res.SessionURI,
						Prompt:     prompt,
					})
				}()
				// Wait briefly for PeerHost to record the real activeTurnId via its .sock UDS before writing readyFile.
				deadline := time.Now().Add(1 * time.Second)
				for time.Now().Before(deadline) {
					if raw, err := rpc.CallUnix(ctx, res.SocketPath, "status.get", nil); err == nil {
						var stInfo struct {
							ActiveTurnID string `json:"activeTurnId"`
						}
						if json.Unmarshal(raw, &stInfo) == nil && stInfo.ActiveTurnID != "" {
							initialTurnID = stInfo.ActiveTurnID
							break
						}
					}
					time.Sleep(10 * time.Millisecond)
				}
			} else {
				close(turnDone)
			}

			if readyFile != "" {
				payload, _ := json.Marshal(map[string]any{
					"sessionUri":   res.SessionURI,
					"driver":       res.Driver,
					"ownership":    res.Ownership,
					"workspaceDir": res.WorkspaceDir,
					"socketPath":   res.SocketPath,
					"pid":          os.Getpid(),
					"turnId":       initialTurnID,
				})
				_ = os.WriteFile(readyFile, payload, 0o600)
			}

			// Stay alive until stopped over Peer UDS (`session.stop`) or OS signal.
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return nil
				case <-ticker.C:
					if sess, err := st.GetSession(ctx, res.SessionURI); err == nil && sess.Status == "stopped" {
						return nil
					}
				}
			}
		},
	}
	serveSessionCmd.Flags().StringVar(&driverName, "driver", "mock", "Driver name")
	serveSessionCmd.Flags().StringVar(&cwd, "cwd", ".", "Working dir")
	serveSessionCmd.Flags().StringVar(&role, "role", "", "Role")
	serveSessionCmd.Flags().StringVar(&model, "model", "", "Model")
	serveSessionCmd.Flags().StringVar(&prompt, "prompt", "", "Initial prompt")
	serveSessionCmd.Flags().StringVar(&readyFile, "ready-file", "", "Readiness JSON output path")
	serveSessionCmd.Flags().StringVar(&wtMetaJSON, "worktree-meta", "", "Serialized WorktreeMeta JSON")

	internalCmd.AddCommand(skillCmd, serveSessionCmd)
	return internalCmd
}

func claudeSkillStubPath() string {
	if v := strings.TrimSpace(os.Getenv("LAP_CLAUDE_SKILL_PATH")); v != "" {
		return v
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".claude", "skills", "agents", "SKILL.md")
}

func newSkillCmd() *cobra.Command {
	skillCmd := &cobra.Command{
		Use:   "skill",
		Short: "Print the full version-exact agent guide (playwriter/rex style), or install/remove the Skill stub",
		Run: func(_ *cobra.Command, _ []string) {
			fmt.Print(skill.FullGuide(version))
		},
	}

	var withClaude bool
	installCmd := &cobra.Command{
		Use:   "install",
		Short: "Install the lightweight LAP Skill stub into ~/.agents/skills/agents/SKILL.md",
		RunE: func(_ *cobra.Command, _ []string) error {
			stubPath, err := paths.SkillStubPath()
			if err != nil {
				return err
			}
			if err := paths.EnsureDir(filepath.Dir(stubPath)); err != nil {
				return err
			}
			if err := os.WriteFile(stubPath, []byte(skill.StubMarkdown()), 0o644); err != nil {
				return err
			}
			fmt.Printf("Installed LAP Skill stub at %s\n", stubPath)
			if withClaude {
				if cp := claudeSkillStubPath(); cp != "" {
					if err := paths.EnsureDir(filepath.Dir(cp)); err != nil {
						return err
					}
					if err := os.WriteFile(cp, []byte(skill.StubMarkdown()), 0o644); err != nil {
						return err
					}
					fmt.Printf("Installed Claude Skill stub at %s\n", cp)
				}
			}
			return nil
		},
	}
	installCmd.Flags().BoolVar(&withClaude, "claude", false, "Also install stub into ~/.claude/skills/agents/SKILL.md")

	removeCmd := &cobra.Command{
		Use:   "remove",
		Short: "Remove installed LAP Skill stubs",
		RunE: func(_ *cobra.Command, _ []string) error {
			if stubPath, err := paths.SkillStubPath(); err == nil {
				_ = os.Remove(stubPath)
				fmt.Printf("Removed %s\n", stubPath)
			}
			if cp := claudeSkillStubPath(); cp != "" {
				if _, err := os.Stat(cp); err == nil {
					_ = os.Remove(cp)
					fmt.Printf("Removed %s\n", cp)
				}
			}
			return nil
		},
	}

	skillCmd.AddCommand(installCmd, removeCmd)
	return skillCmd
}

func newSetupCmd() *cobra.Command {
	var dryRun, doSkill, doClaude, doCodex, doAll, asJSON bool
	cmd := &cobra.Command{
		Use:   "setup",
		Short: "One-command onboarding to wire LAP CLI, Skill, and MCP server into local coding agents",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if doAll || (!doSkill && !doClaude && !doCodex) {
				doSkill = true
				if doAll {
					doClaude = true
					doCodex = true
				}
			}
			exe, err := os.Executable()
			if err != nil || strings.TrimSpace(exe) == "" {
				exe = "agents"
			}
			dbPath, err := paths.StateDBPath()
			if err != nil {
				return err
			}
			stubPath, err := paths.SkillStubPath()
			if err != nil {
				return err
			}
			claudeStub := claudeSkillStubPath()

			plan := map[string]any{
				"dryRun":     dryRun,
				"binary":     exe,
				"stateDb":    dbPath,
				"skillStub":  stubPath,
				"skillsCli":  "npx skills add OffloopHQ/local-agent-protocol",
				"actions":    []map[string]any{},
				"claudeHook": map[string]any{
					"PreToolUse": []map[string]any{{
						"matcher": "*",
						"hooks": []map[string]any{{
							"type":    "command",
							"command": exe + " hook-check --event PreToolUse",
						}},
					}},
				},
			}
			actions := []map[string]any{}

			if !dryRun {
				if st, err := store.Open(cmd.Context(), dbPath); err != nil {
					return err
				} else {
					_ = st.Close()
				}
			}
			actions = append(actions, map[string]any{"target": "state-db", "path": dbPath, "applied": !dryRun})

			if doSkill {
				if !dryRun {
					if err := paths.EnsureDir(filepath.Dir(stubPath)); err != nil {
						return err
					}
					if err := os.WriteFile(stubPath, []byte(skill.StubMarkdown()), 0o644); err != nil {
						return err
					}
				}
				actions = append(actions, map[string]any{"target": "agents-skill", "path": stubPath, "applied": !dryRun})
			}

			if doClaude {
				if claudeStub != "" {
					if !dryRun {
						if err := paths.EnsureDir(filepath.Dir(claudeStub)); err != nil {
							return err
						}
						if err := os.WriteFile(claudeStub, []byte(skill.StubMarkdown()), 0o644); err != nil {
							return err
						}
					}
					actions = append(actions, map[string]any{"target": "claude-skill", "path": claudeStub, "applied": !dryRun})
				}
				claudeMCPCmd := []string{"claude", "mcp", "add", "-s", "user", "lap", "--", exe, "mcp"}
				applied := false
				var errMsg string
				if !dryRun {
					if _, lookErr := exec.LookPath("claude"); lookErr == nil {
						if out, runErr := exec.CommandContext(cmd.Context(), claudeMCPCmd[0], claudeMCPCmd[1:]...).CombinedOutput(); runErr != nil {
							errMsg = strings.TrimSpace(string(out))
						} else {
							applied = true
						}
					} else {
						errMsg = "claude CLI not found in PATH"
					}
				}
				actions = append(actions, map[string]any{
					"target":  "claude-mcp",
					"command": strings.Join(claudeMCPCmd, " "),
					"applied": applied,
					"note":    errMsg,
				})
			}

			if doCodex {
				codexMCPCmd := []string{"codex", "mcp", "add", "lap", "--", exe, "mcp"}
				applied := false
				var errMsg string
				if !dryRun {
					if _, lookErr := exec.LookPath("codex"); lookErr == nil {
						if out, runErr := exec.CommandContext(cmd.Context(), codexMCPCmd[0], codexMCPCmd[1:]...).CombinedOutput(); runErr != nil {
							errMsg = strings.TrimSpace(string(out))
						} else {
							applied = true
						}
					} else {
						errMsg = "codex CLI not found in PATH"
					}
				}
				actions = append(actions, map[string]any{
					"target":  "codex-mcp",
					"command": strings.Join(codexMCPCmd, " "),
					"applied": applied,
					"note":    errMsg,
				})
			}

			plan["actions"] = actions
			if asJSON {
				return printJSON(plan)
			}
			mode := "Applied"
			if dryRun {
				mode = "Dry-run plan"
			}
			fmt.Printf("LAP setup (%s):\n", mode)
			for _, a := range actions {
				if cmdStr, ok := a["command"].(string); ok {
					fmt.Printf("  - [%s] %s\n", a["target"], cmdStr)
				} else {
					fmt.Printf("  - [%s] %s\n", a["target"], a["path"])
				}
			}
			fmt.Printf("  - [skills-cli] npx skills add OffloopHQ/local-agent-protocol\n")
			return nil
		},
	}
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Preview setup actions without modifying files or MCP configs")
	cmd.Flags().BoolVar(&doSkill, "skill", false, "Install ~/.agents/skills/agents/SKILL.md stub")
	cmd.Flags().BoolVar(&doClaude, "claude", false, "Install Claude Code Skill stub and register `agents mcp`")
	cmd.Flags().BoolVar(&doCodex, "codex", false, "Register `agents mcp` in Codex CLI/Desktop")
	cmd.Flags().BoolVar(&doAll, "all", false, "Configure Skill + Claude Code + Codex MCP together")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
