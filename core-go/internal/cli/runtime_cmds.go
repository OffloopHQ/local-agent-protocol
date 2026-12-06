package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/engine"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/skill"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/workflow"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/worktree"
)

func newRunCmd() *cobra.Command {
	var driverName, sessionURI, workspaceMode, role, model, schemaStr, gateStr, cwd string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "run <prompt>",
		Short: "Execute a single turn (optionally with worktree, JSON Schema validation, and deterministic gate)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			switch strings.ToLower(strings.TrimSpace(workspaceMode)) {
			case "", "shared", "git_worktree", "worktree", "readonly":
			default:
				return fmt.Errorf("invalid --workspace %q (expected shared|git_worktree|readonly)", workspaceMode)
			}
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
				if wantsJSON(cmd, asJSON) {
					return printJSON(map[string]any{
						"sessionUri":       sessionURI,
						"turnId":           res.TurnID,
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
			if wantsJSON(cmd, asJSON) {
				return printJSON(res)
			}
			fmt.Println(res.Output)
			return nil
		},
	}
	cmd.Flags().StringVar(&driverName, "driver", "codex", "Target harness driver (codex|claude-code|opencode|antigravity|acp-generic|mock)")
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
				configureDetached(child)
				if err := child.Start(); err != nil {
					return fmt.Errorf("start background session host: %w", err)
				}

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
				if wantsJSON(cmd, asJSON) {
					return printJSON(ready)
				}
				fmt.Printf("Spawned %s (sock=%s)\n", ready["sessionUri"], ready["socketPath"])
				return nil
			}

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
				res, err := workflow.ExecuteWithControls(cmd.Context(), exec, workflow.StepRequest{
					Driver:        driverName,
					Role:          role,
					Cwd:           runCwd,
					Prompt:        prompt,
					WorkspaceMode: "shared",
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
				if wantsJSON(cmd, asJSON) {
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
			if wantsJSON(cmd, asJSON) {
				return printJSON(res)
			}
			fmt.Printf("%s\n%s\n", res.SessionURI, res.Output)
			return nil
		},
	}
	cmd.Flags().StringVar(&driverName, "driver", "codex", "Target harness driver (codex|claude-code|opencode|antigravity|acp-generic|mock)")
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
		Short: "Send a peer message (pushed live over .sock UDS when reachable, or queued in SQLite mailbox)",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if _, err := runtime.NormalizeMessageDelivery(delivery); err != nil {
				return err
			}
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			res, err := mgr.RouteMessage(cmd.Context(), runtime.RouteMessageRequest{
				FromURI:  fromURI,
				ToURI:    args[0],
				Body:     args[1],
				Delivery: delivery,
				Channel:  mode,
			})
			if err != nil {
				return err
			}
			if wantsJSON(cmd, asJSON) {
				return printJSON(res)
			}
			fmt.Printf("Message %s delivered (%s)\n", res.MessageID, res.DeliveryActual)
			return nil
		},
	}
	cmd.Flags().StringVar(&fromURI, "from", "lap://cli/user", "Sender session URI")
	cmd.Flags().StringVar(&delivery, "delivery", "auto", "Delivery mode: auto | push | queue")
	cmd.Flags().StringVar(&mode, "channel", "direct", "Logical message channel")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newSteerCmd() *cobra.Command {
	var expectedTurnID, strategy string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "steer <target-uri> <message>",
		Short: "Optimistically steer an active turn over its .sock Peer UDS (requires --turn for strict lock)",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			if _, err := runtime.NormalizeSteerStrategy(strategy); err != nil {
				return err
			}
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			receipt, err := mgr.Steer(cmd.Context(), runtime.SteerRequest{
				SessionURI:     args[0],
				ExpectedTurnID: expectedTurnID,
				Message:        args[1],
				Strategy:       strategy,
			})
			if err != nil {
				return err
			}
			if wantsJSON(cmd, asJSON) {
				return printJSON(receipt)
			}
			fmt.Printf("Steer %s: %s (strategy=%s)\n", receipt.TurnID, receipt.DeliveryStatus, receipt.EffectiveStrategy)
			return nil
		},
	}
	cmd.Flags().StringVar(&expectedTurnID, "turn", "", "Expected active turnId for optimistic concurrency guard")
	cmd.Flags().StringVar(&strategy, "strategy", "inject", "Steering strategy: inject | queue_next | interrupt_and_replace")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newInterruptCmd() *cobra.Command {
	var turnID string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "interrupt <target-uri>",
		Short: "Interrupt the active turn of a hosted session over its .sock Peer UDS",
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
			if wantsJSON(cmd, asJSON) {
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

func newWaitCmd() *cobra.Command {
	var timeoutStr, notifyURI string
	var bg, asJSON bool
	cmd := &cobra.Command{
		Use:   "wait <session-uri>",
		Short: "Wait for a managed or external session to complete (works as a background wakeup task or detached --bg --notify watcher)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			timeout, err := time.ParseDuration(timeoutStr)
			if err != nil {
				return fmt.Errorf("invalid --timeout %q: %w", timeoutStr, err)
			}

			if bg {
				if notifyURI == "" {
					return fmt.Errorf("--notify <session-uri> is required with --bg")
				}
				exe, err := os.Executable()
				if err != nil {
					return err
				}
				child := exec.Command(exe, "__internal", "watch-session",
					"--target", args[0],
					"--notify", notifyURI,
					"--timeout", timeout.String(),
				)
				child.Env = os.Environ()
				configureDetached(child)
				if err := child.Start(); err != nil {
					return fmt.Errorf("start background watcher: %w", err)
				}
				out := map[string]any{
					"watchingInBackground": true,
					"targetUri":            args[0],
					"notifySessionUri":     notifyURI,
					"pid":                  child.Process.Pid,
					"timeout":              timeout.String(),
				}
				if wantsJSON(cmd, asJSON) {
					return printJSON(out)
				}
				fmt.Printf("Watching %s in background (pid=%d); will notify %s on completion.\n", args[0], child.Process.Pid, notifyURI)
				return nil
			}

			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			res, err := engine.WaitForCompletion(cmd.Context(), st, mgr, engine.WatchOptions{
				SessionURI: args[0],
				Timeout:    timeout,
			})
			if err != nil {
				return err
			}

			if !res.TimedOut && notifyURI != "" {
				delivery, _, dErr := engine.DeliverWatchNotification(cmd.Context(), st, mgr, res, notifyURI)
				if dErr == nil {
					res.NotifySessionURI = notifyURI
					res.NotifyDelivery = delivery
				}
			}

			if wantsJSON(cmd, asJSON) {
				return printJSON(res)
			}
			fmt.Printf("Session %s finished (%s, timedOut=%t)\n", res.Session.SessionURI, res.Session.Status, res.TimedOut)
			if res.Worktree != nil {
				fmt.Printf("Worktree: %s (dirty=%t, commitsAhead=%d, changedFiles=%d)\n",
					res.Worktree.Branch, res.Worktree.Dirty, res.Worktree.CommitsAhead, len(res.Worktree.ChangedFiles))
			}
			if res.LatestOutput != "" {
				fmt.Printf("\n%s\n", res.LatestOutput)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&timeoutStr, "timeout", "30m", "Maximum time to wait (e.g. '5m', '1h', '0s' for no timeout)")
	cmd.Flags().StringVar(&notifyURI, "notify", "", "Optional recipient session URI to notify upon completion")
	cmd.Flags().BoolVar(&bg, "bg", false, "Run watcher in a detached background process (requires --notify)")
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
			switch strings.ToLower(strings.TrimSpace(cleanup)) {
			case "", "auto", "force", "keep":
			default:
				return fmt.Errorf("invalid --cleanup %q (expected auto|force|keep)", cleanup)
			}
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
			if wantsJSON(cmd, asJSON) {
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
			if _, err := runtime.NormalizeOnConflict(onConflict); err != nil {
				return err
			}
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
			if wantsJSON(cmd, asJSON) {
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
			if limit < 0 {
				return fmt.Errorf("invalid --limit %d: must be >= 0", limit)
			}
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
			if wantsJSON(cmd, asJSON) {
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
			if wantsJSON(cmd, asJSON) {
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
			if wantsJSON(cmd, asJSON) {
				return printJSON(map[string]any{"tasks": tasks})
			}
			ui := newTerminalUI(os.Stdout)
			if len(tasks) == 0 {
				ui.line(ui.style(ui.muted, "No tasks found."))
				return nil
			}
			rows := make([][]string, 0, len(tasks))
			for _, t := range tasks {
				rows = append(rows, []string{t.ID, t.TeamID, ui.statusBadge(t.Status), t.OwnerURI, t.Subject})
			}
			ui.renderTable([]string{"ID", "TEAM", "STATUS", "OWNER", "SUBJECT"}, rows)
			return nil
		},
	}
	listCmd.Flags().StringVar(&teamID, "team", "", "Filter by team ID")
	listCmd.Flags().StringVar(&status, "status", "", "Filter by status")
	listCmd.Flags().BoolVar(&asJSON, "json", false, "Emit JSON")

	taskCmd.AddCommand(createCmd, claimCmd, updateCmd, listCmd)
	return taskCmd
}

func newHookCheckCmd() *cobra.Command {
	var eventName string
	cmd := &cobra.Command{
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
	cmd.Flags().StringVar(&eventName, "event", "", "Optional hook event name (PreToolUse | UserPromptSubmit)")
	return cmd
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
			fmt.Print(skill.FullGuide(buildinfo.Version()))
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

	var watchTarget, watchNotify, watchTimeoutStr string
	watchSessionCmd := &cobra.Command{
		Use:   "watch-session",
		Short: "Wait for a target session to complete and deliver a completion notification to the notify session",
		RunE: func(cmd *cobra.Command, _ []string) error {
			timeout, err := time.ParseDuration(watchTimeoutStr)
			if err != nil || timeout <= 0 {
				timeout = 2 * time.Hour
			}
			ctx, stopSig := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, syscall.SIGINT)
			defer stopSig()

			st, err := openStore(ctx)
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			res, err := engine.WaitForCompletion(ctx, st, mgr, engine.WatchOptions{
				SessionURI: watchTarget,
				Timeout:    timeout,
			})
			if err != nil || res == nil || res.TimedOut {
				return err
			}
			_, _, err = engine.DeliverWatchNotification(ctx, st, mgr, res, watchNotify)
			return err
		},
	}
	watchSessionCmd.Flags().StringVar(&watchTarget, "target", "", "Target session URI to watch")
	watchSessionCmd.Flags().StringVar(&watchNotify, "notify", "", "Recipient session URI to notify on completion")
	watchSessionCmd.Flags().StringVar(&watchTimeoutStr, "timeout", "2h", "Maximum watch duration")

	internalCmd.AddCommand(skillCmd, serveSessionCmd, watchSessionCmd)
	return internalCmd
}
