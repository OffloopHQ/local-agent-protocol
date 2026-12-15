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
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/skill"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/workflow"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/worktree"
)

func startDetachedWatchWorker(subID string) {
	if strings.TrimSpace(subID) == "" {
		return
	}
	exe, err := os.Executable()
	if err != nil || exe == "" {
		return
	}
	child := exec.Command(exe, "__internal", "watch-session", "--sub", subID)
	child.Env = os.Environ()
	configureDetached(child)
	_ = child.Start()
}

func resolveCLICallerURI(ctx context.Context, st *store.Store, explicitNotify, targetURI string) (string, string) {
	if explicit := strings.TrimSpace(explicitNotify); explicit != "" && !engine.IsSyntheticCallerURI(explicit) {
		if canonical, _ := st.SessionIdentityAliases(ctx, explicit); canonical != "" {
			return canonical, ""
		}
		return explicit, ""
	}
	if fromEnv := engine.InferCallerSessionURIFromEnv(ctx, st, targetURI); fromEnv != "" {
		return fromEnv, ""
	}
	return "", "no caller session set (pass --notify <session-uri> or set LAP_CALLER_SESSION_URI to enable automatic pushback)"
}

func newRunCmd() *cobra.Command {
	var driverName, sessionURI, workspaceMode, role, model, schemaStr, gateStr, cwd, notifyURI, eventsCSV string
	var autoSubscribe, continuous, bg, asJSON bool
	cmd := &cobra.Command{
		Use:   "run <prompt>",
		Short: "Execute a single turn (optionally with worktree, JSON Schema validation, deterministic gate, and automatic task subscription)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			switch strings.ToLower(strings.TrimSpace(workspaceMode)) {
			case "", "shared", "git_worktree", "worktree", "readonly":
			default:
				return fmt.Errorf("invalid --workspace %q (expected shared|git_worktree|readonly)", workspaceMode)
			}
			var eventList []string
			if strings.TrimSpace(eventsCSV) != "" {
				if _, _, _, fErr := store.NormalizeEventFilter([]string{eventsCSV}, nil); fErr != nil {
					return fErr
				}
				eventList = []string{eventsCSV}
			}
			var continuousPtr *bool
			if cmd.Flags().Changed("continuous") {
				c := continuous
				continuousPtr = &c
			}
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			engine.ReconcileSubscriptions(cmd.Context(), st, mgr, startDetachedWatchWorker)

			schema, err := engine.ParseSchemaArg(schemaStr)
			if err != nil {
				return err
			}
			gate, err := engine.ParseGateArg(gateStr)
			if err != nil {
				return err
			}

			if sessionURI != "" {
				canonicalURI, _ := st.SessionIdentityAliases(cmd.Context(), sessionURI)
				targetURI := sessionURI
				if canonicalURI != "" {
					targetURI = canonicalURI
				}
				sess, _ := st.GetSession(cmd.Context(), targetURI)
				if sess != nil {
					targetURI = sess.SessionURI
				}
				var preTurnSeq int64
				if preSnap, pErr := engine.ProbeSessionTurnState(cmd.Context(), st, mgr, targetURI); pErr == nil && preSnap != nil {
					preTurnSeq = preSnap.TurnSeq
				}
				callerURI, skipReason := resolveCLICallerURI(cmd.Context(), st, notifyURI, targetURI)

				if bg {
					if vErr := mgr.ValidateSendTurn(cmd.Context(), targetURI); vErr != nil {
						return vErr
					}
					receipt, _ := engine.EnsureDelegatedAutoWatch(cmd.Context(), st, mgr, engine.AutoWatchRequest{
						TargetURI:              targetURI,
						SubscriberURI:          callerURI,
						TurnStatus:             "running",
						TurnSeq:                preTurnSeq,
						AlreadyCompletedInline: false,
						AutoSubscribe:          autoSubscribe,
						Continuous:             continuousPtr,
						Events:                 eventList,
						SkipReason:             skipReason,
						StartWorker:            startDetachedWatchWorker,
					})
					exe, eErr := os.Executable()
					if eErr != nil {
						return eErr
					}
					childArgs := []string{"__internal", "send-turn", "--session", targetURI, "--prompt", args[0]}
					if schemaStr != "" {
						childArgs = append(childArgs, "--output-schema", schemaStr)
					}
					child := exec.Command(exe, childArgs...)
					child.Env = os.Environ()
					configureDetached(child)
					if err := child.Start(); err != nil {
						return fmt.Errorf("start background turn: %w", err)
					}
					out := map[string]any{
						"sessionUri": targetURI,
						"status":     "running",
						"background": true,
						"pid":        child.Process.Pid,
					}
					engine.ApplyAutoWatchReceiptToMap(out, receipt)
					if wantsJSON(cmd, asJSON) {
						return printJSON(out)
					}
					fmt.Printf("Started background turn on %s (pid=%d)\n", targetURI, child.Process.Pid)
					if receipt != nil && receipt.AutoSubscribed {
						fmt.Printf("Auto-subscribed: %s (status=%s -> notifies %s via %s)\n", receipt.SubscriptionID, receipt.SubscriptionStatus, receipt.NotifySessionURI, receipt.NotifyDelivery)
					}
					return nil
				}

				res, err := mgr.SendTurn(cmd.Context(), runtime.TurnRequest{
					SessionURI:   targetURI,
					Prompt:       args[0],
					OutputSchema: schema,
				})
				if err != nil {
					return err
				}
				postTurnSeq := preTurnSeq + 1
				if postSnap, pErr := engine.ProbeSessionTurnState(cmd.Context(), st, mgr, targetURI); pErr == nil && postSnap != nil && postSnap.TurnSeq > postTurnSeq {
					postTurnSeq = postSnap.TurnSeq
				}
				sessionTerminal := false
				if latestSess, gErr := st.GetSession(cmd.Context(), targetURI); gErr == nil && latestSess != nil && latestSess.Status == "stopped" {
					sessionTerminal = true
				}
				receipt, _ := engine.EnsureDelegatedAutoWatch(cmd.Context(), st, mgr, engine.AutoWatchRequest{
					TargetURI:              targetURI,
					SubscriberURI:          callerURI,
					TargetTurnID:           res.TurnID,
					TurnStatus:             res.Status,
					TurnSeq:                postTurnSeq,
					AlreadyCompletedInline: true,
					SessionTerminal:        sessionTerminal,
					AutoSubscribe:          autoSubscribe,
					Continuous:             continuousPtr,
					Events:                 eventList,
					SkipReason:             skipReason,
					StartWorker:            startDetachedWatchWorker,
				})
				if wantsJSON(cmd, asJSON) {
					out := map[string]any{
						"sessionUri":       targetURI,
						"turnId":           res.TurnID,
						"status":           res.Status,
						"output":           res.Output,
						"structuredOutput": res.StructuredOutput,
					}
					engine.ApplyAutoWatchReceiptToMap(out, receipt)
					return printJSON(out)
				}
				fmt.Println(res.Output)
				return nil
			}

			execStep := &engine.StepExecutor{Store: st, Manager: mgr}
			res, err := workflow.ExecuteWithControls(cmd.Context(), execStep, workflow.StepRequest{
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
			callerURI, skipReason := resolveCLICallerURI(cmd.Context(), st, notifyURI, res.SessionURI)
			receipt, _ := engine.EnsureDelegatedAutoWatch(cmd.Context(), st, mgr, engine.AutoWatchRequest{
				TargetURI:              res.SessionURI,
				SubscriberURI:          callerURI,
				TurnStatus:             "completed",
				TurnSeq:                1,
				AlreadyCompletedInline: true,
				SessionTerminal:        true,
				AutoSubscribe:          autoSubscribe,
				Continuous:             continuousPtr,
				Events:                 eventList,
				SkipReason:             skipReason,
			})
			if wantsJSON(cmd, asJSON) {
				raw, _ := json.Marshal(res)
				out := map[string]any{}
				_ = json.Unmarshal(raw, &out)
				engine.ApplyAutoWatchReceiptToMap(out, receipt)
				return printJSON(out)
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
	cmd.Flags().BoolVar(&autoSubscribe, "auto-subscribe", true, "Automatically subscribe the calling session to delegated task final results (default events=final,blocker, task-bound; pass --auto-subscribe=false to opt out)")
	cmd.Flags().BoolVar(&continuous, "continuous", false, "Keep auto-subscribe active across subsequent turns after this task converges")
	cmd.Flags().StringVar(&eventsCSV, "events", "", "Comma-separated watch event categories to opt into: final,blocker,milestone,turn,lifecycle,stall,reply,all (default final,blocker)")
	cmd.Flags().StringVar(&notifyURI, "notify", "", "Optional caller session URI for auto-subscribe notifications (defaults to LAP_CALLER_SESSION_URI / host env)")
	cmd.Flags().BoolVar(&bg, "bg", false, "With --session: run the follow-up turn asynchronously in background with auto-subscribe")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newSpawnCmd() *cobra.Command {
	var driverName, surface, role, cwd, model, prompt, schemaStr, gateStr, notifyURI, eventsCSV string
	var useWorktree, bg, autoSubscribe, continuous, asJSON bool
	cmd := &cobra.Command{
		Use:   "spawn",
		Short: "Spawn a managed session with optional git worktree isolation, background .sock Peer UDS hosting, and default task-bound final-only auto-subscribe",
		RunE: func(cmd *cobra.Command, _ []string) error {
			switch strings.ToLower(strings.TrimSpace(surface)) {
			case "", "cli", "desktop", "app", "ide":
			default:
				return fmt.Errorf("invalid --surface %q (expected cli|desktop)", surface)
			}
			var eventList []string
			if strings.TrimSpace(eventsCSV) != "" {
				if _, _, _, fErr := store.NormalizeEventFilter([]string{eventsCSV}, nil); fErr != nil {
					return fErr
				}
				eventList = []string{eventsCSV}
			}
			var continuousPtr *bool
			if cmd.Flags().Changed("continuous") {
				c := continuous
				continuousPtr = &c
			}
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
				if surface != "" {
					childArgs = append(childArgs, "--surface", surface)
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

				spawnedURI, _ := ready["sessionUri"].(string)
				turnID, _ := ready["turnId"].(string)
				turnStatus := "idle"
				if strings.TrimSpace(prompt) != "" {
					turnStatus = "running"
				}
				callerURI, skipReason := resolveCLICallerURI(cmd.Context(), st, notifyURI, spawnedURI)
				mgr := runtime.NewManager(st)
				defer mgr.CloseAll(context.Background())
				engine.ReconcileSubscriptions(cmd.Context(), st, mgr, startDetachedWatchWorker)
				receipt, _ := engine.EnsureDelegatedAutoWatch(cmd.Context(), st, mgr, engine.AutoWatchRequest{
					TargetURI:              spawnedURI,
					SubscriberURI:          callerURI,
					TargetTurnID:           turnID,
					TurnStatus:             turnStatus,
					TurnSeq:                0,
					AlreadyCompletedInline: false,
					AutoSubscribe:          autoSubscribe,
					Continuous:             continuousPtr,
					Events:                 eventList,
					SkipReason:             skipReason,
					StartWorker:            startDetachedWatchWorker,
				})
				engine.ApplyAutoWatchReceiptToMap(ready, receipt)

				if wantsJSON(cmd, asJSON) {
					return printJSON(ready)
				}
				fmt.Printf("Spawned %s (sock=%s)\n", ready["sessionUri"], ready["socketPath"])
				if receipt != nil && receipt.AutoSubscribed {
					fmt.Printf("Auto-subscribed: %s (status=%s, continuous=%t -> notifies %s via %s)\n",
						receipt.SubscriptionID, receipt.SubscriptionStatus, receipt.Continuous, receipt.NotifySessionURI, receipt.NotifyDelivery)
				} else if receipt != nil && receipt.AutoSubscribeOptedOut {
					fmt.Println("Auto-subscribed: no (opted out via --auto-subscribe=false)")
				}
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
				execStep := &engine.StepExecutor{Store: st, Manager: mgr}
				res, err := workflow.ExecuteWithControls(cmd.Context(), execStep, workflow.StepRequest{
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
				callerURI, skipReason := resolveCLICallerURI(cmd.Context(), st, notifyURI, res.SessionURI)
				receipt, _ := engine.EnsureDelegatedAutoWatch(cmd.Context(), st, mgr, engine.AutoWatchRequest{
					TargetURI:              res.SessionURI,
					SubscriberURI:          callerURI,
					TurnStatus:             "completed",
					TurnSeq:                1,
					AlreadyCompletedInline: true,
					SessionTerminal:        true,
					AutoSubscribe:          autoSubscribe,
					Continuous:             continuousPtr,
					Events:                 eventList,
					SkipReason:             skipReason,
				})
				if wantsJSON(cmd, asJSON) {
					raw, _ := json.Marshal(res)
					out := map[string]any{}
					_ = json.Unmarshal(raw, &out)
					engine.ApplyAutoWatchReceiptToMap(out, receipt)
					return printJSON(out)
				}
				fmt.Println(res.Output)
				return nil
			}

			res, err := mgr.StartHostedSession(cmd.Context(), runtime.SpawnRequest{
				Driver:  driverName,
				Surface: surface,
				Role:    role,
				Cwd:     runCwd,
				Model:   model,
				Prompt:  prompt,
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
			callerURI, skipReason := resolveCLICallerURI(cmd.Context(), st, notifyURI, res.SessionURI)
			receipt, _ := engine.EnsureDelegatedAutoWatch(cmd.Context(), st, mgr, engine.AutoWatchRequest{
				TargetURI:              res.SessionURI,
				SubscriberURI:          callerURI,
				TargetTurnID:           res.TurnID,
				TurnStatus:             "completed",
				TurnSeq:                1,
				AlreadyCompletedInline: true,
				SessionTerminal:        true,
				AutoSubscribe:          autoSubscribe,
				Continuous:             continuousPtr,
				Events:                 eventList,
				SkipReason:             skipReason,
			})
			if wantsJSON(cmd, asJSON) {
				raw, _ := json.Marshal(res)
				out := map[string]any{}
				_ = json.Unmarshal(raw, &out)
				engine.ApplyAutoWatchReceiptToMap(out, receipt)
				return printJSON(out)
			}
			fmt.Printf("%s\n%s\n", res.SessionURI, res.Output)
			return nil
		},
	}
	cmd.Flags().StringVar(&driverName, "driver", "codex", "Target harness driver (codex|claude-code|opencode|antigravity|acp-generic|mock)")
	cmd.Flags().StringVar(&surface, "surface", "", "Optional target client surface (cli|desktop; e.g. --driver claude-code --surface desktop)")
	cmd.Flags().StringVar(&role, "role", "", "Logical role / path segment")
	cmd.Flags().StringVar(&cwd, "cwd", "", "Working directory (defaults to current dir)")
	cmd.Flags().StringVar(&model, "model", "", "Optional model override")
	cmd.Flags().StringVar(&prompt, "prompt", "", "Initial turn prompt")
	cmd.Flags().StringVar(&schemaStr, "schema", "", "Optional JSON Schema for structured output")
	cmd.Flags().StringVar(&gateStr, "gate", "", "Optional deterministic verification gate command or JSON")
	cmd.Flags().BoolVar(&useWorktree, "worktree", false, "Isolate session inside a dedicated Git worktree")
	cmd.Flags().BoolVar(&bg, "bg", false, "Host session in a detached per-session .sock Peer UDS process")
	cmd.Flags().BoolVar(&autoSubscribe, "auto-subscribe", true, "Automatically subscribe the calling session to delegated task final results (default events=final,blocker, task-bound; pass --auto-subscribe=false to opt out)")
	cmd.Flags().BoolVar(&continuous, "continuous", false, "Keep auto-subscribe active across subsequent turns after the initial task converges")
	cmd.Flags().StringVar(&eventsCSV, "events", "", "Comma-separated watch event categories to opt into: final,blocker,milestone,turn,lifecycle,stall,reply,all (default final,blocker)")
	cmd.Flags().StringVar(&notifyURI, "notify", "", "Optional caller session URI for auto-subscribe notifications (defaults to LAP_CALLER_SESSION_URI / host env)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newSendCmd() *cobra.Command {
	var fromURI, delivery, channel, sendMode, notifyURI, eventsCSV, idempotencyKey string
	var autoSubscribe, continuous, bg, asJSON bool
	cmd := &cobra.Command{
		Use:   "send <target-uri> <message>",
		Short: "Send a peer message (default, delivery/read tracking only) or delegated turn (--mode turn, task-bound final-only auto-subscribe by default)",
		Args:  cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			mode := strings.ToLower(strings.TrimSpace(sendMode))
			if mode == "" {
				mode = "message"
			}
			if mode != "message" && mode != "turn" {
				return fmt.Errorf("invalid --mode %q (expected message|turn)", sendMode)
			}
			var eventList []string
			if strings.TrimSpace(eventsCSV) != "" {
				if _, _, _, fErr := store.NormalizeEventFilter([]string{eventsCSV}, nil); fErr != nil {
					return fErr
				}
				eventList = []string{eventsCSV}
			}
			var continuousPtr *bool
			if cmd.Flags().Changed("continuous") {
				c := continuous
				continuousPtr = &c
			}
			if mode == "message" {
				if _, err := runtime.NormalizeMessageDelivery(delivery); err != nil {
					return err
				}
			}
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			if mode == "turn" {
				engine.ReconcileSubscriptions(cmd.Context(), st, mgr, startDetachedWatchWorker)
				canonicalURI, _ := st.SessionIdentityAliases(cmd.Context(), args[0])
				targetURI := args[0]
				if canonicalURI != "" {
					targetURI = canonicalURI
				}
				sess, _ := st.GetSession(cmd.Context(), targetURI)
				if sess != nil {
					targetURI = sess.SessionURI
				}
				var preTurnSeq int64
				if preSnap, pErr := engine.ProbeSessionTurnState(cmd.Context(), st, mgr, targetURI); pErr == nil && preSnap != nil {
					preTurnSeq = preSnap.TurnSeq
				}
				explicitCaller := notifyURI
				if strings.TrimSpace(explicitCaller) == "" && !engine.IsSyntheticCallerURI(fromURI) {
					explicitCaller = fromURI
				}
				callerURI, skipReason := resolveCLICallerURI(cmd.Context(), st, explicitCaller, targetURI)

				if bg {
					if vErr := mgr.ValidateSendTurn(cmd.Context(), targetURI); vErr != nil {
						return vErr
					}
					receipt, _ := engine.EnsureDelegatedAutoWatch(cmd.Context(), st, mgr, engine.AutoWatchRequest{
						TargetURI:              targetURI,
						SubscriberURI:          callerURI,
						TurnStatus:             "running",
						TurnSeq:                preTurnSeq,
						AlreadyCompletedInline: false,
						AutoSubscribe:          autoSubscribe,
						Continuous:             continuousPtr,
						Events:                 eventList,
						SkipReason:             skipReason,
						StartWorker:            startDetachedWatchWorker,
					})
					exe, eErr := os.Executable()
					if eErr != nil {
						return eErr
					}
					child := exec.Command(exe, "__internal", "send-turn", "--session", targetURI, "--prompt", args[1])
					child.Env = os.Environ()
					configureDetached(child)
					if err := child.Start(); err != nil {
						return fmt.Errorf("start background turn: %w", err)
					}
					out := map[string]any{
						"sessionUri": targetURI,
						"status":     "running",
						"background": true,
						"pid":        child.Process.Pid,
					}
					engine.ApplyAutoWatchReceiptToMap(out, receipt)
					if wantsJSON(cmd, asJSON) {
						return printJSON(out)
					}
					fmt.Printf("Started background turn on %s (pid=%d)\n", targetURI, child.Process.Pid)
					if receipt != nil && receipt.AutoSubscribed {
						fmt.Printf("Auto-subscribed: %s (status=%s -> notifies %s via %s)\n", receipt.SubscriptionID, receipt.SubscriptionStatus, receipt.NotifySessionURI, receipt.NotifyDelivery)
					}
					return nil
				}

				res, err := mgr.SendTurn(cmd.Context(), runtime.TurnRequest{
					SessionURI: targetURI,
					Prompt:     args[1],
				})
				if err != nil {
					return err
				}
				postTurnSeq := preTurnSeq + 1
				if postSnap, pErr := engine.ProbeSessionTurnState(cmd.Context(), st, mgr, targetURI); pErr == nil && postSnap != nil && postSnap.TurnSeq > postTurnSeq {
					postTurnSeq = postSnap.TurnSeq
				}
				receipt, _ := engine.EnsureDelegatedAutoWatch(cmd.Context(), st, mgr, engine.AutoWatchRequest{
					TargetURI:              targetURI,
					SubscriberURI:          callerURI,
					TargetTurnID:           res.TurnID,
					TurnStatus:             res.Status,
					TurnSeq:                postTurnSeq,
					AlreadyCompletedInline: true,
					AutoSubscribe:          autoSubscribe,
					Continuous:             continuousPtr,
					Events:                 eventList,
					SkipReason:             skipReason,
					StartWorker:            startDetachedWatchWorker,
				})
				out := map[string]any{
					"sessionUri":       targetURI,
					"turnId":           res.TurnID,
					"status":           res.Status,
					"output":           res.Output,
					"structuredOutput": res.StructuredOutput,
				}
				engine.ApplyAutoWatchReceiptToMap(out, receipt)
				if wantsJSON(cmd, asJSON) {
					return printJSON(out)
				}
				fmt.Println(res.Output)
				if receipt != nil && receipt.AutoSubscribed {
					fmt.Printf("Auto-subscribed: %s (status=%s -> notifies %s via %s)\n", receipt.SubscriptionID, receipt.SubscriptionStatus, receipt.NotifySessionURI, receipt.NotifyDelivery)
				}
				return nil
			}

			// Ordinary mode="message": delivery/read tracking only — NEVER auto-subscribes.
			res, err := mgr.RouteMessage(cmd.Context(), runtime.RouteMessageRequest{
				FromURI:        fromURI,
				ToURI:          args[0],
				Body:           args[1],
				Delivery:       delivery,
				Channel:        channel,
				IdempotencyKey: idempotencyKey,
			})
			if err != nil {
				return err
			}
			if wantsJSON(cmd, asJSON) {
				return printJSON(res)
			}
			fmt.Printf("Message %s (%s)\n", res.MessageID, res.DeliveryActual)
			if res.DeliveryWarning != "" {
				fmt.Fprintln(cmd.ErrOrStderr(), res.DeliveryWarning)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&fromURI, "from", "lap://cli/user", "Sender session URI")
	cmd.Flags().StringVar(&sendMode, "mode", "message", "Send mode: message (default, delivery/read tracking only) | turn (delegated turn, auto-subscribes by default)")
	cmd.Flags().StringVar(&delivery, "delivery", "auto", "Delivery mode for --mode message: auto | push | queue")
	cmd.Flags().StringVar(&idempotencyKey, "idempotency-key", "", "Optional idempotency key for --mode message to guarantee retry-safe deduplication")
	cmd.Flags().StringVar(&channel, "channel", "direct", "Logical message channel for --mode message")
	cmd.Flags().BoolVar(&autoSubscribe, "auto-subscribe", true, "For --mode turn: automatically subscribe caller session to delegated task final results (default events=final,blocker, task-bound; pass --auto-subscribe=false to opt out)")
	cmd.Flags().BoolVar(&continuous, "continuous", false, "For --mode turn: keep auto-subscribe active across subsequent turns after this task converges")
	cmd.Flags().StringVar(&eventsCSV, "events", "", "For --mode turn: comma-separated watch event categories to opt into: final,blocker,milestone,turn,lifecycle,stall,reply,all (default final,blocker)")
	cmd.Flags().StringVar(&notifyURI, "notify", "", "For --mode turn: optional caller session URI for auto-subscribe notifications")
	cmd.Flags().BoolVar(&bg, "bg", false, "For --mode turn: run turn asynchronously in background with auto-subscribe")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}

func newSteerCmd() *cobra.Command {
	var expectedTurnID, strategy string
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "steer <target-uri> <message>",
		Short: "Steer the active Codex or LAP peer turn (use --turn to require a particular turn)",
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
	var timeoutStr, progressIntervalStr, stallTimeoutStr, notifyURI, turnID, scope, waitUntil, subID, cancelSubID, eventFilterCSV string
	var bg, once, listSubs, showEvents, asJSON bool
	var afterSeq, ackSeq int64
	cmd := &cobra.Command{
		Use:   "wait [session-uri]",
		Short: "Wait for a managed or external session turn/quiescence, or manage durable watch subscriptions",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			timeout, err := time.ParseDuration(timeoutStr)
			if err != nil {
				return fmt.Errorf("invalid --timeout %q: %w", timeoutStr, err)
			}
			progressInterval, err := time.ParseDuration(progressIntervalStr)
			if err != nil || progressInterval < 0 {
				return fmt.Errorf("invalid --progress-interval %q (expected non-negative duration like '60s' or '0s')", progressIntervalStr)
			}
			stallTimeout, err := time.ParseDuration(stallTimeoutStr)
			if err != nil || stallTimeout < 0 {
				return fmt.Errorf("invalid --stall-timeout %q (expected non-negative duration like '3m' or '0s')", stallTimeoutStr)
			}
			switch strings.ToLower(strings.TrimSpace(scope)) {
			case "", "auto", "current", "next":
			default:
				return fmt.Errorf("invalid --scope %q (expected auto|current|next)", scope)
			}
			switch strings.ToLower(strings.TrimSpace(waitUntil)) {
			case "", "quiescent", "turn", "stopped":
			default:
				return fmt.Errorf("invalid --until %q (expected quiescent|turn|stopped)", waitUntil)
			}

			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())

			// Opportunistically reconcile any orphaned/expired subscriptions.
			engine.ReconcileSubscriptions(cmd.Context(), st, mgr, func(reconciledSubID string) {
				if exe, eErr := os.Executable(); eErr == nil && exe != "" {
					child := exec.Command(exe, "__internal", "watch-session", "--sub", reconciledSubID)
					child.Env = os.Environ()
					configureDetached(child)
					_ = child.Start()
				}
			})

			// 1. Cancel subscription.
			if strings.TrimSpace(cancelSubID) != "" {
				sub, cErr := st.CancelSubscription(cmd.Context(), strings.TrimSpace(cancelSubID))
				if cErr != nil {
					return cErr
				}
				if wantsJSON(cmd, asJSON) {
					return printJSON(map[string]any{"subscription": sub, "cancelled": true})
				}
				fmt.Printf("Cancelled subscription %s (status=%s)\n", sub.ID, sub.Status)
				return nil
			}

			// 2. Inspect or ack a specific subscription.
			if strings.TrimSpace(subID) != "" {
				if ackSeq > 0 || cmd.Flags().Changed("ack-seq") {
					sub, aErr := st.AckSubscription(cmd.Context(), strings.TrimSpace(subID), ackSeq)
					if aErr != nil {
						return aErr
					}
					if wantsJSON(cmd, asJSON) {
						return printJSON(map[string]any{"subscription": sub, "acked": true})
					}
					fmt.Printf("Acknowledged subscription %s through seq %d (status=%s)\n", sub.ID, sub.AckedEventSeq, sub.Status)
					return nil
				}
				sub, gErr := st.GetSubscription(cmd.Context(), strings.TrimSpace(subID))
				if gErr != nil {
					return gErr
				}
				if wantsJSON(cmd, asJSON) {
					return printJSON(map[string]any{"subscription": sub})
				}
				fmt.Printf("Subscription %s [%s | continuous=%t] %s -> %s (scope=%s, until=%s, lastEventSeq=%d, delivery=%s)\n",
					sub.ID, sub.Status, !sub.Once, sub.TargetURI, sub.SubscriberURI, sub.TurnScope, sub.WaitUntil, sub.LastEventSeq, sub.DeliveryState)
				return nil
			}

			// 3. List subscriptions.
			if listSubs {
				targetFilter := ""
				if len(args) > 0 {
					targetFilter = args[0]
					if s, sErr := st.GetSession(cmd.Context(), targetFilter); sErr == nil && s != nil {
						targetFilter = s.SessionURI
					}
				}
				subs, lErr := st.ListSubscriptions(cmd.Context(), targetFilter, notifyURI, "", 50)
				if lErr != nil {
					return lErr
				}
				if wantsJSON(cmd, asJSON) {
					return printJSON(map[string]any{"count": len(subs), "subscriptions": subs})
				}
				if len(subs) == 0 {
					fmt.Println("No watch subscriptions found.")
					return nil
				}
				for _, sub := range subs {
					fmt.Printf("%s [%s | continuous=%t] %s -> %s (lastEventSeq=%d, delivery=%s)\n",
						sub.ID, sub.Status, !sub.Once, sub.TargetURI, sub.SubscriberURI, sub.LastEventSeq, sub.DeliveryState)
				}
				return nil
			}

			if len(args) == 0 {
				return fmt.Errorf("<session-uri> is required (or pass --list / --sub <id> / --cancel <id>)")
			}

			// 4. Replay lifecycle events.
			if showEvents {
				targetURI := args[0]
				if s, sErr := st.GetSession(cmd.Context(), targetURI); sErr == nil && s != nil {
					targetURI = s.SessionURI
				}
				events, eErr := st.ListLifecycleEvents(cmd.Context(), targetURI, afterSeq, 100)
				if eErr != nil {
					return eErr
				}
				if wantsJSON(cmd, asJSON) {
					return printJSON(map[string]any{"sessionUri": targetURI, "afterEventSeq": afterSeq, "count": len(events), "events": events})
				}
				for _, ev := range events {
					fmt.Printf("#%d %s turn=%s (#%d) status=%s reason=%s workPending=%t\n",
						ev.Seq, ev.Kind, ev.TurnID, ev.TurnSeq, ev.Status, ev.EndReason, ev.WorkPending)
				}
				return nil
			}

			// 5. Detached background subscription watch (--bg --notify).
			if bg {
				if notifyURI == "" {
					return fmt.Errorf("--notify <session-uri> is required with --bg")
				}
				snap, pErr := engine.ProbeSessionTurnState(cmd.Context(), st, mgr, args[0])
				if pErr != nil {
					return pErr
				}
				normScope := strings.ToLower(strings.TrimSpace(scope))
				if normScope == "" {
					normScope = "auto"
				}
				normUntil := strings.ToLower(strings.TrimSpace(waitUntil))
				if normUntil == "" {
					normUntil = "quiescent"
				}
				lastEvSeq, _ := st.LatestLifecycleEventSeq(cmd.Context(), snap.Session.SessionURI)
				effectiveScope, baselineTurnSeq, baselineEventSeq, initialSnapshot, initialNote := engine.ComputeSubscriptionBaseline(snap, lastEvSeq, normScope, !once)
				var expiresAt int64
				if timeout > 0 {
					expiresAt = time.Now().Add(timeout).UnixMilli()
				} else {
					expiresAt = time.Now().Add(2 * time.Hour).UnixMilli()
				}
				var filterCSV string
				var filterCats map[string]bool
				if strings.TrimSpace(eventFilterCSV) != "" {
					var fErr error
					filterCSV, filterCats, _, fErr = store.NormalizeEventFilter([]string{eventFilterCSV}, nil)
					if fErr != nil {
						return fErr
					}
				} else if cmd.Flags().Changed("progress-interval") && progressInterval > 0 {
					legacy := true
					filterCSV, filterCats, _, _ = store.NormalizeEventFilter(nil, &legacy)
				} else {
					filterCSV, filterCats, _, _ = store.NormalizeEventFilter(nil, nil)
				}
				includeProgress := filterCats["milestone"] && progressInterval > 0
				progressIntervalMs := progressInterval.Milliseconds()
				if !includeProgress {
					progressIntervalMs = -1
				}
				stallTimeoutMs := stallTimeout.Milliseconds()
				if !filterCats["stall"] || stallTimeout == 0 {
					stallTimeoutMs = -1
				}
				sub, _, sErr := st.CreateOrReuseSubscription(cmd.Context(), &store.WatchSubscription{
					ID:                 engine.NewSubscriptionID(),
					DedupKey:           engine.SubscriptionDedupKeyWithFilter(snap.Session.SessionURI, notifyURI, normScope, normUntil, turnID, once, filterCSV, baselineTurnSeq),
					TargetURI:          snap.Session.SessionURI,
					SubscriberURI:      notifyURI,
					TurnScope:          effectiveScope,
					WaitUntil:          normUntil,
					TargetTurnID:       turnID,
					BaselineTurnSeq:    baselineTurnSeq,
					BaselineEventSeq:   baselineEventSeq,
					Once:               once,
					IncludeProgress:    includeProgress,
					EventFilter:        filterCSV,
					ProgressIntervalMs: progressIntervalMs,
					StallTimeoutMs:     stallTimeoutMs,
					ExpiresAtMs:        expiresAt,
				})
				if sErr != nil {
					return sErr
				}
				exe, err := os.Executable()
				if err != nil {
					return err
				}
				child := exec.Command(exe, "__internal", "watch-session", "--sub", sub.ID)
				child.Env = os.Environ()
				configureDetached(child)
				if err := child.Start(); err != nil {
					return fmt.Errorf("start background watcher: %w", err)
				}
				out := map[string]any{
					"watchingInBackground": true,
					"subscriptionId":       sub.ID,
					"continuous":           !sub.Once,
					"targetUri":            sub.TargetURI,
					"notifySessionUri":     sub.SubscriberURI,
					"turnScope":            sub.TurnScope,
					"baselineTurnSeq":      sub.BaselineTurnSeq,
					"baselineEventSeq":     sub.BaselineEventSeq,
					"initialSnapshot":      initialSnapshot,
					"initialSessionStatus": snap.Session.Status,
					"eventFilter":          store.EffectiveEventFilter(sub),
					"events":               store.EffectiveEventList(sub),
					"includeProgress":      sub.IncludeProgress,
					"progressIntervalMs":   sub.ProgressIntervalMs,
					"stallTimeoutMs":       sub.StallTimeoutMs,
					"pid":                  child.Process.Pid,
					"timeout":              timeout.String(),
				}
				if initialNote != "" {
					out["initialSnapshotNote"] = initialNote
				}
				if wantsJSON(cmd, asJSON) {
					return printJSON(out)
				}
				fmt.Printf("Watching %s in background (sub=%s, continuous=%t, scope=%s, baselineTurn=%d, baselineEvent=%d, pid=%d); will notify %s.\n",
					sub.TargetURI, sub.ID, !sub.Once, sub.TurnScope, sub.BaselineTurnSeq, sub.BaselineEventSeq, child.Process.Pid, sub.SubscriberURI)
				if initialNote != "" {
					fmt.Printf("Initial snapshot: %s\n", initialNote)
				}
				return nil
			}

			// 6. Foreground wait.
			res, err := engine.WaitForCompletion(cmd.Context(), st, mgr, engine.WatchOptions{
				SessionURI: args[0],
				TurnID:     turnID,
				TurnScope:  scope,
				WaitUntil:  waitUntil,
				Timeout:    timeout,
			})
			if err != nil {
				return err
			}

			if !res.TimedOut && notifyURI != "" {
				rep, dErr := engine.DeliverWatchNotificationForSub(cmd.Context(), st, mgr, res, notifyURI, nil, res.LastEventSeq)
				if dErr == nil && rep != nil {
					res.NotifySessionURI = notifyURI
					res.NotifyDelivery = rep.DeliveryChannel
					res.DeliveryState = rep.DeliveryState
					res.WakeupTriggered = rep.WakeupTriggered
				}
			}

			if wantsJSON(cmd, asJSON) {
				return printJSON(res)
			}
			fmt.Printf("Turn %s (#%d) on %s: status=%s reason=%s workPending=%t freshness=%s timedOut=%t\n",
				res.ObservedTurnID, res.TurnSeq, res.Session.SessionURI, res.TurnStatus, res.EndReason, res.WorkPending, res.EvidenceFreshness, res.TimedOut)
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
	cmd.Flags().StringVar(&turnID, "turn", "", "Optional specific turn ID to wait on")
	cmd.Flags().StringVar(&scope, "scope", "auto", "Turn scope: auto | current | next")
	cmd.Flags().StringVar(&waitUntil, "until", "quiescent", "Completion boundary: quiescent | turn | stopped")
	cmd.Flags().StringVar(&timeoutStr, "timeout", "30m", "Maximum time to wait (e.g. '5m', '1h', '0s' for no timeout)")
	cmd.Flags().StringVar(&progressIntervalStr, "progress-interval", "60s", "Throttled milestone progress interval (e.g. '60s'; '0s' disables progress updates)")
	cmd.Flags().StringVar(&stallTimeoutStr, "stall-timeout", "3m", "No-progress stall patrol threshold (e.g. '3m'; '0s' disables stall alerts)")
	cmd.Flags().StringVar(&notifyURI, "notify", "", "Optional recipient session URI to notify upon completion")
	cmd.Flags().BoolVar(&bg, "bg", false, "Run watcher in a detached background process (requires --notify; continuous by default unless --once)")
	cmd.Flags().BoolVar(&once, "once", false, "Deliver only a single notification and stop watching (disables continuous mode)")
	cmd.Flags().StringVar(&subID, "sub", "", "Inspect (or with --ack-seq, acknowledge) a specific watch subscription ID")
	cmd.Flags().BoolVar(&listSubs, "list", false, "List watch subscriptions")
	cmd.Flags().StringVar(&cancelSubID, "cancel", "", "Cancel a watch subscription by ID")
	cmd.Flags().BoolVar(&showEvents, "events", false, "Replay lifecycle events for the target session")
	cmd.Flags().StringVar(&eventFilterCSV, "event-filter", "", "Comma-separated watch notification categories to opt into with --bg: final,blocker,milestone,turn,lifecycle,stall,reply,all (default final,blocker)")
	cmd.Flags().Int64Var(&afterSeq, "after-seq", 0, "Replay lifecycle events with seq > after-seq")
	cmd.Flags().Int64Var(&ackSeq, "ack-seq", 0, "Acknowledge subscription events up to ack-seq (use with --sub)")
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
			canonicalURI := args[0]
			if sess != nil {
				canonicalURI = sess.SessionURI
			}
			wt := engine.ExtractWorktreeMeta(sess)

			_ = mgr.Stop(cmd.Context(), args[0])
			closedSubs := engine.CloseSubscriptionsForStoppedManagedSession(cmd.Context(), st, mgr, canonicalURI)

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
				"sessionUri":       canonicalURI,
				"pruned":           pruned,
				"worktreeArtifact": art,
			}
			if closedSubs > 0 {
				out["closedSubscriptions"] = closedSubs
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
			mgr := runtime.NewManager(st)
			defer mgr.CloseAll(context.Background())
			engine.ReconcileSubscriptions(cmd.Context(), st, mgr, startDetachedWatchWorker)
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
		Short: "Claude Code & Google Antigravity lifecycle hook handler (injects unread LAP peer messages without faking read ack)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			return runtime.HandleHookCheckWithEvent(cmd.Context(), st, eventName, os.Stdin, os.Stdout)
		},
	}
	cmd.Flags().StringVar(&eventName, "event", "", "Optional hook event name (Claude: SessionStart|PreToolUse|UserPromptSubmit|Stop; Antigravity: SessionStart|PreInvocation|Stop)")
	return cmd
}

func newInternalCmd() *cobra.Command {
	internalCmd := &cobra.Command{
		Use:    "__internal",
		Hidden: true,
	}
	internalCmd.AddCommand(&cobra.Command{
		Use:                "codex-desktop <codex-executable> [args...]",
		DisableFlagParsing: true,
		Args:               cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runtime.RunCodexDesktop(cmd.Context(), args[0], args[1:])
		},
	})
	skillCmd := &cobra.Command{
		Use:   "skill",
		Short: "Print the version-synced Agent Skill guide",
		Run: func(_ *cobra.Command, _ []string) {
			fmt.Print(skill.FullGuide(buildinfo.Version()))
		},
	}

	var driverName, surface, cwd, role, model, prompt, readyFile, wtMetaJSON string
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
				Surface:     surface,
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
				initialTurnID = mgr.WaitForActiveTurn(ctx, res.SessionURI, 1*time.Second)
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

			select {
			case <-ctx.Done():
			case <-mgr.SessionDone(res.SessionURI):
			}
			return nil
		},
	}
	serveSessionCmd.Flags().StringVar(&driverName, "driver", "mock", "Driver name")
	serveSessionCmd.Flags().StringVar(&surface, "surface", "", "Target client surface (cli|desktop)")
	serveSessionCmd.Flags().StringVar(&cwd, "cwd", ".", "Working dir")
	serveSessionCmd.Flags().StringVar(&role, "role", "", "Role")
	serveSessionCmd.Flags().StringVar(&model, "model", "", "Model")
	serveSessionCmd.Flags().StringVar(&prompt, "prompt", "", "Initial prompt")
	serveSessionCmd.Flags().StringVar(&readyFile, "ready-file", "", "Readiness JSON output path")
	serveSessionCmd.Flags().StringVar(&wtMetaJSON, "worktree-meta", "", "Serialized WorktreeMeta JSON")

	var watchSubID, watchTarget, watchNotify, watchTimeoutStr string
	watchSessionCmd := &cobra.Command{
		Use:   "watch-session",
		Short: "Run a durable watch subscription (--sub) or legacy single-shot watcher (--target/--notify)",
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

			if strings.TrimSpace(watchSubID) != "" {
				return engine.RunSubscriptionWorker(ctx, st, mgr, strings.TrimSpace(watchSubID))
			}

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
	watchSessionCmd.Flags().StringVar(&watchSubID, "sub", "", "Durable watch subscription ID to run")
	watchSessionCmd.Flags().StringVar(&watchTarget, "target", "", "Target session URI to watch (legacy)")
	watchSessionCmd.Flags().StringVar(&watchNotify, "notify", "", "Recipient session URI to notify on completion (legacy)")
	watchSessionCmd.Flags().StringVar(&watchTimeoutStr, "timeout", "2h", "Maximum watch duration (legacy)")

	var bgTurnSession, bgTurnPrompt, bgTurnSchema string
	sendTurnCmd := &cobra.Command{
		Use:   "send-turn",
		Short: "Execute a single delegated turn in a detached background process",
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

			schema, err := engine.ParseSchemaArg(bgTurnSchema)
			if err != nil {
				return err
			}
			preEventSeq, _ := st.LatestLifecycleEventSeq(ctx, bgTurnSession)
			var preTurnSeq int64
			if preSnap, pErr := engine.ProbeSessionTurnState(ctx, st, mgr, bgTurnSession); pErr == nil && preSnap != nil {
				preTurnSeq = preSnap.TurnSeq
			}
			res, tErr := mgr.SendTurn(ctx, runtime.TurnRequest{
				SessionURI:   bgTurnSession,
				Prompt:       bgTurnPrompt,
				OutputSchema: schema,
			})
			if tErr != nil {
				postEventSeq, _ := st.LatestLifecycleEventSeq(context.Background(), bgTurnSession)
				if postEventSeq <= preEventSeq {
					tid := ""
					if res != nil {
						tid = res.TurnID
					}
					engine.NotifyDelegatedTurnFailure(context.Background(), st, mgr, bgTurnSession, tid, preTurnSeq+1, tErr)
				}
			}
			return tErr
		},
	}
	sendTurnCmd.Flags().StringVar(&bgTurnSession, "session", "", "Target session URI")
	sendTurnCmd.Flags().StringVar(&bgTurnPrompt, "prompt", "", "Turn prompt")
	sendTurnCmd.Flags().StringVar(&bgTurnSchema, "output-schema", "", "Optional JSON Schema")

	antigravitySidecarCmd := &cobra.Command{
		Use:   "antigravity-sidecar",
		Short: "Run the opt-in Antigravity App Sidecar wakeup bridge over a local 0600 UDS (invokes official `agentapi send-message`)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stopSig := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, syscall.SIGINT)
			defer stopSig()
			return runtime.ServeAntigravitySidecar(ctx)
		},
	}

	internalCmd.AddCommand(skillCmd, serveSessionCmd, sendTurnCmd, watchSessionCmd, antigravitySidecarCmd)
	return internalCmd
}
