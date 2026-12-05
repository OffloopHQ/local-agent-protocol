package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/engine"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/workflow"
)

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
			if wantsJSON(cmd, asJSON) {
				return printJSON(res)
			}
			ui := newTerminalUI(os.Stdout)
			ui.linef("%s Fanout finished: total=%d succeeded=%d failed=%d",
				ui.style(ui.ok, "✓"), res.Total, res.Succeeded, res.Failed)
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
