package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/driver"
	mcpserver "github.com/OffloopHQ/local-agent-protocol/core-go/internal/mcp"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/skill"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/substrate"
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
		newListCmd(),
		newSearchCmd(),
		newAPICmd(),
		newMCPCmd(),
		newInternalCmd(),
	)
	return root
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

func newListCmd() *cobra.Command {
	var asJSON bool
	var includeAll bool
	cmd := &cobra.Command{
		Use:   "ls",
		Short: "List active (and optionally archived) sessions across harnesses",
		RunE: func(cmd *cobra.Command, _ []string) error {
			dbPath, err := paths.StateDBPath()
			if err != nil {
				return err
			}
			st, err := store.Open(cmd.Context(), dbPath)
			if err != nil {
				return err
			}
			defer st.Close()
			sessions, err := st.ListSessions(cmd.Context(), includeAll)
			if err != nil {
				return err
			}
			if asJSON {
				return printJSON(map[string]any{"sessions": sessions})
			}
			if len(sessions) == 0 {
				fmt.Println("No sessions registered yet.")
				return nil
			}
			for _, s := range sessions {
				fmt.Printf("%-32s %-12s %-10s %s\n", s.SessionURI, s.Ownership, s.Status, s.Cwd)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	cmd.Flags().BoolVar(&includeAll, "all", false, "Include stopped, crashed, and archived sessions")
	return cmd
}

func newSearchCmd() *cobra.Command {
	var asJSON bool
	var limit int
	cmd := &cobra.Command{
		Use:   "search <query>",
		Short: "Search normalized cross-harness transcripts via SQLite FTS5",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			dbPath, err := paths.StateDBPath()
			if err != nil {
				return err
			}
			st, err := store.Open(cmd.Context(), dbPath)
			if err != nil {
				return err
			}
			defer st.Close()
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
	cmd.Flags().IntVar(&limit, "limit", 20, "Maximum hits to return")
	return cmd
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
	internalCmd.AddCommand(skillCmd)
	return internalCmd
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

var _ = context.Background
