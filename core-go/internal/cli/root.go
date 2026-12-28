package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/buildinfo"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/spec"
)

const (
	groupDiscovery = "discovery"
	groupRuntime   = "runtime"
	groupWorkflows = "workflows"
	groupSystem    = "system"
)

// NewRootCommand constructs the complete Cobra command tree for `agents`.
func NewRootCommand() *cobra.Command {
	var outputFormat string

	root := &cobra.Command{
		Use:     "agents",
		Short:   "Local Agent Protocol (LAP) CLI — coordinate local coding agents without a global daemon",
		Long:    "Local Agent Protocol (LAP) coordinates Claude Code, OpenAI Codex (CLI & Desktop), OpenCode, and ACP harnesses via per-session .sock Peer UDS and SQLite WAL/FTS5.",
		Version: fmt.Sprintf("%s (LAP v%s)", buildinfo.Version(), spec.ProtocolVersion),
	}
	root.SetVersionTemplate("agents {{.Version}}\n")
	root.PersistentFlags().StringVarP(&outputFormat, "output", "o", "text", "Output format: text | json")

	root.AddGroup(
		&cobra.Group{ID: groupDiscovery, Title: "Session Discovery & Search:"},
		&cobra.Group{ID: groupRuntime, Title: "Peer Runtime, Steering & Coordination:"},
		&cobra.Group{ID: groupWorkflows, Title: "Workflows & Fan-Out:"},
		&cobra.Group{ID: groupSystem, Title: "Onboarding, MCP & System:"},
	)

	addGrouped := func(groupID string, cmds ...*cobra.Command) {
		for _, c := range cmds {
			c.GroupID = groupID
			root.AddCommand(c)
		}
	}

	addGrouped(groupDiscovery,
		newSyncCmd(),
		newListCmd(),
		newSearchCmd(),
		newInspectCmd(),
		newHandoffCmd(),
	)
	addGrouped(groupRuntime,
		newRunCmd(),
		newSpawnCmd(),
		newSendCmd(),
		newSteerCmd(),
		newInterruptCmd(),
		newWaitCmd(),
		newStopCmd(),
		newAdoptCmd(),
		newInboxCmd(),
		newTaskCmd(),
	)
	addGrouped(groupWorkflows,
		newWorkflowCmd(),
	)
	addGrouped(groupSystem,
		newDoctorCmd(),
		newGCCmd(),
		newCompactCmd(),
		newInitCmd(),
		newSetupCmd(),
		newSkillCmd(),
		newUpdateCmd(),
		newAPICmd(),
		newMCPCmd(),
		newHookCheckCmd(),
	)
	root.AddCommand(newInternalCmd())

	return root
}

func wantsJSON(cmd *cobra.Command, localJSON bool) bool {
	if localJSON {
		return true
	}
	if cmd == nil {
		return false
	}
	if f := cmd.Flags().Lookup("output"); f != nil && strings.EqualFold(f.Value.String(), "json") {
		return true
	}
	if f := cmd.InheritedFlags().Lookup("output"); f != nil && strings.EqualFold(f.Value.String(), "json") {
		return true
	}
	return false
}

func openStore(ctx context.Context) (*store.Store, error) {
	dbPath, err := paths.StateDBPath()
	if err != nil {
		return nil, err
	}
	return store.Open(ctx, dbPath)
}

func printJSON(v any) error {
	return printJSONTo(os.Stdout, v)
}

func printJSONTo(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
