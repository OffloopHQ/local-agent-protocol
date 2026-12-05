package cli

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func newSyncCmd() *cobra.Command {
	var asJSON, includeCloud, fullScan bool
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
			if wantsJSON(cmd, asJSON) {
				return printJSON(rep)
			}
			ui := newTerminalUI(os.Stdout)
			ui.linef("%s Synced %d sources, %d sessions, %d events",
				ui.style(ui.ok, "✓"), rep.SourcesScanned, rep.SessionsUpserted, rep.EventsIndexed)
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	cmd.Flags().BoolVar(&includeCloud, "cloud", false, "Also query Codex Cloud tasks via `codex cloud list --json`")
	cmd.Flags().BoolVar(&fullScan, "full", false, "Index full-text bodies of all historical transcript files without cap")
	cmd.Flags().IntVar(&maxFiles, "max-files", 100, "Maximum newest transcript files for eager body indexing per driver")
	return cmd
}

func newListCmd() *cobra.Command {
	var asJSON, includeAll, includeSubagents, noSync, includeCloud bool
	var driverFilter, cwdFilter string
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
			jsonMode := wantsJSON(cmd, asJSON)
			effectiveLimit := limit
			if !jsonMode && includeAll && effectiveLimit < 0 {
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
			if jsonMode {
				return printJSON(map[string]any{
					"sessions":       sessions,
					"totalMatched":   totalMatched,
					"countsByDriver": byDriver,
				})
			}
			ui := newTerminalUI(os.Stdout)
			if len(sessions) == 0 {
				ui.line(ui.style(ui.muted, "No sessions registered yet."))
				return nil
			}
			rows := make([][]string, 0, len(sessions))
			for _, s := range sessions {
				rows = append(rows, []string{
					s.SessionURI,
					s.Ownership,
					ui.statusBadge(s.Status),
					s.Cwd,
				})
			}
			ui.renderTable([]string{"SESSION URI", "OWNERSHIP", "STATUS", "CWD"}, rows)
			if totalMatched > len(sessions) {
				ui.line(ui.style(ui.muted, fmt.Sprintf(
					"Showing %d of %d matching sessions (use --limit 0 for all, --driver <name>, --cwd <dir>, or --include-subagents)",
					len(sessions), totalMatched,
				)))
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	cmd.Flags().BoolVar(&includeAll, "all", false, "Include stopped, crashed, and observed archived sessions")
	cmd.Flags().BoolVar(&includeSubagents, "include-subagents", false, "Include child/subagent sessions when listing with --all")
	cmd.Flags().BoolVar(&noSync, "no-sync", false, "Skip incremental host transcript discovery")
	cmd.Flags().BoolVar(&includeCloud, "cloud", false, "Include Codex Cloud tasks")
	cmd.Flags().StringVar(&driverFilter, "driver", "", "Filter by driver (codex | claude-code | claude-cowork | opencode | antigravity | gemini-cli)")
	cmd.Flags().StringVar(&cwdFilter, "cwd", "", "Filter sessions whose cwd contains this substring")
	cmd.Flags().IntVar(&limit, "limit", -1, "Maximum rows to return (default: 100 for text --all, 0/unlimited for --json)")
	return cmd
}

func newSearchCmd() *cobra.Command {
	var asJSON, noSync bool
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
			if wantsJSON(cmd, asJSON) {
				return printJSON(map[string]any{"hits": hits})
			}
			ui := newTerminalUI(os.Stdout)
			if len(hits) == 0 {
				ui.line(ui.style(ui.muted, "No matching transcript events."))
				return nil
			}
			for _, h := range hits {
				ui.linef("%s %s", ui.style(ui.section, fmt.Sprintf("[%s #%d]", h.SessionURI, h.Seq)), h.TextSnippet)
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
	var view, turns string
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
			if wantsJSON(cmd, asJSON) {
				return printJSON(pkt)
			}
			newTerminalUI(os.Stdout).renderMarkdown(pkt.MarkdownPrompt)
			return nil
		},
	}
	cmd.Flags().StringVar(&targetDriver, "driver", "", "Target harness driver (alias: --to)")
	cmd.Flags().StringVar(&targetDriver, "to", "", "Target harness driver")
	cmd.Flags().IntVar(&budget, "budget", 4000, "Approximate token budget")
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	return cmd
}
