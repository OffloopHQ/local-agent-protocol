package cli

import (
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func newGCCmd() *cobra.Command {
	defaults := store.DefaultRetentionOpts()
	var (
		retentionDays int
		maxEvents     int
		vacuum        bool
		dryRun        bool
		jsonOut       bool
	)
	cmd := &cobra.Command{
		Use:   "gc",
		Short: "Prune old archived transcript_events/FTS5 entries and compact state.db",
		Long:  "Prunes transcript_events (and FTS5 index entries) for non-active sessions outside the retention window or above the event budget while preserving session metadata and transcript_sources cursors so archived sessions remain readable directly from disk JSONL on demand.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()

			rep, err := st.PruneTranscriptRetention(cmd.Context(), store.RetentionOpts{
				RetentionDays: retentionDays,
				MaxEvents:     maxEvents,
				DryRun:        dryRun,
				Vacuum:        vacuum,
			})
			if err != nil {
				return err
			}
			var compactRep *store.CompactReport
			if !dryRun && st.NormalizedTranscriptSchema() {
				compactRep, _, _ = st.MaybeAutoCompactTranscripts(cmd.Context(), store.AutoCompactOpts{
					Budget:                 5 * time.Second,
					Cooldown:               0,
					BatchSize:              500,
					IncrementalVacuumPages: 2048,
				})
				if compactRep != nil && compactRep.DBBytesAfter > 0 {
					rep.DBBytesAfter = compactRep.DBBytesAfter
					rep.WALBytesAfter = compactRep.WALBytesAfter
				}
			}
			if wantsJSON(cmd, jsonOut) {
				return printJSON(rep)
			}
			mode := "Pruned"
			if rep.DryRun {
				mode = "Would prune"
			}
			fmt.Fprintf(cmd.OutOrStdout(), "%s %d archived sessions (%d transcript events); %d events remaining.\n",
				mode, rep.SessionsPruned, rep.EventsPruned, rep.EventsRemaining)
			if compactRep != nil && compactRep.RowsCompressed > 0 {
				fmt.Fprintf(cmd.OutOrStdout(), "Compacted %d cold transcript rows (%.2f MB -> %.2f MB).\n",
					compactRep.RowsCompressed,
					float64(compactRep.OriginalBytes)/(1024*1024),
					float64(compactRep.CompressedBytes)/(1024*1024),
				)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "state.db: %.1f MB -> %.1f MB | state.db-wal: %.1f MB -> %.1f MB (vacuumed=%v)\n",
				float64(rep.DBBytesBefore)/(1024*1024),
				float64(rep.DBBytesAfter)/(1024*1024),
				float64(rep.WALBytesBefore)/(1024*1024),
				float64(rep.WALBytesAfter)/(1024*1024),
				rep.Vacuumed,
			)
			return nil
		},
	}
	cmd.Flags().IntVar(&retentionDays, "retention-days", defaults.RetentionDays, "Retain transcript_events for non-active sessions updated within this many days (-1 disables time cutoff)")
	cmd.Flags().IntVar(&maxEvents, "max-events", defaults.MaxEvents, "Maximum archived transcript_events to retain across non-active sessions (-1 disables cap)")
	cmd.Flags().BoolVar(&vacuum, "vacuum", true, "Run WAL checkpoint + VACUUM after pruning to reclaim disk space")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Report what would be pruned without modifying state.db")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Output JSON report")
	return cmd
}
