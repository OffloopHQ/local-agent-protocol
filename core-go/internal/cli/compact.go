package cli

import (
	"context"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

const defaultCLIVerifySample = 1000

func openStoreReadOnly(ctx context.Context) (*store.Store, error) {
	dbPath, err := paths.StateDBPath()
	if err != nil {
		return nil, err
	}
	st, _, err := store.OpenForReader(ctx, dbPath, store.OpenForReaderOpts{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	return st, nil
}

func openNormalizedStoreNoMigrate(ctx context.Context, action string) (*store.Store, error) {
	dbPath, err := paths.StateDBPath()
	if err != nil {
		return nil, err
	}
	stRO, _, err := store.OpenForReader(ctx, dbPath, store.OpenForReaderOpts{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	if !stRO.NormalizedTranscriptSchema() {
		_ = stRO.Close()
		return nil, fmt.Errorf("%s requires normalized compressed transcript schema (database is on a pre-compression schema and was left unmodified)", action)
	}
	_ = stRO.Close()

	stRW, mode, err := store.OpenForReader(ctx, dbPath, store.OpenForReaderOpts{
		ReadOnly:      false,
		BusyTimeoutMs: 10000,
	})
	if err != nil {
		return nil, err
	}
	if mode != store.ReaderDBModeRWIndexed || !stRW.NormalizedTranscriptSchema() {
		_ = stRW.Close()
		return nil, fmt.Errorf("%s requires writable normalized transcript schema", action)
	}
	return stRW, nil
}

func newCompactCmd() *cobra.Command {
	defaults := store.DefaultCompactOpts()
	var (
		level                   string
		hotWindow               int
		batchSize               int
		maxRows                 int
		budget                  time.Duration
		afterID                 int64
		resume                  bool
		dryRun                  bool
		incVacuum               bool
		incVacuumPages          int
		enableIncrementalVacuum bool
		fullVacuum              bool
		decompressAll           bool
		downgradeLegacy         bool
		verifyFTS               bool
		verifySample            int
		rebuildFTS              bool
		jsonOut                 bool
	)
	cmd := &cobra.Command{
		Use:          "compact",
		Short:        "Losslessly compress cold transcript snippets (Zstd) and maintain FTS5",
		Long:         "Performs resumable, zero-FTS-write Zstd compression on cold transcript_events outside the recent plaintext hot window, reclaims freed SQLite pages via incremental_vacuum/VACUUM, and supports Go-driven FTS5 consistency verification, rebuild, and lossless legacy schema downgrade.",
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			// Validate mutually exclusive actions and flags BEFORE opening or migrating state.db.
			modeCount := 0
			if decompressAll {
				modeCount++
			}
			if downgradeLegacy {
				modeCount++
			}
			if rebuildFTS {
				modeCount++
			}
			if verifyFTS {
				modeCount++
			}
			if modeCount > 1 {
				return fmt.Errorf("--decompress-all, --downgrade-legacy-schema, --rebuild-fts, and --verify-fts are mutually exclusive")
			}
			if dryRun && (decompressAll || downgradeLegacy || rebuildFTS) {
				return fmt.Errorf("--dry-run cannot be combined with --decompress-all, --downgrade-legacy-schema, or --rebuild-fts")
			}
			if downgradeLegacy && (budget > 0 || fullVacuum || enableIncrementalVacuum) {
				return fmt.Errorf("--downgrade-legacy-schema cannot be combined with --budget, --full-vacuum, or --enable-incremental-vacuum")
			}
			if verifySample < 0 {
				return fmt.Errorf("--verify-sample must be >= 0")
			}

			// Read-only / non-migrating actions (--verify-fts and --dry-run) must never run Goose migrations.
			if verifyFTS {
				// Probe strictly read-only first so missing or pre-v9 DBs are never created or migrated.
				stRO, err := openStoreReadOnly(cmd.Context())
				if err != nil {
					return err
				}
				if !stRO.NormalizedTranscriptSchema() {
					_ = stRO.Close()
					return fmt.Errorf("transcript FTS verification requires schema v9+ (database was opened read-only and left unmodified)")
				}
				// Upgrade to a non-migrating RW handle when possible so structural FTS5 integrity-check
				// can also run (outside the streaming read-only snapshot). Fall back to stRO if read-only FS.
				verifyStore := stRO
				if dbPath, pErr := paths.StateDBPath(); pErr == nil {
					if stRW, mode, rwErr := store.OpenForReader(cmd.Context(), dbPath, store.OpenForReaderOpts{ReadOnly: false}); rwErr == nil && mode == store.ReaderDBModeRWIndexed {
						_ = stRO.Close()
						verifyStore = stRW
					} else if stRW != nil {
						_ = stRW.Close()
					}
				}
				defer verifyStore.Close()
				rep, err := verifyStore.VerifyTranscriptFTSConsistency(cmd.Context(), store.FTSVerifyOpts{
					SampleLimit: verifySample,
				})
				if err != nil {
					return err
				}
				if wantsJSON(cmd, jsonOut) {
					if pErr := printJSONTo(cmd.OutOrStdout(), rep); pErr != nil {
						return pErr
					}
				} else {
					verifyMode := "full"
					if verifySample > 0 {
						verifyMode = fmt.Sprintf("sampled(%d)", verifySample)
					}
					fmt.Fprintf(cmd.OutOrStdout(), "FTS consistency ok=%v (mode=%s, structuralChecked=%v, events=%d, ftsDocs=%d, checked=%d, missing=%d, orphan=%d, mismatched=%d, %d ms)\n",
						rep.OK, verifyMode, rep.StructuralChecked, rep.TotalEvents, rep.TotalFTSDocs, rep.CheckedRows, rep.MissingRows, rep.OrphanRows, rep.MismatchedRows, rep.DurationMs)
				}
				if !rep.OK {
					return fmt.Errorf("transcript_fts consistency check failed (missing=%d, orphan=%d, mismatched=%d)",
						rep.MissingRows, rep.OrphanRows, rep.MismatchedRows)
				}
				return nil
			}

			if dryRun {
				lvl, err := store.ParseCompressionLevel(level)
				if err != nil {
					return err
				}
				st, err := openStoreReadOnly(cmd.Context())
				if err != nil {
					return err
				}
				defer st.Close()
				if !st.NormalizedTranscriptSchema() {
					return fmt.Errorf("transcript compaction dry-run requires schema v9+ (database was opened read-only and left unmodified)")
				}
				rep, err := st.CompactTranscriptSnippets(cmd.Context(), store.CompactOpts{
					HotWindowEvents:         hotWindow,
					Level:                   lvl,
					BatchSize:               batchSize,
					MaxRows:                 maxRows,
					Budget:                  budget,
					AfterID:                 afterID,
					Resume:                  resume,
					DryRun:                  true,
					IncrementalVacuum:       incVacuum,
					IncrementalVacuumPages:  incVacuumPages,
					EnableIncrementalVacuum: enableIncrementalVacuum,
					FullVacuum:              fullVacuum,
				})
				if err != nil {
					return err
				}
				if wantsJSON(cmd, jsonOut) {
					return printJSONTo(cmd.OutOrStdout(), rep)
				}
				fmt.Fprintf(cmd.OutOrStdout(), "Would compress %d/%d cold rows (level=%s, skipped=%d, hasMore=%v, nextAfterId=%d, %d ms).\n",
					rep.RowsCompressed, rep.RowsScanned, rep.Level, rep.RowsSkipped, rep.HasMore, rep.NextAfterID, rep.DurationMs)
				fmt.Fprintf(cmd.OutOrStdout(), "snippets: %.2f MB -> %.2f MB | state.db: %.1f MB (auto_vacuum=%s)\n",
					float64(rep.OriginalBytes)/(1024*1024),
					float64(rep.CompressedBytes)/(1024*1024),
					float64(rep.DBBytesBefore)/(1024*1024),
					rep.AutoVacuumMode,
				)
				return nil
			}

			if decompressAll {
				st, err := openNormalizedStoreNoMigrate(cmd.Context(), "--decompress-all")
				if err != nil {
					return err
				}
				defer st.Close()
				n, err := st.DecompressAllTranscriptSnippets(cmd.Context(), batchSize)
				if err != nil {
					return err
				}
				if wantsJSON(cmd, jsonOut) {
					return printJSONTo(cmd.OutOrStdout(), map[string]any{"decompressedRows": n})
				}
				fmt.Fprintf(cmd.OutOrStdout(), "Decompressed %d transcript snippets to plaintext.\n", n)
				return nil
			}

			if downgradeLegacy {
				st, err := openNormalizedStoreNoMigrate(cmd.Context(), "--downgrade-legacy-schema")
				if err != nil {
					return err
				}
				defer st.Close()
				rep, err := st.DowngradeLegacyTranscriptSchema(cmd.Context())
				if err != nil {
					return err
				}
				if wantsJSON(cmd, jsonOut) {
					return printJSONTo(cmd.OutOrStdout(), rep)
				}
				fmt.Fprintf(cmd.OutOrStdout(), "Downgraded transcript schema to v%d (decompressed=%d, state.db: %.1f MB -> %.1f MB, %d ms).\n",
					rep.SchemaVersion,
					rep.DecompressedRows,
					float64(rep.DBBytesBefore)/(1024*1024),
					float64(rep.DBBytesAfter)/(1024*1024),
					rep.DurationMs,
				)
				return nil
			}

			// Validate compact options before opening/migrating when running default compact mode.
			var lvl store.CompressionLevel
			if !rebuildFTS {
				var err error
				lvl, err = store.ParseCompressionLevel(level)
				if err != nil {
					return err
				}
				if budget > 0 && (fullVacuum || enableIncrementalVacuum) {
					return fmt.Errorf("--full-vacuum and --enable-incremental-vacuum cannot be combined with --budget")
				}
			}

			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()

			if deferred, reason := st.DeferredCompressionUpgrade(); deferred {
				return fmt.Errorf("cannot run compact while schema v9 upgrade is deferred (%s); stop the legacy MCP broker and retry", reason)
			}

			if rebuildFTS {
				rep, err := st.RebuildTranscriptFTS(cmd.Context())
				if err != nil {
					return err
				}
				if wantsJSON(cmd, jsonOut) {
					return printJSONTo(cmd.OutOrStdout(), rep)
				}
				fmt.Fprintf(cmd.OutOrStdout(), "Rebuilt transcript_fts (%d rows indexed in %d ms).\n", rep.RowsIndexed, rep.DurationMs)
				return nil
			}

			rep, err := st.CompactTranscriptSnippets(cmd.Context(), store.CompactOpts{
				HotWindowEvents:         hotWindow,
				Level:                   lvl,
				BatchSize:               batchSize,
				MaxRows:                 maxRows,
				Budget:                  budget,
				AfterID:                 afterID,
				Resume:                  resume,
				DryRun:                  false,
				IncrementalVacuum:       incVacuum,
				IncrementalVacuumPages:  incVacuumPages,
				EnableIncrementalVacuum: enableIncrementalVacuum,
				FullVacuum:              fullVacuum,
			})
			if err != nil {
				return err
			}
			if wantsJSON(cmd, jsonOut) {
				return printJSONTo(cmd.OutOrStdout(), rep)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Compressed %d/%d cold rows (level=%s, skipped=%d, hasMore=%v, nextAfterId=%d, %d ms).\n",
				rep.RowsCompressed, rep.RowsScanned, rep.Level, rep.RowsSkipped, rep.HasMore, rep.NextAfterID, rep.DurationMs)
			fmt.Fprintf(cmd.OutOrStdout(), "snippets: %.2f MB -> %.2f MB | state.db: %.1f MB -> %.1f MB (auto_vacuum=%s, incVac=%v, vacuum=%v)\n",
				float64(rep.OriginalBytes)/(1024*1024),
				float64(rep.CompressedBytes)/(1024*1024),
				float64(rep.DBBytesBefore)/(1024*1024),
				float64(rep.DBBytesAfter)/(1024*1024),
				rep.AutoVacuumMode, rep.IncrementalVacuumed, rep.Vacuumed,
			)
			return nil
		},
	}
	cmd.Flags().StringVar(&level, "level", string(defaults.Level), "Zstd compression profile: fast | default")
	cmd.Flags().IntVar(&hotWindow, "hot-window", defaults.HotWindowEvents, "Keep the latest N events uncompressed (-1 compresses all eligible rows)")
	cmd.Flags().IntVar(&batchSize, "batch-size", defaults.BatchSize, "Candidate rows processed per SQLite write transaction")
	cmd.Flags().IntVar(&maxRows, "max-rows", 0, "Maximum candidate rows to scan in this run (0 = unlimited)")
	cmd.Flags().DurationVar(&budget, "budget", 0, "Wall-clock budget for resumable compaction (e.g. 200ms; 0 = unlimited)")
	cmd.Flags().Int64Var(&afterID, "after-id", 0, "Resume scanning strictly after this event ID")
	cmd.Flags().BoolVar(&resume, "resume", defaults.Resume, "Persist and resume scan cursor across bounded runs")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "Estimate savings without modifying state.db (opens read-only)")
	cmd.Flags().BoolVar(&incVacuum, "incremental-vacuum", defaults.IncrementalVacuum, "Run PRAGMA incremental_vacuum when auto_vacuum=INCREMENTAL")
	cmd.Flags().IntVar(&incVacuumPages, "incremental-vacuum-pages", 0, "Page cap for PRAGMA incremental_vacuum (0 = all when unbounded, 256 when budgeted)")
	cmd.Flags().BoolVar(&enableIncrementalVacuum, "enable-incremental-vacuum", false, "Switch legacy upgraded DB to auto_vacuum=INCREMENTAL via one-time VACUUM (unbounded only)")
	cmd.Flags().BoolVar(&fullVacuum, "full-vacuum", false, "Run full WAL checkpoint + VACUUM after compaction (unbounded only)")
	cmd.Flags().BoolVar(&decompressAll, "decompress-all", false, "Decode all compressed snippets back to plaintext in place (standalone maintenance utility; not required before --downgrade-legacy-schema)")
	cmd.Flags().BoolVar(&downgradeLegacy, "downgrade-legacy-schema", false, "Atomically decode compressed snippets and downgrade transcript schema to legacy v8 in one transaction for older LAP binaries")
	cmd.Flags().BoolVar(&verifyFTS, "verify-fts", false, "Verify contentless_delete FTS5 consistency against transcript_events (opens read-only)")
	cmd.Flags().IntVar(&verifySample, "verify-sample", defaultCLIVerifySample, "Maximum rows to content-verify (default 1000; 0 = full streaming verification; structural and missing/orphan checks always cover all rows)")
	cmd.Flags().BoolVar(&rebuildFTS, "rebuild-fts", false, "Rebuild transcript_fts from decoded transcript_events")
	cmd.Flags().BoolVar(&jsonOut, "json", false, "Output JSON report")
	return cmd
}
