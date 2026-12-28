package cli

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func storeDir(st *store.Store) string {
	if st == nil {
		return ""
	}
	dbPath := st.DBPath()
	if dbPath == "" || dbPath == ":memory:" {
		return ""
	}
	return filepath.Dir(dbPath)
}

// spawnDetachedBackgroundSync launches `agents sync --quiet` in a detached process so cold CLI
// queries return immediately via direct-source fallback while full indexing completes in background.
func spawnDetachedBackgroundSync() bool {
	exe, err := os.Executable()
	if err != nil || strings.TrimSpace(exe) == "" {
		return false
	}
	cmd := exec.Command(exe, "sync", "--quiet")
	cmd.Env = os.Environ()
	configureDetached(cmd)
	return cmd.Start() == nil
}

// runSyncWithStderrProgress runs indexer.SyncAll and emits a clean progress indicator
// on stderr ONLY if the sync takes longer than 250ms (never touching stdout).
func runSyncWithStderrProgress(ctx context.Context, st *store.Store, opts indexer.SyncOptions) (*indexer.SyncReport, error) {
	start := time.Now()
	var mu sync.Mutex
	shown := false
	lastDriver := ""

	timer := time.AfterFunc(250*time.Millisecond, func() {
		mu.Lock()
		defer mu.Unlock()
		shown = true
		if lastDriver != "" {
			fmt.Fprintf(os.Stderr, "⟳ Syncing local sessions (%s)...\n", lastDriver)
		} else {
			fmt.Fprintf(os.Stderr, "⟳ Syncing local sessions (codex, claude, antigravity, grok-bot, deepseek-harness)...\n")
		}
	})
	defer timer.Stop()

	origCB := opts.OnProgress
	opts.OnProgress = func(driver, message string, current, total int) {
		mu.Lock()
		lastDriver = driver
		isShown := shown
		mu.Unlock()
		if isShown {
			fmt.Fprintf(os.Stderr, "⟳ [%d/%d] %s...\n", current, total, message)
		}
		if origCB != nil {
			origCB(driver, message, current, total)
		}
	}

	rep, err := indexer.SyncAll(ctx, st, opts)
	timer.Stop()

	mu.Lock()
	wasShown := shown
	mu.Unlock()
	if wasShown && err == nil && rep != nil {
		fmt.Fprintf(os.Stderr, "✓ Synced %d sources, %d sessions, %d events in %s\n",
			rep.SourcesScanned, rep.SessionsUpserted, rep.EventsIndexed, time.Since(start).Round(time.Millisecond))
	}
	return rep, err
}

func newSyncCmd() *cobra.Command {
	var asJSON, includeCloud, fullScan, bg, quiet bool
	var maxFiles int
	cmd := &cobra.Command{
		Use:   "sync",
		Short: "Incrementally discover and index sessions and transcripts across local harnesses",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if maxFiles < 0 {
				return fmt.Errorf("invalid --max-files %d: must be >= 0", maxFiles)
			}
			if bg {
				started := spawnDetachedBackgroundSync()
				if wantsJSON(cmd, asJSON) {
					return printJSON(map[string]any{"background": true, "started": started})
				}
				if !quiet {
					fmt.Fprintln(os.Stderr, "⟳ Background sync started; queries will use instant direct fallback until indexing finishes.")
				}
				return nil
			}
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			var syncLock interface{ Release() }
			if dbPath := st.DBPath(); dbPath != "" && dbPath != ":memory:" {
				lock, acquired := indexer.TryAcquireSyncLock(strings.TrimSuffix(dbPath, "/state.db"))
				if !acquired {
					if wantsJSON(cmd, asJSON) {
						return printJSON(map[string]any{"skipped": true, "reason": "another sync process is already running"})
					}
					return nil
				}
				syncLock = lock
				defer func() {
					if syncLock != nil {
						syncLock.Release()
					}
				}()
			}
			opts := indexer.SyncOptions{
				IncludeCloud:      includeCloud,
				FullScan:          fullScan,
				MaxFilesPerDriver: maxFiles,
			}
			var rep *indexer.SyncReport
			if quiet {
				rep, err = indexer.SyncAll(cmd.Context(), st, opts)
			} else {
				rep, err = runSyncWithStderrProgress(cmd.Context(), st, opts)
			}
			if syncLock != nil {
				syncLock.Release()
				syncLock = nil
			}
			if err != nil {
				return err
			}
			if st.NormalizedTranscriptSchema() {
				autoOpts := store.AutoCompactOpts{
					Budget:                 500 * time.Millisecond,
					Cooldown:               15 * time.Minute,
					BatchSize:              200,
					IncrementalVacuumPages: 1024,
				}
				if fullScan {
					autoOpts.Budget = 2 * time.Second
				}
				if rep != nil && rep.EventsIndexed >= 200 {
					autoOpts.Cooldown = 0
				}
				_, _, _ = st.MaybeAutoCompactTranscripts(cmd.Context(), autoOpts)
			}
			if quiet {
				return nil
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
	cmd.Flags().BoolVar(&bg, "bg", false, "Run indexing in a detached background process and return immediately")
	cmd.Flags().BoolVar(&quiet, "quiet", false, "Suppress progress and summary output")
	cmd.Flags().IntVar(&maxFiles, "max-files", 100, "Maximum newest transcript files for eager body indexing per driver")
	return cmd
}

func buildCLISyncSnapshot(noSync, usedFallback, externalLock bool, rep *indexer.SyncReport, syncErr error, syncedAt time.Time) indexer.SyncSnapshot {
	switch {
	case usedFallback:
		return indexer.SyncSnapshot{
			State:            "syncing_in_background",
			Freshness:        "direct_fallback",
			Coverage:         "partial",
			InFlight:         true,
			ExternalSyncLock: externalLock,
		}
	case noSync:
		return indexer.SyncSnapshot{
			State:            "skipped_no_sync",
			Freshness:        "unknown",
			Coverage:         "unknown",
			ExternalSyncLock: externalLock,
		}
	case syncErr != nil:
		return indexer.SyncSnapshot{
			State:     "degraded",
			Freshness: "stale_cached",
			Coverage:  "partial",
			Warnings:  []string{syncErr.Error()},
		}
	default:
		if syncedAt.IsZero() {
			syncedAt = time.Now()
		}
		ageZero := int64(0)
		snap := indexer.SyncSnapshot{
			State:           "fresh",
			Freshness:       "fresh",
			Coverage:        "complete",
			LastSyncedAtMs:  syncedAt.UnixMilli(),
			LastSyncedAtISO: syncedAt.UTC().Format(time.RFC3339),
			CacheAgeSec:     &ageZero,
			DriversSynced:   indexer.CanonicalSyncDrivers(),
		}
		if rep != nil && len(rep.Warnings) > 0 {
			w := rep.Warnings
			if len(w) > 10 {
				w = w[:10]
			}
			snap.Warnings = append([]string(nil), w...)
		}
		return snap
	}
}

func newListCmd() *cobra.Command {
	var asJSON, includeAll, includeSubagents, noSync, includeCloud bool
	var driverFilter, cwdFilter, sinceFilter string
	var limit int
	cmd := &cobra.Command{
		Use:   "ls",
		Short: "List active (and optionally archived) sessions across harnesses",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if cmd.Flags().Changed("limit") && limit < 0 {
				return fmt.Errorf("invalid --limit %d: must be >= 0", limit)
			}
			updatedAfterMs, err := store.ParseSinceStrict(sinceFilter, 0)
			if err != nil {
				return err
			}
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			coldFallback := false
			syncLocked := false
			var syncRep *indexer.SyncReport
			var syncErr error
			var syncedAt time.Time
			if !noSync {
				syncLocked = indexer.IsSyncLockHeld(storeDir(st))
				if !st.HasSessions(cmd.Context()) || syncLocked {
					// Cold start or background sync already in flight: serve instantly via direct-source fallback.
					if !syncLocked {
						_ = spawnDetachedBackgroundSync()
					}
					coldFallback = true
				} else {
					syncRep, syncErr = runSyncWithStderrProgress(cmd.Context(), st, indexer.SyncOptions{IncludeCloud: includeCloud})
					if syncErr == nil {
						syncedAt = time.Now()
					}
				}
			} else {
				syncLocked = indexer.IsSyncLockHeld(storeDir(st))
			}
			syncStatus := buildCLISyncSnapshot(noSync, coldFallback, syncLocked, syncRep, syncErr, syncedAt)
			jsonMode := wantsJSON(cmd, asJSON)
			effectiveLimit := limit
			if !jsonMode && includeAll && effectiveLimit < 0 {
				effectiveLimit = 100
			} else if effectiveLimit < 0 {
				effectiveLimit = 0
			}
			filter := store.SessionFilter{
				IncludeAll:       includeAll,
				IncludeSubagents: includeSubagents,
				Driver:           driverFilter,
				CwdSubstring:     cwdFilter,
				UpdatedAfterMs:   updatedAfterMs,
				Limit:            effectiveLimit,
			}
			var sessions []store.Session
			var totalMatched int
			var byDriver map[string]int
			if coldFallback {
				sessions, totalMatched, byDriver, err = indexer.FastDiscoverRecentSessions(cmd.Context(), filter)
				if !jsonMode {
					fmt.Fprintln(os.Stderr, "ℹ Full SQLite index building in background (freshness=direct_fallback, coverage=partial); served instantly via native direct-source fallback.")
				}
			} else {
				sessions, totalMatched, byDriver, err = st.ListSessionsFiltered(cmd.Context(), filter)
			}
			if err != nil {
				return err
			}
			runPostSyncAutoCompact := func() {
				if noSync || coldFallback || syncErr != nil || !st.NormalizedTranscriptSchema() {
					return
				}
				autoOpts := store.AutoCompactOpts{
					Budget:                 25 * time.Millisecond,
					Cooldown:               15 * time.Minute,
					MaxRows:                500,
					BatchSize:              100,
					IncrementalVacuumPages: 256,
				}
				if syncRep != nil && syncRep.EventsIndexed >= 200 {
					autoOpts.Cooldown = 0
				}
				_, _, _ = st.MaybeAutoCompactTranscripts(cmd.Context(), autoOpts)
			}
			if jsonMode {
				if err := printJSON(map[string]any{
					"sessions":       store.SummarizeSessions(sessions),
					"totalMatched":   totalMatched,
					"countsByDriver": byDriver,
					"syncStatus":     syncStatus,
				}); err != nil {
					return err
				}
				runPostSyncAutoCompact()
				return nil
			}
			ui := newTerminalUI(os.Stdout)
			if len(sessions) == 0 {
				ui.line(ui.style(ui.muted, "No sessions registered yet."))
				runPostSyncAutoCompact()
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
			runPostSyncAutoCompact()
			return nil
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "Emit machine-readable JSON")
	cmd.Flags().BoolVar(&includeAll, "all", false, "Include stopped, crashed, and observed archived sessions")
	cmd.Flags().BoolVar(&includeSubagents, "include-subagents", false, "Include child/subagent sessions when listing with --all")
	cmd.Flags().BoolVar(&noSync, "no-sync", false, "Skip incremental host transcript discovery")
	cmd.Flags().BoolVar(&includeCloud, "cloud", false, "Include Codex Cloud tasks")
	cmd.Flags().StringVar(&driverFilter, "driver", "", "Filter by driver (codex | claude-code | claude-cowork | opencode | antigravity | gemini-cli | grok-bot)")
	cmd.Flags().StringVar(&cwdFilter, "cwd", "", "Filter sessions whose cwd contains this substring")
	cmd.Flags().StringVar(&sinceFilter, "since", "", "Filter sessions updated since (e.g. 7d, 24h, 2026-11-30, RFC3339)")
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
			if strings.TrimSpace(args[0]) == "" {
				return fmt.Errorf("search query is required")
			}
			if limit < 0 {
				return fmt.Errorf("invalid --limit %d: must be >= 0", limit)
			}
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			coldSearch := false
			syncLocked := false
			usedFallback := false
			var syncRep *indexer.SyncReport
			var syncErr error
			var syncedAt time.Time
			if !noSync {
				syncLocked = indexer.IsSyncLockHeld(storeDir(st))
				if !st.HasTranscriptEvents(cmd.Context()) || syncLocked {
					if !syncLocked {
						_ = spawnDetachedBackgroundSync()
					}
					coldSearch = true
					usedFallback = true
				} else {
					syncRep, syncErr = runSyncWithStderrProgress(cmd.Context(), st, indexer.SyncOptions{})
					if syncErr == nil {
						syncedAt = time.Now()
					}
				}
			} else {
				syncLocked = indexer.IsSyncLockHeld(storeDir(st))
			}
			var hits []store.TranscriptEvent
			if coldSearch {
				fbHits, fbMode, fbErr := indexer.FallbackSearchTranscripts(cmd.Context(), store.SearchOpts{
					Query: args[0],
					Limit: limit,
				})
				if fbErr != nil {
					return fbErr
				}
				hits = make([]store.TranscriptEvent, len(fbHits))
				for i, h := range fbHits {
					hits[i] = h.TranscriptEvent
				}
				if !wantsJSON(cmd, asJSON) {
					fmt.Fprintf(os.Stderr, "ℹ Full FTS5 index building in background (freshness=direct_fallback, coverage=partial); served instantly via %s.\n", fbMode)
				}
			} else {
				hits, err = st.SearchTranscripts(cmd.Context(), args[0], limit)
				if err != nil {
					return err
				}
				if len(hits) == 0 && indexer.IsSyncLockHeld(storeDir(st)) {
					syncLocked = true
					if fbHits, fbMode, fbErr := indexer.FallbackSearchTranscripts(cmd.Context(), store.SearchOpts{
						Query: args[0],
						Limit: limit,
					}); fbErr == nil && len(fbHits) > 0 {
						usedFallback = true
						hits = make([]store.TranscriptEvent, len(fbHits))
						for i, h := range fbHits {
							hits[i] = h.TranscriptEvent
						}
						if !wantsJSON(cmd, asJSON) {
							fmt.Fprintf(os.Stderr, "ℹ Full FTS5 index building in background (freshness=direct_fallback, coverage=partial); served instantly via %s.\n", fbMode)
						}
					}
				}
			}
			runPostSearchAutoCompact := func() {
				if noSync || coldSearch || syncErr != nil || !st.NormalizedTranscriptSchema() {
					return
				}
				autoOpts := store.AutoCompactOpts{
					Budget:                 25 * time.Millisecond,
					Cooldown:               15 * time.Minute,
					MaxRows:                500,
					BatchSize:              100,
					IncrementalVacuumPages: 256,
				}
				if syncRep != nil && syncRep.EventsIndexed >= 200 {
					autoOpts.Cooldown = 0
				}
				_, _, _ = st.MaybeAutoCompactTranscripts(cmd.Context(), autoOpts)
			}
			syncStatus := buildCLISyncSnapshot(noSync, usedFallback, syncLocked, syncRep, syncErr, syncedAt)
			if wantsJSON(cmd, asJSON) {
				if err := printJSON(map[string]any{"hits": hits, "syncStatus": syncStatus}); err != nil {
					return err
				}
				runPostSearchAutoCompact()
				return nil
			}
			ui := newTerminalUI(os.Stdout)
			if len(hits) == 0 {
				ui.line(ui.style(ui.muted, "No matching transcript events."))
				runPostSearchAutoCompact()
				return nil
			}
			for _, h := range hits {
				ui.linef("%s %s", ui.style(ui.section, fmt.Sprintf("[%s #%d]", h.SessionURI, h.Seq)), h.TextSnippet)
			}
			runPostSearchAutoCompact()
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
			normView := strings.ToLower(strings.TrimSpace(view))
			switch normView {
			case "", "summary", "outline", "slice", "files", "media":
			default:
				return fmt.Errorf("invalid --view %q (expected summary|outline|slice|files|media)", view)
			}
			if maxChars < 0 {
				return fmt.Errorf("invalid --max-chars %d: must be >= 0", maxChars)
			}
			start, end := 0, 0
			if strings.TrimSpace(turns) != "" {
				a, b, ok := strings.Cut(strings.TrimSpace(turns), ":")
				if ok {
					var err1, err2 error
					start, err1 = strconv.Atoi(strings.TrimSpace(a))
					end, err2 = strconv.Atoi(strings.TrimSpace(b))
					if err1 != nil || err2 != nil || start <= 0 || end <= 0 || start > end {
						return fmt.Errorf("invalid --turns %q (expected positive 'N' or 'start:end' with start <= end)", turns)
					}
				} else {
					var err1 error
					start, err1 = strconv.Atoi(strings.TrimSpace(turns))
					if err1 != nil || start <= 0 {
						return fmt.Errorf("invalid --turns %q (expected positive 'N' or 'start:end')", turns)
					}
					end = start
				}
			}
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			if _, gErr := st.GetSession(cmd.Context(), args[0]); errors.Is(gErr, sql.ErrNoRows) {
				_, _ = indexer.ResolveSingleSessionDirect(cmd.Context(), st, args[0])
			}
			_ = indexer.EnsureSessionIndexed(cmd.Context(), st, args[0])
			out, err := st.InspectTranscript(cmd.Context(), args[0], normView, start, end, maxChars)
			if err != nil {
				return err
			}
			return printJSON(out)
		},
	}
	cmd.Flags().StringVar(&view, "view", "summary", "Granularity: summary | outline | slice | files | media")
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
			if budget < 0 {
				return fmt.Errorf("invalid --budget %d: must be >= 0", budget)
			}
			st, err := openStore(cmd.Context())
			if err != nil {
				return err
			}
			defer st.Close()
			if _, gErr := st.GetSession(cmd.Context(), args[0]); errors.Is(gErr, sql.ErrNoRows) {
				_, _ = indexer.ResolveSingleSessionDirect(cmd.Context(), st, args[0])
			}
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
