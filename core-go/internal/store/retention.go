package store

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/uptrace/bun"
)

const (
	defaultTranscriptRetentionDays = 14
	defaultTranscriptMaxEvents     = 150000
)

// RetentionOpts controls transcript_events / transcript_fts pruning while keeping
// session metadata (sessions) and cursor watermarks (transcript_sources) intact so
// archived sessions remain listable and readable directly from disk JSONL without re-indexing.
type RetentionOpts struct {
	// RetentionDays deletes transcript_events for non-active sessions older than this many days.
	// 0 defaults to LAP_TRANSCRIPT_RETENTION_DAYS or 14 days; <0 disables time-based pruning.
	RetentionDays int
	// MaxEvents caps total retained transcript_events across non-active sessions by evicting
	// oldest stopped sessions first. 0 defaults to LAP_TRANSCRIPT_MAX_EVENTS or 150000; <0 disables cap.
	MaxEvents int
	// DryRun computes how many sessions/events would be pruned without modifying state.db.
	DryRun bool
	// Vacuum runs FTS optimize + WAL TRUNCATE checkpoint + VACUUM after pruning.
	Vacuum bool
	// Now overrides the current wall-clock time (tests).
	Now time.Time
}

// DefaultRetentionOpts returns RetentionOpts populated from environment variables or defaults.
func DefaultRetentionOpts() RetentionOpts {
	days := defaultTranscriptRetentionDays
	if raw := strings.TrimSpace(os.Getenv("LAP_TRANSCRIPT_RETENTION_DAYS")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil {
			days = v
		}
	}
	maxEvents := defaultTranscriptMaxEvents
	if raw := strings.TrimSpace(os.Getenv("LAP_TRANSCRIPT_MAX_EVENTS")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil {
			maxEvents = v
		}
	}
	return RetentionOpts{
		RetentionDays: days,
		MaxEvents:     maxEvents,
		Vacuum:        false,
	}
}

// PruneReport summarizes a transcript retention pass.
type PruneReport struct {
	RetentionDays   int   `json:"retentionDays"`
	MaxEvents       int   `json:"maxEvents"`
	DryRun          bool  `json:"dryRun"`
	SessionsPruned  int   `json:"sessionsPruned"`
	EventsPruned    int64 `json:"eventsPruned"`
	EventsRemaining int64 `json:"eventsRemaining"`
	Vacuumed        bool  `json:"vacuumed"`
	DBBytesBefore   int64 `json:"dbBytesBefore"`
	DBBytesAfter    int64 `json:"dbBytesAfter"`
	WALBytesBefore  int64 `json:"walBytesBefore"`
	WALBytesAfter   int64 `json:"walBytesAfter"`
}

func fileSizeOrZero(path string) int64 {
	if fi, err := os.Stat(path); err == nil && !fi.IsDir() {
		return fi.Size()
	}
	return 0
}

// CheckpointTruncate runs PRAGMA wal_checkpoint(TRUNCATE) to reclaim WAL space.
func (s *Store) CheckpointTruncate(ctx context.Context) error {
	if s == nil || s.sqldb == nil {
		return nil
	}
	_, err := s.sqldb.ExecContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)")
	return err
}

// ListTranscriptSourcesForSession returns all recorded non-watermark transcript_sources for a session.
func (s *Store) ListTranscriptSourcesForSession(ctx context.Context, sessionURI string) ([]TranscriptSource, error) {
	var out []TranscriptSource
	err := s.db.NewSelect().
		Model(&out).
		Where("session_uri = ?", sessionURI).
		Where("source_kind != ?", "watermark").
		Order("mtime_ms DESC").
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// PruneTranscriptRetention removes transcript_events (and via SQLite triggers, transcript_fts rows)
// for non-active sessions outside the retention window or above the archived event budget.
// Active sessions (running, idle, blocked) are NEVER pruned. Both `sessions` and `transcript_sources`
// rows are preserved so archived sessions stay discoverable, are not re-indexed by SyncAll, and
// can be read directly from their disk JSONL files on demand.
func (s *Store) PruneTranscriptRetention(ctx context.Context, opts RetentionOpts) (*PruneReport, error) {
	if opts.RetentionDays == 0 {
		opts.RetentionDays = defaultTranscriptRetentionDays
	}
	if opts.MaxEvents == 0 {
		opts.MaxEvents = defaultTranscriptMaxEvents
	}
	now := opts.Now
	if now.IsZero() {
		now = time.Now()
	}

	rep := &PruneReport{
		RetentionDays:  opts.RetentionDays,
		MaxEvents:      opts.MaxEvents,
		DryRun:         opts.DryRun,
		DBBytesBefore:  fileSizeOrZero(s.dbPath),
		WALBytesBefore: fileSizeOrZero(s.dbPath + "-wal"),
	}

	type sessBucket struct {
		SessionURI string
		UpdatedAt  int64
		EventCount int64
	}

	// Fetch all non-active sessions that currently have transcript_events, oldest first.
	var bucketQuery string
	if !s.normalizedTranscripts {
		bucketQuery = `
			SELECT te.session_uri, COALESCE(s.updated_at, MAX(te.created_at), 0) AS updated_at, COUNT(*) AS cnt
			FROM transcript_events te
			LEFT JOIN sessions s ON s.session_uri = te.session_uri
			WHERE COALESCE(s.status, 'stopped') NOT IN ('running', 'idle', 'blocked')
			GROUP BY te.session_uri
			ORDER BY updated_at ASC
		`
	} else {
		bucketQuery = `
			SELECT sr.session_uri, COALESCE(s.updated_at, MAX(te.created_at), 0) AS updated_at, COUNT(*) AS cnt
			FROM transcript_events te
			JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
			LEFT JOIN sessions s ON s.session_uri = sr.session_uri
			WHERE COALESCE(s.status, 'stopped') NOT IN ('running', 'idle', 'blocked')
			GROUP BY sr.session_uri
			ORDER BY updated_at ASC
		`
	}
	rows, err := s.sqldb.QueryContext(ctx, bucketQuery)
	if err != nil {
		return nil, fmt.Errorf("query prunable transcript sessions: %w", err)
	}
	var buckets []sessBucket
	var totalArchivedEvents int64
	for rows.Next() {
		var b sessBucket
		if err := rows.Scan(&b.SessionURI, &b.UpdatedAt, &b.EventCount); err != nil {
			_ = rows.Close()
			return nil, err
		}
		buckets = append(buckets, b)
		totalArchivedEvents += b.EventCount
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()

	cutoffMs := int64(0)
	if opts.RetentionDays > 0 {
		cutoffMs = now.Add(-time.Duration(opts.RetentionDays) * 24 * time.Hour).UnixMilli()
	}

	var toPrune []string
	var prunedEvents int64
	remainingArchived := totalArchivedEvents

	// Phase 1: time-based retention cutoff.
	kept := make([]sessBucket, 0, len(buckets))
	for _, b := range buckets {
		if cutoffMs > 0 && b.UpdatedAt < cutoffMs {
			toPrune = append(toPrune, b.SessionURI)
			prunedEvents += b.EventCount
			remainingArchived -= b.EventCount
			continue
		}
		kept = append(kept, b)
	}

	// Phase 2: archived event budget cap (evict oldest stopped sessions first).
	if opts.MaxEvents > 0 && remainingArchived > int64(opts.MaxEvents) {
		for _, b := range kept {
			if remainingArchived <= int64(opts.MaxEvents) {
				break
			}
			toPrune = append(toPrune, b.SessionURI)
			prunedEvents += b.EventCount
			remainingArchived -= b.EventCount
		}
	}

	rep.SessionsPruned = len(toPrune)
	rep.EventsPruned = prunedEvents

	if !opts.DryRun && len(toPrune) > 0 {
		const batchSize = 20
		for i := 0; i < len(toPrune); i += batchSize {
			if err := ctx.Err(); err != nil {
				return rep, err
			}
			batch := toPrune[i:min(i+batchSize, len(toPrune))]
			err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
				return deleteTranscriptEventsBySessionURIsTx(ctx, s.normalizedTranscripts, tx, batch)
			})
			if err != nil {
				return rep, fmt.Errorf("delete pruned transcript_events batch: %w", err)
			}
		}
		_, _ = s.sqldb.ExecContext(ctx, `INSERT INTO transcript_fts(transcript_fts) VALUES('optimize')`)
	}

	if !opts.DryRun && opts.Vacuum {
		_ = s.CheckpointTruncate(ctx)
		if _, err := s.sqldb.ExecContext(ctx, "VACUUM"); err != nil {
			return rep, fmt.Errorf("vacuum state.db: %w", err)
		}
		_ = s.CheckpointTruncate(ctx)
		rep.Vacuumed = true
	}

	var totalRemaining int64
	if err := s.sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM transcript_events`).Scan(&totalRemaining); err == nil {
		if opts.DryRun {
			totalRemaining -= prunedEvents
			if totalRemaining < 0 {
				totalRemaining = 0
			}
		}
		rep.EventsRemaining = totalRemaining
	}
	rep.DBBytesAfter = fileSizeOrZero(s.dbPath)
	rep.WALBytesAfter = fileSizeOrZero(s.dbPath + "-wal")
	return rep, nil
}
