package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/pressly/goose/v3"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/sqlitedialect"
	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/spec"
)

// Store wraps a Bun ORM DB backed by pure-Go SQLite (WAL + FTS5) and Goose v3 migrations.
type Store struct {
	sqldb *sql.DB
	db    *bun.DB
}

type Session struct {
	bun.BaseModel    `bun:"table:sessions,alias:s"`
	SessionURI       string `bun:"session_uri,pk" json:"sessionUri"`
	Driver           string `bun:"driver,notnull" json:"driver"`
	Path             string `bun:"path" json:"path,omitempty"`
	Ownership        string `bun:"ownership,notnull" json:"ownership"`
	Cwd              string `bun:"cwd" json:"cwd,omitempty"`
	GitRepo          string `bun:"git_repo" json:"gitRepo,omitempty"`
	GitBranch        string `bun:"git_branch" json:"gitBranch,omitempty"`
	PID              int    `bun:"pid" json:"pid,omitempty"`
	ProcStartMs      int64  `bun:"proc_start_ms" json:"procStartMs,omitempty"`
	SocketPath       string `bun:"socket_path" json:"socketPath,omitempty"`
	SubstrateRef     string `bun:"substrate_ref" json:"substrateRef,omitempty"`
	Status           string `bun:"status,notnull" json:"status"`
	BlockedKind      string `bun:"blocked_kind" json:"blockedKind,omitempty"`
	CapabilitiesJSON string `bun:"capabilities_json,notnull" json:"capabilitiesJson,omitempty"`
	UpdatedAt        int64  `bun:"updated_at,notnull" json:"updatedAt"`
}

type Message struct {
	bun.BaseModel `bun:"table:messages,alias:m"`
	ID            string `bun:"id,pk" json:"id"`
	ThreadID      string `bun:"thread_id" json:"threadId,omitempty"`
	ReplyTo       string `bun:"reply_to" json:"replyTo,omitempty"`
	FromURI       string `bun:"from_uri,notnull" json:"fromUri"`
	ToURI         string `bun:"to_uri" json:"toUri,omitempty"`
	Channel       string `bun:"channel" json:"channel,omitempty"`
	Body          string `bun:"body,notnull" json:"body"`
	ArtifactsJSON string `bun:"artifacts_json" json:"artifactsJson,omitempty"`
	DeliveredAt   *int64 `bun:"delivered_at" json:"deliveredAt,omitempty"`
	AckedAt       *int64 `bun:"acked_at" json:"ackedAt,omitempty"`
	CreatedAt     int64  `bun:"created_at,notnull" json:"createdAt"`
}

type Task struct {
	bun.BaseModel `bun:"table:tasks,alias:t"`
	ID            string `bun:"id,pk" json:"id"`
	TeamID        string `bun:"team_id,notnull" json:"teamId"`
	Subject       string `bun:"subject,notnull" json:"subject"`
	Description   string `bun:"description,notnull" json:"description"`
	Status        string `bun:"status,notnull" json:"status"`
	OwnerURI      string `bun:"owner_uri" json:"ownerUri,omitempty"`
	BlockedByJSON string `bun:"blocked_by_json,notnull" json:"blockedByJson"`
	GateJSON      string `bun:"gate_json" json:"gateJson,omitempty"`
	ResultJSON    string `bun:"result_json" json:"resultJson,omitempty"`
	UpdatedAt     int64  `bun:"updated_at,notnull" json:"updatedAt"`
}

type TranscriptEvent struct {
	bun.BaseModel `bun:"table:transcript_events,alias:te"`
	ID            int64  `bun:"id,pk,autoincrement" json:"id"`
	SessionURI    string `bun:"session_uri,notnull" json:"sessionUri"`
	TurnID        string `bun:"turn_id" json:"turnId,omitempty"`
	Seq           int    `bun:"seq,notnull" json:"seq"`
	Role          string `bun:"role,notnull" json:"role"`
	Kind          string `bun:"kind,notnull" json:"kind"`
	ToolName      string `bun:"tool_name" json:"toolName,omitempty"`
	FilesTouched  string `bun:"files_touched" json:"filesTouched,omitempty"`
	TextSnippet   string `bun:"text_snippet" json:"textSnippet,omitempty"`
	RawFile       string `bun:"raw_file,notnull" json:"rawFile"`
	RawOffset     int64  `bun:"raw_offset,notnull" json:"rawOffset"`
	RawLen        int64  `bun:"raw_len,notnull" json:"rawLen"`
	CreatedAt     int64  `bun:"created_at,notnull" json:"createdAt"`
}

// Open initializes state.db lazily (creating parent dir 0700), configures WAL mode, and runs Goose v3 migrations.
func Open(ctx context.Context, dbPath string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("create lap home dir: %w", err)
	}
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)", dbPath)
	sqldb, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	sqldb.SetMaxOpenConns(1)

	migFS, err := fs.Sub(spec.MigrationsFS, "v0.1/migrations")
	if err != nil {
		_ = sqldb.Close()
		return nil, fmt.Errorf("load embedded migrations: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, sqldb, migFS)
	if err != nil {
		_ = sqldb.Close()
		return nil, fmt.Errorf("init goose provider: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		_ = sqldb.Close()
		return nil, fmt.Errorf("apply migrations: %w", err)
	}

	bunDB := bun.NewDB(sqldb, sqlitedialect.New())
	return &Store{sqldb: sqldb, db: bunDB}, nil
}

func (s *Store) Close() error {
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

func (s *Store) UpsertSession(ctx context.Context, sess *Session) error {
	if sess.UpdatedAt == 0 {
		sess.UpdatedAt = time.Now().UnixMilli()
	}
	if sess.CapabilitiesJSON == "" {
		sess.CapabilitiesJSON = "{}"
	}
	_, err := s.db.NewInsert().
		Model(sess).
		On("CONFLICT (session_uri) DO UPDATE").
		Set("driver = EXCLUDED.driver").
		Set("path = EXCLUDED.path").
		Set("ownership = EXCLUDED.ownership").
		Set("cwd = EXCLUDED.cwd").
		Set("git_repo = EXCLUDED.git_repo").
		Set("git_branch = EXCLUDED.git_branch").
		Set("pid = EXCLUDED.pid").
		Set("proc_start_ms = EXCLUDED.proc_start_ms").
		Set("socket_path = EXCLUDED.socket_path").
		Set("substrate_ref = EXCLUDED.substrate_ref").
		Set("status = EXCLUDED.status").
		Set("blocked_kind = EXCLUDED.blocked_kind").
		Set("capabilities_json = EXCLUDED.capabilities_json").
		Set("updated_at = EXCLUDED.updated_at").
		Exec(ctx)
	return err
}

// ListSessions returns sessions after performing Tier 1 lazy PID/socket liveness verification.
func (s *Store) ListSessions(ctx context.Context, includeArchived bool) ([]Session, error) {
	var all []Session
	q := s.db.NewSelect().Model(&all).Order("updated_at DESC")
	if err := q.Scan(ctx); err != nil {
		return nil, err
	}

	var out []Session
	for i := range all {
		sess := &all[i]
		if isActiveStatus(sess.Status) && !isPeerAlive(sess) {
			sess.Status = "crashed"
			sess.UpdatedAt = time.Now().UnixMilli()
			if sess.SocketPath != "" {
				_ = os.Remove(sess.SocketPath)
			}
			_ = s.markSessionCrashed(ctx, sess.SessionURI, sess.UpdatedAt)
		}
		if includeArchived || isActiveStatus(sess.Status) {
			out = append(out, *sess)
		}
	}
	if out == nil {
		out = []Session{}
	}
	return out, nil
}

func (s *Store) markSessionCrashed(ctx context.Context, uri string, now int64) error {
	return s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if _, err := tx.NewUpdate().Model((*Session)(nil)).
			Set("status = ?", "crashed").
			Set("updated_at = ?", now).
			Where("session_uri = ?", uri).
			Exec(ctx); err != nil {
			return err
		}
		_, err := tx.NewUpdate().Model((*Task)(nil)).
			Set("status = ?", "pending").
			Set("owner_uri = ''").
			Set("updated_at = ?", now).
			Where("owner_uri = ? AND status IN ('claimed', 'in_progress')", uri).
			Exec(ctx)
		return err
	})
}

func isActiveStatus(st string) bool {
	return st == "starting" || st == "idle" || st == "running" || st == "blocked"
}

func isPeerAlive(sess *Session) bool {
	if sess.SocketPath != "" {
		conn, err := net.DialTimeout("unix", sess.SocketPath, 150*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return true
		}
		return false
	}
	if sess.PID > 0 {
		proc, err := os.FindProcess(sess.PID)
		if err != nil {
			return false
		}
		err = proc.Signal(syscall.Signal(0))
		return err == nil || errors.Is(err, syscall.EPERM)
	}
	return true
}

func (s *Store) SendMessage(ctx context.Context, msg *Message) error {
	if msg.CreatedAt == 0 {
		msg.CreatedAt = time.Now().UnixMilli()
	}
	_, err := s.db.NewInsert().Model(msg).Exec(ctx)
	return err
}

func (s *Store) InboxMessages(ctx context.Context, recipient string, limit int) ([]Message, error) {
	if limit <= 0 {
		limit = 50
	}
	var msgs []Message
	err := s.db.NewSelect().
		Model(&msgs).
		Where("to_uri = ? AND acked_at IS NULL", recipient).
		Order("created_at ASC").
		Limit(int64(limit)).
		Scan(ctx)
	if msgs == nil {
		msgs = []Message{}
	}
	return msgs, err
}

func (s *Store) CreateTask(ctx context.Context, task *Task) error {
	if task.Status == "" {
		task.Status = "pending"
	}
	if task.BlockedByJSON == "" {
		task.BlockedByJSON = "[]"
	}
	if task.UpdatedAt == 0 {
		task.UpdatedAt = time.Now().UnixMilli()
	}
	_, err := s.db.NewInsert().Model(task).Exec(ctx)
	return err
}

// ClaimTask atomically claims a pending task only if all blockedBy dependencies are completed.
func (s *Store) ClaimTask(ctx context.Context, taskID, ownerURI string) (bool, error) {
	var claimed bool
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var task Task
		if err := tx.NewSelect().Model(&task).Where("id = ?", taskID).Scan(ctx); err != nil {
			return err
		}
		if task.Status != "pending" {
			return nil
		}
		var deps []string
		if task.BlockedByJSON != "" && task.BlockedByJSON != "[]" {
			if err := json.Unmarshal([]byte(task.BlockedByJSON), &deps); err != nil {
				return fmt.Errorf("parse blocked_by_json: %w", err)
			}
		}
		if len(deps) > 0 {
			incomplete, err := tx.NewSelect().
				Model((*Task)(nil)).
				Where("id IN (?) AND status != 'completed'", bun.In(deps)).
				Count(ctx)
			if err != nil {
				return err
			}
			if incomplete > 0 {
				return nil
			}
		}
		res, err := tx.NewUpdate().
			Model((*Task)(nil)).
			Set("status = ?", "claimed").
			Set("owner_uri = ?", ownerURI).
			Set("updated_at = ?", time.Now().UnixMilli()).
			Where("id = ? AND status = 'pending'", taskID).
			Exec(ctx)
		if err != nil {
			return err
		}
		n, _ := res.RowsAffected()
		claimed = n == 1
		return nil
	})
	return claimed, err
}

func (s *Store) InsertTranscriptEvent(ctx context.Context, ev *TranscriptEvent) error {
	if len(ev.TextSnippet) > 4096 {
		ev.TextSnippet = ev.TextSnippet[:4096]
	}
	if ev.CreatedAt == 0 {
		ev.CreatedAt = time.Now().UnixMilli()
	}
	_, err := s.db.NewInsert().Model(ev).Exec(ctx)
	return err
}

func (s *Store) SearchTranscripts(ctx context.Context, query string, limit int) ([]TranscriptEvent, error) {
	if limit <= 0 {
		limit = 20
	}
	var hits []TranscriptEvent
	err := s.db.NewRaw(`
		SELECT te.*
		FROM transcript_events te
		JOIN transcript_fts fts ON fts.rowid = te.id
		WHERE transcript_fts MATCH ?
		ORDER BY bm25(transcript_fts), te.created_at DESC
		LIMIT ?
	`, query, limit).Scan(ctx, &hits)
	if hits == nil {
		hits = []TranscriptEvent{}
	}
	return hits, err
}
