package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/sqlitedialect"
	_ "modernc.org/sqlite"
)

// Store wraps a Bun ORM DB backed by pure-Go SQLite (WAL + FTS5) and Goose v3 migrations.
type Store struct {
	dbPath                     string
	sqldb                      *sql.DB
	db                         *bun.DB
	normalizedTranscripts      bool
	deferredCompressionUpgrade bool
	deferredUpgradeReason      string
	legacyLeaseMu              sync.Mutex
	legacyLeaseRelease         func()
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
	SteeredTurnID string `bun:"steered_turn_id" json:"steeredTurnId,omitempty"`
	CodexQueued   bool   `bun:"codex_queued" json:"codexQueued,omitempty"`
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

type TranscriptSource struct {
	bun.BaseModel `bun:"table:transcript_sources,alias:ts"`
	SourceID      string `bun:"source_id,pk" json:"sourceId"`
	Driver        string `bun:"driver,notnull" json:"driver"`
	SessionURI    string `bun:"session_uri,notnull" json:"sessionUri"`
	SourceKind    string `bun:"source_kind,notnull" json:"sourceKind"`
	Locator       string `bun:"locator,notnull" json:"locator"`
	CursorToken   string `bun:"cursor_token,notnull" json:"cursorToken"`
	MtimeMs       int64  `bun:"mtime_ms,notnull" json:"mtimeMs"`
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

func openSQLiteRW(dbPath string, busyMs int) (*sql.DB, error) {
	if busyMs <= 0 {
		busyMs = 10000
	}
	uriPath := dbPath
	if !isInMemoryDBPath(dbPath) {
		uriPath = EscapeSQLiteURIPath(dbPath)
	}
	dsn := fmt.Sprintf(
		"file:%s?_pragma=auto_vacuum(INCREMENTAL)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=wal_autocheckpoint(1000)&_pragma=journal_size_limit(16777216)&_pragma=busy_timeout(%d)&_pragma=foreign_keys(ON)&_txlock=immediate",
		uriPath, busyMs,
	)
	sqldb, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	sqldb.SetMaxOpenConns(1)
	return sqldb, nil
}

func applyMigrationsNoLock(ctx context.Context, sqldb *sql.DB, dbPath string) error {
	return applyMigrationsUpToNoLock(ctx, sqldb, dbPath, 0)
}

func readExistingGooseVersion(ctx context.Context, sqldb *sql.DB) (int64, error) {
	var hasGoose int
	if err := sqldb.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'goose_db_version'`).Scan(&hasGoose); err != nil {
		return 0, err
	}
	if hasGoose == 0 {
		return 0, nil
	}
	var curVer int64
	if err := sqldb.QueryRowContext(ctx, `SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`).Scan(&curVer); err != nil {
		return 0, err
	}
	return curVer, nil
}

func applyMigrationsUpToNoLock(ctx context.Context, sqldb *sql.DB, dbPath string, targetVersion int64) error {
	if err := preflightTranscriptCompressionDiskSpace(ctx, sqldb, dbPath, targetVersion); err != nil {
		return err
	}
	provider, err := newGooseProvider(sqldb)
	if err != nil {
		return err
	}
	if targetVersion > 0 {
		if _, err := provider.UpTo(ctx, targetVersion); err != nil {
			return fmt.Errorf("apply migrations up to %d: %w", targetVersion, err)
		}
		return nil
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("apply migrations: %w", err)
	}
	return nil
}

// Open initializes state.db lazily (creating parent dir 0700), configures WAL mode, and runs Goose v3 migrations.
// When opening an existing pre-compression database (schema v1..v8) while an active legacy MCP
// broker is serving the same state.db, Open defers the breaking transcript compression migration
// (capping at schema v8) so the running legacy broker is not broken; subsequent opens once the
// legacy broker exits automatically complete the upgrade to schema v9.
func Open(ctx context.Context, dbPath string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("create lap home dir: %w", err)
	}
	sqldb, err := openSQLiteRW(dbPath, 10000)
	if err != nil {
		return nil, err
	}

	var deferredUpgrade bool
	var deferredReason string
	var sharedLeaseRelease func()
	migErr := withMigrationLock(ctx, dbPath, func() error {
		if err := configureFreshAutoVacuum(ctx, sqldb); err != nil {
			return err
		}
		curVer, verErr := readExistingGooseVersion(ctx, sqldb)
		if verErr != nil {
			return verErr
		}
		// If an existing pre-compression DB is actively served (or being started) by a legacy
		// MCP broker, or another open Store holds a shared legacy v8 lease, defer schema v9
		// and hold a shared legacy lease until Close() so no concurrent Open upgrades out from
		// under this v8 connection.
		if curVer > 0 && curVer < transcriptCompressionMigrationVersion {
			if legacyBroker := probeActiveLegacyMCPBroker(ctx, dbPath); legacyBroker != nil {
				deferredUpgrade = true
				deferredReason = fmt.Sprintf("active legacy MCP broker detected (%s); deferred schema v9 upgrade to avoid disrupting running broker", legacyBroker.describe())
			} else {
				exclRelease, acquired := tryAcquireLegacyLeaseExclusive(dbPath)
				if acquired {
					defer exclRelease()
					return applyMigrationsNoLock(ctx, sqldb, dbPath)
				}
				deferredUpgrade = true
				deferredReason = fmt.Sprintf("active legacy v8 store connection holds shared lease on %s; deferred schema v9 upgrade until legacy connections close", dbPath)
			}
			if err := applyMigrationsUpToNoLock(ctx, sqldb, dbPath, LegacyWritableReaderSchemaVersion); err != nil {
				return err
			}
			rel, ok := acquireLegacyLeaseShared(dbPath)
			if !ok {
				return fmt.Errorf("acquire shared legacy lease on %s", dbPath)
			}
			sharedLeaseRelease = rel
			return nil
		}
		return applyMigrationsNoLock(ctx, sqldb, dbPath)
	})
	if migErr != nil {
		if sharedLeaseRelease != nil {
			sharedLeaseRelease()
		}
		_ = sqldb.Close()
		return nil, migErr
	}

	norm, err := detectNormalizedTranscriptSchema(ctx, sqldb)
	if err != nil {
		if sharedLeaseRelease != nil {
			sharedLeaseRelease()
		}
		_ = sqldb.Close()
		return nil, fmt.Errorf("detect transcript schema: %w", err)
	}

	bunDB := bun.NewDB(sqldb, sqlitedialect.New())
	return &Store{
		dbPath:                     dbPath,
		sqldb:                      sqldb,
		db:                         bunDB,
		normalizedTranscripts:      norm,
		deferredCompressionUpgrade: deferredUpgrade,
		deferredUpgradeReason:      deferredReason,
		legacyLeaseRelease:         sharedLeaseRelease,
	}, nil
}

// DeferredCompressionUpgrade reports whether Open deferred the schema v9 transcript
// compression migration because an active legacy MCP broker was serving this database.
func (s *Store) DeferredCompressionUpgrade() (bool, string) {
	if s == nil {
		return false, ""
	}
	return s.deferredCompressionUpgrade, s.deferredUpgradeReason
}

// DBPath returns the filesystem path of the SQLite state database.
func (s *Store) DBPath() string {
	if s == nil {
		return ""
	}
	return s.dbPath
}

// NotifySignalPath returns the dedicated 1-byte sideband signal file path (`state.db-notify`)
// used by OS file watchers (fsnotify) so watchers never open/close fds on state.db or LAP_HOME.
func (s *Store) NotifySignalPath() string {
	if s == nil || strings.TrimSpace(s.dbPath) == "" {
		return ""
	}
	return s.dbPath + "-notify"
}

// EnsureNotifySignalFile ensures the dedicated 1-byte `state.db-notify` signal file exists on disk.
func (s *Store) EnsureNotifySignalFile() (string, error) {
	p := s.NotifySignalPath()
	if p == "" {
		return "", nil
	}
	if _, err := os.Stat(p); err == nil {
		return p, nil
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	_, _ = f.WriteAt([]byte{'0'}, 0)
	_ = f.Close()
	return p, nil
}

// NotifyStoreChanged writes 1 byte in-place to `state.db-notify` (preserving inode & 1-byte size)
// to wake any cross-process fsnotify watchers in <1ms without touching state.db or state.db-shm.
func (s *Store) NotifyStoreChanged() {
	p := s.NotifySignalPath()
	if p == "" {
		return
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	_, _ = f.WriteAt([]byte{'1'}, 0)
	_ = f.Close()
}

// HasSessions reports whether at least one session row exists in state.db (<0.2ms).
func (s *Store) HasSessions(ctx context.Context) bool {
	if s == nil || s.sqldb == nil {
		return false
	}
	var one int
	return s.sqldb.QueryRowContext(ctx, "SELECT 1 FROM sessions LIMIT 1").Scan(&one) == nil
}

// HasTranscriptEvents reports whether at least one indexed transcript event exists in state.db (<0.2ms).
func (s *Store) HasTranscriptEvents(ctx context.Context) bool {
	if s == nil || s.sqldb == nil {
		return false
	}
	var one int
	return s.sqldb.QueryRowContext(ctx, "SELECT 1 FROM transcript_events LIMIT 1").Scan(&one) == nil
}

func (s *Store) releaseLegacyLease() {
	if s == nil {
		return
	}
	s.legacyLeaseMu.Lock()
	rel := s.legacyLeaseRelease
	s.legacyLeaseRelease = nil
	s.legacyLeaseMu.Unlock()
	if rel != nil {
		rel()
	}
}

func (s *Store) Close() error {
	var err error
	if s.db != nil {
		err = s.db.Close()
	}
	s.releaseLegacyLease()
	return err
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
	if err == nil {
		s.NotifyStoreChanged()
	}
	return err
}

// UpsertSessionsBatch upserts many observed/attached sessions in a single SQLite transaction.
// It preserves existing hosted/managed ownership, status, pid, and socket_path when the incoming row is observed,
// and merges capabilities_json keys via SQLite json_patch so multi-source syncs do not clobber metadata such as
// transcriptPath or hookAttached.
func (s *Store) UpsertSessionsBatch(ctx context.Context, sessions []*Session) error {
	return s.upsertSessionsBatch(ctx, sessions, false)
}

// UpsertSessionsBatchPassive upserts passively discovered historical metadata (e.g. JSONL headers,
// desktop metadata JSONs, or brain directory fallbacks) without demoting existing attached/managed
// live ownership or status, while still enriching cwd, git metadata, and missing capabilities_json keys.
func (s *Store) UpsertSessionsBatchPassive(ctx context.Context, sessions []*Session) error {
	return s.upsertSessionsBatch(ctx, sessions, true)
}

func mergeCapsJSON(baseJSON, overlayJSON string) string {
	baseEmpty := baseJSON == "" || baseJSON == "{}"
	overlayEmpty := overlayJSON == "" || overlayJSON == "{}"
	if baseEmpty {
		if overlayEmpty {
			return "{}"
		}
		return overlayJSON
	}
	if overlayEmpty {
		return baseJSON
	}
	var baseMap, overlayMap map[string]any
	if json.Unmarshal([]byte(baseJSON), &baseMap) != nil || baseMap == nil {
		return overlayJSON
	}
	if json.Unmarshal([]byte(overlayJSON), &overlayMap) != nil || overlayMap == nil {
		return baseJSON
	}
	for k, v := range overlayMap {
		baseMap[k] = v
	}
	b, err := json.Marshal(baseMap)
	if err != nil {
		return overlayJSON
	}
	return string(b)
}

func (s *Store) upsertSessionsBatch(ctx context.Context, sessions []*Session, preserveAttached bool) error {
	if len(sessions) == 0 {
		return nil
	}
	now := time.Now().UnixMilli()
	// Deduplicate by session_uri within the batch, keeping the most recent / richest entry.
	dedup := make(map[string]*Session, len(sessions))
	order := make([]string, 0, len(sessions))
	for _, sess := range sessions {
		if sess == nil || sess.SessionURI == "" {
			continue
		}
		if sess.UpdatedAt == 0 {
			sess.UpdatedAt = now
		}
		if sess.CapabilitiesJSON == "" {
			sess.CapabilitiesJSON = "{}"
		}
		if sess.Ownership == "" {
			sess.Ownership = "observed"
		}
		if sess.Status == "" {
			sess.Status = "stopped"
		}
		if prev, ok := dedup[sess.SessionURI]; ok {
			if sess.UpdatedAt >= prev.UpdatedAt || (prev.Ownership == "observed" && sess.Ownership != "observed") {
				if sess.Cwd == "" {
					sess.Cwd = prev.Cwd
				}
				if sess.GitBranch == "" {
					sess.GitBranch = prev.GitBranch
				}
				if sess.GitRepo == "" {
					sess.GitRepo = prev.GitRepo
				}
				if sess.Path == "" {
					sess.Path = prev.Path
				}
				sess.CapabilitiesJSON = mergeCapsJSON(prev.CapabilitiesJSON, sess.CapabilitiesJSON)
				dedup[sess.SessionURI] = sess
			} else {
				prev.CapabilitiesJSON = mergeCapsJSON(sess.CapabilitiesJSON, prev.CapabilitiesJSON)
			}
			continue
		}
		dedup[sess.SessionURI] = sess
		order = append(order, sess.SessionURI)
	}
	if len(order) == 0 {
		return nil
	}

	protectedOwners := `('hosted','managed')`
	if preserveAttached {
		protectedOwners = `('hosted','managed','attached')`
	}
	conflictClause := fmt.Sprintf(` ON CONFLICT(session_uri) DO UPDATE SET
				driver = CASE WHEN excluded.driver != '' THEN excluded.driver ELSE sessions.driver END,
				path = CASE WHEN excluded.path != '' THEN excluded.path ELSE sessions.path END,
				ownership = CASE WHEN (sessions.ownership IN %s OR sessions.socket_path != '') AND excluded.ownership = 'observed' THEN sessions.ownership ELSE excluded.ownership END,
				cwd = CASE WHEN excluded.cwd != '' THEN excluded.cwd ELSE sessions.cwd END,
				git_repo = CASE WHEN excluded.git_repo != '' THEN excluded.git_repo ELSE sessions.git_repo END,
				git_branch = CASE WHEN excluded.git_branch != '' THEN excluded.git_branch ELSE sessions.git_branch END,
				pid = CASE WHEN (sessions.ownership IN %s OR sessions.socket_path != '') AND excluded.ownership = 'observed' THEN sessions.pid WHEN excluded.pid > 0 THEN excluded.pid ELSE sessions.pid END,
				socket_path = CASE WHEN (sessions.ownership IN %s OR sessions.socket_path != '') AND excluded.ownership = 'observed' THEN sessions.socket_path WHEN excluded.socket_path != '' THEN excluded.socket_path ELSE sessions.socket_path END,
				capabilities_json = CASE
					WHEN (sessions.ownership IN ('hosted','managed') OR sessions.socket_path != '') AND excluded.ownership = 'observed' AND sessions.capabilities_json != '{}' THEN sessions.capabilities_json
					WHEN sessions.ownership = 'attached' AND excluded.ownership = 'observed' AND %t AND sessions.capabilities_json != '{}' AND excluded.capabilities_json != '{}' AND json_valid(sessions.capabilities_json) AND json_valid(excluded.capabilities_json) THEN json_patch(excluded.capabilities_json, sessions.capabilities_json)
					WHEN excluded.capabilities_json != '{}' AND sessions.capabilities_json != '{}' AND json_valid(sessions.capabilities_json) AND json_valid(excluded.capabilities_json) THEN json_patch(sessions.capabilities_json, excluded.capabilities_json)
					WHEN excluded.capabilities_json != '{}' THEN excluded.capabilities_json
					ELSE sessions.capabilities_json
				END,
				status = CASE WHEN (sessions.ownership IN %s OR sessions.socket_path != '') AND excluded.ownership = 'observed' THEN sessions.status ELSE excluded.status END,
				updated_at = MAX(sessions.updated_at, excluded.updated_at)
			WHERE (
				(excluded.driver != '' AND sessions.driver IS NOT excluded.driver) OR
				(excluded.path != '' AND sessions.path IS NOT excluded.path) OR
				(NOT ((sessions.ownership IN %s OR sessions.socket_path != '') AND excluded.ownership = 'observed') AND (
					sessions.ownership IS NOT excluded.ownership OR
					sessions.status IS NOT excluded.status OR
					(excluded.pid > 0 AND sessions.pid IS NOT excluded.pid) OR
					(excluded.socket_path != '' AND sessions.socket_path IS NOT excluded.socket_path)
				)) OR
				(excluded.cwd != '' AND sessions.cwd IS NOT excluded.cwd) OR
				(excluded.git_repo != '' AND sessions.git_repo IS NOT excluded.git_repo) OR
				(excluded.git_branch != '' AND sessions.git_branch IS NOT excluded.git_branch) OR
				(excluded.updated_at > sessions.updated_at) OR
				(excluded.capabilities_json != '{}' AND NOT ((sessions.ownership IN ('hosted','managed') OR sessions.socket_path != '') AND excluded.ownership = 'observed' AND sessions.capabilities_json != '{}') AND sessions.capabilities_json IS NOT (CASE
					WHEN sessions.ownership = 'attached' AND excluded.ownership = 'observed' AND %t AND sessions.capabilities_json != '{}' AND json_valid(sessions.capabilities_json) AND json_valid(excluded.capabilities_json) THEN json_patch(excluded.capabilities_json, sessions.capabilities_json)
					WHEN sessions.capabilities_json != '{}' AND json_valid(sessions.capabilities_json) AND json_valid(excluded.capabilities_json) THEN json_patch(sessions.capabilities_json, excluded.capabilities_json)
					ELSE excluded.capabilities_json
				END))
			)`,
		protectedOwners, protectedOwners, protectedOwners, preserveAttached, protectedOwners, protectedOwners, preserveAttached)

	const chunkSize = 80 // 80 * 12 = 960 bind vars (< 999 SQLite limit)
	var totalAffected int64
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		for i := 0; i < len(order); i += chunkSize {
			end := i + chunkSize
			if end > len(order) {
				end = len(order)
			}
			chunk := order[i:end]
			var b strings.Builder
			b.WriteString(`INSERT INTO sessions (session_uri, driver, path, ownership, cwd, git_repo, git_branch, pid, socket_path, capabilities_json, status, updated_at) VALUES `)
			args := make([]any, 0, len(chunk)*12)
			for idx, uri := range chunk {
				sess := dedup[uri]
				if idx > 0 {
					b.WriteString(",")
				}
				b.WriteString("(?,?,?,?,?,?,?,?,?,?,?,?)")
				args = append(args,
					sess.SessionURI,
					sess.Driver,
					sess.Path,
					sess.Ownership,
					sess.Cwd,
					sess.GitRepo,
					sess.GitBranch,
					sess.PID,
					sess.SocketPath,
					sess.CapabilitiesJSON,
					sess.Status,
					sess.UpdatedAt,
				)
			}
			b.WriteString(conflictClause)
			res, err := tx.ExecContext(ctx, b.String(), args...)
			if err != nil {
				return err
			}
			if n, rErr := res.RowsAffected(); rErr == nil {
				totalAffected += n
			}
		}
		return nil
	})
	if err == nil && totalAffected > 0 {
		s.NotifyStoreChanged()
	}
	return err
}

// SessionFilter controls session listing pagination and filtering.
type SessionFilter struct {
	IncludeAll       bool
	IncludeSubagents bool
	PinActiveFirst   bool
	Driver           string
	CwdSubstring     string
	UpdatedAfterMs   int64
	Offset           int
	Limit            int
}

// ListSessionsFiltered returns matching sessions plus total count and per-driver counts.
// Tier 1 lazy PID/socket liveness verification is only executed on active rows.
func (s *Store) ListSessionsFiltered(ctx context.Context, f SessionFilter) ([]Session, int, map[string]int, error) {
	// 1. Lazy liveness verification strictly on active sessions.
	var active []Session
	if err := s.db.NewSelect().Model(&active).
		Where("status IN ('starting', 'idle', 'running', 'blocked')").
		Scan(ctx); err != nil {
		return nil, 0, nil, err
	}
	for i := range active {
		sess := &active[i]
		if !isPeerAlive(sess) {
			now := time.Now().UnixMilli()
			if sess.SocketPath != "" {
				_ = os.Remove(sess.SocketPath)
			}
			_ = s.markSessionCrashed(ctx, sess.SessionURI, now)
		}
	}

	// 1.5 Collect nativeSessionUri values already coalesced under a managed/hosted session so
	// duplicate observed shadow rows are never listed alongside their canonical managed owner.
	var boundNativeURIs []string
	var managedBound []Session
	if err := s.db.NewSelect().Model(&managedBound).
		Column("session_uri", "capabilities_json").
		Where("ownership IN ('managed', 'hosted')").
		Where(`capabilities_json LIKE '%"nativeSessionUri"%'`).
		Scan(ctx); err == nil && len(managedBound) > 0 {
		seen := make(map[string]struct{}, len(managedBound))
		for _, ms := range managedBound {
			var caps map[string]any
			if json.Unmarshal([]byte(ms.CapabilitiesJSON), &caps) == nil {
				if nu := capString(caps, "nativeSessionUri"); nu != "" && nu != ms.SessionURI {
					if _, dup := seen[nu]; !dup {
						seen[nu] = struct{}{}
						boundNativeURIs = append(boundNativeURIs, nu)
					}
				}
			}
		}
	}

	// 2. Build filtered query.
	applyWhere := func(q *bun.SelectQuery) *bun.SelectQuery {
		if !f.IncludeAll {
			q = q.Where("status IN ('starting', 'idle', 'running', 'blocked')")
		} else if !f.IncludeSubagents {
			q = q.Where("(status IN ('starting', 'idle', 'running', 'blocked') OR capabilities_json NOT LIKE '%\"isSubagent\":true%')")
		}
		if len(boundNativeURIs) > 0 {
			q = q.Where("(ownership IN ('managed', 'hosted') OR session_uri NOT IN (?))", bun.In(boundNativeURIs))
		}
		if d := strings.TrimSpace(f.Driver); d != "" {
			q = q.Where("driver = ?", d)
		}
		if c := strings.TrimSpace(f.CwdSubstring); c != "" {
			q = q.Where("cwd LIKE ?", "%"+c+"%")
		}
		if f.UpdatedAfterMs > 0 {
			q = q.Where("updated_at >= ?", f.UpdatedAfterMs)
		}
		return q
	}

	// 3. Per-driver counts and total count.
	type driverCount struct {
		Driver string `bun:"driver"`
		Cnt    int    `bun:"cnt"`
	}
	var dcRows []driverCount
	cq := applyWhere(s.db.NewSelect().Model((*Session)(nil)).Column("driver").ColumnExpr("COUNT(*) AS cnt").Group("driver"))
	if err := cq.Scan(ctx, &dcRows); err != nil {
		return nil, 0, nil, err
	}
	byDriver := make(map[string]int, len(dcRows))
	total := 0
	for _, r := range dcRows {
		byDriver[r.Driver] = r.Cnt
		total += r.Cnt
	}

	// 4. Fetch ordered page.
	var out []Session
	q := applyWhere(s.db.NewSelect().Model(&out))
	if f.PinActiveFirst {
		q = q.OrderExpr("CASE WHEN status IN ('running', 'starting') THEN 0 ELSE 1 END ASC, updated_at DESC")
	} else {
		q = q.Order("updated_at DESC")
	}
	if f.Limit > 0 {
		q = q.Limit(int64(f.Limit))
	}
	if f.Offset > 0 {
		q = q.Offset(int64(f.Offset))
	}
	if err := q.Scan(ctx); err != nil {
		return nil, 0, nil, err
	}
	if out == nil {
		out = []Session{}
	}
	return out, total, byDriver, nil
}

// ListSessions returns sessions after performing Tier 1 lazy PID/socket liveness verification.
func (s *Store) ListSessions(ctx context.Context, includeArchived bool) ([]Session, error) {
	out, _, _, err := s.ListSessionsFiltered(ctx, SessionFilter{
		IncludeAll:       includeArchived,
		IncludeSubagents: true,
		Limit:            0,
	})
	return out, err
}

// ListSessionsByDrivers returns sessions matching any of the given drivers without
// running full-table active liveness sweeps or scanning unrelated drivers.
func (s *Store) ListSessionsByDrivers(ctx context.Context, drivers ...string) ([]Session, error) {
	if len(drivers) == 0 {
		return []Session{}, nil
	}
	var out []Session
	err := s.db.NewSelect().
		Model(&out).
		Where("driver IN (?)", bun.In(drivers)).
		Scan(ctx)
	if out == nil {
		out = []Session{}
	}
	return out, err
}

func (s *Store) markSessionCrashed(ctx context.Context, uri string, now int64) error {
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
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
	if err == nil {
		s.NotifyStoreChanged()
	}
	return err
}

func isActiveStatus(st string) bool {
	return st == "starting" || st == "idle" || st == "running" || st == "blocked"
}

// IsPIDAlive reports whether a local OS process with the given PID is alive.
func IsPIDAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	return isProcessAlive(pid)
}

// isPeerAlive reports whether a session's host is still running. When the host PID is alive, a probe
// connect that only runs out of time is not evidence of exit: an overloaded prober can miss the 150 ms
// budget, and on Linux a full listen backlog also reports a timeout. Treating that as a crash would
// unlink a live host's socket and orphan it. A refused, missing or non-socket path still means nothing
// listens there, which also catches a reused PID.
func isPeerAlive(sess *Session) bool {
	if sess.PID > 0 && !isProcessAlive(sess.PID) {
		return false
	}
	if sess.SocketPath == "" {
		return true
	}
	conn, err := net.DialTimeout("unix", sess.SocketPath, 150*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		return true
	}
	return sess.PID > 0 && ProbeTimedOut(err, false)
}

// ProbeTimedOut reports whether a socket liveness probe failed only for lack of time rather than by
// finding nothing listening. deadlinePassed says the probe's own deadline expired, which also covers
// a connection the probe closed at that deadline.
func ProbeTimedOut(err error, deadlinePassed bool) bool {
	if err == nil || errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ENOTSOCK) {
		return false
	}
	var ne net.Error
	return deadlinePassed || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &ne) && ne.Timeout()
}

func (s *Store) SendMessage(ctx context.Context, msg *Message) error {
	if msg.CreatedAt == 0 {
		msg.CreatedAt = time.Now().UnixMilli()
	}
	_, err := s.db.NewInsert().Model(msg).Exec(ctx)
	if err == nil {
		s.NotifyStoreChanged()
	}
	return err
}

// SendMessageIdempotent inserts a mailbox message idempotently on primary key id.
// Returns inserted=true if a new row was created, or inserted=false if a row with the same id already exists.
func (s *Store) SendMessageIdempotent(ctx context.Context, m *Message) (inserted bool, err error) {
	if m.CreatedAt == 0 {
		m.CreatedAt = time.Now().UnixMilli()
	}
	res, err := s.db.NewInsert().Model(m).On("CONFLICT (id) DO NOTHING").Exec(ctx)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		s.NotifyStoreChanged()
	}
	return n > 0, nil
}

func (s *Store) InboxMessages(ctx context.Context, recipient string, limit int) ([]Message, error) {
	return s.ListMessages(ctx, recipient, false, "", limit)
}

// UndeliveredInboxMessages fetches mailbox messages for recipient that have neither been
// transport-delivered (delivered_at IS NULL) nor acknowledged (acked_at IS NULL).
func (s *Store) UndeliveredInboxMessages(ctx context.Context, recipient string, limit int) ([]Message, error) {
	if limit <= 0 {
		limit = 50
	}
	recipient = strings.TrimSpace(recipient)
	if recipient != "" && !strings.HasPrefix(recipient, "lap://") {
		if sess, err := s.GetSession(ctx, recipient); err == nil && sess != nil {
			recipient = sess.SessionURI
		}
	}
	var msgs []Message
	q := s.db.NewSelect().Model(&msgs).
		Where("delivered_at IS NULL AND acked_at IS NULL")
	if recipient != "" {
		q = q.Where("to_uri = ?", recipient)
	}
	err := q.Order("created_at ASC").Limit(int64(limit)).Scan(ctx)
	if msgs == nil {
		msgs = []Message{}
	}
	return msgs, err
}

// MarkMessagesDelivered sets delivered_at on the given message IDs without touching acked_at,
// transitioning them from queued_unread to delivered_unacked (recipientRead remains false).
func (s *Store) MarkMessagesDelivered(ctx context.Context, ids []string, deliveredAtMs int64) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	if deliveredAtMs <= 0 {
		deliveredAtMs = time.Now().UnixMilli()
	}
	res, err := s.db.NewUpdate().
		Model((*Message)(nil)).
		Set("delivered_at = ?", deliveredAtMs).
		Where("id IN (?) AND delivered_at IS NULL", bun.In(ids)).
		Exec(ctx)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// ListMessages fetches mailbox messages for a recipient (resolving shorthand IDs when possible),
// optionally including acknowledged messages or filtering to a single messageId.
func (s *Store) ListMessages(ctx context.Context, recipient string, includeAcked bool, messageID string, limit int) ([]Message, error) {
	if limit <= 0 {
		limit = 50
	}
	recipient = strings.TrimSpace(recipient)
	if recipient != "" && !strings.HasPrefix(recipient, "lap://") {
		if sess, err := s.GetSession(ctx, recipient); err == nil && sess != nil {
			recipient = sess.SessionURI
		}
	}
	var msgs []Message
	q := s.db.NewSelect().Model(&msgs)
	if recipient != "" {
		q = q.Where("to_uri = ?", recipient)
	}
	if !includeAcked && strings.TrimSpace(messageID) == "" {
		q = q.Where("acked_at IS NULL")
	}
	if id := strings.TrimSpace(messageID); id != "" {
		q = q.Where("id = ?", id)
	}
	err := q.Order("created_at ASC").Limit(int64(limit)).Scan(ctx)
	if msgs == nil {
		msgs = []Message{}
	}
	return msgs, err
}

// UnreadInboxCounts returns a map of to_uri -> unacknowledged message count.
func (s *Store) UnreadInboxCounts(ctx context.Context) (map[string]int, error) {
	type row struct {
		ToURI string `bun:"to_uri"`
		Cnt   int    `bun:"cnt"`
	}
	var rows []row
	err := s.db.NewSelect().
		Model((*Message)(nil)).
		Column("to_uri").
		ColumnExpr("COUNT(*) AS cnt").
		Where("acked_at IS NULL AND to_uri != ''").
		Group("to_uri").
		Scan(ctx, &rows)
	if err != nil {
		return nil, err
	}
	out := make(map[string]int, len(rows))
	for _, r := range rows {
		out[r.ToURI] = r.Cnt
	}
	return out, nil
}

// ListAllUnreadMessages returns the most recent unacknowledged mailbox messages across all sessions.
func (s *Store) ListAllUnreadMessages(ctx context.Context, limit int) ([]Message, error) {
	if limit <= 0 {
		limit = 50
	}
	var msgs []Message
	err := s.db.NewSelect().
		Model(&msgs).
		Where("acked_at IS NULL").
		Order("created_at DESC").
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
	if !s.normalizedTranscripts {
		if len(ev.TextSnippet) > 4096 {
			ev.TextSnippet = ev.TextSnippet[:4096]
		}
		if ev.CreatedAt == 0 {
			ev.CreatedAt = time.Now().UnixMilli()
		}
		_, err := s.db.NewInsert().Model(ev).Exec(ctx)
		return err
	}
	return s.InsertTranscriptEventsBatch(ctx, []*TranscriptEvent{ev})
}

// InsertTranscriptEventsBatch inserts multiple transcript events in a single SQLite transaction.
func (s *Store) InsertTranscriptEventsBatch(ctx context.Context, events []*TranscriptEvent) error {
	if len(events) == 0 {
		return nil
	}
	return s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if s.normalizedTranscripts {
			return insertTranscriptEventsNormalized(ctx, tx, events)
		}
		return insertTranscriptEvents(ctx, tx, events)
	})
}

// CommitTranscriptDelta commits ordered JSONL events and their byte cursor
// together, returning the number of newly inserted events.
func (s *Store) CommitTranscriptDelta(ctx context.Context, previous, next *TranscriptSource, events []*TranscriptEvent) (int, error) {
	err := s.db.RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var current TranscriptSource
		err := tx.NewSelect().Model(&current).Where("source_id = ?", next.SourceID).Scan(ctx)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err != nil && previous != nil {
			return errors.New("transcript source disappeared during indexing")
		}
		if err == nil && (previous == nil || current != *previous) {
			// Concurrent readers can observe different ends of the same
			// append-only file. Keep the not-yet-committed suffix, including
			// every event from the first unseen JSONL record.
			if current.Driver != next.Driver || current.SessionURI != next.SessionURI ||
				current.SourceKind != next.SourceKind || current.Locator != next.Locator {
				return errors.New("transcript source changed during indexing")
			}
			offset, curErr := strconv.ParseInt(current.CursorToken, 10, 64)
			end, endErr := strconv.ParseInt(next.CursorToken, 10, 64)
			if curErr != nil || endErr != nil || offset < 0 || end < 0 {
				return errors.New("invalid concurrent transcript cursor")
			}
			if previous != nil {
				start, err := strconv.ParseInt(previous.CursorToken, 10, 64)
				if err != nil || offset < start || end < start {
					return errors.New("transcript cursor moved backwards during indexing")
				}
			}
			if offset >= end {
				events = nil
				return nil
			}
			for len(events) > 0 && events[0].RawOffset < offset {
				if events[0].RawOffset+events[0].RawLen > offset {
					return errors.New("transcript cursor splits a JSONL record")
				}
				events = events[1:]
			}
		}
		if len(events) > 0 {
			seq, err := maxTranscriptSeqTx(ctx, s.normalizedTranscripts, tx, next.SessionURI)
			if err != nil {
				return err
			}
			for i, ev := range events {
				ev.Seq = seq + i + 1
			}
			if s.normalizedTranscripts {
				if err := insertTranscriptEventsNormalized(ctx, tx, events); err != nil {
					return err
				}
			} else if err := insertTranscriptEvents(ctx, tx, events); err != nil {
				return err
			}
		}
		return upsertTranscriptSource(ctx, tx, next)
	})
	if err != nil {
		return 0, err
	}
	return len(events), nil
}

func insertTranscriptEvents(ctx context.Context, tx bun.Tx, events []*TranscriptEvent) error {
	now := time.Now().UnixMilli()
	for _, ev := range events {
		if len(ev.TextSnippet) > 4096 {
			ev.TextSnippet = ev.TextSnippet[:4096]
		}
		if ev.CreatedAt == 0 {
			ev.CreatedAt = now
		}
	}

	const chunkSize = 50
	for i := 0; i < len(events); i += chunkSize {
		chunk := events[i:min(i+chunkSize, len(events))]
		if _, err := tx.NewInsert().Model(&chunk).Exec(ctx); err != nil {
			return err
		}
	}
	return nil
}

// SearchOpts configures cross-harness FTS5 search with filtering and per-session deduplication.
type SearchOpts struct {
	Query             string
	Driver            string
	Drivers           []string
	CwdSubstring      string
	SessionURI        string
	UpdatedAfterMs    int64
	Limit             int
	MaxHitsPerSession int // default 3; ignored when SessionURI is set
}

// SearchHit enriches a matched TranscriptEvent with session metadata (driver, title, cwd).
type SearchHit struct {
	TranscriptEvent
	Driver     string `json:"driver,omitempty"`
	Title      string `json:"title,omitempty"`
	Cwd        string `json:"cwd,omitempty"`
	MatchedVia string `json:"matchedVia,omitempty"`
}

func (s *Store) SearchTranscripts(ctx context.Context, query string, limit int) ([]TranscriptEvent, error) {
	return s.SearchTranscriptsFiltered(ctx, query, "", "", 0, limit)
}

// SearchTranscriptsFiltered runs FTS5 search with optional driver, cwd substring, and updatedAfterMs filters.
func (s *Store) SearchTranscriptsFiltered(ctx context.Context, query, driver, cwdSubstr string, updatedAfterMs int64, limit int) ([]TranscriptEvent, error) {
	hits, err := s.SearchTranscriptsRich(ctx, SearchOpts{
		Query:             query,
		Driver:            driver,
		CwdSubstring:      cwdSubstr,
		UpdatedAfterMs:    updatedAfterMs,
		Limit:             limit,
		MaxHitsPerSession: 0, // preserve unfiltered event listing for direct callers
	})
	if err != nil {
		return nil, err
	}
	out := make([]TranscriptEvent, len(hits))
	for i, h := range hits {
		out[i] = h.TranscriptEvent
	}
	return out, nil
}

// SearchTranscriptsRich executes FTS5 search with automatic syntax-error sanitization retry,
// session metadata enrichment (driver, title, cwd), and per-session hit deduplication.
func (s *Store) SearchTranscriptsRich(ctx context.Context, opts SearchOpts) ([]SearchHit, error) {
	limit := opts.Limit
	if limit <= 0 {
		limit = 20
	}
	maxPerSession := opts.MaxHitsPerSession
	if opts.SessionURI != "" {
		maxPerSession = 0
	}

	fetchLimit := limit
	if maxPerSession > 0 {
		fetchLimit = limit * 4
		if fetchLimit < 60 {
			fetchLimit = 60
		}
	}

	runQuery := func(ftsQuery string) ([]SearchHit, error) {
		var b strings.Builder
		args := []any{ftsQuery}
		// Rank narrow rows first. A common term can match most of the index.
		// Fetch the transcript and session metadata only for the ranked page.
		b.WriteString(`
			WITH best AS MATERIALIZED (
				SELECT fts.rowid AS id, bm25(transcript_fts) AS score, te.created_at
				FROM transcript_fts fts
				JOIN transcript_events te ON te.id = fts.rowid
				WHERE transcript_fts MATCH ?`)
		if s.normalizedTranscripts {
			if u := strings.TrimSpace(opts.SessionURI); u != "" {
				b.WriteString(` AND te.session_ref_id = (SELECT id FROM transcript_session_refs WHERE session_uri = ?)`)
				args = append(args, u)
			}
			appendNormalizedSessionSearchFilters(&b, &args, opts)
			b.WriteString(`
				ORDER BY score, te.created_at DESC, fts.rowid LIMIT ?
			)
			SELECT
				te.id, sr.session_uri, COALESCE(te.turn_id, ''), te.seq, te.role, te.kind,
				COALESCE(te.tool_name, ''), COALESCE(te.files_touched, ''),
				te.snippet_codec, COALESCE(te.text_snippet, ''), te.snippet_blob, pr.raw_file,
				te.raw_offset, te.raw_len, te.created_at,
				COALESCE(s.driver, '') AS s_driver,
				COALESCE(s.cwd, '') AS s_cwd,
				COALESCE(s.capabilities_json, '{}') AS s_caps
			FROM best
			JOIN transcript_events te ON te.id = best.id
			JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
			JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
			LEFT JOIN sessions s ON s.session_uri = sr.session_uri
			ORDER BY best.score, best.created_at DESC, best.id`)
		} else {
			if u := strings.TrimSpace(opts.SessionURI); u != "" {
				b.WriteString(` AND te.session_uri = ?`)
				args = append(args, u)
			}
			// since refers to the session, including old events of a recently
			// resumed session. Never infer an event timestamp or rowid cutoff.
			appendSessionSearchFilters(&b, &args, opts)
			b.WriteString(`
				ORDER BY score, te.created_at DESC, fts.rowid LIMIT ?
			)
			SELECT
				te.id, te.session_uri, te.turn_id, te.seq, te.role, te.kind,
				te.tool_name, te.files_touched, 0, COALESCE(te.text_snippet, ''), NULL, te.raw_file,
				te.raw_offset, te.raw_len, te.created_at,
				COALESCE(s.driver, '') AS s_driver,
				COALESCE(s.cwd, '') AS s_cwd,
				COALESCE(s.capabilities_json, '{}') AS s_caps
			FROM best
			JOIN transcript_events te ON te.id = best.id
			LEFT JOIN sessions s ON s.session_uri = te.session_uri
			ORDER BY best.score, best.created_at DESC, best.id`)
		}
		args = append(args, fetchLimit)

		rows, err := s.sqldb.QueryContext(ctx, b.String(), args...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var out []SearchHit
		perSession := map[string]int{}
		for rows.Next() {
			var h SearchHit
			var codec int
			var plain string
			var blob []byte
			var capsJSON string
			if err := rows.Scan(
				&h.ID, &h.SessionURI, &h.TurnID, &h.Seq, &h.Role, &h.Kind,
				&h.ToolName, &h.FilesTouched, &codec, &plain, &blob, &h.RawFile,
				&h.RawOffset, &h.RawLen, &h.CreatedAt,
				&h.Driver, &h.Cwd, &capsJSON,
			); err != nil {
				return nil, err
			}
			if maxPerSession > 0 {
				if perSession[h.SessionURI] >= maxPerSession {
					continue
				}
				perSession[h.SessionURI]++
			}
			decoded, decErr := decodeSnippet(codec, plain, blob)
			if decErr != nil {
				return nil, fmt.Errorf("decode search hit %d: %w", h.ID, decErr)
			}
			h.TextSnippet = decoded
			if capsJSON != "" && capsJSON != "{}" {
				var caps map[string]any
				if json.Unmarshal([]byte(capsJSON), &caps) == nil {
					h.Title = singleLineTruncate(capString(caps, "title"), 100)
				}
			}
			h.MatchedVia = "fts"
			out = append(out, h)
			if len(out) >= limit {
				break
			}
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		if out == nil {
			out = []SearchHit{}
		}
		return out, nil
	}

	hits, err := runQuery(opts.Query)
	if err != nil && isFTS5SyntaxError(err) {
		if sanitized := sanitizeFTS5Query(opts.Query); sanitized != "" && sanitized != opts.Query {
			hits, err = runQuery(sanitized)
		}
	}
	if err != nil {
		return hits, err
	}
	if ctx.Err() == nil && (len(hits) == 0 || (len(hits) < limit && containsNonASCII(opts.Query))) {
		extra, extraErr := s.searchTranscriptsLiteralFallback(ctx, opts, hits, limit, maxPerSession)
		if extraErr != nil {
			if len(hits) == 0 || isSQLiteBusyErr(extraErr) || ctx.Err() != nil {
				return hits, extraErr
			}
		} else if len(extra) > 0 {
			hits = append(hits, extra...)
		}
	}
	return hits, nil
}

func buildSessionSearchFilterSQL(opts SearchOpts) ([]string, []any) {
	var filters []string
	var args []any
	driverSet := make([]string, 0, len(opts.Drivers)+1)
	seenDriver := make(map[string]struct{}, len(opts.Drivers)+1)
	addDriver := func(raw string) {
		d := strings.TrimSpace(raw)
		if d == "" {
			return
		}
		if _, ok := seenDriver[d]; ok {
			return
		}
		seenDriver[d] = struct{}{}
		driverSet = append(driverSet, d)
	}
	addDriver(opts.Driver)
	for _, d := range opts.Drivers {
		addDriver(d)
	}
	if len(driverSet) == 1 {
		filters = append(filters, "driver = ?")
		args = append(args, driverSet[0])
	} else if len(driverSet) > 1 {
		placeholders := make([]string, len(driverSet))
		for i, d := range driverSet {
			placeholders[i] = "?"
			args = append(args, d)
		}
		filters = append(filters, "driver IN ("+strings.Join(placeholders, ",")+")")
	}
	if c := strings.TrimSpace(opts.CwdSubstring); c != "" {
		filters = append(filters, `cwd LIKE ? ESCAPE '\'`)
		args = append(args, "%"+escapeSQLiteLike(c)+"%")
	}
	if opts.UpdatedAfterMs > 0 {
		filters = append(filters, "updated_at >= ?")
		args = append(args, opts.UpdatedAfterMs)
	}
	return filters, args
}

func appendSessionSearchFilters(b *strings.Builder, args *[]any, opts SearchOpts) {
	filters, fArgs := buildSessionSearchFilterSQL(opts)
	if len(filters) > 0 {
		b.WriteString(` AND te.session_uri IN (SELECT session_uri FROM sessions WHERE `)
		b.WriteString(strings.Join(filters, " AND "))
		b.WriteByte(')')
		*args = append(*args, fArgs...)
	}
}

func appendNormalizedSessionSearchFilters(b *strings.Builder, args *[]any, opts SearchOpts) {
	filters, fArgs := buildSessionSearchFilterSQL(opts)
	if len(filters) > 0 {
		b.WriteString(` AND te.session_ref_id IN (SELECT sr.id FROM transcript_session_refs sr JOIN sessions s ON s.session_uri = sr.session_uri WHERE `)
		b.WriteString(strings.Join(filters, " AND "))
		b.WriteByte(')')
		*args = append(*args, fArgs...)
	}
}

func containsNonASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return true
		}
	}
	return false
}

// SearchTranscriptsLiteral runs the bounded recent-row literal substring scan directly
// (used when callers need to supplement zero live-verified FTS hits).
func (s *Store) SearchTranscriptsLiteral(ctx context.Context, opts SearchOpts) ([]SearchHit, error) {
	limit := opts.Limit
	if limit <= 0 {
		limit = 20
	}
	maxPerSession := opts.MaxHitsPerSession
	if opts.SessionURI != "" {
		maxPerSession = 0
	}
	return s.searchTranscriptsLiteralFallback(ctx, opts, nil, limit, maxPerSession)
}

func asciiLower(s string) string {
	b := []byte(s)
	for i := range b {
		if b[i] >= 'A' && b[i] <= 'Z' {
			b[i] += 'a' - 'A'
		}
	}
	return string(b)
}

// matchesSQLiteASCIILower mirrors SQLite's exact literal fallback predicate:
// INSTR(LOWER(text), asciiNeedle) > 0 OR (asciiNeedle != needle AND INSTR(text, needle) > 0).
// Using this helper for compressed cold rows guarantees identical match semantics across
// hot plaintext rows, cold compressed rows, and legacy v4..v8 databases.
func matchesSQLiteASCIILower(text, asciiNeedle, needle string) bool {
	if strings.Contains(asciiLower(text), asciiNeedle) {
		return true
	}
	if asciiNeedle != needle && strings.Contains(text, needle) {
		return true
	}
	return false
}

// searchTranscriptsLiteralFallback supplements FTS5 unicode61 tokenization for continuous CJK
// queries and zero-hit substring lookups (e.g. "Token" inside "refreshToken") with a bounded
// recent-row INSTR scan, reusing the exact session filters of SearchOpts.
func (s *Store) searchTranscriptsLiteralFallback(ctx context.Context, opts SearchOpts, existing []SearchHit, limit, maxPerSession int) ([]SearchHit, error) {
	rawNeedle := strings.Trim(strings.TrimSpace(opts.Query), `"`)
	needle := strings.ToLower(rawNeedle)
	asciiNeedle := asciiLower(rawNeedle)
	if needle == "" || len(existing) >= limit {
		return nil, nil
	}

	seenID := make(map[int64]struct{}, len(existing))
	perSession := make(map[string]int, len(existing))
	for _, h := range existing {
		seenID[h.ID] = struct{}{}
		perSession[h.SessionURI]++
	}

	var b strings.Builder
	var args []any
	if s.normalizedTranscripts {
		// Filter candidate IDs first (using integer session_ref_id), evaluate plaintext
		// rows directly inside SQLite via INSTR, and only stream compressed cold rows
		// to Go for on-demand decompression with early exit once limit is reached.
		b.WriteString(`
			WITH recent_ids AS MATERIALIZED (
				SELECT te.id
				FROM transcript_events te
				WHERE 1=1`)
		if u := strings.TrimSpace(opts.SessionURI); u != "" {
			b.WriteString(` AND te.session_ref_id = (SELECT id FROM transcript_session_refs WHERE session_uri = ?)`)
			args = append(args, u)
		}
		appendNormalizedSessionSearchFilters(&b, &args, opts)
		b.WriteString(`
				ORDER BY te.id DESC
				LIMIT 5000
			)
			SELECT
				te.id, sr.session_uri, COALESCE(te.turn_id, ''), te.seq, te.role, te.kind,
				COALESCE(te.tool_name, ''), COALESCE(te.files_touched, ''),
				te.snippet_codec, COALESCE(te.text_snippet, ''), te.snippet_blob, pr.raw_file,
				te.raw_offset, te.raw_len, te.created_at,
				COALESCE(s.driver, '') AS s_driver,
				COALESCE(s.cwd, '') AS s_cwd,
				COALESCE(s.capabilities_json, '{}') AS s_caps
			FROM recent_ids r
			JOIN transcript_events te ON te.id = r.id
			JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
			JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
			LEFT JOIN sessions s ON s.session_uri = sr.session_uri
			WHERE (te.snippet_codec = 0 AND (
				   INSTR(LOWER(COALESCE(te.text_snippet, '')), ?) > 0
				OR INSTR(LOWER(COALESCE(te.files_touched, '')), ?) > 0`)
		args = append(args, asciiNeedle, asciiNeedle)
		if asciiNeedle != needle {
			b.WriteString(`
				OR INSTR(COALESCE(te.text_snippet, ''), ?) > 0
				OR INSTR(COALESCE(te.files_touched, ''), ?) > 0`)
			args = append(args, needle, needle)
		}
		b.WriteString(`))
			   OR te.snippet_codec != 0
			ORDER BY te.created_at DESC, te.id DESC`)
	} else {
		b.WriteString(`
			WITH recent AS (
				SELECT
					te.id, te.session_uri, te.turn_id, te.seq, te.role, te.kind,
					te.tool_name, te.files_touched, te.text_snippet, te.raw_file,
					te.raw_offset, te.raw_len, te.created_at,
					COALESCE(s.driver, '') AS s_driver,
					COALESCE(s.cwd, '') AS s_cwd,
					COALESCE(s.capabilities_json, '{}') AS s_caps
				FROM transcript_events te
				LEFT JOIN sessions s ON s.session_uri = te.session_uri
				WHERE 1=1`)
		if u := strings.TrimSpace(opts.SessionURI); u != "" {
			b.WriteString(` AND te.session_uri = ?`)
			args = append(args, u)
		}
		appendSessionSearchFilters(&b, &args, opts)
		b.WriteString(`
				ORDER BY te.id DESC
				LIMIT 5000
			)
			SELECT
				id, session_uri, turn_id, seq, role, kind,
				tool_name, files_touched, 0, COALESCE(text_snippet, ''), NULL, raw_file,
				raw_offset, raw_len, created_at,
				s_driver, s_cwd, s_caps
			FROM recent
			WHERE INSTR(LOWER(COALESCE(text_snippet, '')), ?) > 0
			   OR INSTR(LOWER(COALESCE(files_touched, '')), ?) > 0`)
		args = append(args, asciiNeedle, asciiNeedle)
		if asciiNeedle != needle {
			// SQLite LOWER() only folds ASCII A-Z; match Unicode-lowercased needle as well.
			b.WriteString(`
			   OR INSTR(COALESCE(text_snippet, ''), ?) > 0
			   OR INSTR(COALESCE(files_touched, ''), ?) > 0`)
			args = append(args, needle, needle)
		}
		b.WriteString(`
			ORDER BY created_at DESC, id DESC
			LIMIT ?`)
	}
	fetchLimit := max(limit*4, 40)
	if !s.normalizedTranscripts {
		args = append(args, fetchLimit)
	}

	rows, err := s.sqldb.QueryContext(ctx, b.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var extra []SearchHit
	literalMatched := 0
	for rows.Next() {
		var h SearchHit
		var codec int
		var plain string
		var blob []byte
		var capsJSON string
		if err := rows.Scan(
			&h.ID, &h.SessionURI, &h.TurnID, &h.Seq, &h.Role, &h.Kind,
			&h.ToolName, &h.FilesTouched, &codec, &plain, &blob, &h.RawFile,
			&h.RawOffset, &h.RawLen, &h.CreatedAt,
			&h.Driver, &h.Cwd, &capsJSON,
		); err != nil {
			return nil, err
		}
		decoded, decErr := decodeSnippet(codec, plain, blob)
		if decErr != nil {
			return nil, fmt.Errorf("decode literal fallback hit %d: %w", h.ID, decErr)
		}
		h.TextSnippet = decoded
		inSnippet := matchesSQLiteASCIILower(h.TextSnippet, asciiNeedle, needle)
		inFiles := matchesSQLiteASCIILower(h.FilesTouched, asciiNeedle, needle)
		if codec != SnippetCodecPlain && !inSnippet && !inFiles {
			continue
		}
		// Match v8's exact pre-dedup SQL LIMIT max(limit*4, 40) boundary.
		literalMatched++
		if literalMatched > fetchLimit {
			break
		}
		if _, dup := seenID[h.ID]; dup {
			continue
		}
		if maxPerSession > 0 && perSession[h.SessionURI] >= maxPerSession {
			continue
		}
		seenID[h.ID] = struct{}{}
		perSession[h.SessionURI]++
		if capsJSON != "" && capsJSON != "{}" {
			var caps map[string]any
			if json.Unmarshal([]byte(capsJSON), &caps) == nil {
				h.Title = singleLineTruncate(capString(caps, "title"), 100)
			}
		}
		if inFiles && !inSnippet {
			h.MatchedVia = "file_substr"
		} else {
			h.MatchedVia = "snippet_substr"
		}
		extra = append(extra, h)
		if len(existing)+len(extra) >= limit {
			break
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return extra, nil
}

// IsFTS5SyntaxError reports whether err is a SQLite FTS5 query syntax error.
func IsFTS5SyntaxError(err error) bool {
	return isFTS5SyntaxError(err)
}

func isFTS5SyntaxError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "no such table") ||
		strings.Contains(msg, "transcript_fts") ||
		strings.Contains(msg, "transcript_events") ||
		strings.Contains(msg, "database disk image is malformed") {
		return false
	}
	if strings.Contains(msg, "no such column") {
		// Schema column errors (e.g. te.text_snippet / broken transcript_fts schema) are internal DB errors,
		// not user FTS5 column-filter syntax mistakes.
		for _, schemaCol := range []string{"te.", "fts.", "s.", "sr.", "pr.", "text_snippet", "snippet_codec", "snippet_blob", "tool_name", "files_touched", "session_uri", "session_ref_id", "raw_file_ref_id"} {
			if strings.Contains(msg, schemaCol) {
				return false
			}
		}
		return true
	}
	return strings.Contains(msg, "fts5") ||
		strings.Contains(msg, "syntax error") ||
		strings.Contains(msg, "unterminated string")
}

// sanitizeFTS5Query turns arbitrary user queries containing '/', '-', '.', ':', or quotes
// into safe double-quoted FTS5 tokens so queries like "lap/agents_list" or "server.go:350" never fail.
func sanitizeFTS5Query(raw string) string {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return ""
	}
	quoted := make([]string, 0, len(fields))
	for _, f := range fields {
		cleaned := strings.ReplaceAll(f, `"`, "")
		cleaned = strings.TrimSpace(cleaned)
		if cleaned == "" {
			continue
		}
		quoted = append(quoted, `"`+cleaned+`"`)
	}
	return strings.Join(quoted, " ")
}

// AmbiguousSessionError is returned when a shorthand session selector matches multiple sessions.
type AmbiguousSessionError struct {
	Selector   string
	Candidates []string
}

func (e *AmbiguousSessionError) Error() string {
	return fmt.Sprintf("ambiguous session selector %q matches %d sessions: %s", e.Selector, len(e.Candidates), strings.Join(e.Candidates, ", "))
}

// SelectorTooShortError is returned when a shorthand prefix/suffix selector is shorter than MinLength.
type SelectorTooShortError struct {
	Selector  string
	MinLength int
}

func (e *SelectorTooShortError) Error() string {
	return fmt.Sprintf("session selector %q is too short for prefix/suffix matching (minimum %d characters)", e.Selector, e.MinLength)
}

func escapeSQLiteLike(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	s = strings.ReplaceAll(s, `_`, `\_`)
	return s
}

func sessionIDSegment(uri string) string {
	idx := strings.LastIndex(uri, "/")
	if idx < 0 || idx+1 >= len(uri) {
		return uri
	}
	return uri[idx+1:]
}

// GetSession resolves a session by:
//  1. Exact canonical session_uri (e.g. "lap://antigravity/1ce8f80f-..."),
//     1.5 Coalesced managed/native identity alias in capabilities_json (nativeSessionUri),
//  2. Exact full bare session ID after "/" (e.g. "1ce8f80f-42fb-4b0d-a0c4-658db7f1608d") or native ID binding,
//  3. Unambiguous session ID prefix or suffix of >= 4 characters (e.g. "1ce8f80f" or "658db7f1608d").
func (s *Store) GetSession(ctx context.Context, uriOrID string) (*Session, error) {
	uriOrID = strings.TrimSpace(uriOrID)
	if uriOrID == "" {
		return nil, sql.ErrNoRows
	}

	// Tier 1: exact canonical URI match.
	var sess Session
	err := s.db.NewSelect().Model(&sess).Where("session_uri = ?", uriOrID).Scan(ctx)
	if err == nil {
		return &sess, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}

	// Tier 1.5: exact nativeSessionUri binding inside capabilities_json (post managed/native coalescing).
	if strings.Contains(uriOrID, "://") {
		if bound, bErr := s.findSessionByNativeAlias(ctx, uriOrID, ""); bErr != nil {
			return nil, bErr
		} else if bound != nil {
			return bound, nil
		}
	}

	// Tier 2: exact full bare session ID match (%/<id>).
	escaped := escapeSQLiteLike(uriOrID)
	var exactIDMatches []Session
	if err := s.db.NewSelect().Model(&exactIDMatches).
		Where(`session_uri LIKE ? ESCAPE '\'`, "%/"+escaped).
		Limit(6).
		Scan(ctx); err != nil {
		return nil, err
	}
	if len(exactIDMatches) == 1 {
		return &exactIDMatches[0], nil
	}
	if len(exactIDMatches) > 1 {
		cands := make([]string, 0, len(exactIDMatches))
		for _, m := range exactIDMatches {
			cands = append(cands, m.SessionURI)
		}
		return nil, &AmbiguousSessionError{Selector: uriOrID, Candidates: cands}
	}

	// Tier 2.5: exact native thread/conversation/session ID binding in capabilities_json.
	if !strings.Contains(uriOrID, "/") {
		if bound, bErr := s.findSessionByNativeAlias(ctx, "", uriOrID); bErr != nil {
			return nil, bErr
		} else if bound != nil {
			return bound, nil
		}
	}

	// Tier 2.6: Claude Desktop / Cowork local_<uuid> alias binding (desktopSessionId / hostSessionId).
	if bareID := sessionIDSegment(uriOrID); strings.HasPrefix(bareID, "local_") {
		if bound, bErr := s.findSessionByClaudeDesktopID(ctx, uriOrID, bareID); bErr != nil {
			return nil, bErr
		} else if bound != nil {
			return bound, nil
		}
	}

	// Tier 3: unambiguous session ID prefix or suffix (>= 4 chars, no '/').
	if strings.Contains(uriOrID, "/") {
		return nil, sql.ErrNoRows
	}
	const minPartialLen = 4
	if len(uriOrID) < minPartialLen {
		return nil, &SelectorTooShortError{Selector: uriOrID, MinLength: minPartialLen}
	}

	var partialMatches []Session
	if err := s.db.NewSelect().Model(&partialMatches).
		Where(`session_uri LIKE ? ESCAPE '\' OR session_uri LIKE ? ESCAPE '\'`, "%/"+escaped+"%", "%/%"+escaped).
		Order("updated_at DESC").
		Limit(12).
		Scan(ctx); err != nil {
		return nil, err
	}
	var filtered []Session
	for _, m := range partialMatches {
		id := sessionIDSegment(m.SessionURI)
		if strings.HasPrefix(id, uriOrID) || strings.HasSuffix(id, uriOrID) {
			filtered = append(filtered, m)
		}
	}
	if len(filtered) == 1 {
		return &filtered[0], nil
	}
	if len(filtered) > 1 {
		limit := len(filtered)
		if limit > 5 {
			limit = 5
		}
		cands := make([]string, 0, limit)
		for i := 0; i < limit; i++ {
			cands = append(cands, filtered[i].SessionURI)
		}
		return nil, &AmbiguousSessionError{Selector: uriOrID, Candidates: cands}
	}
	return nil, sql.ErrNoRows
}

// nativeAliasCandidatesQuery selects recent sessions whose capabilities mention needle. The instr term
// must match the idx_sessions_native_bound partial index term for term, so the lookup reads only the
// few native-bound rows instead of every session's capabilities_json.
func (s *Store) nativeAliasCandidatesQuery(dest *[]Session, needle string) *bun.SelectQuery {
	return s.db.NewSelect().
		Model(dest).
		Where(`instr(capabilities_json, '"native') > 0`).
		Where(`capabilities_json LIKE ? ESCAPE '\'`, "%"+escapeSQLiteLike(needle)+"%").
		Order("updated_at DESC").
		Limit(20)
}

func (s *Store) findSessionByNativeAlias(ctx context.Context, nativeURI, nativeID string) (*Session, error) {
	needle := strings.TrimSpace(nativeURI)
	if needle == "" {
		needle = strings.TrimSpace(nativeID)
	}
	if needle == "" {
		return nil, nil
	}
	var candidates []Session
	err := s.nativeAliasCandidatesQuery(&candidates, needle).Scan(ctx)
	if err != nil {
		return nil, err
	}
	var fallback *Session
	for i := range candidates {
		sess := &candidates[i]
		if sess.CapabilitiesJSON == "" || sess.CapabilitiesJSON == "{}" {
			continue
		}
		var caps map[string]any
		if json.Unmarshal([]byte(sess.CapabilitiesJSON), &caps) != nil {
			continue
		}
		boundURI := capString(caps, "nativeSessionUri")
		boundID := capString(caps, "nativeThreadId", "nativeConversationId", "nativeSessionId")
		matched := false
		if nativeURI != "" && boundURI == nativeURI {
			matched = true
		}
		if nativeID != "" && (boundID == nativeID || (boundURI != "" && sessionIDSegment(boundURI) == nativeID)) {
			matched = true
		}
		if !matched {
			continue
		}
		if sess.Ownership == "managed" || sess.Ownership == "hosted" {
			return sess, nil
		}
		if fallback == nil {
			fallback = sess
		}
	}
	return fallback, nil
}

func (s *Store) findSessionByClaudeDesktopID(ctx context.Context, rawSelector, localID string) (*Session, error) {
	localID = strings.TrimSpace(localID)
	if !strings.HasPrefix(localID, "local_") {
		return nil, nil
	}
	esc := escapeSQLiteLike(localID)
	deskPat := `%"desktopSessionId":"` + esc + `"%`
	hostPat := `%"hostSessionId":"` + esc + `"%`

	var candidates []Session
	q := s.db.NewSelect().Model(&candidates)
	switch {
	case strings.HasPrefix(rawSelector, "lap://claude-code/"):
		q = q.Where("driver = 'claude-code'")
	case strings.HasPrefix(rawSelector, "lap://claude-cowork/"):
		q = q.Where("driver = 'claude-cowork'")
	default:
		q = q.Where("driver IN ('claude-code', 'claude-cowork')")
	}
	if err := q.Where(`(capabilities_json LIKE ? ESCAPE '\' OR capabilities_json LIKE ? ESCAPE '\')`, deskPat, hostPat).
		Order("updated_at DESC").
		Limit(6).
		Scan(ctx); err != nil {
		return nil, err
	}
	var matched []Session
	for i := range candidates {
		var caps map[string]any
		if json.Unmarshal([]byte(candidates[i].CapabilitiesJSON), &caps) != nil {
			continue
		}
		if capString(caps, "desktopSessionId") == localID || capString(caps, "hostSessionId") == localID {
			matched = append(matched, candidates[i])
		}
	}
	if len(matched) == 1 {
		return &matched[0], nil
	}
	if len(matched) > 1 {
		cands := make([]string, 0, len(matched))
		for _, m := range matched {
			cands = append(cands, m.SessionURI)
		}
		return nil, &AmbiguousSessionError{Selector: rawSelector, Candidates: cands}
	}
	return nil, nil
}

// SessionIdentityAliases resolves uriOrID to its canonical session URI (preferring a managed
// session when a native URI has been coalesced into one) and returns all known identity URIs
// (canonical + nativeSessionUri + input) for alias-aware subscription, event, and reply matching.
func (s *Store) SessionIdentityAliases(ctx context.Context, uriOrID string) (canonicalURI string, aliases []string) {
	raw := strings.TrimSpace(uriOrID)
	if raw == "" {
		return "", nil
	}
	seen := make(map[string]struct{}, 4)
	add := func(u string) {
		u = strings.TrimSpace(u)
		if u == "" {
			return
		}
		if _, ok := seen[u]; ok {
			return
		}
		seen[u] = struct{}{}
		aliases = append(aliases, u)
	}

	var canonicalSess *Session
	// If raw is a native URI that has been bound to a managed session, prefer that managed session
	// as canonical even if a stale observed row still exists under raw.
	if strings.Contains(raw, "://") {
		if bound, err := s.findSessionByNativeAlias(ctx, raw, ""); err == nil && bound != nil && (bound.Ownership == "managed" || bound.Ownership == "hosted") {
			canonicalSess = bound
		}
	}
	if canonicalSess == nil {
		if sess, err := s.GetSession(ctx, raw); err == nil && sess != nil {
			canonicalSess = sess
		}
	}
	if canonicalSess == nil {
		canonicalURI = raw
		add(raw)
		return canonicalURI, aliases
	}

	canonicalURI = canonicalSess.SessionURI
	add(canonicalSess.SessionURI)
	if canonicalSess.CapabilitiesJSON != "" && canonicalSess.CapabilitiesJSON != "{}" {
		var caps map[string]any
		if json.Unmarshal([]byte(canonicalSess.CapabilitiesJSON), &caps) == nil {
			if nativeURI := capString(caps, "nativeSessionUri"); nativeURI != "" {
				add(nativeURI)
			}
			if nativeID := capString(caps, "nativeThreadId", "nativeConversationId", "nativeSessionId"); nativeID != "" && canonicalSess.Driver != "" {
				add("lap://" + canonicalSess.Driver + "/" + nativeID)
			}
		}
	}
	if strings.Contains(raw, "://") {
		add(raw)
	}
	return canonicalURI, aliases
}

func (s *Store) GetTranscriptSource(ctx context.Context, sourceID string) (*TranscriptSource, error) {
	var src TranscriptSource
	err := s.db.NewSelect().Model(&src).Where("source_id = ?", sourceID).Scan(ctx)
	if err != nil {
		return nil, err
	}
	return &src, nil
}

func (s *Store) UpsertTranscriptSource(ctx context.Context, src *TranscriptSource) error {
	return upsertTranscriptSource(ctx, s.db, src)
}

func upsertTranscriptSource(ctx context.Context, db bun.IDB, src *TranscriptSource) error {
	if src.CursorToken == "" {
		src.CursorToken = "0"
	}
	_, err := db.NewInsert().
		Model(src).
		On("CONFLICT (source_id) DO UPDATE").
		Set("driver = EXCLUDED.driver").
		Set("session_uri = EXCLUDED.session_uri").
		Set("source_kind = EXCLUDED.source_kind").
		Set("locator = EXCLUDED.locator").
		Set("cursor_token = EXCLUDED.cursor_token").
		Set("mtime_ms = EXCLUDED.mtime_ms").
		Exec(ctx)
	return err
}

func (s *Store) ListTranscriptEvents(ctx context.Context, sessionURI string) ([]TranscriptEvent, error) {
	if !s.normalizedTranscripts {
		var events []TranscriptEvent
		err := s.db.NewSelect().
			Model(&events).
			Where("session_uri = ?", sessionURI).
			Order("seq ASC", "id ASC").
			Scan(ctx)
		if events == nil {
			events = []TranscriptEvent{}
		}
		return events, err
	}
	refID, ok, err := lookupSessionRefID(ctx, s.sqldb, sessionURI)
	if err != nil {
		return nil, err
	}
	if !ok {
		return []TranscriptEvent{}, nil
	}
	rows, err := s.sqldb.QueryContext(ctx, `
		SELECT `+normalizedTranscriptEventSelectCols+`
		FROM transcript_events te
		JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
		JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
		WHERE te.session_ref_id = ?
		ORDER BY te.seq ASC, te.id ASC
	`, refID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := []TranscriptEvent{}
	for rows.Next() {
		ev, scanErr := scanNormalizedTranscriptEvent(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		events = append(events, ev)
	}
	return events, rows.Err()
}

func (s *Store) NextTranscriptSeq(ctx context.Context, sessionURI string) (int, error) {
	seq, err := maxTranscriptSeqTx(ctx, s.normalizedTranscripts, s.sqldb, sessionURI)
	if err != nil {
		return 1, err
	}
	return seq + 1, nil
}

// InspectTranscript progressively discloses a session transcript at summary, outline, slice, files, or media granularity.
func (s *Store) InspectTranscript(ctx context.Context, sessionURI, view string, turnStart, turnEnd, maxChars int) (map[string]any, error) {
	return s.InspectTranscriptWithOpts(ctx, InspectTranscriptOpts{
		SessionURI: sessionURI,
		View:       view,
		TurnStart:  turnStart,
		TurnEnd:    turnEnd,
		MaxChars:   maxChars,
		Raw:        strings.EqualFold(strings.TrimSpace(view), "slice"),
	})
}

func readRawSlice(path string, offset, length int64, maxBytes int) string {
	if path == "" || length <= 0 || maxBytes <= 0 {
		return ""
	}
	lowerPath := strings.ToLower(path)
	if strings.HasSuffix(lowerPath, ".zstd") || strings.HasSuffix(lowerPath, ".zst") {
		return ""
	}
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	toRead := length
	if toRead > int64(maxBytes) {
		toRead = int64(maxBytes)
	}
	buf := make([]byte, toRead)
	n, err := f.ReadAt(buf, offset)
	if err != nil && n == 0 {
		return ""
	}
	return string(buf[:n])
}

func truncateStr(s string, max int) string {
	if max <= 0 || len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

func (s *Store) AckMessages(ctx context.Context, ids []string) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	res, err := s.db.NewUpdate().
		Model((*Message)(nil)).
		Set("acked_at = ?", time.Now().UnixMilli()).
		Where("id IN (?) AND acked_at IS NULL", bun.In(ids)).
		Exec(ctx)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

func (s *Store) UpdateTask(ctx context.Context, taskID, status, resultJSON string) error {
	q := s.db.NewUpdate().
		Model((*Task)(nil)).
		Set("status = ?", status).
		Set("updated_at = ?", time.Now().UnixMilli()).
		Where("id = ?", taskID)
	if resultJSON != "" {
		q = q.Set("result_json = ?", resultJSON)
	}
	_, err := q.Exec(ctx)
	return err
}

func (s *Store) ListTasks(ctx context.Context, teamID, status string) ([]Task, error) {
	var tasks []Task
	q := s.db.NewSelect().Model(&tasks).Order("updated_at DESC")
	if teamID != "" {
		q = q.Where("team_id = ?", teamID)
	}
	if status != "" {
		q = q.Where("status = ?", status)
	}
	err := q.Scan(ctx)
	if tasks == nil {
		tasks = []Task{}
	}
	return tasks, err
}

// PurgeSessionTranscriptEventsByRawSubstr deletes transcript_events and transcript_sources rows
// for sessionURI whose raw_file / locator contains rawSubstr, preserving PeerHost-authored events
// (raw_file == ”), lifecycle_events, watch_subscriptions, and the session row itself.
func (s *Store) PurgeSessionTranscriptEventsByRawSubstr(ctx context.Context, sessionURI, rawSubstr string) error {
	sessionURI = strings.TrimSpace(sessionURI)
	rawSubstr = strings.TrimSpace(rawSubstr)
	if sessionURI == "" || rawSubstr == "" {
		return nil
	}
	pattern := "%" + escapeSQLiteLike(rawSubstr) + "%"
	// DELETE takes a SQLite write lock even when nothing matches. Legacy
	// repair runs on read paths, so leave a clean session read-only.
	const sources = `session_uri = ? AND COALESCE(locator, '') LIKE ? ESCAPE '\'`
	var needed bool
	if !s.normalizedTranscripts {
		const events = `session_uri = ? AND COALESCE(raw_file, '') LIKE ? ESCAPE '\'`
		if err := s.sqldb.QueryRowContext(ctx,
			`SELECT EXISTS(SELECT 1 FROM transcript_events WHERE `+events+`)
			     OR EXISTS(SELECT 1 FROM transcript_sources WHERE `+sources+`)`,
			sessionURI, pattern, sessionURI, pattern).Scan(&needed); err != nil || !needed {
			return err
		}
	} else {
		if err := s.sqldb.QueryRowContext(ctx,
			`SELECT EXISTS(
				SELECT 1 FROM transcript_events te
				JOIN transcript_session_refs sr ON sr.id = te.session_ref_id
				JOIN transcript_path_refs pr ON pr.id = te.raw_file_ref_id
				WHERE sr.session_uri = ? AND COALESCE(pr.raw_file, '') LIKE ? ESCAPE '\'
			) OR EXISTS(SELECT 1 FROM transcript_sources WHERE `+sources+`)`,
			sessionURI, pattern, sessionURI, pattern).Scan(&needed); err != nil || !needed {
			return err
		}
	}
	// Delete both sides of a stale cursor together. An interrupted cleanup
	// must not leave a cursor pointing past events that were removed.
	tx, err := s.sqldb.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := deleteTranscriptEventsBySessionAndRawSubstrTx(ctx, s.normalizedTranscripts, tx, sessionURI, pattern); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM transcript_sources WHERE `+sources, sessionURI, pattern); err != nil {
		return err
	}
	return tx.Commit()
}

// RecordCodexDelivery preserves any concurrent recipient acknowledgement.
func (s *Store) RecordCodexDelivery(ctx context.Context, m *Message) error {
	_, err := s.db.NewUpdate().Model(m).Column("steered_turn_id", "codex_queued", "delivered_at").WherePK().Exec(ctx)
	if err == nil {
		s.NotifyStoreChanged()
	}
	return err
}
