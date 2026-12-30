package reader

import (
	"fmt"
	"time"
)

const (
	// ProtocolVersion is the versioned JSON contract identifier shared with external callers.
	ProtocolVersion = 1

	// ScopeNoticeAllLocal explicitly indicates that results include all local sessions
	// present in the LAP store without caller-specific filtering.
	ScopeNoticeAllLocal = "includes_all_local_sessions_including_relay_managed"

	BackendBundledRelayTools = "bundled_relay_tools"
)

type ErrorCode string

const (
	ErrInvalidRequest        ErrorCode = "invalid_request"
	ErrUnsupportedVersion    ErrorCode = "unsupported_version"
	ErrSessionNotFound       ErrorCode = "session_not_found"
	ErrSourceChanged         ErrorCode = "source_changed"
	ErrSourceUnavailable     ErrorCode = "source_unavailable"
	ErrAllSourcesUnavailable ErrorCode = "all_sources_unavailable"
	ErrDBBusy                ErrorCode = "db_busy"
	ErrTimeout               ErrorCode = "timeout"
	ErrInternalError         ErrorCode = "internal_error"
)

// Error is a typed, machine-readable domain error returned by Reader operations.
type Error struct {
	Code      ErrorCode `json:"code"`
	Message   string    `json:"message"`
	Retryable bool      `json:"retryable"`
	cause     error
}

func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func newError(code ErrorCode, msg string, retryable bool) *Error {
	return &Error{Code: code, Message: msg, Retryable: retryable}
}

func wrapError(code ErrorCode, msg string, retryable bool, cause error) *Error {
	return &Error{Code: code, Message: msg, Retryable: retryable, cause: cause}
}

// Config configures a Reader instance. Paths are never accepted from untrusted requests.
type Config struct {
	// DBPath overrides the default LAP state.db path (~/.agents/lap/state.db or $LAP_HOME/state.db).
	DBPath string
	// DefaultTimeout is applied when a request omits deadline_ms (default 8s).
	DefaultTimeout time.Duration
	// MigrationLockTimeout caps waiting for state.db-migrate.lock (default 1s).
	MigrationLockTimeout time.Duration
	// BusyTimeoutMs caps SQLite busy_timeout pragma (default 1500ms).
	BusyTimeoutMs int
	// AllowWritableLegacyTranscriptSchema opts in to keeping an existing pre-compression
	// legacy transcript database (schema v8) writable in its native format during Search
	// (default false). Intended strictly for dedicated Relay-private databases with an
	// explicit non-empty DBPath; ignored when DBPath is omitted (ambient default store),
	// during Read (read-only), and on v4..v7 databases.
	AllowWritableLegacyTranscriptSchema bool
}

type SearchRequest struct {
	V                 int      `json:"v"`
	Query             string   `json:"query"`
	Providers         []string `json:"providers,omitempty"`
	Limit             int      `json:"limit,omitempty"`
	MaxHitsPerSession int      `json:"max_hits_per_session,omitempty"`
	DeadlineMs        int      `json:"deadline_ms,omitempty"`
}

type SearchHit struct {
	SessionURI     string   `json:"session_uri"`
	Provider       string   `json:"provider"`
	Title          string   `json:"title,omitempty"`
	Cwd            string   `json:"cwd,omitempty"`
	UpdatedAtMs    int64    `json:"updated_at_ms,omitempty"`
	Seq            int      `json:"seq"`
	Role           string   `json:"role"`
	Snippet        string   `json:"snippet"`
	MatchedVia     string   `json:"matched_via"`
	FilesMentioned []string `json:"files_mentioned,omitempty"`
	FilesModified  []string `json:"files_modified,omitempty"`
}

type SearchResponse struct {
	V              int         `json:"v"`
	Ok             bool        `json:"ok"`
	Partial        bool        `json:"partial"`
	PartialReasons []string    `json:"partial_reasons"`
	ScopeNotice    string      `json:"scope_notice"`
	Backend        string      `json:"backend"`
	DBMode         string      `json:"db_mode"`
	Hits           []SearchHit `json:"hits"`
}

type ReadRequest struct {
	V          int    `json:"v"`
	SessionURI string `json:"session_uri"`
	FromSeq    int    `json:"from_seq,omitempty"`
	Limit      int    `json:"limit,omitempty"`
	MaxChars   int    `json:"max_chars,omitempty"`
	DeadlineMs int    `json:"deadline_ms,omitempty"`
}

type ReadEvent struct {
	Seq         int    `json:"seq"`
	TurnID      string `json:"turn_id,omitempty"`
	Role        string `json:"role"`
	Kind        string `json:"kind"`
	ToolName    string `json:"tool_name,omitempty"`
	Text        string `json:"text"`
	Truncated   bool   `json:"truncated"`
	CreatedAtMs int64  `json:"created_at_ms,omitempty"`
}

type ReadResponse struct {
	V              int         `json:"v"`
	Ok             bool        `json:"ok"`
	Partial        bool        `json:"partial"`
	PartialReasons []string    `json:"partial_reasons"`
	SessionURI     string      `json:"session_uri"`
	Provider       string      `json:"provider"`
	Backend        string      `json:"backend"`
	DBMode         string      `json:"db_mode"`
	Events         []ReadEvent `json:"events"`
	NextSeq        *int        `json:"next_seq"`
}

// OptimizeRequest configures a single private-store optimization pass
// (in-place upgrade if needed, cold-snippet compaction, and space reclamation).
type OptimizeRequest struct {
	V          int `json:"v"`
	DeadlineMs int `json:"deadline_ms,omitempty"`
}

// OptimizeResponse reports the outcome and before/after disk usage of Reader.Optimize.
type OptimizeResponse struct {
	V                int    `json:"v"`
	Ok               bool   `json:"ok"`
	Backend          string `json:"backend"`
	Action           string `json:"action"`
	DeferredReason   string `json:"deferred_reason,omitempty"`
	VacuumSkipped    string `json:"vacuum_skipped,omitempty"`
	DBBytesBefore    int64  `json:"db_bytes_before"`
	WALBytesBefore   int64  `json:"wal_bytes_before"`
	TotalBytesBefore int64  `json:"total_bytes_before"`
	DBBytesAfter     int64  `json:"db_bytes_after"`
	WALBytesAfter    int64  `json:"wal_bytes_after"`
	TotalBytesAfter  int64  `json:"total_bytes_after"`
	DurationMs       int64  `json:"duration_ms"`
}
