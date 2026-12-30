package reader

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

const (
	defaultOptimizeTimeoutMs = 10 * 60 * 1000 // 10 minutes
	maxOptimizeTimeoutMs     = 30 * 60 * 1000 // 30 minutes
)

func canonicalizePathForScopeCheck(p string) string {
	cleaned := filepath.Clean(strings.TrimSpace(p))
	if abs, err := filepath.Abs(cleaned); err == nil {
		cleaned = abs
	}
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil {
		return filepath.Clean(resolved)
	}
	parent := filepath.Dir(cleaned)
	if resolvedParent, err := filepath.EvalSymlinks(parent); err == nil {
		return filepath.Clean(filepath.Join(resolvedParent, filepath.Base(cleaned)))
	}
	return cleaned
}

// validatePrivateStoreScope confirms that dbPath is an explicitly isolated private store
// distinct from the user's shared ambient CLI/MCP database (~/.agents/lap/state.db) by
// canonical path AND os.SameFile identity (defeating symlinks, hard links, and directory
// aliases). Fails closed whenever identity cannot be verified.
func validatePrivateStoreScope(dbPath string) error {
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return newError(ErrInvalidRequest, "cannot confirm private store scope (home directory unavailable)", false)
	}
	sharedDefault := filepath.Join(home, ".agents", "lap", "state.db")
	sharedCanon := canonicalizePathForScopeCheck(sharedDefault)

	sharedInfo, sharedStatErr := os.Stat(sharedDefault)
	if sharedStatErr != nil && !os.IsNotExist(sharedStatErr) {
		return newError(ErrInvalidRequest, "cannot confirm shared default store identity", false)
	}
	sharedDir := filepath.Dir(sharedDefault)
	sharedDirInfo, sharedDirErr := os.Stat(sharedDir)
	if sharedDirErr != nil && !os.IsNotExist(sharedDirErr) {
		return newError(ErrInvalidRequest, "cannot confirm shared default store directory identity", false)
	}

	if parentInfo, pErr := os.Stat(filepath.Dir(dbPath)); pErr == nil {
		if sharedDirInfo != nil && os.SameFile(parentInfo, sharedDirInfo) && filepath.Base(dbPath) == "state.db" {
			return newError(ErrInvalidRequest, "Optimize refuses the shared default ~/.agents/lap/state.db store or its aliases", false)
		}
	} else if !os.IsNotExist(pErr) {
		return newError(ErrInvalidRequest, "cannot confirm target parent directory identity", false)
	}

	if canonicalizePathForScopeCheck(dbPath) == sharedCanon {
		return newError(ErrInvalidRequest, "Optimize refuses the shared default ~/.agents/lap/state.db store or its aliases", false)
	}
	info, lstatErr := os.Lstat(dbPath)
	if lstatErr != nil {
		if os.IsNotExist(lstatErr) {
			return nil
		}
		return newError(ErrInvalidRequest, "cannot confirm target file identity", false)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return newError(ErrInvalidRequest, "Optimize target path must be a regular file (not a symlink)", false)
	}
	if sharedInfo != nil && os.SameFile(info, sharedInfo) {
		return newError(ErrInvalidRequest, "Optimize refuses hard-linked or aliased copies of the shared default ~/.agents/lap/state.db store", false)
	}
	return nil
}

// Optimize mutates the explicitly configured private index database (Config.DBPath MUST
// be explicitly set and MUST NOT point or link to ~/.agents/lap/state.db) by running a
// single idempotent pass: in-place schema upgrade if needed, cold-snippet compaction,
// and space reclamation (skipping full VACUUM when free disk space is tight so any
// completed upgrade is preserved). Safe to interrupt and re-run.
func (r *Reader) Optimize(ctx context.Context, req OptimizeRequest) (*OptimizeResponse, error) {
	if req.V != ProtocolVersion {
		return nil, newError(ErrUnsupportedVersion, "unsupported protocol version", false)
	}
	rawPath := strings.TrimSpace(r.cfg.DBPath)
	if rawPath == "" {
		return nil, newError(ErrInvalidRequest, "Optimize requires an explicit Config.DBPath (refusing ambient default store)", false)
	}
	dbPath := filepath.Clean(rawPath)
	if scopeErr := validatePrivateStoreScope(dbPath); scopeErr != nil {
		return nil, scopeErr
	}

	timeoutMs := clampInt(req.DeadlineMs, defaultOptimizeTimeoutMs, minTimeoutMs, maxOptimizeTimeoutMs)
	reqCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
	defer cancel()

	rep, err := store.OptimizePrivateTranscriptStore(reqCtx, dbPath, store.OptimizeStoreOpts{
		MigrationLockTimeout: r.cfg.MigrationLockTimeout,
		BusyTimeoutMs:        r.cfg.BusyTimeoutMs,
	})
	if err != nil {
		return nil, mapOptimizeError(reqCtx, err)
	}
	return &OptimizeResponse{
		V:                ProtocolVersion,
		Ok:               true,
		Backend:          BackendBundledRelayTools,
		Action:           rep.Action,
		DeferredReason:   rep.DeferredReason,
		VacuumSkipped:    rep.VacuumSkipped,
		DBBytesBefore:    rep.DBBytesBefore,
		WALBytesBefore:   rep.WALBytesBefore,
		TotalBytesBefore: rep.TotalBytesBefore,
		DBBytesAfter:     rep.DBBytesAfter,
		WALBytesAfter:    rep.WALBytesAfter,
		TotalBytesAfter:  rep.TotalBytesAfter,
		DurationMs:       rep.DurationMs,
	}, nil
}

func mapOptimizeError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || ctx.Err() != nil {
		return wrapError(ErrTimeout, "optimization timed out or cancelled", true, err)
	}
	if errors.Is(err, store.ErrDBLockTimeout) || store.IsSQLiteBusyError(err) {
		return wrapError(ErrDBBusy, err.Error(), true, err)
	}
	if errors.Is(err, store.ErrDBIncompatible) {
		return wrapError(ErrSourceUnavailable, err.Error(), false, err)
	}
	if store.IsDiskSpaceError(err) {
		return wrapError(ErrSourceUnavailable, err.Error(), true, err)
	}
	return wrapError(ErrInternalError, err.Error(), false, err)
}
