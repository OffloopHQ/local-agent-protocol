package reader

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

const (
	maxQueryBytes            = 256
	defaultSearchLimit       = 5
	maxSearchLimit           = 20
	defaultMaxHitsPerSession = 1
	maxHitsPerSessionCap     = 3

	defaultReadFromSeq  = 1
	defaultReadLimit    = 10
	maxReadLimit        = 50
	defaultReadMaxChars = 16_000
	minReadMaxChars     = 512
	maxReadMaxChars     = 65_536

	defaultTimeoutMs              = 8_000
	minTimeoutMs                  = 100
	maxTimeoutMs                  = 30_000
	minSyncRemainingBudget        = 400 * time.Millisecond
	minQueryReserveAfterSync      = 300 * time.Millisecond
	minAutoCompactRemainingBudget = 1500 * time.Millisecond
	readerAutoCompactBurstEvents  = 200

	snippetTruncatedFloorBytes = 4092
)

// Reader is a thin public facade over internal/store and internal/indexer exposing
// bounded, version-gated Search and Read operations to external Go consumers.
type Reader struct {
	cfg Config
}

// New constructs a Reader with safe default resource bounds.
func New(cfg Config) *Reader {
	if cfg.DefaultTimeout <= 0 {
		cfg.DefaultTimeout = defaultTimeoutMs * time.Millisecond
	}
	if cfg.MigrationLockTimeout <= 0 {
		cfg.MigrationLockTimeout = time.Second
	}
	if cfg.BusyTimeoutMs <= 0 {
		cfg.BusyTimeoutMs = 1500
	}
	return &Reader{cfg: cfg}
}

func (r *Reader) resolveDBPath() (string, error) {
	if p := strings.TrimSpace(r.cfg.DBPath); p != "" {
		return filepath.Clean(p), nil
	}
	return paths.StateDBPath()
}

func (r *Reader) requestContext(ctx context.Context, deadlineMs int) (context.Context, context.CancelFunc) {
	defMs := int(r.cfg.DefaultTimeout.Milliseconds())
	if defMs <= 0 {
		defMs = defaultTimeoutMs
	}
	ms := clampInt(deadlineMs, defMs, minTimeoutMs, maxTimeoutMs)
	return context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
}

func (r *Reader) openStore(ctx context.Context, dbPath string, readOnly bool, partialReasons *[]string) (*store.Store, store.ReaderDBMode, error) {
	explicitDBPath := strings.TrimSpace(r.cfg.DBPath) != ""
	allowPrivateLegacy := false
	if explicitDBPath && r.cfg.AllowWritableLegacyTranscriptSchema {
		if scopeErr := validatePrivateStoreScope(dbPath); scopeErr != nil {
			return nil, store.ReaderDBModeDiskFallback, scopeErr
		}
		allowPrivateLegacy = true
	}
	st, dbMode, err := store.OpenForReader(ctx, dbPath, store.OpenForReaderOpts{
		MigrationLockTimeout:                r.cfg.MigrationLockTimeout,
		BusyTimeoutMs:                       r.cfg.BusyTimeoutMs,
		ReadOnly:                            readOnly,
		AllowWritableLegacyTranscriptSchema: allowPrivateLegacy,
	})
	if err != nil {
		if readOnly && os.IsNotExist(err) {
			return nil, store.ReaderDBModeDiskFallback, nil
		}
		if errors.Is(err, context.Canceled) || (ctx.Err() != nil && !errors.Is(err, store.ErrDBLockTimeout)) {
			return nil, store.ReaderDBModeDiskFallback, wrapError(ErrTimeout, "request timed out or cancelled", true, err)
		}
		if errors.Is(err, store.ErrDBLockTimeout) || store.IsSQLiteBusyError(err) {
			pushUnique(partialReasons, "db_busy_fallback")
		} else if errors.Is(err, store.ErrDBIncompatible) {
			pushUnique(partialReasons, "db_version_unsupported")
		} else {
			pushUnique(partialReasons, "db_unavailable")
		}
		return nil, store.ReaderDBModeDiskFallback, nil
	}
	if dbMode == store.ReaderDBModeROCompat {
		pushUnique(partialReasons, "db_readonly_compat")
	}
	return st, dbMode, nil
}

// Search performs bounded on-demand sync (scoped to requested providers when set)
// and returns keyword hits deduplicated per session.
func (r *Reader) Search(ctx context.Context, req SearchRequest) (*SearchResponse, error) {
	if req.V != ProtocolVersion {
		return nil, newError(ErrUnsupportedVersion, "unsupported protocol version", false)
	}
	query := strings.TrimSpace(req.Query)
	if query == "" || len(query) > maxQueryBytes || strings.ContainsRune(query, '\x00') || strings.Trim(query, "\" \t\r\n") == "" {
		return nil, newError(ErrInvalidRequest, "query must be non-empty, <= 256 bytes, contain searchable terms, and contain no NUL bytes", false)
	}
	if req.Limit < 0 || req.MaxHitsPerSession < 0 || req.DeadlineMs < 0 {
		return nil, newError(ErrInvalidRequest, "limit, max_hits_per_session, and deadline_ms must be >= 0", false)
	}
	providers, err := normalizeProviders(req.Providers)
	if err != nil {
		return nil, err
	}
	limit := clampInt(req.Limit, defaultSearchLimit, 1, maxSearchLimit)
	maxPerSession := clampInt(req.MaxHitsPerSession, defaultMaxHitsPerSession, 1, maxHitsPerSessionCap)

	reqCtx, cancel := r.requestContext(ctx, req.DeadlineMs)
	defer cancel()

	dbPath, pathErr := r.resolveDBPath()
	if pathErr != nil {
		return nil, wrapError(ErrAllSourcesUnavailable, "failed to resolve LAP state.db path", false, pathErr)
	}

	partialReasons := []string{}
	codexInScope := len(providers) == 0 || containsStr(providers, "codex")
	codexUpgradePending := false
	syncEventsIndexed := 0
	st, dbMode, openErr := r.openStore(reqCtx, dbPath, false, &partialReasons)
	if openErr != nil {
		return nil, openErr
	}
	if st != nil {
		defer st.Close()
		syncRan := false
		if dbMode == store.ReaderDBModeRWIndexed {
			if syncRep, ran := r.tryBoundedSync(reqCtx, st, dbPath, providers, &partialReasons); ran {
				syncRan = true
				if syncRep != nil {
					syncEventsIndexed = syncRep.EventsIndexed
				}
				if codexInScope && syncRep != nil && syncRep.CodexUpgradePending {
					codexUpgradePending = true
				}
			}
		}
		// Check pending Codex upgrade BEFORE running FTS so a concurrent upgrade
		// finishing mid-query cannot cause a silent false-negative miss.
		// Ignore stale sources whose files are genuinely absent on disk (fail-closed on errors).
		if codexInScope && !syncRan && reqCtx.Err() == nil {
			if pending, pErr := indexer.HasPendingCodexUpgradeOnDisk(reqCtx, st); pErr != nil || pending {
				codexUpgradePending = true
			}
		}
	}

	hits := make([]SearchHit, 0, limit)
	perSession := map[string]int{}
	seenKey := map[string]bool{}
	anySourceAccessible := false
	needDiskFallback := st == nil

	hCache := indexer.NewHydrationCache()
	defer hCache.Close()
	codexUpgradedCache := map[codexUpgradeCacheKey]codexUpgradeCacheEntry{}
	codexFallbackCache := map[codexUpgradeCacheKey]store.CodexFallbackSourceCheck{}
	seenDBEventIDs := map[int64]bool{}
	legacyRejectedOrder := make([]string, 0, 4)
	legacyRejectedSet := map[string]bool{}
	authIDsByURI := map[string][]string{}
	getAuthorizedIDs := func(uri string) []string {
		if ids, ok := authIDsByURI[uri]; ok {
			return ids
		}
		var ids []string
		if st != nil {
			if sess, sErr := st.GetSessionExact(reqCtx, uri); sErr == nil && sess != nil {
				ids = indexer.ExtractAuthorizedNativeIDs(sess.CapabilitiesJSON)
			}
		}
		authIDsByURI[uri] = ids
		return ids
	}

	addHit := func(h SearchHit) {
		if len(hits) >= limit || perSession[h.SessionURI] >= maxPerSession {
			return
		}
		if len(providers) > 0 && !containsStr(providers, h.Provider) {
			return
		}
		key := h.SessionURI + "#" + strconv.Itoa(h.Seq)
		if seenKey[key] {
			return
		}
		seenKey[key] = true
		perSession[h.SessionURI]++
		hits = append(hits, h)
	}

	verifyDBHits := func(candidates []store.SearchHit) error {
		if len(candidates) == 0 || len(hits) >= limit {
			return nil
		}
		events := make([]store.TranscriptEvent, len(candidates))
		for i, c := range candidates {
			events[i] = c.TranscriptEvent
		}
		sibsMap, sibErr := loadEventSiblingsMap(reqCtx, st, events)
		if sibErr != nil {
			if reqCtx.Err() != nil {
				return wrapError(ErrTimeout, "search timed out", true, sibErr)
			}
			if store.IsSQLiteBusyError(sibErr) {
				pushUnique(&partialReasons, "db_busy_fallback")
				needDiskFallback = true
				return nil
			}
			return wrapError(ErrInternalError, "failed loading transcript line siblings", false, sibErr)
		}
		for _, h := range candidates {
			if len(hits) >= limit {
				break
			}
			if h.ID > 0 {
				if seenDBEventIDs[h.ID] {
					continue
				}
				seenDBEventIDs[h.ID] = true
			}
			if perSession[h.SessionURI] >= maxPerSession {
				continue
			}
			if reqCtx.Err() != nil {
				if len(hits) > 0 {
					pushUnique(&partialReasons, "deadline_exceeded")
					return nil
				}
				return wrapError(ErrTimeout, "search timed out", true, reqCtx.Err())
			}
			hitProvider := canonicalHitProvider(h)
			sibs := sibsMap[eventLineKey{
				sessionURI: h.SessionURI,
				rawFile:    strings.TrimSpace(h.RawFile),
				rawOffset:  h.RawOffset,
			}]
			verifiedText := strings.TrimSpace(h.TextSnippet)
			verifiedFiles := parseFilesTouched(h.FilesTouched)
			via := fallbackString(h.MatchedVia, "fts")
			hOpts := indexer.HydrateOptions{
				AuthorizedIDs: getAuthorizedIDs(h.SessionURI),
				Cache:         hCache,
			}
			var codexUpOff *int64
			if hitProvider == "codex" {
				upOff, upErr := loadCodexUpgradedThrough(reqCtx, st, codexUpgradedCache, h.SessionURI, h.RawFile)
				if upErr != nil {
					if errors.Is(upErr, context.DeadlineExceeded) || errors.Is(upErr, context.Canceled) || reqCtx.Err() != nil {
						if len(hits) > 0 {
							pushUnique(&partialReasons, "deadline_exceeded")
							return nil
						}
						return wrapError(ErrTimeout, "search timed out", true, upErr)
					}
					if store.IsSQLiteBusyError(upErr) {
						pushUnique(&partialReasons, "db_busy_fallback")
					}
					// Fail closed on watermark lookup error: keep strict v2 verification only.
				} else {
					codexUpOff = upOff
					hOpts.AllowLegacyCodexProjection = true
					hOpts.CodexUpgradedThrough = upOff
				}
			}
			hydrated, hErr := indexer.HydrateTranscriptEventTextWithOptions(reqCtx, hitProvider, h.TranscriptEvent, sibs, hOpts)
			recheckQueryMatch := false
			if hErr != nil && hitProvider == "codex" && errors.Is(hErr, indexer.ErrRawSourceChanged) &&
				codexUpOff != nil && h.ID > 0 && h.RawOffset+h.RawLen <= *codexUpOff {
				// A concurrent in-place upgrade may have committed between SearchTranscriptsRich
				// and loadCodexUpgradedThrough. Re-read event + watermark in one consistent snapshot.
				if snap, refErr := st.GetTranscriptEventSnapshot(reqCtx, h.ID); refErr == nil && snap != nil &&
					(snap.Event.TextSnippet != h.TextSnippet || snap.Event.FilesTouched != h.FilesTouched) {
					strictOpts := indexer.HydrateOptions{
						AuthorizedIDs:              hOpts.AuthorizedIDs,
						Cache:                      hCache,
						AllowLegacyCodexProjection: false,
						CodexUpgradedThrough:       snap.CodexUpgradeOffset,
					}
					if h2, hErr2 := indexer.HydrateTranscriptEventTextWithOptions(reqCtx, hitProvider, snap.Event, snap.Siblings, strictOpts); hErr2 == nil {
						hydrated = h2
						hErr = nil
						recheckQueryMatch = true
					}
				}
			}
			if hErr == nil {
				verifiedText = hydrated.Text
				verifiedFiles = hydrated.FilesTouched
				if hydrated.LegacyProjection || recheckQueryMatch {
					filesJSON := marshalFilesSliceJSON(verifiedFiles)
					matched, mErr := store.MatchTranscriptQuery(reqCtx, query, via, verifiedText, h.ToolName, filesJSON)
					if mErr != nil {
						if errors.Is(mErr, context.DeadlineExceeded) || errors.Is(mErr, context.Canceled) || reqCtx.Err() != nil {
							if len(hits) > 0 {
								pushUnique(&partialReasons, "deadline_exceeded")
								return nil
							}
							return wrapError(ErrTimeout, "search timed out", true, mErr)
						}
						continue
					}
					if !matched {
						if !legacyRejectedSet[h.SessionURI] {
							legacyRejectedSet[h.SessionURI] = true
							legacyRejectedOrder = append(legacyRejectedOrder, h.SessionURI)
						}
						continue
					}
				}
			} else if errors.Is(hErr, context.DeadlineExceeded) || errors.Is(hErr, context.Canceled) || reqCtx.Err() != nil {
				if len(hits) > 0 {
					pushUnique(&partialReasons, "deadline_exceeded")
					return nil
				}
				return wrapError(ErrTimeout, "search timed out", true, hErr)
			} else if errors.Is(hErr, indexer.ErrHydrationUnsupported) {
				// Non-JSONL source already passed file existence, readability, and snippet presence checks.
			} else if errors.Is(hErr, indexer.ErrRawSourceMissing) || errors.Is(hErr, indexer.ErrRawSourceChanged) {
				// Source was removed, replaced, or overwritten in place — never replay stale cache.
				continue
			} else {
				pushUnique(&partialReasons, "source_unreadable")
				continue
			}
			addHit(buildSearchHit(h, hitProvider, verifiedText, verifiedFiles, via))
		}
		return nil
	}

	if st != nil {
		fetchLimit := max(limit*6, 40)
		initialMaxPerSession := maxPerSession * 2
		searchOpts := store.SearchOpts{
			Query:             query,
			Drivers:           providers,
			Limit:             fetchLimit,
			MaxHitsPerSession: initialMaxPerSession,
		}
		ftsHits, ftsErr := st.SearchTranscriptsRich(reqCtx, searchOpts)
		if ftsErr != nil {
			if reqCtx.Err() != nil {
				if len(ftsHits) > 0 {
					pushUnique(&partialReasons, "deadline_exceeded")
				} else {
					return nil, wrapError(ErrTimeout, "search timed out", true, ftsErr)
				}
			} else if store.IsFTS5SyntaxError(ftsErr) {
				return nil, wrapError(ErrInvalidRequest, "query contains invalid or unsearchable search syntax", false, ftsErr)
			} else if store.IsSQLiteBusyError(ftsErr) {
				pushUnique(&partialReasons, "db_busy_fallback")
				needDiskFallback = true
			} else {
				return nil, wrapError(ErrInternalError, "failed executing transcript search", false, ftsErr)
			}
		} else {
			anySourceAccessible = true
			initialSessionCounts := make(map[string]int, len(ftsHits))
			for _, c := range ftsHits {
				initialSessionCounts[c.SessionURI]++
			}
			if vErr := verifyDBHits(ftsHits); vErr != nil {
				return nil, vErr
			}
			// If legacy projection re-verification rejected pre-capped candidates for a
			// session before its quota was filled, perform a bounded per-session refill
			// ONLY for sessions that actually reached the initial MaxHitsPerSession*2 pre-cap.
			// Eligible sessions are already bounded by fetchLimit/initialMaxPerSession; bound
			// total refill work by actually-new (unseen) candidates verified and reqCtx deadline
			// so empty refills cannot starve later sessions.
			maxRefillCandidates := max(fetchLimit*2, 80)
			refillCandidatesVerified := 0
			for _, sessURI := range legacyRejectedOrder {
				if len(hits) >= limit || reqCtx.Err() != nil || refillCandidatesVerified >= maxRefillCandidates {
					break
				}
				if perSession[sessURI] >= maxPerSession {
					continue
				}
				if initialSessionCounts[sessURI] < initialMaxPerSession {
					continue
				}
				extraHits, extraErr := st.SearchTranscriptsRich(reqCtx, store.SearchOpts{
					Query:      query,
					SessionURI: sessURI,
					Drivers:    providers,
					Limit:      fetchLimit,
				})
				if extraErr != nil {
					if reqCtx.Err() != nil {
						if len(hits) > 0 {
							pushUnique(&partialReasons, "deadline_exceeded")
							break
						}
						return nil, wrapError(ErrTimeout, "search timed out", true, extraErr)
					}
					if store.IsSQLiteBusyError(extraErr) {
						pushUnique(&partialReasons, "db_busy_fallback")
						needDiskFallback = true
						break
					}
					continue
				}
				unseen := make([]store.SearchHit, 0, len(extraHits))
				for _, eh := range extraHits {
					if eh.ID > 0 && seenDBEventIDs[eh.ID] {
						continue
					}
					unseen = append(unseen, eh)
				}
				if len(unseen) == 0 {
					continue
				}
				remainingBudget := maxRefillCandidates - refillCandidatesVerified
				if len(unseen) > remainingBudget {
					unseen = unseen[:remainingBudget]
				}
				refillCandidatesVerified += len(unseen)
				if vErr := verifyDBHits(unseen); vErr != nil {
					return nil, vErr
				}
			}
			// If all FTS candidates were filtered out as deleted/stale (leaving 0 live hits)
			// and candidates included FTS matches (not already an exhausted literal scan),
			// run the bounded literal supplement so valid substring matches are still recalled.
			hasFTSCandidate := false
			for _, c := range ftsHits {
				if c.MatchedVia == "" || c.MatchedVia == "fts" {
					hasFTSCandidate = true
					break
				}
			}
			if len(hits) == 0 && hasFTSCandidate && !needDiskFallback && reqCtx.Err() == nil {
				litHits, litErr := st.SearchTranscriptsLiteral(reqCtx, searchOpts)
				if litErr != nil {
					if store.IsSQLiteBusyError(litErr) {
						pushUnique(&partialReasons, "db_busy_fallback")
						needDiskFallback = true
					}
				} else {
					if vErr := verifyDBHits(litHits); vErr != nil {
						return nil, vErr
					}
				}
			}
			if dbMode == store.ReaderDBModeROCompat && len(hits) < limit {
				needDiskFallback = true
			}
		}
	}

	fallbackProviders := providers
	codexOnlyFallback := false
	if !needDiskFallback && codexUpgradePending && reqCtx.Err() == nil {
		if len(hits) < limit {
			needDiskFallback = true
			codexOnlyFallback = true
			fallbackProviders = []string{"codex"}
		} else {
			pushUnique(&partialReasons, "codex_index_upgrade_pending")
		}
	}

	if needDiskFallback && reqCtx.Err() == nil {
		if indexer.HasReadableFallbackRoots(fallbackProviders) {
			anySourceAccessible = true
			if codexOnlyFallback {
				pushUnique(&partialReasons, "disk_fallback")
			}
			fbRes, fbErr := indexer.FallbackSearchTranscriptsWithReport(reqCtx, store.SearchOpts{
				Query:             query,
				Drivers:           fallbackProviders,
				Limit:             limit * 4,
				MaxHitsPerSession: maxPerSession,
			})
			fbHits := fbRes.Hits
			if fbRes.Incomplete {
				pushUnique(&partialReasons, "source_unreadable")
			}
			if fbErr != nil {
				if reqCtx.Err() != nil && len(hits) == 0 {
					return nil, wrapError(ErrTimeout, "search exceeded deadline", true, fbErr)
				}
			} else {
				for _, h := range fbHits {
					if len(hits) >= limit {
						break
					}
					fbProvider := canonicalHitProvider(h)
					fbText := strings.TrimSpace(h.TextSnippet)
					fbFiles := parseFilesTouched(h.FilesTouched)
					if fbProvider == "codex" && st != nil && strings.TrimSpace(h.RawFile) != "" {
						fbKey := codexUpgradeCacheKey{sessionURI: h.SessionURI, rawFile: strings.TrimSpace(h.RawFile)}
						check, cached := codexFallbackCache[fbKey]
						if !cached {
							var checkErr error
							check, checkErr = st.CheckCodexSourceForFallback(reqCtx, h.SessionURI, h.RawFile)
							if checkErr != nil {
								if errors.Is(checkErr, context.DeadlineExceeded) || errors.Is(checkErr, context.Canceled) || reqCtx.Err() != nil {
									break
								}
								// Fail closed: cannot verify persisted source binding/upgrade state.
								continue
							}
							codexFallbackCache[fbKey] = check
						}
						if check.SessionConflict {
							// File path is registered under a different session_uri (e.g. tampered session_meta.id).
							continue
						}
						if check.UpgradedThrough != nil && h.RawOffset < *check.UpgradedThrough {
							// Event falls inside or straddles an already-upgraded prefix:
							// never bypass strict v2 verification via disk_fallback.
							snap, sErr := st.GetCodexEventByRawOffsetSnapshot(reqCtx, h.SessionURI, h.RawFile, h.RawOffset, h.Seq)
							if sErr != nil || snap == nil {
								continue
							}
							strictOpts := indexer.HydrateOptions{
								AuthorizedIDs:              getAuthorizedIDs(h.SessionURI),
								Cache:                      hCache,
								AllowLegacyCodexProjection: false,
								CodexUpgradedThrough:       snap.CodexUpgradeOffset,
							}
							hydrated, hErr := indexer.HydrateTranscriptEventTextWithOptions(reqCtx, "codex", snap.Event, snap.Siblings, strictOpts)
							if hErr != nil {
								continue
							}
							fbText = hydrated.Text
							fbFiles = hydrated.FilesTouched
						}
					}
					addHit(buildSearchHit(h, fbProvider, fbText, fbFiles, "disk_fallback"))
				}
			}
		}
	}

	if reqCtx.Err() != nil {
		if len(hits) == 0 {
			return nil, wrapError(ErrTimeout, "search exceeded deadline", true, reqCtx.Err())
		}
		pushUnique(&partialReasons, "deadline_exceeded")
	}
	if !anySourceAccessible && len(hits) == 0 {
		if containsStr(partialReasons, "db_busy_fallback") {
			return nil, newError(ErrDBBusy, "state.db is busy and no readable native provider directories are available", true)
		}
		return nil, newError(ErrAllSourcesUnavailable, "neither state.db nor native provider directories are accessible", true)
	}

	// Run best-effort, bounded cold-snippet auto-compaction AFTER releasing sync.lock
	// and completing query execution so interactive queries and concurrent cross-provider
	// syncs always take priority. Uses an independent non-blocking compact.lock and
	// ultra-light 50-row / 25ms foreground budget.
	if st != nil && dbMode == store.ReaderDBModeRWIndexed && st.NormalizedTranscriptSchema() && len(partialReasons) == 0 && reqCtx.Err() == nil {
		canAutoCompact := true
		if dl, ok := reqCtx.Deadline(); ok && time.Until(dl) < minAutoCompactRemainingBudget {
			canAutoCompact = false
		}
		if canAutoCompact {
			autoOpts := store.DefaultAutoCompactOpts()
			if syncEventsIndexed >= readerAutoCompactBurstEvents {
				autoOpts.Cooldown = 0
			}
			_, _, _ = st.MaybeAutoCompactTranscripts(reqCtx, autoOpts)
		}
	}

	return &SearchResponse{
		V:              ProtocolVersion,
		Ok:             true,
		Partial:        len(partialReasons) > 0,
		PartialReasons: partialReasons,
		ScopeNotice:    ScopeNoticeAllLocal,
		Backend:        BackendBundledRelayTools,
		DBMode:         string(dbMode),
		Hits:           hits,
	}, nil
}

// Read returns a seq-ordered, char-bounded page for an exact lap://<provider>/<id> URI.
// Indexed events are hydrated from their raw disk records so content beyond the 4096-byte
// SQLite snippet ceiling is never silently dropped.
func (r *Reader) Read(ctx context.Context, req ReadRequest) (*ReadResponse, error) {
	if req.V != ProtocolVersion {
		return nil, newError(ErrUnsupportedVersion, "unsupported protocol version", false)
	}
	rawProvider, sessionID, ok := indexer.ParseExactSessionURI(req.SessionURI)
	if !ok {
		return nil, newError(ErrInvalidRequest, "session_uri must be an exact lap://<provider>/<id> URI", false)
	}
	provider := indexer.NormalizeDriverName(rawProvider)
	canonicalURI := "lap://" + provider + "/" + sessionID

	fromSeq := req.FromSeq
	if fromSeq == 0 {
		fromSeq = defaultReadFromSeq
	}
	if fromSeq < 0 {
		return nil, newError(ErrInvalidRequest, "from_seq must be >= 1", false)
	}
	if req.Limit < 0 || req.MaxChars < 0 || req.DeadlineMs < 0 {
		return nil, newError(ErrInvalidRequest, "limit, max_chars, and deadline_ms must be >= 0", false)
	}
	limit := clampInt(req.Limit, defaultReadLimit, 1, maxReadLimit)
	maxChars := clampInt(req.MaxChars, defaultReadMaxChars, minReadMaxChars, maxReadMaxChars)

	reqCtx, cancel := r.requestContext(ctx, req.DeadlineMs)
	defer cancel()

	dbPath, pathErr := r.resolveDBPath()
	if pathErr != nil {
		return nil, wrapError(ErrAllSourcesUnavailable, "failed to resolve LAP state.db path", false, pathErr)
	}

	partialReasons := []string{}
	// Read never mutates state.db; open existing DB read-only without creating an empty DB or lock file.
	st, dbMode, openErr := r.openStore(reqCtx, dbPath, true, &partialReasons)
	if openErr != nil {
		return nil, openErr
	}
	if st != nil {
		defer st.Close()
	}

	var (
		rawEvents         []store.TranscriptEvent
		dbEventCount      int
		hasMore           bool
		maxSeq            int
		pageSiblings      map[eventLineKey][]store.TranscriptLineSibling
		codexPageUpgrades map[string]*int64
		authorizedIDs     []string
		loadedFromDB      bool
	)

	if st != nil {
		if sess, gErr := st.GetSessionExact(reqCtx, canonicalURI); gErr == nil && sess != nil {
			authorizedIDs = indexer.ExtractAuthorizedNativeIDs(sess.CapabilitiesJSON)
			// Read events, line siblings, and (for Codex) per-file upgrade watermarks
			// inside a single read-only SQLite snapshot so a concurrent in-place upgrade
			// cannot pair pre-upgrade events with a post-upgrade watermark.
			snap, snapErr := st.ListTranscriptEventsPageSnapshot(reqCtx, canonicalURI, provider, fromSeq, limit)
			if snapErr != nil {
				if reqCtx.Err() != nil {
					return nil, wrapError(ErrTimeout, "read timed out", true, snapErr)
				}
				if store.IsSQLiteBusyError(snapErr) {
					pushUnique(&partialReasons, "db_busy_fallback")
				} else {
					return nil, wrapError(ErrInternalError, "failed reading transcript events", false, snapErr)
				}
			} else {
				evs, more, totalMax := snap.Events, snap.HasMore, snap.MaxSeq
				sibs := make(map[eventLineKey][]store.TranscriptLineSibling, len(snap.Siblings))
				for k, v := range snap.Siblings {
					sibs[eventLineKey{sessionURI: canonicalURI, rawFile: k.RawFile, rawOffset: k.RawOffset}] = v
				}
				codexPageUpgrades = snap.CodexUpgradeOffsets
				if len(evs) > 0 {
					rawEvents, hasMore, maxSeq, loadedFromDB = evs, more, totalMax, true
					dbEventCount = len(evs)
					pageSiblings = sibs

					// When reaching the end of indexed DB rows (in either rw_indexed or ro_compat),
					// check disk for newer trailing events appended since the last sync.
					if !hasMore && reqCtx.Err() == nil {
						tailFrom := maxSeq + 1
						if tailFrom < fromSeq {
							tailFrom = fromSeq
						}
						probeLimit := limit - len(rawEvents)
						fillPage := probeLimit > 0
						if !fillPage {
							probeLimit = 1
						}
						tailEvs, tailMore, tailErr := indexer.LoadTranscriptEventsPageFromDisk(reqCtx, provider, canonicalURI, sessionID, tailFrom, probeLimit)
						if tailErr != nil {
							if errors.Is(tailErr, context.DeadlineExceeded) || errors.Is(tailErr, context.Canceled) || reqCtx.Err() != nil {
								return nil, wrapError(ErrTimeout, "read timed out", true, tailErr)
							}
							if !errors.Is(tailErr, indexer.ErrDiskSessionNotFound) {
								pushUnique(&partialReasons, "source_unreadable")
							}
						} else if len(tailEvs) > 0 {
							if fillPage {
								rawEvents = append(rawEvents, tailEvs...)
								hasMore = tailMore
							} else {
								hasMore = true
							}
						}
					}
				} else if totalMax > 0 && fromSeq > totalMax {
					// Requested past the DB's indexed tail: check disk first in case new events arrived,
					// and only return an empty DB page if disk has no newer events (or isn't disk-readable).
					tailEvs, tailMore, tailErr := indexer.LoadTranscriptEventsPageFromDisk(reqCtx, provider, canonicalURI, sessionID, fromSeq, limit)
					if tailErr == nil {
						rawEvents = tailEvs
						hasMore = tailMore
						maxSeq = totalMax
						loadedFromDB = true
					} else if errors.Is(tailErr, context.DeadlineExceeded) || errors.Is(tailErr, context.Canceled) || reqCtx.Err() != nil {
						return nil, wrapError(ErrTimeout, "read timed out", true, tailErr)
					} else if errors.Is(tailErr, indexer.ErrDiskSessionNotFound) {
						rawEvents = []store.TranscriptEvent{}
						hasMore = false
						maxSeq = totalMax
						loadedFromDB = true
					}
				}
			}
		} else if gErr != nil && !errors.Is(gErr, sql.ErrNoRows) {
			if reqCtx.Err() != nil {
				return nil, wrapError(ErrTimeout, "read timed out", true, gErr)
			}
			if store.IsSQLiteBusyError(gErr) {
				pushUnique(&partialReasons, "db_busy_fallback")
			} else {
				pushUnique(&partialReasons, "db_unavailable")
			}
		}
	}

	if !loadedFromDB {
		diskEvs, diskMore, diskErr := indexer.LoadTranscriptEventsPageFromDisk(reqCtx, provider, canonicalURI, sessionID, fromSeq, limit)
		if diskErr != nil {
			if errors.Is(diskErr, indexer.ErrDiskSessionNotFound) && !indexer.HasReadableFallbackRoots([]string{provider}) {
				if containsStr(partialReasons, "db_busy_fallback") {
					return nil, wrapError(ErrDBBusy, "state.db is busy and no readable disk fallback exists for provider", true, diskErr)
				}
				if containsStr(partialReasons, "db_version_unsupported") || containsStr(partialReasons, "db_unavailable") {
					return nil, wrapError(ErrAllSourcesUnavailable, "state.db is unavailable and no readable disk fallback exists for provider", false, diskErr)
				}
			}
			return nil, mapDiskReadError(reqCtx, diskErr)
		}
		rawEvents = diskEvs
		hasMore = diskMore
	}

	hCache := indexer.NewHydrationCache()
	defer hCache.Close()

	events := make([]ReadEvent, 0, len(rawEvents))
	remainingChars := maxChars
	stoppedEarly := false

	for idx, rawEv := range rawEvents {
		if reqCtx.Err() != nil {
			return nil, wrapError(ErrTimeout, "read timed out", true, reqCtx.Err())
		}
		text := strings.TrimSpace(rawEv.TextSnippet)
		truncated := false
		budgetExhausted := false

		if idx < dbEventCount {
			sibs := pageSiblings[eventLineKey{
				sessionURI: rawEv.SessionURI,
				rawFile:    strings.TrimSpace(rawEv.RawFile),
				rawOffset:  rawEv.RawOffset,
			}]
			hOpts := indexer.HydrateOptions{
				AuthorizedIDs: authorizedIDs,
				Cache:         hCache,
			}
			if provider == "codex" {
				hOpts.AllowLegacyCodexProjection = true
				if codexPageUpgrades != nil {
					hOpts.CodexUpgradedThrough = codexPageUpgrades[strings.TrimSpace(rawEv.RawFile)]
				}
			}
			hydrated, hErr := indexer.HydrateTranscriptEventTextWithOptions(reqCtx, provider, rawEv, sibs, hOpts)
			if hErr == nil {
				text = hydrated.Text
			} else if errors.Is(hErr, context.DeadlineExceeded) || errors.Is(hErr, context.Canceled) || reqCtx.Err() != nil {
				return nil, wrapError(ErrTimeout, "read timed out", true, hErr)
			} else if errors.Is(hErr, indexer.ErrHydrationUnsupported) {
				if len(rawEv.TextSnippet) >= snippetTruncatedFloorBytes {
					truncated = true
					pushUnique(&partialReasons, "output_truncated")
				}
			} else if errors.Is(hErr, indexer.ErrRawSourceMissing) || errors.Is(hErr, indexer.ErrRawSourceChanged) {
				return nil, wrapError(ErrSourceChanged, "underlying transcript file was removed or modified; please search again", false, hErr)
			} else {
				return nil, wrapError(ErrSourceUnavailable, "underlying transcript file is temporarily unreadable", true, hErr)
			}
		}

		runeCount := utf8.RuneCountInString(text)
		if runeCount > remainingChars {
			pushUnique(&partialReasons, "output_truncated")
			if len(events) == 0 {
				text = clipRunes(text, remainingChars)
				truncated = true
				budgetExhausted = true
			} else {
				stoppedEarly = true
				break
			}
		} else {
			remainingChars -= runeCount
		}

		events = append(events, ReadEvent{
			Seq:         rawEv.Seq,
			TurnID:      rawEv.TurnID,
			Role:        fallbackString(rawEv.Role, "message"),
			Kind:        fallbackString(rawEv.Kind, "message"),
			ToolName:    rawEv.ToolName,
			Text:        text,
			Truncated:   truncated,
			CreatedAtMs: rawEv.CreatedAt,
		})
		if budgetExhausted || len(events) >= limit {
			if idx+1 < len(rawEvents) {
				stoppedEarly = true
			}
			break
		}
	}

	var nextSeq *int
	if len(events) > 0 {
		lastSeq := events[len(events)-1].Seq
		if hasMore || stoppedEarly || (maxSeq > 0 && lastSeq < maxSeq) {
			next := lastSeq + 1
			nextSeq = &next
		}
	}

	return &ReadResponse{
		V:              ProtocolVersion,
		Ok:             true,
		Partial:        len(partialReasons) > 0,
		PartialReasons: partialReasons,
		SessionURI:     canonicalURI,
		Provider:       provider,
		Backend:        BackendBundledRelayTools,
		DBMode:         string(dbMode),
		Events:         events,
		NextSeq:        nextSeq,
	}, nil
}

func mapDiskReadError(ctx context.Context, err error) *Error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || ctx.Err() != nil {
		return wrapError(ErrTimeout, "read timed out", true, err)
	}
	if errors.Is(err, indexer.ErrDiskSessionNotFound) {
		return wrapError(ErrSessionNotFound, "requested session was not found", false, err)
	}
	if errors.Is(err, indexer.ErrRawSourceChanged) {
		return wrapError(ErrSourceChanged, "underlying transcript path is not a valid regular file", false, err)
	}
	if errors.Is(err, indexer.ErrRawSourceUnavailable) {
		return wrapError(ErrSourceUnavailable, "underlying transcript file is temporarily unreadable", true, err)
	}
	return wrapError(ErrInternalError, "failed to load transcript from disk", false, err)
}

type eventLineKey struct {
	sessionURI string
	rawFile    string
	rawOffset  int64
}

func loadEventSiblingsMap(ctx context.Context, st *store.Store, events []store.TranscriptEvent) (map[eventLineKey][]store.TranscriptLineSibling, error) {
	if st == nil || len(events) == 0 {
		return nil, nil
	}
	bySession := make(map[string][]int64)
	for _, ev := range events {
		if strings.TrimSpace(ev.RawFile) != "" && ev.RawOffset >= 0 && ev.RawLen > 0 {
			bySession[ev.SessionURI] = append(bySession[ev.SessionURI], ev.RawOffset)
		}
	}
	out := make(map[eventLineKey][]store.TranscriptLineSibling)
	for uri, offsets := range bySession {
		sibs, err := st.ListTranscriptLineSiblings(ctx, uri, offsets)
		if err != nil {
			return nil, err
		}
		for k, v := range sibs {
			out[eventLineKey{sessionURI: uri, rawFile: k.RawFile, rawOffset: k.RawOffset}] = v
		}
	}
	return out, nil
}

func canonicalHitProvider(h store.SearchHit) string {
	if p := indexer.NormalizeDriverName(h.Driver); p != "" {
		return p
	}
	if p, _, ok := indexer.ParseExactSessionURI(h.SessionURI); ok {
		return indexer.NormalizeDriverName(p)
	}
	return "unknown"
}

type codexUpgradeCacheKey struct {
	sessionURI string
	rawFile    string
}

type codexUpgradeCacheEntry struct {
	offset *int64
}

func loadCodexUpgradedThrough(ctx context.Context, st *store.Store, cache map[codexUpgradeCacheKey]codexUpgradeCacheEntry, sessionURI, rawFile string) (*int64, error) {
	if st == nil {
		return nil, nil
	}
	rawFile = strings.TrimSpace(rawFile)
	if rawFile == "" {
		return nil, nil
	}
	key := codexUpgradeCacheKey{sessionURI: sessionURI, rawFile: rawFile}
	if entry, ok := cache[key]; ok {
		return entry.offset, nil
	}
	off, valid, err := st.GetCodexSourceUpgradeOffset(ctx, sessionURI, rawFile)
	if err != nil {
		// Never cache query errors as "un-upgraded" (nil).
		return nil, err
	}
	var ptr *int64
	if valid {
		v := off
		ptr = &v
	}
	cache[key] = codexUpgradeCacheEntry{offset: ptr}
	return ptr, nil
}

func marshalFilesSliceJSON(files []string) string {
	if len(files) == 0 {
		return ""
	}
	b, err := json.Marshal(files)
	if err != nil {
		return ""
	}
	return string(b)
}

func (r *Reader) tryBoundedSync(ctx context.Context, st *store.Store, dbPath string, providers []string, partialReasons *[]string) (*indexer.SyncReport, bool) {
	syncCtx := ctx
	var syncCancel context.CancelFunc
	if dl, ok := ctx.Deadline(); ok {
		remaining := time.Until(dl)
		if remaining <= minSyncRemainingBudget {
			pushUnique(partialReasons, "sync_budget_exceeded")
			return nil, false
		}
		syncBudget := time.Duration(float64(remaining) * 0.6)
		if maxAllow := remaining - minQueryReserveAfterSync; syncBudget > maxAllow {
			syncBudget = maxAllow
		}
		if syncBudget <= 0 {
			pushUnique(partialReasons, "sync_budget_exceeded")
			return nil, false
		}
		syncCtx, syncCancel = context.WithTimeout(ctx, syncBudget)
		defer syncCancel()
	}

	lock, acquired := indexer.TryAcquireSyncLock(filepath.Dir(dbPath))
	if !acquired {
		pushUnique(partialReasons, "sync_lock_busy")
		return nil, false
	}
	defer lock.Release()

	syncRep, syncErr := indexer.SyncAll(syncCtx, st, indexer.SyncOptions{
		IncludeCloud: false,
		Drivers:      providers,
	})
	if syncErr != nil && errors.Is(syncErr, context.DeadlineExceeded) && ctx.Err() == nil {
		pushUnique(partialReasons, "sync_budget_exceeded")
	} else if syncErr != nil || (syncRep != nil && len(syncRep.Warnings) > 0) {
		pushUnique(partialReasons, "sync_failed")
	}
	if syncRep != nil && syncRep.OversizedDrainPaused > 0 {
		pushUnique(partialReasons, "sync_budget_exceeded")
	}
	return syncRep, true
}

func buildSearchHit(h store.SearchHit, provider, snippetText string, filesMentioned []string, matchedVia string) SearchHit {
	snippet := snippetText
	if len(snippet) > 512 {
		snippet = clipRunes(snippet, 512)
	}
	return SearchHit{
		SessionURI:     h.SessionURI,
		Provider:       provider,
		Title:          h.Title,
		Cwd:            h.Cwd,
		UpdatedAtMs:    h.CreatedAt,
		Seq:            h.Seq,
		Role:           fallbackString(h.Role, "message"),
		Snippet:        snippet,
		MatchedVia:     matchedVia,
		FilesMentioned: filesMentioned,
		FilesModified:  nil,
	}
}

func parseFilesTouched(filesTouchedJSON string) []string {
	var raw []string
	if err := json.Unmarshal([]byte(strings.TrimSpace(filesTouchedJSON)), &raw); err != nil {
		return nil
	}
	var out []string
	for _, item := range raw {
		if s := strings.TrimSpace(item); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func normalizeProviders(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		p := strings.ToLower(strings.TrimSpace(item))
		if p == "" || len(p) > 32 {
			return nil, newError(ErrInvalidRequest, "invalid provider filter", false)
		}
		if _, _, ok := indexer.ParseExactSessionURI("lap://" + p + "/x"); !ok {
			return nil, newError(ErrInvalidRequest, "invalid provider filter", false)
		}
		canon := indexer.NormalizeDriverName(p)
		if !containsStr(out, canon) {
			out = append(out, canon)
		}
	}
	return out, nil
}

func clipRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	n := 0
	for i := range s {
		if n == maxRunes {
			return s[:i]
		}
		n++
	}
	return s
}

func clampInt(val, def, minVal, maxVal int) int {
	if val <= 0 {
		val = def
	}
	if val < minVal {
		return minVal
	}
	if val > maxVal {
		return maxVal
	}
	return val
}

func fallbackString(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func containsStr(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func pushUnique(list *[]string, item string) {
	if !containsStr(*list, item) {
		*list = append(*list, item)
	}
}
