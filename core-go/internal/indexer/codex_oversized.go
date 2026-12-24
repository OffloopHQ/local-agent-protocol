package indexer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"unicode/utf8"
)

const (
	defaultOversizedSkipBytes int64 = 16 * 1024 * 1024  // 16 MiB single-line ceiling (bounds encoding/json token buffer)
	defaultSourceDrainBytes   int64 = 128 * 1024 * 1024 // 128 MiB per-source cumulative drain budget
	maxHeaderSkipLines              = 16                // max lines inspected during Codex header peek
	defaultHeaderDrainBytes   int64 = 16 * 1024 * 1024  // 16 MiB max cumulative drain during Codex header peek
	maxOversizedJSONDepth           = 256               // max container nesting depth for RFC 8259 validator
)

// Package-private test hooks so unit tests can exercise 16 MiB / 128 MiB limits
// with small fixtures without allocating tens of megabytes in CI.
var (
	oversizedLineSkipCapBytes    int64 = defaultOversizedSkipBytes
	sourceOversizedDrainCapBytes int64 = defaultSourceDrainBytes
	headerOversizedDrainCapBytes int64 = defaultHeaderDrainBytes
)

// SetCodexOversizedLimitsForTest temporarily overrides the per-line, per-source,
// and header-probe oversized drain caps for cross-package tests and returns a restore function.
func SetCodexOversizedLimitsForTest(lineCap, sourceCap int64) func() {
	origLine := oversizedLineSkipCapBytes
	origSource := sourceOversizedDrainCapBytes
	origHeader := headerOversizedDrainCapBytes
	oversizedLineSkipCapBytes = lineCap
	sourceOversizedDrainCapBytes = sourceCap
	headerOversizedDrainCapBytes = lineCap
	return func() {
		oversizedLineSkipCapBytes = origLine
		sourceOversizedDrainCapBytes = origSource
		headerOversizedDrainCapBytes = origHeader
	}
}

type boundedLineStatus int

const (
	lineOK boundedLineStatus = iota
	lineOversizedSkipped
	lineOversizedRejected
	lineOversizedIncomplete
	lineDrainLimitExceeded
)

type oversizedLineClassifier func(stream *oversizedLineStream) (accepted bool, err error)

var (
	errOversizedIncompleteEOF = errors.New("oversized line reached EOF without newline")
	errOversizedDrainLimit    = errors.New("oversized line exceeded drain byte ceiling")
	errOversizedInvalidJSON   = errors.New("oversized line failed strict JSON validation")
)

// stripSingleLineEnding removes at most one trailing LF and at most one
// immediately preceding CR. Never strips arbitrary runs of trailing CR bytes.
func stripSingleLineEnding(b []byte) []byte {
	if n := len(b); n > 0 && b[n-1] == '\n' {
		b = b[:n-1]
		if m := len(b); m > 0 && b[m-1] == '\r' {
			b = b[:m-1]
		}
	}
	return b
}

// readBoundedLineClassified reads one newline-delimited JSONL record whose
// content (excluding at most one trailing \r\n) is bounded by maxContentBytes.
// When content exceeds maxContentBytes:
//   - If classifier is nil or maxDrainBytes <= 0, stops immediately without draining.
//   - Otherwise streams the already-buffered prefix, the overflowing chunk, and
//     subsequent ReadSlice chunks (each consumed exactly once, checking ctx.Err()
//     on every chunk) into classifier up to maxDrainBytes.
//
// Returns (trimmedLine, rawByteLen, hasNewline, status, err).
// Callers receiving lineOversizedRejected or lineDrainLimitExceeded must stop
// scanning the current file because the underlying reader may sit mid-line.
func readBoundedLineClassified(
	ctx context.Context,
	r *bufio.Reader,
	maxContentBytes int,
	maxDrainBytes int64,
	classifier oversizedLineClassifier,
) ([]byte, int64, bool, boundedLineStatus, error) {
	var buf bytes.Buffer
	var totalBytes int64
	hasNewline := false
	// Allow up to 2 extra raw bytes while buffering so a maxContentBytes line
	// terminated by \r\n is still classified as lineOK after stripping \r\n.
	rawBufCap := maxContentBytes + 2

	for {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, totalBytes, hasNewline, lineOversizedRejected, err
			}
		}
		frag, err := r.ReadSlice('\n')
		totalBytes += int64(len(frag))
		if len(frag) > 0 && frag[len(frag)-1] == '\n' {
			hasNewline = true
		}

		if buf.Len()+len(frag) <= rawBufCap {
			buf.Write(frag)
			if errors.Is(err, bufio.ErrBufferFull) {
				continue
			}
			if err != nil && !errors.Is(err, io.EOF) {
				return nil, totalBytes, hasNewline, lineOversizedRejected, err
			}
			raw := buf.Bytes()
			trimmed := stripSingleLineEnding(raw)
			if len(trimmed) <= maxContentBytes {
				return trimmed, totalBytes, hasNewline, lineOK, err
			}
			if !hasNewline {
				return nil, totalBytes, false, lineOversizedIncomplete, io.EOF
			}
			if classifier == nil || maxDrainBytes <= 0 {
				return nil, totalBytes, true, lineOversizedRejected, nil
			}
			if totalBytes > maxDrainBytes {
				return nil, totalBytes, true, lineDrainLimitExceeded, nil
			}
			return runOversizedClassifier(&oversizedLineStream{
				ctx:           ctx,
				r:             r,
				prefix1:       raw,
				totalBytes:    totalBytes,
				maxDrainBytes: maxDrainBytes,
			}, classifier)
		}

		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, bufio.ErrBufferFull) {
			return nil, totalBytes, hasNewline, lineOversizedRejected, err
		}
		if !hasNewline && errors.Is(err, io.EOF) {
			return nil, totalBytes, false, lineOversizedIncomplete, io.EOF
		}
		if classifier == nil || maxDrainBytes <= 0 {
			return nil, totalBytes, hasNewline, lineOversizedRejected, nil
		}
		if totalBytes > maxDrainBytes {
			return nil, totalBytes, hasNewline, lineDrainLimitExceeded, nil
		}

		prefix1 := buf.Bytes()
		prefix2 := append([]byte(nil), frag...)
		return runOversizedClassifier(&oversizedLineStream{
			ctx:           ctx,
			r:             r,
			prefix1:       prefix1,
			prefix2:       prefix2,
			totalBytes:    totalBytes,
			maxDrainBytes: maxDrainBytes,
		}, classifier)
	}
}

func runOversizedClassifier(stream *oversizedLineStream, classifier oversizedLineClassifier) ([]byte, int64, bool, boundedLineStatus, error) {
	accepted, clsErr := classifier(stream)
	err := stream.readErr
	if err == nil {
		err = clsErr
	}
	if err != nil {
		if errors.Is(err, errOversizedDrainLimit) {
			return nil, stream.totalBytes, stream.sawLF, lineDrainLimitExceeded, nil
		}
		if errors.Is(err, errOversizedIncompleteEOF) {
			return nil, stream.totalBytes, false, lineOversizedIncomplete, io.EOF
		}
		if errors.Is(err, errOversizedInvalidJSON) {
			return nil, stream.totalBytes, stream.sawLF, lineOversizedRejected, nil
		}
		return nil, stream.totalBytes, stream.sawLF, lineOversizedRejected, err
	}
	if !accepted || !stream.sawLF || stream.invalidUTF8 {
		return nil, stream.totalBytes, stream.sawLF, lineOversizedRejected, nil
	}
	return nil, stream.totalBytes, true, lineOversizedSkipped, nil
}

// codexNextDrainCap computes the effective per-line drain ceiling for the next
// record given totalDrained bytes already consumed for this source, along with
// whether the effective cap is constrained by remaining cumulative source budget
// rather than the per-line hard ceiling.
func codexNextDrainCap(totalDrained int64) (lineCap int64, budgetLimited bool) {
	rem := sourceOversizedDrainCapBytes - totalDrained
	if rem < oversizedLineSkipCapBytes {
		budgetLimited = true
		if rem <= 0 {
			// Force any >1 MiB line to hit lineDrainLimitExceeded while still
			// allowing normal <=1 MiB lines to succeed.
			return 1, true
		}
		return rem, true
	}
	return oversizedLineSkipCapBytes, false
}

// oversizedLineStream implements io.Reader over a single JSONL physical line,
// feeding prefix1, prefix2, and subsequent r.ReadSlice('\n') chunks each once,
// enforcing ctx cancellation, maxDrainBytes, newline termination, and strict
// streaming UTF-8 validation (including multi-byte runes split across chunks).
// Only LF ('\n') terminates the stream; CR ('\r') is passed to encoding/json
// (legal JSON whitespace outside strings, rejected control char inside strings).
type oversizedLineStream struct {
	ctx           context.Context
	r             *bufio.Reader
	prefix1       []byte
	prefix2       []byte
	cur           []byte
	totalBytes    int64
	maxDrainBytes int64
	sawLF         bool
	done          bool
	skipUTF8Check bool
	invalidUTF8   bool
	readErr       error
	utf8Carry     [utf8.UTFMax]byte
	carryLen      int
}

func (s *oversizedLineStream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for len(s.cur) == 0 {
		if s.readErr != nil {
			return 0, s.readErr
		}
		if s.done {
			if !s.skipUTF8Check && s.carryLen > 0 {
				s.invalidUTF8 = true
				s.readErr = errOversizedInvalidJSON
				return 0, s.readErr
			}
			return 0, io.EOF
		}
		if err := s.refill(); err != nil {
			return 0, err
		}
	}
	n := copy(p, s.cur)
	s.cur = s.cur[n:]
	return n, nil
}

func (s *oversizedLineStream) refill() error {
	var raw []byte
	switch {
	case len(s.prefix1) > 0:
		raw, s.prefix1 = s.prefix1, nil
	case len(s.prefix2) > 0:
		raw, s.prefix2 = s.prefix2, nil
	default:
		if s.ctx != nil {
			if err := s.ctx.Err(); err != nil {
				s.readErr = err
				return err
			}
		}
		frag, err := s.r.ReadSlice('\n')
		s.totalBytes += int64(len(frag))
		if s.totalBytes > s.maxDrainBytes {
			s.readErr = errOversizedDrainLimit
			return s.readErr
		}
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
			if errors.Is(err, io.EOF) {
				if len(frag) == 0 || frag[len(frag)-1] != '\n' {
					s.readErr = errOversizedIncompleteEOF
					return s.readErr
				}
			} else {
				s.readErr = err
				return err
			}
		}
		raw = frag
	}

	if len(raw) > 0 && raw[len(raw)-1] == '\n' {
		raw = raw[:len(raw)-1]
		s.sawLF = true
		s.done = true
	}
	if !s.skipUTF8Check && !s.validateUTF8Chunk(raw) {
		s.invalidUTF8 = true
		s.readErr = errOversizedInvalidJSON
		return s.readErr
	}
	s.cur = raw
	return nil
}

// validateUTF8Chunk validates strict UTF-8 across arbitrary chunk boundaries.
// Legitimate U+FFFD (\xef\xbf\xbd) decodes with size == 3 and is accepted;
// invalid byte sequences decode as (utf8.RuneError, 1) and are rejected.
func (s *oversizedLineStream) validateUTF8Chunk(chunk []byte) bool {
	if len(chunk) == 0 {
		return true
	}
	i := 0
	if s.carryLen > 0 {
		need := utf8.UTFMax - s.carryLen
		if need > len(chunk) {
			need = len(chunk)
		}
		var tmp [utf8.UTFMax * 2]byte
		copy(tmp[:], s.utf8Carry[:s.carryLen])
		copy(tmp[s.carryLen:], chunk[:need])
		comb := tmp[:s.carryLen+need]
		if !utf8.FullRune(comb) {
			copy(s.utf8Carry[:], comb)
			s.carryLen = len(comb)
			return true
		}
		r, sz := utf8.DecodeRune(comb)
		if r == utf8.RuneError && sz == 1 {
			return false
		}
		i = sz - s.carryLen
		s.carryLen = 0
	}
	for i < len(chunk) {
		if chunk[i] < utf8.RuneSelf {
			i++
			continue
		}
		rem := chunk[i:]
		if !utf8.FullRune(rem) {
			s.carryLen = copy(s.utf8Carry[:], rem)
			return true
		}
		r, sz := utf8.DecodeRune(rem)
		if r == utf8.RuneError && sz == 1 {
			return false
		}
		i += sz
	}
	return true
}

// isCodexTopIdentityKey returns true for any top-level JSON key that could carry
// or alias session identity in a Codex JSONL rollout record.
func isCodexTopIdentityKey(k string) bool {
	return strings.EqualFold(k, "id") ||
		strings.EqualFold(k, "session_id") ||
		strings.EqualFold(k, "sessionId") ||
		strings.EqualFold(k, "thread_id")
}

// classifyOversizedCodexCompacted strictly validates via Go's stdlib encoding/json
// token decoder + streaming UTF-8 checker that an oversized physical line (bounded
// by oversizedLineSkipCapBytes, default 16 MiB, so transient token buffers stay
// strictly capped without maintaining a custom RFC 8259 lexer) is a single RFC 8259
// JSON object with valid UTF-8, exact top-level "type": "compacted" (no case/escape
// duplicate "type" keys, no top-level identity keys), container depth <=
// maxOversizedJSONDepth, and no trailing tokens after '}'.
func classifyOversizedCodexCompacted(s *oversizedLineStream) (bool, error) {
	dec := json.NewDecoder(s)
	dec.UseNumber()

	tok, err := dec.Token()
	if err != nil {
		return false, classifyDecodeErr(s, err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return false, nil
	}

	typeKeyCount := 0
	sawValidCompacted := false

	for dec.More() {
		ktok, err := dec.Token()
		if err != nil {
			return false, classifyDecodeErr(s, err)
		}
		k, ok := ktok.(string)
		if !ok || isCodexTopIdentityKey(k) {
			return false, nil
		}
		if strings.EqualFold(k, "type") {
			typeKeyCount++
			if typeKeyCount > 1 || k != "type" {
				return false, nil
			}
			vtok, err := dec.Token()
			if err != nil {
				return false, classifyDecodeErr(s, err)
			}
			v, ok := vtok.(string)
			if !ok || v != "compacted" {
				return false, nil
			}
			sawValidCompacted = true
			continue
		}
		if err := skipDecoderValue(dec, 1); err != nil {
			return false, classifyDecodeErr(s, err)
		}
	}

	endTok, err := dec.Token()
	if err != nil {
		return false, classifyDecodeErr(s, err)
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
		return false, nil
	}
	// Drain trailing whitespace until physical LF and reject any trailing token.
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return false, classifyDecodeErr(s, err)
	}
	return sawValidCompacted && typeKeyCount == 1 && !s.invalidUTF8, nil
}

func classifyDecodeErr(s *oversizedLineStream, err error) error {
	if s.readErr != nil {
		return s.readErr
	}
	var synErr *json.SyntaxError
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, errOversizedInvalidJSON) || errors.As(err, &synErr) {
		return nil
	}
	return err
}

func skipDecoderValue(dec *json.Decoder, depth int) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	return skipDecoderContainer(dec, delim, depth)
}

func skipDecoderContainer(dec *json.Decoder, delim json.Delim, depth int) error {
	if depth >= maxOversizedJSONDepth {
		return errOversizedInvalidJSON
	}
	switch delim {
	case '{':
		for dec.More() {
			ktok, err := dec.Token()
			if err != nil {
				return err
			}
			if _, ok := ktok.(string); !ok {
				return errOversizedInvalidJSON
			}
			if err := skipDecoderValue(dec, depth+1); err != nil {
				return err
			}
		}
		endTok, err := dec.Token()
		if err != nil {
			return err
		}
		if d, ok := endTok.(json.Delim); !ok || d != '}' {
			return errOversizedInvalidJSON
		}
		return nil
	case '[':
		for dec.More() {
			if err := skipDecoderValue(dec, depth+1); err != nil {
				return err
			}
		}
		endTok, err := dec.Token()
		if err != nil {
			return err
		}
		if d, ok := endTok.(json.Delim); !ok || d != ']' {
			return errOversizedInvalidJSON
		}
		return nil
	default:
		return errOversizedInvalidJSON
	}
}

// jsonlScanStop classifies why a jsonlStreamScanner terminated.
type jsonlScanStop int

const (
	scanStopEOF jsonlScanStop = iota
	scanStopTruncatedTail
	scanStopOversizedIncomplete
	scanStopDrainBudget
	scanStopOversizedRejected
	scanStopIdentityConflict
	scanStopReadErr
)

// jsonlStreamScanner unifies bounded JSONL line reading, verified oversized
// Codex compacted skipping, cumulative drain budgeting, truncated EOF tail
// handling, and optional Codex session_meta identity verification across
// Sync, Disk Page Read, Disk Full Read, and Fallback Search.
type jsonlStreamScanner struct {
	ctx                 context.Context
	r                   *bufio.Reader
	allowCodexCompacted bool
	metaCheck           *codexSessionMetaChecker

	curOffset        int64
	totalDrained     int64
	oversizedSkipped int
	eof              bool

	stop    jsonlScanStop
	stopErr error
}

func newJSONLStreamScanner(ctx context.Context, src io.Reader, startOffset int64, allowCodexCompacted bool, metaCheck *codexSessionMetaChecker) *jsonlStreamScanner {
	return &jsonlStreamScanner{
		ctx:                 ctx,
		r:                   bufio.NewReaderSize(src, 64*1024),
		allowCodexCompacted: allowCodexCompacted,
		metaCheck:           metaCheck,
		curOffset:           startOffset,
	}
}

// Next returns the next valid non-empty JSONL line, transparently skipping
// verified oversized Codex compacted records and enforcing metaCheck.
func (sc *jsonlStreamScanner) Next() (rawLine, bool) {
	for {
		if sc.eof {
			sc.stop = scanStopEOF
			return rawLine{}, false
		}
		if sc.ctx != nil {
			if err := sc.ctx.Err(); err != nil {
				sc.stop = scanStopReadErr
				sc.stopErr = err
				return rawLine{}, false
			}
		}
		lineOffset := sc.curOffset

		var (
			classifier    oversizedLineClassifier
			lineCap       int64
			budgetLimited bool
		)
		if sc.allowCodexCompacted {
			classifier = classifyOversizedCodexCompacted
			lineCap, budgetLimited = codexNextDrainCap(sc.totalDrained)
		}

		trimmed, rawByteLen, hasNewline, status, readErr := readBoundedLineClassified(sc.ctx, sc.r, maxRawHydrateBytes, lineCap, classifier)
		if sc.ctx != nil {
			if err := sc.ctx.Err(); err != nil {
				sc.stop = scanStopReadErr
				sc.stopErr = err
				return rawLine{}, false
			}
		}

		switch status {
		case lineOversizedSkipped:
			sc.curOffset += rawByteLen
			sc.totalDrained += rawByteLen
			sc.oversizedSkipped++
			if readErr != nil && errors.Is(readErr, io.EOF) {
				sc.eof = true
				sc.stop = scanStopEOF
				return rawLine{}, false
			}
			continue
		case lineOversizedIncomplete:
			sc.stop = scanStopOversizedIncomplete
			return rawLine{}, false
		case lineDrainLimitExceeded:
			if budgetLimited {
				sc.stop = scanStopDrainBudget
				return rawLine{}, false
			}
			sc.stop = scanStopOversizedRejected
			sc.stopErr = ErrRawSourceUnavailable
			return rawLine{}, false
		case lineOversizedRejected:
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				sc.stop = scanStopReadErr
				sc.stopErr = readErr
				return rawLine{}, false
			}
			sc.stop = scanStopOversizedRejected
			sc.stopErr = ErrRawSourceUnavailable
			return rawLine{}, false
		}

		if rawByteLen > 0 {
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				sc.stop = scanStopReadErr
				sc.stopErr = readErr
				return rawLine{}, false
			}
			if !hasNewline && errors.Is(readErr, io.EOF) && len(trimmed) > 0 && !json.Valid(trimmed) {
				sc.stop = scanStopTruncatedTail
				return rawLine{}, false
			}
			sc.curOffset += rawByteLen
			if errors.Is(readErr, io.EOF) {
				sc.eof = true
			}
			if len(trimmed) == 0 {
				continue
			}
			if sc.metaCheck != nil && !sc.metaCheck.checkLine(trimmed) {
				sc.stop = scanStopIdentityConflict
				sc.stopErr = ErrRawSourceChanged
				return rawLine{}, false
			}
			return rawLine{
				Data:      trimmed,
				RawOffset: lineOffset,
				RawLen:    int64(len(trimmed)),
			}, true
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				sc.eof = true
				sc.stop = scanStopEOF
				return rawLine{}, false
			}
			sc.stop = scanStopReadErr
			sc.stopErr = readErr
			return rawLine{}, false
		}
	}
}

// VerifyRemainingCodexIdentity finishes bounded identity verification for
// filename-fallback Codex files whose session_meta has not been seen yet.
// Returns nil immediately when metaCheck is nil or primarySeen is already true.
func (sc *jsonlStreamScanner) VerifyRemainingCodexIdentity() error {
	if sc.metaCheck == nil || sc.metaCheck.primarySeen {
		return nil
	}
	for {
		if _, ok := sc.Next(); !ok {
			switch sc.stop {
			case scanStopEOF:
				return nil
			case scanStopIdentityConflict:
				return ErrRawSourceChanged
			case scanStopReadErr:
				if sc.ctx != nil && sc.ctx.Err() != nil {
					return sc.ctx.Err()
				}
				return ErrRawSourceUnavailable
			default:
				return ErrRawSourceUnavailable
			}
		}
		if sc.metaCheck.primarySeen {
			return nil
		}
	}
}
