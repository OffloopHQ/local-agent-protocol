package indexer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func makeOversizedCodexCompactedLine(minBytes int, suffix string) string {
	padLen := max(minBytes, maxRawHydrateBytes+256)
	return fmt.Sprintf(
		`{"timestamp":"2026-12-23T12:00:00Z","ordinal":1,"type":"compacted","payload":{"nested":{"type":"session_meta","id":"nested_ignored"},"encrypted_content":%q,"note":"utf8-中文-\"esc\"-\u4e2d"%s}}`,
		strings.Repeat("E", padLen), suffix,
	)
}

func TestCodexOversizedCompactedEndToEndParity(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(env.tmp, "claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(env.tmp, "claude-app"))
	t.Setenv("LAP_ANTIGRAVITY_HOME", filepath.Join(env.tmp, "agy"))
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(env.tmp, "agy"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("LAP_TRANSCRIPT_RETENTION_DAYS", "")
	st := env.openStore()

	threadID := "019d2b24-cc01-7000-8000-000000000001"
	sessionURI := "lap://codex/" + threadID
	// CRLF on compacted line l2 and LF on others exercises mixed EOL offset precision.
	raw := codexMetaLine("2026-12-23T12:00:00Z", threadID, "/repo/compact") + "\n" +
		codexMsgLine("2026-12-23T12:00:01Z", "msg_1", "user", "beforeCompactedNeedle") + "\n" +
		makeOversizedCodexCompactedLine(maxRawHydrateBytes+4096, "") + "\r\n" +
		codexToolCallLine("2026-12-23T12:00:03Z", "ctc_after", "call_after", "exec", "echo afterCompactedToolNeedle") + "\n" +
		codexToolOutLine("2026-12-23T12:00:04Z", "call_after", "afterCompactedOutputNeedle") + "\n" +
		makeOversizedCodexCompactedLine(maxRawHydrateBytes+1024, "") + "\n"
	filePath := env.writeRollout("rollout-2026-12-23T12-00-00-"+threadID+".jsonl", raw)

	// 1. SyncAll indexes all 3 real events across both >1 MiB compacted lines.
	rep, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}})
	if err != nil || rep.OversizedCompactedSkipped != 2 || rep.EventsIndexed != 3 {
		t.Fatalf("SyncAll mismatch: rep=%+v err=%v", rep, err)
	}
	dbEvs, err := st.ListTranscriptEvents(ctx, sessionURI)
	if err != nil || len(dbEvs) != 3 || dbEvs[0].Seq != 1 || dbEvs[1].Seq != 2 || dbEvs[2].Seq != 3 ||
		dbEvs[1].TextSnippet != "exec echo afterCompactedToolNeedle" || dbEvs[2].TextSnippet != "afterCompactedOutputNeedle" {
		t.Fatalf("unexpected DB events: %+v err=%v", dbEvs, err)
	}

	// 2. Strict live hydration succeeds on every event before AND after CRLF compacted line.
	for i, ev := range dbEvs {
		if hyd, hErr := HydrateTranscriptEventText(ctx, "codex", ev, nil); hErr != nil || hyd.Text != ev.TextSnippet {
			t.Fatalf("Hydrate[%d] failed: hyd=%+v err=%v", i, hyd, hErr)
		}
	}

	// 3. Disk paged read and full disk read match DB events identically.
	diskPage, hasMore, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", sessionURI, threadID, 1, 10)
	if err != nil || hasMore || len(diskPage) != 3 {
		t.Fatalf("LoadTranscriptEventsPageFromDisk: len=%d hasMore=%v err=%v", len(diskPage), hasMore, err)
	}
	for i := range dbEvs {
		if diskPage[i].Seq != dbEvs[i].Seq || diskPage[i].RawOffset != dbEvs[i].RawOffset || diskPage[i].RawLen != dbEvs[i].RawLen {
			t.Fatalf("disk vs DB mismatch at %d: disk=%+v db=%+v", i, diskPage[i], dbEvs[i])
		}
	}
	if fullDisk, err := loadCodexEventsFromDisk(ctx, sessionURI, filePath); err != nil || len(fullDisk) != 3 {
		t.Fatalf("loadCodexEventsFromDisk: len=%d err=%v", len(fullDisk), err)
	}

	// 4. Fallback search (both auto/rg and pure-Go) finds needle after compacted with exact Seq=3 & Incomplete=false.
	if fbRes, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{Query: "afterCompactedOutputNeedle", Drivers: []string{"codex"}, Limit: 5}); err != nil || fbRes.Incomplete || len(fbRes.Hits) != 1 || fbRes.Hits[0].Seq != 3 {
		t.Fatalf("FallbackSearch mismatch: res=%+v err=%v", fbRes, err)
	}
	if goHits, goInc := fallbackSearchGoScan(ctx, fallbackSearchRoots("codex", nil), "afterCompactedOutputNeedle", store.SearchOpts{Drivers: []string{"codex"}}, 5, 3); goInc || len(goHits) != 1 || goHits[0].Seq != 3 || goHits[0].RawOffset != dbEvs[2].RawOffset {
		t.Fatalf("fallbackSearchGoScan mismatch: hits=%+v inc=%v", goHits, goInc)
	}
}

func TestCodexOversizedClassifierStrictRFC8259(t *testing.T) {
	ctx := context.Background()
	const tinyCap, drainCap = 32, 8192
	pad60, pad120 := strings.Repeat("a", 60), strings.Repeat("e", 120)

	cases := []struct {
		name       string
		line       string
		wantStatus boundedLineStatus
	}{
		{"valid compacted LF", `{"timestamp":"2026-12-23T00:00:00Z","type":"compacted","payload":{"arr":[0,-1,1.25e-3,true,false,null,"中文\"esc\"\u4e2d"],"obj":{"type":"session_meta"}}}` + "\n", lineOversizedSkipped},
		{"valid compacted CRLF", `{"type":"compacted","payload":"` + pad120 + `"}` + "\r\n", lineOversizedSkipped},
		{"valid compacted type at end", `{"payload":"` + pad120 + `","type":"compacted"}` + "\n", lineOversizedSkipped},
		{"valid number followed by CR then closing brace", `{"type":"compacted","padding":"` + pad60 + `","n":1` + "\r" + `}` + "\n", lineOversizedSkipped},
		{"valid number followed by CR then comma", `{"type":"compacted","n":1` + "\r" + `,"padding":"` + pad60 + `"}` + "\n", lineOversizedSkipped},
		{"reject number followed by CR then illegal char", `{"type":"compacted","padding":"` + pad60 + `","n":1` + "\r" + `X}` + "\n", lineOversizedRejected},
		{"valid native UTF-8 replacement char U+FFFD", `{"type":"compacted","padding":"` + pad60 + "\xef\xbf\xbd" + `"}` + "\n", lineOversizedSkipped},
		{"valid escaped U+FFFD", `{"type":"compacted","padding":"` + pad60 + `\ufffd"}` + "\n", lineOversizedSkipped},
		{"reject response_item", `{"type":"response_item","payload":"` + pad120 + `"}` + "\n", lineOversizedRejected},
		{"reject session_meta", `{"type":"session_meta","payload":"` + pad120 + `"}` + "\n", lineOversizedRejected},
		{"reject duplicate type smuggling", `{"type":"compacted","payload":"` + pad120 + `","type":"session_meta"}` + "\n", lineOversizedRejected},
		{"reject case-variant duplicate Type", `{"type":"compacted","payload":"` + pad120 + `","Type":"compacted"}` + "\n", lineOversizedRejected},
		{"reject escaped duplicate type", `{"\u0074ype":"compacted","payload":"` + pad120 + `","type":"session_meta"}` + "\n", lineOversizedRejected},
		{"reject non-exact type value casing", `{"type":"Compacted","payload":"` + pad120 + `"}` + "\n", lineOversizedRejected},
		{"reject top-level id identity key", `{"type":"compacted","id":"evil","payload":"` + pad120 + `"}` + "\n", lineOversizedRejected},
		{"reject escaped top-level session_id", `{"type":"compacted","\u0073ession_id":"evil","payload":"` + pad120 + `"}` + "\n", lineOversizedRejected},
		{"reject nested type compacted without top-level type", `{"payload":{"type":"compacted","blob":"` + pad120 + `"}}` + "\n", lineOversizedRejected},
		{"reject trailing garbage after object", `{"type":"compacted","payload":"` + pad120 + `"} trailing` + "\n", lineOversizedRejected},
		{"reject concatenated second object", `{"type":"compacted","payload":"` + pad120 + `"}{"type":"session_meta"}` + "\n", lineOversizedRejected},
		{"reject leading zero number", `{"type":"compacted","n":01,"payload":"` + pad120 + `"}` + "\n", lineOversizedRejected},
		{"reject trailing comma in array", `{"type":"compacted","arr":[1,],"payload":"` + pad120 + `"}` + "\n", lineOversizedRejected},
		{"reject unescaped control char in string", "{\"type\":\"compacted\",\"payload\":\"" + pad60 + "\x01" + pad60 + "\"}\n", lineOversizedRejected},
		{"reject invalid UTF-8 in string", "{\"type\":\"compacted\",\"payload\":\"" + pad60 + "\xff\xfe" + pad60 + "\"}\n", lineOversizedRejected},
		{"reject bare CR inside string", "{\"type\":\"compacted\",\"payload\":\"" + pad60 + "\r" + pad60 + "\"}\n", lineOversizedRejected},
		{"reject excessive nesting depth > 256", `{"type":"compacted","d":` + strings.Repeat("[", 260) + strings.Repeat("]", 260) + `}` + "\n", lineOversizedRejected},
		{"incomplete EOF without newline", `{"type":"compacted","payload":"` + pad120 + `"}`, lineOversizedIncomplete},
		{"exceeds drain cap", `{"type":"compacted","payload":"` + strings.Repeat("e", drainCap+100) + `"}` + "\n", lineDrainLimitExceeded},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, chunkSize := range []int{0, 19} {
				var src io.Reader = strings.NewReader(tc.line)
				if chunkSize > 0 {
					src = &fixedChunkReader{data: []byte(tc.line), chunk: chunkSize}
				}
				_, rawLen, _, status, err := readBoundedLineClassified(ctx, bufio.NewReaderSize(src, 16), tinyCap, drainCap, classifyOversizedCodexCompacted)
				if status != tc.wantStatus {
					t.Fatalf("chunk=%d: got status=%v (err=%v rawLen=%d), want %v", chunkSize, status, err, rawLen, tc.wantStatus)
				}
				if tc.wantStatus == lineOversizedSkipped && rawLen != int64(len(tc.line)) {
					t.Fatalf("chunk=%d: rawLen=%d != len(line)=%d", chunkSize, rawLen, len(tc.line))
				}
			}
		})
	}
}

type fixedChunkReader struct {
	data  []byte
	pos   int
	chunk int
}

func (r *fixedChunkReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := min(r.chunk, len(p), len(r.data)-r.pos)
	if r.chunk <= 0 {
		n = min(len(p), len(r.data)-r.pos)
	}
	copy(p[:n], r.data[r.pos:r.pos+n])
	r.pos += n
	return n, nil
}

func TestCodexOversizedLineLengthBoundariesAndEOL(t *testing.T) {
	ctx := context.Background()
	const capBytes = 64
	exact, minus1, plus1 := strings.Repeat("a", capBytes), strings.Repeat("a", capBytes-1), strings.Repeat("a", capBytes+1)

	for _, tc := range []struct {
		name, raw, wantTrim string
		wantStatus          boundedLineStatus
	}{
		{"cap-1 LF", minus1 + "\n", minus1, lineOK},
		{"cap LF", exact + "\n", exact, lineOK},
		{"cap CRLF", exact + "\r\n", exact, lineOK},
		{"cap EOF no NL", exact, exact, lineOK},
		{"cap CR CR LF strips only one CR", minus1 + "\r\r\n", minus1 + "\r", lineOK},
		{"cap+1 LF rejected", plus1 + "\n", "", lineOversizedRejected},
		{"cap+1 CRLF rejected", plus1 + "\r\n", "", lineOversizedRejected},
		{"cap+1 EOF incomplete", plus1, "", lineOversizedIncomplete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trimmed, rawLen, _, status, _ := readBoundedLineClassified(ctx, bufio.NewReaderSize(strings.NewReader(tc.raw), 32), capBytes, 0, nil)
			if status != tc.wantStatus || (status == lineOK && (string(trimmed) != tc.wantTrim || rawLen != int64(len(tc.raw)))) {
				t.Fatalf("got status=%v trimmed=%q rawLen=%d want %v %q %d", status, string(trimmed), rawLen, tc.wantStatus, tc.wantTrim, len(tc.raw))
			}
		})
	}
}

func TestCodexHeaderPeekOversizedCompactedAndBudget(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)

	compacted := makeOversizedCodexCompactedLine(maxRawHydrateBytes+128, "")
	metaID := "019d2b24-hd01-7000-8000-000000000001"
	// 1. Line 0 >1 MiB compacted + Line 1 session_meta -> resolves canonical ID cleanly.
	if hdr := peekCodexJSONLHeaderMetaFromReader(ctx, strings.NewReader(compacted+"\n"+codexMetaLine("2026-12-23T01:00:00Z", metaID, "/repo/h1")+"\n")); hdr.Unreadable || hdr.ID != metaID || hdr.Cwd != "/repo/h1" {
		t.Fatalf("line-0 compacted skip failed: %+v", hdr)
	}

	// 2. Line 0 >1 MiB session_meta -> Unreadable=true (never skipped!).
	bigMeta := fmt.Sprintf(`{"type":"session_meta","payload":{"id":"evil","pad":%q}}`, strings.Repeat("M", maxRawHydrateBytes+128)) + "\n" +
		`{"type":"session_meta","payload":{"id":"fallback_second"}}` + "\n"
	if hdr := peekCodexJSONLHeaderMetaFromReader(ctx, strings.NewReader(bigMeta)); !hdr.Unreadable || hdr.ID != "" {
		t.Fatalf("oversized session_meta must fail closed: %+v", hdr)
	}

	// 3. Normal >16-line headerless file AND >16-line headerless file with verified compacted keep Unreadable=false.
	if hdr := peekCodexJSONLHeaderMetaFromReader(ctx, strings.NewReader(codexFillerLines(maxHeaderSkipLines+4))); hdr.Unreadable || hdr.ID != "" {
		t.Fatalf("normal >16-line headerless file must keep Unreadable=false: %+v", hdr)
	}
	if hdr := peekCodexJSONLHeaderMetaFromReader(ctx, strings.NewReader(compacted+"\n"+codexFillerLines(maxHeaderSkipLines+4))); hdr.Unreadable || hdr.ID != "" {
		t.Fatalf("compacted + >16-line headerless file must keep Unreadable=false: %+v", hdr)
	}

	// 4. fastDiscoverCodexJSONL & FallbackSearch fail closed on unreadable oversized header.
	env.writeRollout("rollout-2026-12-23T01-00-00-unreadable-discover-id.jsonl", bigMeta)
	for _, s := range fastDiscoverCodexJSONL(ctx, env.codexHome, 10) {
		if strings.Contains(s.SessionURI, "unreadable-discover-id") {
			t.Fatalf("fastDiscoverCodexJSONL must not fall back to filename ID on unreadable header: %+v", s)
		}
	}
	if fbRes, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{Query: "fallback_second", Drivers: []string{"codex"}, Limit: 5}); err != nil || !fbRes.Incomplete || len(fbRes.Hits) != 0 {
		t.Fatalf("FallbackSearch must report Incomplete=true & 0 hits: res=%+v err=%v", fbRes, err)
	}
	if goHits, goInc := fallbackSearchGoScan(ctx, fallbackSearchRoots("codex", nil), "fallback_second", store.SearchOpts{Drivers: []string{"codex"}}, 5, 3); !goInc || len(goHits) != 0 {
		t.Fatalf("fallbackSearchGoScan must report Incomplete=true & 0 hits: hits=%+v inc=%v", goHits, goInc)
	}
}

func TestCodexOversizedIncompleteTailAndMidDrainCancel(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	id := "019d2b24-tl01-7000-8000-000000000001"
	uri := "lap://codex/" + id
	prefix := codexMetaLine("2026-12-23T10:00:00Z", id, "/repo") + "\n" +
		codexMsgLine("2026-12-23T10:00:01Z", "m1", "user", "beforeIncompleteTail") + "\n"
	compactedNoNL := makeOversizedCodexCompactedLine(maxRawHydrateBytes+128, "")

	// Step 1: Valid prefix + unterminated >1 MiB compacted line.
	fp := env.writeRollout("rollout-2026-12-23T10-00-00-"+id+".jsonl", prefix+compactedNoNL)
	if rep1, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep1.EventsIndexed != 1 || rep1.OversizedCompactedSkipped != 0 {
		t.Fatalf("step 1 mismatch: rep1=%+v err=%v", rep1, err)
	}
	if src1, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+fp); err != nil || src1.CursorToken != fmt.Sprintf("%d", len(prefix)) {
		t.Fatalf("cursor must stop before incomplete tail (%d), got %+v err=%v", len(prefix), src1, err)
	}
	if _, lErr := loadCodexEventsFromDisk(ctx, uri, fp); !errors.Is(lErr, ErrRawSourceUnavailable) {
		t.Fatalf("expected ErrRawSourceUnavailable on incomplete tail, got %v", lErr)
	}

	// Step 2: Complete '\n' + append next message; consumes compacted once.
	env.writeFile(fp, prefix+compactedNoNL+"\n"+codexMsgLine("2026-12-23T10:00:03Z", "m2", "assistant", "afterCompletedTail")+"\n")
	if rep2, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil || rep2.EventsIndexed != 1 || rep2.OversizedCompactedSkipped != 1 {
		t.Fatalf("step 2 mismatch: rep2=%+v err=%v", rep2, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, uri); err != nil || len(evs) != 2 || evs[1].Seq != 2 || evs[1].TextSnippet != "afterCompletedTail" {
		t.Fatalf("unexpected final events: %+v err=%v", evs, err)
	}

	// Step 3: loadCodexEventsFromDisk propagates context.Canceled directly.
	cCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, cErr := loadCodexEventsFromDisk(cCtx, uri, fp); !errors.Is(cErr, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", cErr)
	}
}

func TestCodexCumulativeBudgetVsSingleLineHardCap(t *testing.T) {
	restore := SetCodexOversizedLimitsForTest(2*1024*1024, 3*1024*1024)
	defer restore()

	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()
	c12 := makeOversizedCodexCompactedLine(1200*1024, "")

	// Scenario A: 3 x 1.2 MiB compacted lines (> 3 MiB source cap, each <= 2 MiB line cap) -> HitDrainBudget pause then round 2 recovery.
	idA, uriA := "019d2b24-bg01-7000-8000-000000000001", "lap://codex/019d2b24-bg01-7000-8000-000000000001"
	fileA := env.writeRollout("rollout-2026-12-23T11-00-00-"+idA+".jsonl", strings.Join([]string{
		codexMetaLine("2026-12-23T11:00:00Z", idA, "/repo/a"),
		codexMsgLine("2026-12-23T11:00:01Z", "ma1", "user", "budgetMsg1"),
		c12, c12, c12,
		codexMsgLine("2026-12-23T11:00:05Z", "ma2", "assistant", "budgetMsg2AfterPause"),
	}, "\n")+"\n")

	if rep1, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep1.OversizedDrainPaused != 1 || rep1.OversizedCompactedSkipped != 2 || rep1.EventsIndexed != 1 {
		t.Fatalf("round 1 pause mismatch: rep1=%+v err=%v", rep1, err)
	}
	if wm, _ := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark"); wm != nil {
		t.Fatalf("dirwatermark must NOT advance while paused: %+v", wm)
	}
	if p1, more1, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", uriA, idA, 1, 5); err != nil || len(p1) != 1 || !more1 || p1[0].TextSnippet != "budgetMsg1" {
		t.Fatalf("page 1 mismatch: p1=%+v more=%v err=%v", p1, more1, err)
	}
	if _, _, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", uriA, idA, 2, 5); !errors.Is(err, ErrRawSourceUnavailable) {
		t.Fatalf("page 2 past drain cap must return ErrRawSourceUnavailable, got %v", err)
	}
	if _, err := loadCodexEventsFromDisk(ctx, uriA, fileA); !errors.Is(err, ErrRawSourceUnavailable) {
		t.Fatalf("loadCodexEventsFromDisk on HitDrainBudget must return ErrRawSourceUnavailable, got %v", err)
	}

	// Round 2 resumes from committed cursor and advances dirwatermark.
	if rep2, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep2.OversizedDrainPaused != 0 || rep2.OversizedCompactedSkipped != 1 || rep2.EventsIndexed != 1 {
		t.Fatalf("round 2 resume mismatch: rep2=%+v err=%v", rep2, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, uriA); err != nil || len(evs) != 2 || evs[1].TextSnippet != "budgetMsg2AfterPause" {
		t.Fatalf("expected 2 events after resume, got %+v err=%v", evs, err)
	}
	if wm, err := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark"); err != nil || wm == nil {
		t.Fatalf("dirwatermark must advance once completed, got wm=%+v err=%v", wm, err)
	}

	// Scenario B: Single line > 2 MiB hard cap commits valid prefix and warns without pausing.
	idB, uriB := "019d2b24-bg02-7000-8000-000000000002", "lap://codex/019d2b24-bg02-7000-8000-000000000002"
	env.writeRollout("rollout-2026-12-23T11-05-00-"+idB+".jsonl",
		codexMetaLine("2026-12-23T11:05:00Z", idB, "/repo/b")+"\n"+
			codexMsgLine("2026-12-23T11:05:01Z", "mb1", "user", "prefixBeforeHardCap")+"\n"+
			makeOversizedCodexCompactedLine(2200*1024, "")+"\n")
	if repB, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil || repB.OversizedDrainPaused != 0 || len(repB.Warnings) == 0 {
		t.Fatalf("Scenario B mismatch: repB=%+v err=%v", repB, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, uriB); err != nil || len(evs) != 1 || evs[0].TextSnippet != "prefixBeforeHardCap" {
		t.Fatalf("Scenario B prefix not committed: %+v err=%v", evs, err)
	}

	// Scenario C: Unidentifiable oversized header before session_meta must NOT bind filename fallback or wedge sibling watermark.
	envC := newCodexTestEnv(t)
	stC := envC.openStore()
	fileC := envC.writeRollout("rollout-2026-12-23T11-10-00-019d2b24-bg03-7000-8000-000000000003.jsonl",
		c12+"\n"+c12+"\n"+c12+"\n"+codexMetaLine("2026-12-23T11:10:00Z", "real-canonical-id-c", "/repo/c")+"\n")
	oldT := time.Now().Add(-10 * time.Second)
	_ = os.Chtimes(fileC, oldT, oldT)
	idD := "019d2b24-bg04-7000-8000-000000000004"
	envC.writeRollout("rollout-2026-12-23T11-11-00-"+idD+".jsonl",
		codexMetaLine("2026-12-23T11:11:00Z", idD, "/repo/d")+"\n"+codexMsgLine("2026-12-23T11:11:01Z", "md1", "user", "siblingSessionD")+"\n")

	if repC1, err := SyncAll(ctx, stC, SyncOptions{Drivers: []string{"codex"}}); err != nil || len(repC1.Warnings) == 0 {
		t.Fatalf("Scenario C round 1 mismatch: rep=%+v err=%v", repC1, err)
	}
	if src, _ := stC.GetTranscriptSource(ctx, "codex:jsonl:"+fileC); src != nil {
		t.Fatalf("must not bind filename fallback before session_meta: %+v", src)
	}
	if wm, err := stC.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark"); err != nil || wm == nil {
		t.Fatalf("fileC must not wedge dirwatermark: wm=%+v err=%v", wm, err)
	}
	if evs, err := stC.ListTranscriptEvents(ctx, "lap://codex/"+idD); err != nil || len(evs) != 1 || evs[0].TextSnippet != "siblingSessionD" {
		t.Fatalf("sibling fileD missing: %+v err=%v", evs, err)
	}
	idE := "019d2b24-bg05-7000-8000-000000000005"
	envC.writeRollout("rollout-2026-12-23T11-12-00-"+idE+".jsonl",
		codexMetaLine("2026-12-23T11:12:00Z", idE, "/repo/e")+"\n"+codexMsgLine("2026-12-23T11:12:01Z", "me1", "user", "siblingSessionE")+"\n")
	if repC2, err := SyncAll(ctx, stC, SyncOptions{Drivers: []string{"codex"}}); err != nil || repC2.OversizedDrainPaused != 0 || len(repC2.Warnings) != 0 {
		t.Fatalf("Scenario C round 2 wedged: rep=%+v err=%v", repC2, err)
	}
	if evs, err := stC.ListTranscriptEvents(ctx, "lap://codex/"+idE); err != nil || len(evs) != 1 || evs[0].TextSnippet != "siblingSessionE" {
		t.Fatalf("sibling fileE missing: %+v err=%v", evs, err)
	}
}

func TestCodexIdentityFailureBlocksIncrementalAppend(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	// Case 1: Existing un-upgraded source with swapped header + appended message -> blocked.
	idA, idB := "019d2b24-bk01-7000-8000-000000000001", "019d2b24-bk02-7000-8000-000000000002"
	uriA := "lap://codex/" + idA
	l0Forged := codexMetaLine("2026-12-23T12:00:00Z", idB, "/repo/forged")
	l1Old := codexMsgLine("2026-12-23T12:00:01Z", "m_old", "user", "oldMsg")
	oldPrefix := l0Forged + "\n" + l1Old + "\n"
	fileA := env.writeRollout("rollout-2026-12-23T12-00-00-"+idA+".jsonl", oldPrefix+codexMsgLine("2026-12-23T12:00:02Z", "m_new", "user", "MUST_NOT_APPEND_UNDER_BLOCKED_AUTH")+"\n")
	env.seedLegacy(st, uriA, fileA, int64(len(oldPrefix)), 1000, &store.TranscriptEvent{
		SessionURI: uriA, TurnID: "m_old", Seq: 1, Role: "user", Kind: "message", TextSnippet: "oldMsg",
		RawFile: fileA, RawOffset: int64(len(l0Forged) + 1), RawLen: int64(len(l1Old)),
		CreatedAt: time.Date(2026, 12, 23, 12, 0, 1, 0, time.UTC).UnixMilli(),
	})

	// Case 2: Failed forked-subagent rebuild (corrupt JSON) + appended message -> must NOT append to parent.
	parentID, childID := "019d2b24-bk03-7000-8000-000000000003", "019d2b24-bk04-7000-8000-000000000004"
	parentURI := "lap://codex/" + parentID
	childOldPrefix := fmt.Sprintf(`{"timestamp":"2026-12-23T12:01:00Z","type":"session_meta","payload":{"id":%q,"forked_from_id":%q,"cwd":"/repo/c"}}`, childID, parentID) + "\n" +
		codexMetaLine("2026-12-23T12:00:00Z", parentID, "/repo/p") + "\n{corrupt json prevents safe atomic reattribute\n"
	childPath := env.writeRollout("rollout-2026-12-23T12-01-00-"+childID+".jsonl", childOldPrefix+codexMsgLine("2026-12-23T12:01:05Z", "m_child_new", "user", "MUST_NOT_APPEND_TO_PARENT")+"\n")
	env.seedLegacy(st, parentURI, childPath, int64(len(childOldPrefix)), 1000)

	if rep, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil || !rep.CodexUpgradePending {
		t.Fatalf("blocked auth sync mismatch: rep=%+v err=%v", rep, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, uriA); err != nil || len(evs) != 1 || evs[0].TextSnippet != "oldMsg" {
		t.Fatalf("blocked identity mismatch appended to uriA: %+v err=%v", evs, err)
	}
	if evs, _ := st.ListTranscriptEvents(ctx, parentURI); len(evs) != 0 {
		t.Fatalf("failed forked rebuild appended to parent: %+v", evs)
	}
	if evs, _ := st.ListTranscriptEvents(ctx, "lap://codex/"+childID); len(evs) != 0 {
		t.Fatalf("failed forked rebuild partially created child events: %+v", evs)
	}

	// Case 3: Caught-up v2 source with equal-length swapped header + appended message -> STILL blocked.
	idV2, idV2Swap := "019d2b24-bk05-7000-8000-000000000005", "019d2b24-bk06-7000-8000-000000000006"
	uriV2 := "lap://codex/" + idV2
	v0 := codexMetaLine("2026-12-23T12:05:00Z", idV2, "/repo/v2")
	v1 := codexMsgLine("2026-12-23T12:05:01Z", "mv1", "user", "legitV2Msg")
	vOrig := v0 + "\n" + v1 + "\n"
	fileV2 := env.writeRollout("rollout-2026-12-23T12-05-00-"+idV2+".jsonl", vOrig)
	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil {
		t.Fatal(err)
	}
	if upOff, valid, err := st.GetCodexSourceUpgradeOffset(ctx, uriV2, fileV2); err != nil || !valid || upOff != int64(len(vOrig)) {
		t.Fatalf("expected caught-up v2 marker, got off=%d valid=%v err=%v", upOff, valid, err)
	}
	env.writeFile(fileV2, strings.Replace(v0, idV2, idV2Swap, 1)+"\n"+v1+"\n"+codexMsgLine("2026-12-23T12:05:02Z", "mv2", "user", "MUST_NOT_APPEND_AFTER_V2_HEADER_SWAP")+"\n")
	if repSwap, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil || len(repSwap.Warnings) == 0 {
		t.Fatalf("expected warning after v2 header swap: rep=%+v err=%v", repSwap, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, uriV2); err != nil || len(evs) != 1 || evs[0].TextSnippet != "legitV2Msg" {
		t.Fatalf("v2 source appended after header swap: %+v err=%v", evs, err)
	}
	if src, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+fileV2); err != nil || src.CursorToken != fmt.Sprintf("%d", len(vOrig)) {
		t.Fatalf("v2 cursor advanced after header swap: %+v err=%v", src, err)
	}
}

func TestClaudeHeaderPeekUnreadableAndNoCompactedBypass(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	// 1. Real Claude session whose first message is >1 MiB (<=16 MiB, e.g. pasted image):
	// both readClaudeJSONLHeaderMeta and peekClaudeDiskMeta MUST extract sessionId, cwd, and gitBranch!
	imgFile := filepath.Join(tmp, "claude-image-first-id.jsonl")
	imgLine := fmt.Sprintf(
		`{"type":"user","sessionId":"claude-img-sess-1","cwd":"/repo/claude-img","gitBranch":"feat/img","message":{"role":"user","content":[{"type":"image","source":{"type":"base64","data":%q}},{"type":"text","text":"inspect this screenshot"}]}}`,
		strings.Repeat("A", maxRawHydrateBytes+64*1024),
	) + "\n"
	if err := os.WriteFile(imgFile, []byte(imgLine), 0o644); err != nil {
		t.Fatal(err)
	}
	metaImg := readClaudeJSONLHeaderMeta(imgFile, 1000)
	if metaImg == nil || metaImg.SessionURI != "lap://claude-code/claude-img-sess-1" || metaImg.Cwd != "/repo/claude-img" || metaImg.GitBranch != "feat/img" {
		t.Fatalf("Claude >1 MiB image-first session must preserve sessionId/cwd/gitBranch, got %+v", metaImg)
	}
	if sid, _, _, _, unrd := peekClaudeDiskMeta(ctx, imgFile); unrd || sid != "claude-img-sess-1" {
		t.Fatalf("peekClaudeDiskMeta failed on >1 MiB image-first line: sid=%q unrd=%v", sid, unrd)
	}
	if derived := deriveClaudeDiskSessionID(ctx, imgFile); derived != "claude-img-sess-1" {
		t.Fatalf("deriveClaudeDiskSessionID failed on >1 MiB image-first line: got %q", derived)
	}

	// End-to-end SyncAll + FastDiscoverRecentSessions must also index the >1 MiB image-first
	// Claude session and its cwd/gitBranch instead of dropping it from session discovery.
	claudeHome := filepath.Join(tmp, "claude-home")
	projDir := filepath.Join(claudeHome, "projects", "demo-proj")
	if err := os.MkdirAll(projDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(projDir, "claude-img-sess-1.jsonl"), []byte(imgLine), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAP_CLAUDE_HOME", claudeHome)
	t.Setenv("CLAUDE_CONFIG_DIR", claudeHome)
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(tmp, "claude-appsupport"))
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	st, err := store.Open(ctx, filepath.Join(tmp, "claude-state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"claude-code"}}); err != nil {
		t.Fatalf("SyncAll claude-code failed: %v", err)
	}
	gotSess, err := st.GetSession(ctx, "lap://claude-code/claude-img-sess-1")
	if err != nil || gotSess == nil || gotSess.Cwd != "/repo/claude-img" || gotSess.GitBranch != "feat/img" {
		t.Fatalf("SyncAll dropped or lost metadata for >1 MiB image-first Claude session: sess=%+v err=%v", gotSess, err)
	}
	fastSessions, _, _, err := FastDiscoverRecentSessions(ctx, store.SessionFilter{Driver: "claude-code", IncludeAll: true, Limit: 10})
	if err != nil {
		t.Fatalf("FastDiscoverRecentSessions failed: %v", err)
	}
	foundFast := false
	for _, s := range fastSessions {
		if s.SessionURI == "lap://claude-code/claude-img-sess-1" && s.Cwd == "/repo/claude-img" {
			foundFast = true
			break
		}
	}
	if !foundFast {
		t.Fatalf("FastDiscoverRecentSessions dropped >1 MiB image-first Claude session: %+v", fastSessions)
	}

	// 1b. Cross-threshold (<=1 MiB vs >1 MiB) identity parity:
	// - non-string optional fields (gitBranch object, cwd number) must NOT discard sessionId;
	// - reverse-order identical aliases & duplicate identical sessionId resolve cleanly;
	// - conflicting duplicate sessionId or conflicting session_id/sessionId fail closed identically.
	for _, padLen := range []int{16, maxRawHydrateBytes + 32*1024} {
		label := "small"
		if padLen > maxRawHydrateBytes {
			label = "oversized"
		}
		pad := strings.Repeat("P", padLen)

		// Non-string optional fields on file named "filename-B.jsonl" with sessionId="canonical-A".
		optBadFile := filepath.Join(projDir, fmt.Sprintf("filename-B-%s.jsonl", label))
		optBadLine := fmt.Sprintf(
			`{"type":"user","sessionId":"canonical-A-%s","gitBranch":{"bad":true},"cwd":123,"message":{"role":"user","content":"hello %s"}}`,
			label, pad,
		) + "\n"
		if err := os.WriteFile(optBadFile, []byte(optBadLine), 0o644); err != nil {
			t.Fatal(err)
		}
		wantID := "canonical-A-" + label
		if sid, _, _, _, unrd := peekClaudeDiskMeta(ctx, optBadFile); unrd || sid != wantID {
			t.Fatalf("%s non-string optional fields must preserve sessionId=%q, got sid=%q unrd=%v", label, wantID, sid, unrd)
		}
		if sid, unrd := deriveClaudeDiskSessionIDWithStatus(ctx, optBadFile); unrd || sid != wantID {
			t.Fatalf("%s deriveClaudeDiskSessionIDWithStatus got sid=%q unrd=%v, want %q/false", label, sid, unrd, wantID)
		}

		// Sync -> HydrateEvent parity for <=1 MiB file with non-string optional fields and filename != sessionId.
		if padLen <= maxRawHydrateBytes {
			if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"claude-code"}, FullScan: true}); err != nil {
				t.Fatalf("SyncAll small non-string optional fields: %v", err)
			}
			evs, err := st.ListTranscriptEvents(ctx, "lap://claude-code/"+wantID)
			if err != nil || len(evs) == 0 {
				t.Fatalf("expected synced events for %s, got %d err=%v", wantID, len(evs), err)
			}
			hyd, err := HydrateTranscriptEventText(ctx, "claude-code", evs[0], nil)
			if err != nil || !strings.Contains(hyd.Text, "hello ") {
				t.Fatalf("HydrateTranscriptEventText must succeed for non-string optional fields with filename!=sessionId, got hyd=%+v err=%v", hyd, err)
			}
		}

		// Reverse-order identical aliases & duplicate identical sessionId.
		revFile := filepath.Join(tmp, fmt.Sprintf("rev-alias-%s.jsonl", label))
		revLine := fmt.Sprintf(
			`{"session_id":"same-id","sessionId":"same-id","sessionId":"same-id","cwd":"/repo/rev","pad":%q}`,
			pad,
		) + "\n"
		if err := os.WriteFile(revFile, []byte(revLine), 0o644); err != nil {
			t.Fatal(err)
		}
		if sid, _, _, _, unrd := peekClaudeDiskMeta(ctx, revFile); unrd || sid != "same-id" {
			t.Fatalf("%s identical aliases/duplicates must resolve to same-id, got sid=%q unrd=%v", label, sid, unrd)
		}

		// Conflicting duplicate sessionId and conflicting session_id vs sessionId must BOTH fail closed.
		for _, tc := range []struct {
			name string
			body string
		}{
			{"dup_conflict", fmt.Sprintf(`{"sessionId":"id-1","sessionId":"id-2","pad":%q}`+"\n", pad)},
			{"alias_conflict", fmt.Sprintf(`{"session_id":"id-1","sessionId":"id-2","pad":%q}`+"\n", pad)},
		} {
			cf := filepath.Join(tmp, fmt.Sprintf("%s-%s.jsonl", tc.name, label))
			if err := os.WriteFile(cf, []byte(tc.body), 0o644); err != nil {
				t.Fatal(err)
			}
			if sid, _, _, _, unrd := peekClaudeDiskMeta(ctx, cf); !unrd || sid != "" {
				t.Fatalf("%s/%s must fail closed with unreadable=true, got sid=%q unrd=%v", label, tc.name, sid, unrd)
			}
			if sid, unrd := deriveClaudeDiskSessionIDWithStatus(ctx, cf); !unrd || sid != "" {
				t.Fatalf("%s/%s deriveClaudeDiskSessionIDWithStatus must fail closed, got sid=%q unrd=%v", label, tc.name, sid, unrd)
			}
		}
	}

	// 1c. Unreadable propagation for canceled context, non-ENOENT open failure, and oversized subagent header.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if sid, unrd := deriveClaudeDiskSessionIDWithStatus(canceledCtx, imgFile); !unrd || sid != "" {
		t.Fatalf("canceled ctx must return unreadable=true, got sid=%q unrd=%v", sid, unrd)
	}
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		noPerm := filepath.Join(tmp, "claude-noperm.jsonl")
		if err := os.WriteFile(noPerm, []byte(`{"sessionId":"cant-read"}`+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(noPerm, 0o000); err == nil {
			defer os.Chmod(noPerm, 0o644)
			if sid, unrd := deriveClaudeDiskSessionIDWithStatus(ctx, noPerm); !unrd || sid != "" {
				t.Fatalf("non-ENOENT open error must return unreadable=true without filename fallback, got sid=%q unrd=%v", sid, unrd)
			}
		}
	}

	// 2. Claude file whose first line exceeds the header cap (>oversizedLineSkipCapBytes):
	// readClaudeJSONLHeaderMeta falls back to filename ID so the session is never dropped from discovery,
	// while peekClaudeDiskMeta fails closed with unreadable=true and deriveClaudeDiskSessionID returns "".
	restore := SetCodexOversizedLimitsForTest(2*1024*1024, 4*1024*1024)
	defer restore()
	hugeFile := filepath.Join(tmp, "claude-huge-fallback-id.jsonl")
	hugeLine := makeOversizedCodexCompactedLine(2*1024*1024+128*1024, "") + "\n" +
		`{"type":"user","sessionId":"claude-sess-after-huge","message":{"role":"user","content":"hello"}}` + "\n"
	if err := os.WriteFile(hugeFile, []byte(hugeLine), 0o644); err != nil {
		t.Fatal(err)
	}
	if metaHuge := readClaudeJSONLHeaderMeta(hugeFile, 1000); metaHuge == nil || metaHuge.SessionURI != "lap://claude-code/claude-huge-fallback-id" {
		t.Fatalf("readClaudeJSONLHeaderMeta must fall back to filename ID when line 0 exceeds cap, got %+v", metaHuge)
	}
	if sid, _, _, _, unrd := peekClaudeDiskMeta(ctx, hugeFile); !unrd || sid != "" {
		t.Fatalf("peekClaudeDiskMeta must fail closed with unreadable=true when line 0 exceeds cap, got sid=%q unrd=%v", sid, unrd)
	}
	if derived := deriveClaudeDiskSessionID(ctx, hugeFile); derived != "" {
		t.Fatalf("deriveClaudeDiskSessionID must return empty on unreadable >cap header, got %q", derived)
	}
	// Subagent file with >cap line 0 preserves path-derived subagent ID while propagating unreadable=true.
	subDir := filepath.Join(tmp, "parent-sess", "subagents")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	subFile := filepath.Join(subDir, "agent-sub1.jsonl")
	if err := os.WriteFile(subFile, []byte(hugeLine), 0o644); err != nil {
		t.Fatal(err)
	}
	if sid, unrd := deriveClaudeDiskSessionIDWithStatus(ctx, subFile); !unrd || sid != "agent-sub1" {
		t.Fatalf("subagent with >cap header must preserve path ID and propagate unreadable=true, got sid=%q unrd=%v", sid, unrd)
	}

	// 2b. Explicit header identity conflict in subagent and Cowork audit.jsonl MUST NOT fall back to
	// path-derived subagent ID or Cowork sidecar metadata ID, and MUST be rejected by Disk Read,
	// Fallback Search, and Hydration (even when the last duplicate sessionId matches the valid parent/meta ID).
	conflictSubDir := filepath.Join(projDir, "parent-valid", "subagents")
	if err := os.MkdirAll(conflictSubDir, 0o755); err != nil {
		t.Fatal(err)
	}
	conflictSubFile := filepath.Join(conflictSubDir, "agent-subconflict.jsonl")
	conflictSubLine := `{"type":"user","sessionId":"spoofed-id","sessionId":"parent-valid","message":{"role":"user","content":"subagentSecretConflictToken"}}` + "\n"
	if err := os.WriteFile(conflictSubFile, []byte(conflictSubLine), 0o644); err != nil {
		t.Fatal(err)
	}
	if sid, unrd := deriveClaudeDiskSessionIDWithStatus(ctx, conflictSubFile); !unrd || sid != "" {
		t.Fatalf("conflicted subagent must return (\"\", true), got sid=%q unrd=%v", sid, unrd)
	}
	if claudeRecordSessionMatches(conflictSubFile, "agent-subconflict", []byte(conflictSubLine)) {
		t.Fatalf("claudeRecordSessionMatches must reject duplicate conflicting sessionId on subagent record")
	}
	if evs, _, err := LoadTranscriptEventsPageFromDisk(ctx, "claude-code", "lap://claude-code/agent-subconflict", "agent-subconflict", 1, 10); err == nil || len(evs) != 0 {
		t.Fatalf("Disk Read must reject conflicted subagent, got evs=%d err=%v", len(evs), err)
	}
	if _, err := HydrateTranscriptEventText(ctx, "claude-code", store.TranscriptEvent{
		SessionURI:  "lap://claude-code/agent-subconflict",
		Role:        "user",
		Kind:        "message",
		TextSnippet: "subagentSecretConflictToken",
		RawFile:     conflictSubFile,
		RawOffset:   0,
		RawLen:      int64(len(conflictSubLine)),
	}, nil); !errors.Is(err, ErrRawSourceChanged) {
		t.Fatalf("HydrateTranscriptEventText must reject conflicted subagent with ErrRawSourceChanged, got %v", err)
	}
	subFB, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{
		Query:  "subagentSecretConflictToken",
		Driver: "claude-code",
		Limit:  10,
	})
	if err != nil || len(subFB.Hits) != 0 || !subFB.Incomplete {
		t.Fatalf("Fallback Search must return 0 hits and Incomplete=true for conflicted subagent, got hits=%d incomplete=%v err=%v", len(subFB.Hits), subFB.Incomplete, err)
	}

	// Cowork audit.jsonl with valid sidecar metadata JSON + conflicting duplicate sessionId on line 0.
	coworkRoot := filepath.Join(tmp, "claude-appsupport", "local-agent-mode-sessions", "org1", "acc1")
	coworkSessDir := filepath.Join(coworkRoot, "local_cowork_conflict")
	if err := os.MkdirAll(coworkSessDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(coworkSessDir+".json", []byte(`{"sessionId":"local_cowork_conflict","cliSessionId":"cowork-cli-valid"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	coworkAudit := filepath.Join(coworkSessDir, "audit.jsonl")
	coworkLine := `{"type":"user","sessionId":"spoofed-cowork","sessionId":"cowork-cli-valid","message":{"role":"user","content":"coworkSecretConflictToken"}}` + "\n"
	if err := os.WriteFile(coworkAudit, []byte(coworkLine), 0o644); err != nil {
		t.Fatal(err)
	}
	if sid, unrd := deriveClaudeDiskSessionIDWithStatus(ctx, coworkAudit); !unrd || sid != "" {
		t.Fatalf("conflicted Cowork audit.jsonl must return (\"\", true), got sid=%q unrd=%v", sid, unrd)
	}
	if claudeRecordSessionMatches(coworkAudit, "cowork-cli-valid", []byte(coworkLine)) {
		t.Fatalf("claudeRecordSessionMatches must reject duplicate conflicting sessionId on Cowork record")
	}
	if evs, _, err := LoadTranscriptEventsPageFromDisk(ctx, "claude-cowork", "lap://claude-cowork/cowork-cli-valid", "cowork-cli-valid", 1, 10); err == nil || len(evs) != 0 {
		t.Fatalf("Disk Read must reject conflicted Cowork audit.jsonl, got evs=%d err=%v", len(evs), err)
	}
	if _, err := HydrateTranscriptEventText(ctx, "claude-cowork", store.TranscriptEvent{
		SessionURI:  "lap://claude-cowork/cowork-cli-valid",
		Role:        "user",
		Kind:        "message",
		TextSnippet: "coworkSecretConflictToken",
		RawFile:     coworkAudit,
		RawOffset:   0,
		RawLen:      int64(len(coworkLine)),
	}, nil); !errors.Is(err, ErrRawSourceChanged) {
		t.Fatalf("HydrateTranscriptEventText must reject conflicted Cowork audit.jsonl with ErrRawSourceChanged, got %v", err)
	}
	cwFB, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{
		Query:  "coworkSecretConflictToken",
		Driver: "claude-cowork",
		Limit:  10,
	})
	if err != nil || len(cwFB.Hits) != 0 || !cwFB.Incomplete {
		t.Fatalf("Fallback Search must return 0 hits and Incomplete=true for conflicted Cowork audit.jsonl, got hits=%d incomplete=%v err=%v", len(cwFB.Hits), cwFB.Incomplete, err)
	}

	// 2c. Valid JSON object exceeding parseClaudeHeaderObject's 256-level nesting cap
	// MUST fail closed in claudeRecordSessionMatches, Disk Read, and Hydration instead
	// of bypassing identity verification and letting json.Unmarshal parse a foreign record.
	deepNest := strings.Repeat("[", 300) + "0" + strings.Repeat("]", 300)
	deepFile := filepath.Join(projDir, "claude-deep-owner.jsonl")
	deepLine0 := `{"type":"user","sessionId":"claude-deep-owner","message":{"role":"user","content":"ownerIntro"}}` + "\n"
	deepLine1 := fmt.Sprintf(`{"type":"user","deep":%s,"sessionId":"foreign-other-sess","message":{"role":"user","content":"deepForeignSecretToken"}}`+"\n", deepNest)
	if err := os.WriteFile(deepFile, []byte(deepLine0+deepLine1), 0o644); err != nil {
		t.Fatal(err)
	}
	if claudeRecordSessionMatches(deepFile, "claude-deep-owner", []byte(deepLine1)) {
		t.Fatalf("claudeRecordSessionMatches must fail closed on >256-depth valid JSON object")
	}
	if evs, _, err := LoadTranscriptEventsPageFromDisk(ctx, "claude-code", "lap://claude-code/claude-deep-owner", "claude-deep-owner", 1, 10); !errors.Is(err, ErrRawSourceChanged) || len(evs) != 0 {
		t.Fatalf("Disk Read must fail closed with ErrRawSourceChanged on >256-depth foreign record, got evs=%d err=%v", len(evs), err)
	}
	if _, err := HydrateTranscriptEventText(ctx, "claude-code", store.TranscriptEvent{
		SessionURI:  "lap://claude-code/claude-deep-owner",
		Role:        "user",
		Kind:        "message",
		TextSnippet: "deepForeignSecretToken",
		RawFile:     deepFile,
		RawOffset:   int64(len(deepLine0)),
		RawLen:      int64(len(deepLine1)),
	}, nil); !errors.Is(err, ErrRawSourceChanged) {
		t.Fatalf("HydrateTranscriptEventText must fail closed on >256-depth foreign record, got %v", err)
	}
	deepFB, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{
		Query:  "deepForeignSecretToken",
		Driver: "claude-code",
		Limit:  10,
	})
	if err != nil || len(deepFB.Hits) != 0 {
		t.Fatalf("Fallback Search must not return >256-depth foreign record, got hits=%d err=%v", len(deepFB.Hits), err)
	}

	// 3. Claude incremental transcript indexing must STILL never skip >1 MiB compacted-shaped lines!
	claudeCompacted := filepath.Join(tmp, "claude-oversized-compacted.jsonl")
	if err := os.WriteFile(claudeCompacted, []byte(makeOversizedCodexCompactedLine(maxRawHydrateBytes+128, "")+"\n"+`{"type":"user","sessionId":"claude-sess-1","message":{"role":"user","content":"hello"}}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := readJSONLLinesIncremental(ctx, claudeCompacted, 0); !errors.Is(err, ErrRawSourceUnavailable) {
		t.Fatalf("Claude incremental read must NOT skip compacted-shaped >1 MiB line, got %v", err)
	}
}

func independentVerifyCodexCompacted(trimmed []byte) error {
	if !utf8.Valid(trimmed) {
		return errors.New("invalid utf8")
	}
	if !json.Valid(trimmed) {
		return errors.New("json.Valid=false")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return fmt.Errorf("not object: %v", tok)
	}
	typeCount, sawCompacted := 0, false
	for dec.More() {
		ktok, err := dec.Token()
		if err != nil {
			return err
		}
		k, ok := ktok.(string)
		if !ok || isCodexTopIdentityKey(k) {
			return fmt.Errorf("disallowed key %v", ktok)
		}
		if strings.EqualFold(k, "type") {
			typeCount++
			if k != "type" || typeCount > 1 {
				return fmt.Errorf("bad type key %q count=%d", k, typeCount)
			}
			vtok, err := dec.Token()
			if err != nil {
				return err
			}
			if v, ok := vtok.(string); !ok || v != "compacted" {
				return fmt.Errorf("bad type val %v", vtok)
			}
			sawCompacted = true
			continue
		}
		var discard json.RawMessage
		if err := dec.Decode(&discard); err != nil {
			return err
		}
	}
	if endTok, err := dec.Token(); err != nil || endTok != json.Delim('}') {
		return fmt.Errorf("closing brace err=%v tok=%v", err, endTok)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("trailing token err=%v", err)
	}
	if !sawCompacted || typeCount != 1 {
		return errors.New("missing compacted type")
	}
	return nil
}

func jsonMaxDepth(b []byte) int {
	depth, maxD := 0, 0
	inStr, esc := false, false
	for _, c := range b {
		if inStr {
			if esc {
				esc = false
			} else if c == '\\' {
				esc = true
			} else if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{', '[':
			depth++
			maxD = max(maxD, depth)
		case '}', ']':
			depth--
		}
	}
	return maxD
}

func FuzzClassifyOversizedCodexCompacted(f *testing.F) {
	for _, seed := range []struct {
		in   string
		step uint8
	}{
		{`{"type":"compacted","payload":"0123456789abcdef0123456789"}` + "\n", 7},
		{`{"type":"compacted","payload":{"nested":{"type":"session_meta"},"n":-0.5e+2}}` + "\r\n", 13},
		{`{"type":"compacted","padding":"aaaaaaaaaaaaaaaa","n":1` + "\r" + `}` + "\n", 7},
		{`{"type":"compacted","n":1` + "\r" + `,"padding":"aaaaaaaaaaaaaaaa"}` + "\n", 7},
		{`{"type":"compacted","padding":"aaaaaaaaaaaaaaaa","n":1` + "\r" + `X}` + "\n", 7},
		{`{"type":"compacted","padding":"aaaaaaaaaaaaaaaa` + "\xef\xbf\xbd" + `"}` + "\n", 7},
		{`{"type":"compacted","payload":"aaaaaaaaaaaaaaaaaaaaaaaa","type":"session_meta"}` + "\n", 11},
		{`{"\u0074ype":"compacted","payload":"aaaaaaaaaaaaaaaaaaaaaaaa","Type":"x"}` + "\n", 5},
		{`{"type":"compacted","id":"evil","payload":"aaaaaaaaaaaaaaaaaaaaaaaa"}` + "\n", 9},
		{`{"type":"response_item","payload":"aaaaaaaaaaaaaaaaaaaaaaaa"}` + "\n", 16},
		{`{"type":"compacted","payload":"bad` + "\x01" + `ctrl"}` + "\n", 4},
		{`{"type":"compacted","payload":"bad` + "\xff" + `utf8"}` + "\n", 4},
	} {
		f.Add([]byte(seed.in), seed.step)
	}

	f.Fuzz(func(t *testing.T, input []byte, chunkSeed uint8) {
		if len(input) > 4096 {
			return
		}
		line := input
		if idx := bytes.IndexByte(input, '\n'); idx >= 0 {
			line = input[:idx+1]
		}
		chunk := int(chunkSeed%31) + 1
		_, rawLen, hasNL, status, _ := readBoundedLineClassified(context.Background(), bufio.NewReaderSize(&fixedChunkReader{data: line, chunk: chunk}, 16), 16, 4096, classifyOversizedCodexCompacted)
		trimmed := stripSingleLineEnding(line)
		indepErr := independentVerifyCodexCompacted(trimmed)

		if status == lineOversizedSkipped {
			if !hasNL || rawLen != int64(len(line)) || len(trimmed) <= 16 || indepErr != nil {
				t.Fatalf("classifier false positive on %q (chunk=%d): hasNL=%v rawLen=%d indepErr=%v", string(trimmed), chunk, hasNL, rawLen, indepErr)
			}
		}
		expectedHasNL := len(line) > 0 && line[len(line)-1] == '\n'
		if expectedHasNL && len(trimmed) > 16 && len(line) <= 4096 && indepErr == nil && jsonMaxDepth(trimmed) <= maxOversizedJSONDepth {
			if status != lineOversizedSkipped || !hasNL || rawLen != int64(len(line)) {
				t.Fatalf("classifier false negative on %q (chunk=%d): status=%v hasNL=%v rawLen=%d wantLen=%d", string(trimmed), chunk, status, hasNL, rawLen, len(line))
			}
		}
	})
}

func TestCodexHeaderlessIdentityCheckPositiveAndNegative(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	// Negative: filename carries idB, initial session_meta carries idA -> later line 0 replaced equal-length with non-meta + append -> MUST block.
	idA, idB := "019d2b24-hl01-7000-8000-000000000001", "019d2b24-hl02-7000-8000-000000000002"
	uriA := "lap://codex/" + idA
	metaA := codexMetaLine("2026-12-23T12:10:00Z", idA, "/repo/a")
	msg1 := codexMsgLine("2026-12-23T12:10:01Z", "hl1", "user", "initialHeaderedMsg")
	fileAB := env.writeRollout("rollout-2026-12-23T12-10-00-"+idB+".jsonl", metaA+"\n"+msg1+"\n")

	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
		t.Fatal(err)
	}
	srcBefore, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+fileAB)
	if err != nil || srcBefore == nil || srcBefore.SessionURI != uriA {
		t.Fatalf("expected source bound to %s, got %+v err=%v", uriA, srcBefore, err)
	}
	wmBefore, err := st.GetTranscriptSource(ctx, store.CodexUpgradeSourceID(fileAB))
	if err != nil || wmBefore == nil || wmBefore.CursorToken != srcBefore.CursorToken {
		t.Fatalf("expected v2 marker caught up, got %+v err=%v", wmBefore, err)
	}

	baseNonMeta := `{"timestamp":"2026-12-23T12:10:00Z","type":"turn_context","payload":{"note":""}}`
	nonMetaReplacement := fmt.Sprintf(`{"timestamp":"2026-12-23T12:10:00Z","type":"turn_context","payload":{"note":%q}}`, strings.Repeat("p", len(metaA)-len(baseNonMeta)))
	env.writeFile(fileAB, nonMetaReplacement+"\n"+msg1+"\n"+codexMsgLine("2026-12-23T12:10:02Z", "hl2", "user", "MUST_NOT_APPEND_WHEN_HEADER_VANISHED")+"\n")

	if rep2, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil || len(rep2.Warnings) == 0 {
		t.Fatalf("expected warning on vanished header mismatch: rep2=%+v err=%v", rep2, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, uriA); err != nil || len(evs) != 1 || evs[0].TextSnippet != "initialHeaderedMsg" {
		t.Fatalf("vanished header mismatch appended events: %+v err=%v", evs, err)
	}
	if srcAfter, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+fileAB); err != nil || srcAfter.CursorToken != srcBefore.CursorToken {
		t.Fatalf("cursor advanced: before=%+v after=%+v err=%v", srcBefore, srcAfter, err)
	}
	if wmAfter, err := st.GetTranscriptSource(ctx, store.CodexUpgradeSourceID(fileAB)); err != nil || wmAfter.CursorToken != wmBefore.CursorToken {
		t.Fatalf("watermark advanced: before=%+v after=%+v err=%v", wmBefore, wmAfter, err)
	}

	// Positive: legitimate headerless short file matching filename UUID syncs & appends cleanly.
	idC, uriC := "019d2b24-hl03-7000-8000-000000000003", "lap://codex/019d2b24-hl03-7000-8000-000000000003"
	c1 := codexMsgLine("2026-12-23T12:11:01Z", "hc1", "user", "legitHeaderlessOne")
	fileC := env.writeRollout("rollout-2026-12-23T12-11-00-"+idC+".jsonl", c1+"\n")
	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil {
		t.Fatal(err)
	}
	env.writeFile(fileC, c1+"\n"+codexMsgLine("2026-12-23T12:11:02Z", "hc2", "user", "legitHeaderlessTwo")+"\n")
	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil {
		t.Fatal(err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, uriC); err != nil || len(evs) != 2 || evs[0].TextSnippet != "legitHeaderlessOne" || evs[1].TextSnippet != "legitHeaderlessTwo" {
		t.Fatalf("legitimate headerless append failed: %+v err=%v", evs, err)
	}
}

func TestCodexConsistentHeaderProbeBudgetAndWatermark(t *testing.T) {
	ctx := context.Background()
	restore := SetCodexOversizedLimitsForTest(2*1024*1024, 3*1024*1024)
	defer restore()
	c12 := makeOversizedCodexCompactedLine(1200*1024, "")

	t.Run("first_bind_and_sibling_watermark_on_oversized_header_budget", func(t *testing.T) {
		env := newCodexTestEnv(t)
		st := env.openStore()
		oldT := time.Now().Add(-10 * time.Second)

		idOver := "019d2b24-hp01-7000-8000-000000000001"
		fileOver := env.writeRollout("rollout-2026-12-23T12-20-00-"+idOver+".jsonl",
			c12+"\n"+c12+"\n"+codexMetaLine("2026-12-23T12:20:00Z", idOver, "/repo/over")+"\n"+codexMsgLine("2026-12-23T12:20:01Z", "m_over", "user", "afterOverHeader")+"\n")
		_ = os.Chtimes(fileOver, oldT, oldT)

		id16 := "019d2b24-hp02-7000-8000-000000000002"
		file16 := env.writeRollout("rollout-2026-12-23T12-20-05-"+id16+".jsonl",
			fmt.Sprintf(`{"timestamp":"2026-12-23T12:20:05Z","type":"session_meta","payload":{"id":%q,"pad":%q}}`, id16, strings.Repeat("Z", maxRawHydrateBytes+128))+"\n")
		_ = os.Chtimes(file16, oldT, oldT)

		idSib1 := "019d2b24-hp03-7000-8000-000000000003"
		env.writeRollout("rollout-2026-12-23T12-21-00-"+idSib1+".jsonl",
			codexMetaLine("2026-12-23T12:21:00Z", idSib1, "/repo/s1")+"\n"+codexMsgLine("2026-12-23T12:21:01Z", "ms1", "user", "siblingOne")+"\n")

		if rep1, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || len(rep1.Warnings) < 2 {
			t.Fatalf("round 1 mismatch: rep=%+v err=%v", rep1, err)
		}
		if src, _ := st.GetTranscriptSource(ctx, "codex:jsonl:"+fileOver); src != nil {
			t.Fatalf("must not bind fileOver: %+v", src)
		}
		if src, _ := st.GetTranscriptSource(ctx, "codex:jsonl:"+file16); src != nil {
			t.Fatalf("must not bind file16: %+v", src)
		}
		if wm, err := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark"); err != nil || wm == nil {
			t.Fatalf("must not wedge dirwatermark: wm=%+v err=%v", wm, err)
		}
		if evs, err := st.ListTranscriptEvents(ctx, "lap://codex/"+idSib1); err != nil || len(evs) != 1 || evs[0].TextSnippet != "siblingOne" {
			t.Fatalf("siblingOne missing: %+v err=%v", evs, err)
		}

		for round, sibID := range []string{"019d2b24-hp04-7000-8000-000000000004", "019d2b24-hp05-7000-8000-000000000005"} {
			needle := fmt.Sprintf("warmSibling_%d", round+2)
			env.writeRollout(fmt.Sprintf("rollout-2026-12-23T12-2%d-00-%s.jsonl", round+2, sibID),
				codexMetaLine("2026-12-23T12:22:00Z", sibID, "/repo/s")+"\n"+codexMsgLine("2026-12-23T12:22:01Z", fmt.Sprintf("ms_%d", round), "user", needle)+"\n")
			if repW, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || len(repW.Warnings) != 0 {
				t.Fatalf("warm round %d failed: rep=%+v err=%v", round+2, repW, err)
			}
			if evs, err := st.ListTranscriptEvents(ctx, "lap://codex/"+sibID); err != nil || len(evs) != 1 || evs[0].TextSnippet != needle {
				t.Fatalf("warm round %d sibling missing: %+v err=%v", round+2, evs, err)
			}
		}
	})

	t.Run("existing_bound_source_header_becomes_deterministically_unreadable", func(t *testing.T) {
		env := newCodexTestEnv(t)
		st := env.openStore()

		idEx, uriEx := "019d2b24-hp06-7000-8000-000000000006", "lap://codex/019d2b24-hp06-7000-8000-000000000006"
		orig := codexMetaLine("2026-12-23T12:30:00Z", idEx, "/repo/ex") + "\n" + codexMsgLine("2026-12-23T12:30:01Z", "mex1", "user", "origBoundMsg") + "\n"
		fileEx := env.writeRollout("rollout-2026-12-23T12-30-00-"+idEx+".jsonl", orig)
		if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
			t.Fatal(err)
		}
		srcBefore, _ := st.GetTranscriptSource(ctx, "codex:jsonl:"+fileEx)
		wmBefore, _ := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark")
		if srcBefore == nil || wmBefore == nil {
			t.Fatalf("missing initial source/watermark: src=%+v wm=%+v", srcBefore, wmBefore)
		}

		env.writeFile(fileEx, c12+"\n"+c12+"\n"+orig+codexMsgLine("2026-12-23T12:30:02Z", "mex2", "user", "MUST_NOT_APPEND_AFTER_UNREADABLE_HEADER")+"\n")
		mutTime := time.UnixMilli(wmBefore.MtimeMs).Add(-5 * time.Second)
		_ = os.Chtimes(fileEx, mutTime, mutTime)

		idSib := "019d2b24-hp07-7000-8000-000000000007"
		fileSib := env.writeRollout("rollout-2026-12-23T12-31-00-"+idSib+".jsonl",
			codexMetaLine("2026-12-23T12:31:00Z", idSib, "/repo/sib")+"\n"+codexMsgLine("2026-12-23T12:31:01Z", "msib", "user", "siblingAfterMutated")+"\n")
		sibTime := time.UnixMilli(wmBefore.MtimeMs).Add(3 * time.Second)
		_ = os.Chtimes(fileSib, sibTime, sibTime)

		if repMut, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil || len(repMut.Warnings) == 0 {
			t.Fatalf("mutated SyncAll mismatch: rep=%+v err=%v", repMut, err)
		}
		if evs, err := st.ListTranscriptEvents(ctx, uriEx); err != nil || len(evs) != 1 || evs[0].TextSnippet != "origBoundMsg" {
			t.Fatalf("unreadable header must not append: %+v err=%v", evs, err)
		}
		if srcAfter, _ := st.GetTranscriptSource(ctx, "codex:jsonl:"+fileEx); srcAfter == nil || srcAfter.CursorToken != srcBefore.CursorToken {
			t.Fatalf("cursor changed: before=%+v after=%+v", srcBefore, srcAfter)
		}
		if wmAfter, err := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark"); err != nil || wmAfter == nil || wmAfter.MtimeMs <= wmBefore.MtimeMs || wmAfter.MtimeMs < sibTime.UnixMilli() {
			t.Fatalf("dirwatermark did not advance from %d to >= %d: wm=%+v err=%v", wmBefore.MtimeMs, sibTime.UnixMilli(), wmAfter, err)
		}
		if evs, err := st.ListTranscriptEvents(ctx, "lap://codex/"+idSib); err != nil || len(evs) != 1 || evs[0].TextSnippet != "siblingAfterMutated" {
			t.Fatalf("siblingAfterMutated missing: %+v err=%v", evs, err)
		}
	})

	t.Run("transient_incomplete_oversized_header_preserves_retry", func(t *testing.T) {
		env := newCodexTestEnv(t)
		st := env.openStore()

		idInc := "019d2b24-hp08-7000-8000-000000000008"
		fileInc := env.writeRollout("rollout-2026-12-23T12-35-00-"+idInc+".jsonl", c12)
		if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
			t.Fatal(err)
		}
		if wm, _ := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark"); wm != nil {
			t.Fatalf("transient incomplete header must NOT advance watermark: %+v", wm)
		}
		if src, _ := st.GetTranscriptSource(ctx, "codex:jsonl:"+fileInc); src != nil {
			t.Fatalf("incomplete header must not bind source: %+v", src)
		}

		env.writeFile(fileInc, c12+"\n"+codexMetaLine("2026-12-23T12:35:01Z", idInc, "/repo/inc")+"\n"+codexMsgLine("2026-12-23T12:35:02Z", "minc", "user", "recoveredAfterTransientHeader")+"\n")
		if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
			t.Fatal(err)
		}
		if evs, err := st.ListTranscriptEvents(ctx, "lap://codex/"+idInc); err != nil || len(evs) != 1 || evs[0].TextSnippet != "recoveredAfterTransientHeader" {
			t.Fatalf("transient incomplete header did not recover: %+v err=%v", evs, err)
		}
	})
}

func TestCodexMultiActiveSourceSyncReusesCanonicalWalkCache(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	const totalFiles, activeFiles = 60, 15
	paths, ids := make([]string, totalFiles), make([]string, totalFiles)
	for i := 0; i < totalFiles; i++ {
		ids[i] = fmt.Sprintf("019d2b24-mc%02d-7000-8000-00000000%04d", i%100, i)
		paths[i] = env.writeRollout(fmt.Sprintf("rollout-2026-12-23T13-%02d-00-%s.jsonl", i%60, ids[i]),
			codexMetaLine("2026-12-23T13:00:00Z", ids[i], "/repo/mc")+"\n"+codexMsgLine("2026-12-23T13:00:01Z", fmt.Sprintf("m1_%d", i), "user", fmt.Sprintf("init_%d", i))+"\n")
	}
	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < activeFiles; i++ {
		f, err := os.OpenFile(paths[i], os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.WriteString(codexMsgLine("2026-12-23T13:05:00Z", fmt.Sprintf("m2_%d", i), "user", fmt.Sprintf("appended_%d", i)) + "\n")
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	env.writeFile(paths[activeFiles],
		codexMetaLine("2026-12-23T13:00:00Z", ids[activeFiles+1], "/repo/mc")+"\n"+
			codexMsgLine("2026-12-23T13:00:01Z", fmt.Sprintf("m1_%d", activeFiles), "user", fmt.Sprintf("init_%d", activeFiles))+"\n"+
			codexMsgLine("2026-12-23T13:05:00Z", "m2_bad", "user", "MUST_NOT_APPEND_SWAPPED")+"\n")

	walkCount := 0
	prevHook := testOnCodexCanonicalWalk
	testOnCodexCanonicalWalk = func() { walkCount++ }
	defer func() { testOnCodexCanonicalWalk = prevHook }()

	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil {
		t.Fatal(err)
	}
	if walkCount != 0 {
		t.Fatalf("expected 0 canonical directory walks during normal incremental append, got %d", walkCount)
	}
	for i := 0; i < activeFiles; i++ {
		if evs, err := st.ListTranscriptEvents(ctx, "lap://codex/"+ids[i]); err != nil || len(evs) != 2 || evs[1].TextSnippet != fmt.Sprintf("appended_%d", i) {
			t.Fatalf("active source %d missing appended event: %+v err=%v", i, evs, err)
		}
	}
	if evs, err := st.ListTranscriptEvents(ctx, "lap://codex/"+ids[activeFiles]); err != nil || len(evs) != 1 {
		t.Fatalf("swapped source must be blocked in O(1) incremental check: %+v err=%v", evs, err)
	}

	// Batch legacy upgrade across 5 non-SQLite sources reuses 1 shared canonical directory walk.
	env.writeFile(paths[activeFiles],
		codexMetaLine("2026-12-23T13:00:00Z", ids[activeFiles], "/repo/mc")+"\n"+
			codexMsgLine("2026-12-23T13:00:01Z", fmt.Sprintf("m1_%d", activeFiles), "user", fmt.Sprintf("init_%d", activeFiles))+"\n")
	for i := 0; i < 5; i++ {
		if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
			SourceID: store.CodexUpgradeSourceID(paths[i]), Driver: "codex", SessionURI: "lap://codex/" + ids[i],
			SourceKind: "watermark", Locator: paths[i], CursorToken: "0", MtimeMs: 1000,
		}); err != nil {
			t.Fatal(err)
		}
	}
	walkCount = 0
	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
		t.Fatal(err)
	}
	if walkCount != 1 {
		t.Fatalf("expected 1 shared canonical directory walk across 5 legacy upgrades, got %d", walkCount)
	}
}

func BenchmarkSyncCodexActiveSourcesNoSQLite(b *testing.B) {
	ctx := context.Background()
	env := newCodexTestEnv(b)
	st := env.openStore()

	const totalFiles, activeFiles = 200, 30
	paths := make([]string, totalFiles)
	for i := 0; i < totalFiles; i++ {
		id := fmt.Sprintf("019d2b24-bm%02d-7000-8000-00000000%04d", i%100, i)
		paths[i] = env.writeRollout(fmt.Sprintf("rollout-2026-12-23T14-%02d-00-%s.jsonl", i%60, id),
			codexMetaLine("2026-12-23T14:00:00Z", id, "/repo/bm")+"\n"+codexMsgLine("2026-12-23T14:00:01Z", fmt.Sprintf("b0_%d", i), "user", fmt.Sprintf("init_%d", i))+"\n")
	}
	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}, FullScan: true}); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		for i := 0; i < activeFiles; i++ {
			f, err := os.OpenFile(paths[i], os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				b.Fatal(err)
			}
			_, err = f.WriteString(codexMsgLine("2026-12-23T14:05:00Z", fmt.Sprintf("b_%d_%d", iter, i), "user", fmt.Sprintf("delta_%d_%d", iter, i)) + "\n")
			_ = f.Close()
			if err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()
		if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
			b.Fatal(err)
		}
	}
}

func TestCodexTransientOpenErrorDoesNotAdvanceWatermark(t *testing.T) {
	transientEMFILE, transientEIO := errors.New("too many open files"), errors.New("input/output error")
	if isPermanentSourceOpenErr(fmt.Errorf("%w: %w", ErrRawSourceUnavailable, transientEMFILE)) ||
		isPermanentSourceOpenErr(fmt.Errorf("%w: %w", ErrRawSourceUnavailable, transientEIO)) ||
		!isPermanentSourceOpenErr(fmt.Errorf("%w: %w", ErrRawSourceUnavailable, os.ErrPermission)) ||
		!isPermanentSourceOpenErr(ErrRawSourceMissing) || !isPermanentSourceOpenErr(ErrRawSourceChanged) {
		t.Fatalf("isPermanentSourceOpenErr classification mismatch")
	}

	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	idA, idB := "019d2b24-to01-7000-8000-000000000001", "019d2b24-to02-7000-8000-000000000002"
	fileA := env.writeRollout("rollout-2026-12-23T15-00-00-"+idA+".jsonl", codexMetaLine("2026-12-23T15:00:00Z", idA, "/repo/a")+"\n"+codexMsgLine("2026-12-23T15:00:01Z", "mta", "user", "recoveredAfterTransientEMFILE")+"\n")
	fileB := env.writeRollout("rollout-2026-12-23T15-01-00-"+idB+".jsonl", codexMetaLine("2026-12-23T15:01:00Z", idB, "/repo/b")+"\n"+codexMsgLine("2026-12-23T15:01:01Z", "mtb", "user", "siblingFileBOk")+"\n")
	now := time.Now()
	_ = os.Chtimes(fileA, now.Add(-10*time.Second), now.Add(-10*time.Second))
	_ = os.Chtimes(fileB, now, now)

	failA := true
	prevHook := testBeforeCodexOpenHook
	testBeforeCodexOpenHook = func(rawFile string) error {
		if failA && filepath.Clean(rawFile) == filepath.Clean(fileA) {
			return fmt.Errorf("%w: %w", ErrRawSourceUnavailable, transientEMFILE)
		}
		return nil
	}
	defer func() { testBeforeCodexOpenHook = prevHook }()

	if rep1, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || len(rep1.Warnings) == 0 {
		t.Fatalf("round 1 mismatch: rep=%+v err=%v", rep1, err)
	}
	if wm, _ := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark"); wm != nil {
		t.Fatalf("transient EMFILE must NOT advance dirwatermark: %+v", wm)
	}
	if evsB, err := st.ListTranscriptEvents(ctx, "lap://codex/"+idB); err != nil || len(evsB) != 1 || evsB[0].TextSnippet != "siblingFileBOk" {
		t.Fatalf("fileB missing on round 1: %+v err=%v", evsB, err)
	}
	if evsA, _ := st.ListTranscriptEvents(ctx, "lap://codex/"+idA); len(evsA) != 0 {
		t.Fatalf("fileA must be unindexed during fault: %+v", evsA)
	}

	failA = false
	if rep2, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || len(rep2.Warnings) != 0 {
		t.Fatalf("round 2 recovery mismatch: rep=%+v err=%v", rep2, err)
	}
	if evsA, err := st.ListTranscriptEvents(ctx, "lap://codex/"+idA); err != nil || len(evsA) != 1 || evsA[0].TextSnippet != "recoveredAfterTransientEMFILE" {
		t.Fatalf("older fileA did not recover on warm sync: %+v err=%v", evsA, err)
	}
	if wm, err := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark"); err != nil || wm == nil {
		t.Fatalf("dirwatermark did not advance after recovery: wm=%+v err=%v", wm, err)
	}
}

func TestCodexInvalidExistingSessionURIBlocked(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	for _, tc := range []struct {
		name, badURI, id string
		withMarker       bool
	}{
		{"malformed_uri_append", "not-a-valid-uri", "019d2b24-bu01-7000-8000-000000000001", true},
		{"wrong_provider_upgrade", "lap://claude-code/some-id", "019d2b24-bu02-7000-8000-000000000002", false},
	} {
		prefix := codexMetaLine("2026-12-23T16:00:00Z", tc.id, "/repo/bu") + "\n"
		fp := env.writeRollout("rollout-2026-12-23T16-00-00-"+tc.id+".jsonl", prefix+codexMsgLine("2026-12-23T16:00:01Z", "mbu", "user", "MUST_NOT_APPEND_INVALID_URI")+"\n")
		cur := fmt.Sprintf("%d", len(prefix))
		env.seedLegacy(st, tc.badURI, fp, int64(len(prefix)), 1000)
		if tc.withMarker {
			if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
				SourceID: store.CodexUpgradeSourceID(fp), Driver: "codex", SessionURI: tc.badURI,
				SourceKind: "watermark", Locator: fp, CursorToken: cur, MtimeMs: 1000,
			}); err != nil {
				t.Fatal(err)
			}
		}
		rep := &SyncReport{}
		if !syncCodexJSONLFile(ctx, st, fp, rep) || len(rep.Warnings) == 0 {
			t.Fatalf("%s: expected non-wedging warning, got rep=%+v", tc.name, rep)
		}
		if evs, _ := st.ListTranscriptEvents(ctx, tc.badURI); len(evs) != 0 {
			t.Fatalf("%s: appended under invalid URI: %+v", tc.name, evs)
		}
		if src, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+fp); err != nil || src.CursorToken != cur {
			t.Fatalf("%s: cursor changed: want %s got %+v err=%v", tc.name, cur, src, err)
		}
	}
}

func TestCodexDuplicateSessionIDAcrossSessionsAndArchivedDoesNotWedgeWatermark(t *testing.T) {
	ctx := context.Background()
	env := newCodexTestEnv(t)
	st := env.openStore()

	dupID, sibID := "019d2b24-dp01-7000-8000-000000000001", "019d2b24-dp02-7000-8000-000000000002"
	meta := codexMetaLine("2026-12-23T18:00:00Z", dupID, "/repo/dup")
	m1 := codexMsgLine("2026-12-23T18:00:01Z", "md1", "user", "dupInitialMsg")
	activeFile := env.writeRollout("rollout-2026-12-23T18-00-00-"+dupID+".jsonl", meta+"\n"+m1+"\n")
	archFile := env.writeArchived("rollout-2026-12-23T18-00-00-"+dupID+".jsonl", meta+"\n"+m1+"\n")
	baseT := time.Now().Add(-20 * time.Second)
	_ = os.Chtimes(archFile, baseT.Add(-2*time.Second), baseT.Add(-2*time.Second))
	_ = os.Chtimes(activeFile, baseT, baseT)

	if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
		t.Fatal(err)
	}
	wm1, _ := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark")
	if wm1 == nil {
		t.Fatalf("expected initial dirwatermark")
	}

	m2 := codexMsgLine("2026-12-23T18:01:00Z", "md2", "user", "dupAppendedMsg")
	appended := meta + "\n" + m1 + "\n" + m2 + "\n"
	env.writeFile(activeFile, appended)
	env.writeFile(archFile, appended)
	if err := st.UpsertTranscriptSource(ctx, &store.TranscriptSource{
		SourceID: store.CodexUpgradeSourceID(archFile), Driver: "codex", SessionURI: "lap://codex/" + dupID,
		SourceKind: "watermark", Locator: archFile, CursorToken: "0", MtimeMs: 1000,
	}); err != nil {
		t.Fatal(err)
	}
	archT, activeT, sibT := time.UnixMilli(wm1.MtimeMs).Add(time.Second), time.UnixMilli(wm1.MtimeMs).Add(2*time.Second), time.UnixMilli(wm1.MtimeMs).Add(5*time.Second)
	_ = os.Chtimes(archFile, archT, archT)
	_ = os.Chtimes(activeFile, activeT, activeT)
	sibFile := env.writeRollout("rollout-2026-12-23T18-05-00-"+sibID+".jsonl",
		codexMetaLine("2026-12-23T18:05:00Z", sibID, "/repo/sib")+"\n"+codexMsgLine("2026-12-23T18:05:01Z", "ms1", "user", "siblingAfterDuplicateID")+"\n")
	_ = os.Chtimes(sibFile, sibT, sibT)

	if rep2, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep2.CodexUpgradePending || len(rep2.Warnings) != 0 {
		t.Fatalf("round 2 mismatch: rep=%+v err=%v", rep2, err)
	}
	if wm2, err := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark"); err != nil || wm2 == nil || wm2.MtimeMs < sibT.UnixMilli() {
		t.Fatalf("dirwatermark wedged: want >= %d got %+v err=%v", sibT.UnixMilli(), wm2, err)
	}
	if evs, err := st.ListTranscriptEvents(ctx, "lap://codex/"+sibID); err != nil || len(evs) != 1 || evs[0].TextSnippet != "siblingAfterDuplicateID" {
		t.Fatalf("sibling missing: %+v err=%v", evs, err)
	}
	if src, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+archFile); err != nil || src.CursorToken != fmt.Sprintf("%d", len(appended)) {
		t.Fatalf("archFile cursor not advanced: got %+v err=%v", src, err)
	}
	if rep3, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || rep3.CodexUpgradePending || len(rep3.Warnings) != 0 {
		t.Fatalf("round 3 mismatch: rep=%+v err=%v", rep3, err)
	}
}

func TestCodexLateSessionMetaAfterLine16Consistency(t *testing.T) {
	ctx := context.Background()

	t.Run("line_17_same_id_accepted_consistently", func(t *testing.T) {
		env := newCodexTestEnv(t)
		st := env.openStore()
		idA, uriA := "019d2b24-l17a-7000-8000-000000000001", "lap://codex/019d2b24-l17a-7000-8000-000000000001"
		fp := env.writeRollout("rollout-2026-12-23T20-00-00-"+idA+".jsonl",
			codexFillerLines(maxHeaderSkipLines)+codexMetaLine("2026-12-23T20:01:00Z", idA, "/repo/same")+"\n"+codexMsgLine("2026-12-23T20:01:01Z", "m_same", "user", "LATE_META_SAME_ID_NEEDLE")+"\n")

		if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
			t.Fatal(err)
		}
		evs, err := st.ListTranscriptEvents(ctx, uriA)
		if err != nil || len(evs) != 1 || evs[0].TextSnippet != "LATE_META_SAME_ID_NEEDLE" {
			t.Fatalf("Sync failed: %+v err=%v", evs, err)
		}
		if hyd, err := HydrateTranscriptEventText(ctx, "codex", evs[0], nil); err != nil || hyd.Text != "LATE_META_SAME_ID_NEEDLE" {
			t.Fatalf("Hydrate failed: %+v err=%v", hyd, err)
		}
		if page, _, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", uriA, idA, 1, 10); err != nil || len(page) != 1 {
			t.Fatalf("Disk Read failed: %+v err=%v", page, err)
		}
		if full, err := loadCodexEventsFromDisk(ctx, uriA, fp); err != nil || len(full) != 1 {
			t.Fatalf("Full Disk Read failed: %+v err=%v", full, err)
		}
		if fbRes, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{Query: "LATE_META_SAME_ID_NEEDLE", Drivers: []string{"codex"}, Limit: 5}); err != nil || len(fbRes.Hits) != 1 || fbRes.Hits[0].SessionURI != uriA {
			t.Fatalf("FallbackSearch failed: %+v err=%v", fbRes, err)
		}
	})

	t.Run("line_17_conflicting_id_rejected_consistently", func(t *testing.T) {
		env := newCodexTestEnv(t)
		st := env.openStore()
		idA, idB := "019d2b24-l17b-7000-8000-000000000001", "019d2b24-l17b-7000-8000-000000000002"
		uriA, uriB := "lap://codex/"+idA, "lap://codex/"+idB
		fp := env.writeRollout("rollout-2026-12-23T20-02-00-"+idA+".jsonl",
			codexFillerLines(maxHeaderSkipLines)+codexMetaLine("2026-12-23T20:02:00Z", idB, "/repo/conflict")+"\n"+codexMsgLine("2026-12-23T20:02:01Z", "m_conf", "user", "LATE_META_CONFLICT_MUST_NOT_LEAK")+"\n")

		if rep, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil || len(rep.Warnings) == 0 {
			t.Fatalf("Sync must warn on late conflict: rep=%+v err=%v", rep, err)
		}
		if src, _ := st.GetTranscriptSource(ctx, "codex:jsonl:"+fp); src != nil {
			t.Fatalf("conflicting file must not bind: %+v", src)
		}
		if evsA, _ := st.ListTranscriptEvents(ctx, uriA); len(evsA) != 0 {
			t.Fatalf("must not index under A: %+v", evsA)
		}
		if evsB, _ := st.ListTranscriptEvents(ctx, uriB); len(evsB) != 0 {
			t.Fatalf("must not index under B: %+v", evsB)
		}
		if wm, err := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark"); err != nil || wm == nil {
			t.Fatalf("must not wedge dirwatermark: wm=%+v err=%v", wm, err)
		}
		if _, _, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", uriA, idA, 1, 10); !errors.Is(err, ErrRawSourceChanged) {
			t.Fatalf("Disk Read must return ErrRawSourceChanged, got %v", err)
		}
		if _, err := loadCodexEventsFromDisk(ctx, uriA, fp); !errors.Is(err, ErrRawSourceChanged) {
			t.Fatalf("Full Disk Read must return ErrRawSourceChanged, got %v", err)
		}
		if fbRes, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{Query: "LATE_META_CONFLICT_MUST_NOT_LEAK", Drivers: []string{"codex"}, Limit: 5}); err != nil || len(fbRes.Hits) != 0 || !fbRes.Incomplete {
			t.Fatalf("FallbackSearch must reject conflict: res=%+v err=%v", fbRes, err)
		}
	})

	t.Run("leading_oversized_compacted_plus_line_17_same_and_conflicting_meta", func(t *testing.T) {
		env := newCodexTestEnv(t)
		st := env.openStore()
		bigComp := makeOversizedCodexCompactedLine(maxRawHydrateBytes+256, "")
		idSame, uriSame := "019d2b24-l17c-7000-8000-000000000001", "lap://codex/019d2b24-l17c-7000-8000-000000000001"
		env.writeRollout("rollout-2026-12-23T20-05-00-"+idSame+".jsonl",
			bigComp+"\n"+codexFillerLines(maxHeaderSkipLines-1)+codexMetaLine("2026-12-23T20:05:00Z", idSame, "/repo/c")+"\n"+codexMsgLine("2026-12-23T20:05:01Z", "m_csame", "user", "COMPACTED_LATE_SAME_ID_OK")+"\n")

		idConf, idOther := "019d2b24-l17c-7000-8000-000000000002", "019d2b24-l17c-7000-8000-000000000003"
		uriConf := "lap://codex/" + idConf
		fpConf := env.writeRollout("rollout-2026-12-23T20-06-00-"+idConf+".jsonl",
			bigComp+"\n"+codexFillerLines(maxHeaderSkipLines-1)+codexMetaLine("2026-12-23T20:06:00Z", idOther, "/repo/c2")+"\n"+codexMsgLine("2026-12-23T20:06:01Z", "m_cconf", "user", "COMPACTED_LATE_CONFLICT_BLOCKED")+"\n")

		if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
			t.Fatal(err)
		}
		if evs, err := st.ListTranscriptEvents(ctx, uriSame); err != nil || len(evs) != 1 || evs[0].TextSnippet != "COMPACTED_LATE_SAME_ID_OK" {
			t.Fatalf("same-ID file failed: %+v err=%v", evs, err)
		}
		if src, _ := st.GetTranscriptSource(ctx, "codex:jsonl:"+fpConf); src != nil {
			t.Fatalf("conflicting file must not bind: %+v", src)
		}
		if _, _, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", uriConf, idConf, 1, 10); !errors.Is(err, ErrRawSourceChanged) {
			t.Fatalf("Disk Read must reject conflict, got %v", err)
		}
		if fbRes, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{Query: "COMPACTED_LATE_CONFLICT_BLOCKED", Drivers: []string{"codex"}, Limit: 5}); err != nil || len(fbRes.Hits) != 0 || !fbRes.Incomplete {
			t.Fatalf("FallbackSearch must reject conflict: res=%+v err=%v", fbRes, err)
		}
	})

	t.Run("line_17_unicode_escaped_session_meta_same_and_conflicting", func(t *testing.T) {
		env := newCodexTestEnv(t)
		st := env.openStore()
		idSame, uriSame := "019d2b24-u17a-7000-8000-000000000001", "lap://codex/019d2b24-u17a-7000-8000-000000000001"
		env.writeRollout("rollout-2026-12-23T20-10-00-"+idSame+".jsonl",
			codexFillerLines(maxHeaderSkipLines)+fmt.Sprintf(`{"timestamp":"2026-12-23T20:10:00Z","\u0074ype":"\u0073ession_meta","payload":{"id":%q,"cwd":"/repo/ue"}}`, idSame)+"\n"+codexMsgLine("2026-12-23T20:10:01Z", "m_ue1", "user", "UNICODE_ESCAPED_SAME_ID_OK")+"\n")

		idConf, idOther := "019d2b24-u17b-7000-8000-000000000001", "019d2b24-u17b-7000-8000-000000000002"
		uriConf := "lap://codex/" + idConf
		fpConf := env.writeRollout("rollout-2026-12-23T20-11-00-"+idConf+".jsonl",
			codexFillerLines(maxHeaderSkipLines)+fmt.Sprintf(`{"timestamp":"2026-12-23T20:11:00Z","\u0074ype":"\u0073ession_meta","payload":{"id":%q,"cwd":"/repo/ue2"}}`, idOther)+"\n"+codexMsgLine("2026-12-23T20:11:01Z", "m_ue2", "user", "UNICODE_ESCAPED_CONFLICT_BLOCKED")+"\n")

		if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
			t.Fatal(err)
		}
		if evs, err := st.ListTranscriptEvents(ctx, uriSame); err != nil || len(evs) != 1 || evs[0].TextSnippet != "UNICODE_ESCAPED_SAME_ID_OK" {
			t.Fatalf("escaped same-ID sync failed: %+v err=%v", evs, err)
		}
		if page, _, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", uriSame, idSame, 1, 5); err != nil || len(page) != 1 {
			t.Fatalf("escaped same-ID Disk Read failed: %+v err=%v", page, err)
		}
		if fbRes, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{Query: "UNICODE_ESCAPED_SAME_ID_OK", Drivers: []string{"codex"}, Limit: 5}); err != nil || len(fbRes.Hits) != 1 || fbRes.Hits[0].SessionURI != uriSame {
			t.Fatalf("escaped same-ID FallbackSearch failed: %+v err=%v", fbRes, err)
		}
		if src, _ := st.GetTranscriptSource(ctx, "codex:jsonl:"+fpConf); src != nil {
			t.Fatalf("escaped conflict must not bind: %+v", src)
		}
		if _, _, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", uriConf, idConf, 1, 5); !errors.Is(err, ErrRawSourceChanged) {
			t.Fatalf("escaped conflict Disk Read must return ErrRawSourceChanged, got %v", err)
		}
		if _, err := loadCodexEventsFromDisk(ctx, uriConf, fpConf); !errors.Is(err, ErrRawSourceChanged) {
			t.Fatalf("escaped conflict Full Disk Read must return ErrRawSourceChanged, got %v", err)
		}
		if fbRes, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{Query: "UNICODE_ESCAPED_CONFLICT_BLOCKED", Drivers: []string{"codex"}, Limit: 5}); err != nil || len(fbRes.Hits) != 0 || !fbRes.Incomplete {
			t.Fatalf("escaped conflict FallbackSearch must reject: %+v err=%v", fbRes, err)
		}
	})

	t.Run("early_messages_before_line_17_conflict_limit_one_and_maxhits_one", func(t *testing.T) {
		env := newCodexTestEnv(t)

		// Conflict on line 17 with early matching messages on lines 1-2 -> limit=1 & maxHits=1 must still reject.
		idA, idB := "019d2b24-er17-7000-8000-000000000001", "019d2b24-er17-7000-8000-000000000002"
		uriA := "lap://codex/" + idA
		env.writeRollout("rollout-2026-12-23T20-15-00-"+idA+".jsonl",
			codexMsgLine("2026-12-23T20:15:01Z", "me1", "user", "EARLY_LINE1_CONFLICT_TRAP")+"\n"+
				codexMsgLine("2026-12-23T20:15:02Z", "me2", "assistant", "EARLY_LINE2_CONFLICT_TRAP")+"\n"+
				codexFillerLines(maxHeaderSkipLines-2)+codexMetaLine("2026-12-23T20:15:17Z", idB, "/repo/er")+"\n")
		if _, _, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", uriA, idA, 1, 1); !errors.Is(err, ErrRawSourceChanged) {
			t.Fatalf("Disk Read(limit=1) must catch line-17 conflict, got %v", err)
		}
		if fbRes, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{Query: "EARLY_LINE1_CONFLICT_TRAP", Drivers: []string{"codex"}, Limit: 1, MaxHitsPerSession: 1}); err != nil || len(fbRes.Hits) != 0 || !fbRes.Incomplete {
			t.Fatalf("FallbackSearch(limit=1) must catch line-17 conflict: res=%+v err=%v", fbRes, err)
		}

		// Positive counterpart: matching line-17 session_meta -> limit=1 & maxHits=1 succeed.
		idPos, uriPos := "019d2b24-er17-7000-8000-000000000003", "lap://codex/019d2b24-er17-7000-8000-000000000003"
		env.writeRollout("rollout-2026-12-23T20-16-00-"+idPos+".jsonl",
			codexMsgLine("2026-12-23T20:16:01Z", "mp1", "user", "EARLY_LINE1_MATCHING_OK")+"\n"+
				codexMsgLine("2026-12-23T20:16:02Z", "mp2", "assistant", "EARLY_LINE2_MATCHING_OK")+"\n"+
				codexFillerLines(maxHeaderSkipLines-2)+codexMetaLine("2026-12-23T20:16:17Z", idPos, "/repo/pos")+"\n")
		if page, more, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", uriPos, idPos, 1, 1); err != nil || len(page) != 1 || !more || page[0].TextSnippet != "EARLY_LINE1_MATCHING_OK" {
			t.Fatalf("Disk Read(limit=1) matching line-17 failed: page=%+v more=%v err=%v", page, more, err)
		}
		if fbRes, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{Query: "EARLY_LINE1_MATCHING_OK", Drivers: []string{"codex"}, Limit: 1, MaxHitsPerSession: 1}); err != nil || len(fbRes.Hits) != 1 || fbRes.Hits[0].SessionURI != uriPos {
			t.Fatalf("FallbackSearch(limit=1) matching line-17 failed: res=%+v err=%v", fbRes, err)
		}

		// Unverifiable tail past header window (rejected >1 MiB non-compacted line on line 17).
		idUnv, uriUnv := "019d2b24-er17-7000-8000-000000000004", "lap://codex/019d2b24-er17-7000-8000-000000000004"
		bigRej := codexMsgLine("2026-12-23T20:17:17Z", "mu17", "user", strings.Repeat("Q", maxRawHydrateBytes+256)) + "\n"
		env.writeRollout("rollout-2026-12-23T20-17-00-"+idUnv+".jsonl",
			codexMsgLine("2026-12-23T20:17:01Z", "mu1", "user", "EARLY_LINE1_UNVERIFIABLE_TAIL")+"\n"+
				codexMsgLine("2026-12-23T20:17:02Z", "mu2", "assistant", "EARLY_LINE2_UNVERIFIABLE_TAIL")+"\n"+
				codexFillerLines(maxHeaderSkipLines-2)+bigRej)
		if _, _, err := LoadTranscriptEventsPageFromDisk(ctx, "codex", uriUnv, idUnv, 1, 1); !errors.Is(err, ErrRawSourceUnavailable) {
			t.Fatalf("unverifiable headerless tail must return ErrRawSourceUnavailable, got %v", err)
		}
		if fbRes, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{Query: "EARLY_LINE1_UNVERIFIABLE_TAIL", Drivers: []string{"codex"}, Limit: 1, MaxHitsPerSession: 1}); err != nil || len(fbRes.Hits) != 0 || !fbRes.Incomplete {
			t.Fatalf("FallbackSearch on unverifiable tail must reject: res=%+v err=%v", fbRes, err)
		}
	})

	t.Run("malformed_filename_id_rejected_in_go_and_ripgrep_fallback", func(t *testing.T) {
		env := newCodexTestEnv(t)
		badID := "bad id space"
		fpBad := env.writeRollout("rollout-2026-12-23T20-18-00-"+badID+".jsonl",
			codexMsgLine("2026-12-23T20:18:01Z", "mb1", "user", "MALFORMED_URI_EARLY_TRAP")+"\n"+
				codexMsgLine("2026-12-23T20:18:02Z", "mb2", "assistant", "MALFORMED_URI_EARLY_TRAP_2")+"\n"+
				codexFillerLines(maxHeaderSkipLines-2)+codexMetaLine("2026-12-23T20:18:17Z", "019d2b24-b4d0-7000-8000-000000000099", "/repo/other")+"\n")
		roots := []fallbackRoot{{driver: "codex", dir: filepath.Join(env.codexHome, "sessions")}}

		if hits, inc := scanFallbackFileEventsWithStatus(ctx, "codex", "lap://codex/"+badID, fpBad, []byte("malformed_uri_early_trap"), 1); len(hits) != 0 || !inc {
			t.Fatalf("scanFallbackFileEventsWithStatus must reject unparseable URI: hits=%+v inc=%v", hits, inc)
		}
		if hits, inc := fallbackSearchGoScan(ctx, roots, "MALFORMED_URI_EARLY_TRAP", store.SearchOpts{Drivers: []string{"codex"}}, 1, 1); len(hits) != 0 || !inc {
			t.Fatalf("fallbackSearchGoScan must reject malformed ID: hits=%+v inc=%v", hits, inc)
		}
		if rgBin, err := exec.LookPath("rg"); err == nil && rgBin != "" {
			if hits, inc, err := fallbackSearchWithRipgrep(ctx, rgBin, roots, "MALFORMED_URI_EARLY_TRAP", store.SearchOpts{Drivers: []string{"codex"}}, 1, 1); err != nil || len(hits) != 0 || !inc {
				t.Fatalf("fallbackSearchWithRipgrep must reject malformed ID: hits=%+v inc=%v err=%v", hits, inc, err)
			}
		}
		if fbRes, err := FallbackSearchTranscriptsWithReport(ctx, store.SearchOpts{Query: "MALFORMED_URI_EARLY_TRAP", Drivers: []string{"codex"}, Limit: 1, MaxHitsPerSession: 1}); err != nil || len(fbRes.Hits) != 0 || !fbRes.Incomplete {
			t.Fatalf("FallbackSearchTranscriptsWithReport must reject malformed ID: res=%+v err=%v", fbRes, err)
		}
	})
}

func TestFallbackSearchMidFlushTailVsOversizedIncompleteParity(t *testing.T) {
	if defaultOversizedSkipBytes != 16*1024*1024 || defaultHeaderDrainBytes != 16*1024*1024 {
		t.Fatalf("expected 16 MiB single-line and header ceilings, got line=%d header=%d", defaultOversizedSkipBytes, defaultHeaderDrainBytes)
	}
	ctx := context.Background()
	env := newCodexTestEnv(t)
	claudeProj := filepath.Join(env.tmp, ".claude", "projects", "demo")
	if err := os.MkdirAll(claudeProj, 0o755); err != nil {
		t.Fatal(err)
	}

	// 1. Headered Codex + normal mid-flush tail -> hit preserved, incomplete=false.
	id1 := "019d2b24-f101-7000-8000-000000000001"
	fp1 := env.writeRollout("rollout-2026-12-23T21-00-00-"+id1+".jsonl",
		codexMetaLine("2026-12-23T21:00:00Z", id1, "/repo/t1")+"\n"+codexMsgLine("2026-12-23T21:00:01Z", "m1", "user", "MIDFLUSH_HEADERED_OK")+"\n"+`{"timestamp":"2026-12-23T21:00:02Z","type":"response_item","payload":{"partial`)
	if hits, inc := scanFallbackFileEventsWithStatus(ctx, "codex", "lap://codex/"+id1, fp1, []byte("midflush_headered_ok"), 5); len(hits) != 1 || inc {
		t.Fatalf("headered Codex mid-flush mismatch: hits=%d inc=%v", len(hits), inc)
	}

	// 2. Headerless Codex + normal mid-flush tail -> 0 hits, incomplete=true.
	id2 := "019d2b24-f102-7000-8000-000000000002"
	fp2 := env.writeRollout("rollout-2026-12-23T21-01-00-"+id2+".jsonl",
		codexMsgLine("2026-12-23T21:01:01Z", "m2", "user", "MIDFLUSH_HEADERLESS_BLOCK")+"\n"+`{"timestamp":"2026-12-23T21:01:02Z","type":"session_meta","payload":{"id":"other`)
	if hits, inc := scanFallbackFileEventsWithStatus(ctx, "codex", "lap://codex/"+id2, fp2, []byte("midflush_headerless_block"), 5); len(hits) != 0 || !inc {
		t.Fatalf("headerless Codex truncated tail mismatch: hits=%d inc=%v", len(hits), inc)
	}

	// 3. Headered Codex + >1 MiB oversized incomplete tail -> earlier hit kept, incomplete=true.
	id3 := "019d2b24-f103-7000-8000-000000000003"
	fp3 := env.writeRollout("rollout-2026-12-23T21-02-00-"+id3+".jsonl",
		codexMetaLine("2026-12-23T21:02:00Z", id3, "/repo/t3")+"\n"+codexMsgLine("2026-12-23T21:02:01Z", "m3", "user", "OVERSIZED_TAIL_HEADERED_HIT")+"\n"+strings.TrimSuffix(makeOversizedCodexCompactedLine(maxRawHydrateBytes+256, ""), "\n"))
	if hits, inc := scanFallbackFileEventsWithStatus(ctx, "codex", "lap://codex/"+id3, fp3, []byte("oversized_tail_headered_hit"), 5); len(hits) != 1 || !inc {
		t.Fatalf("headered Codex oversized incomplete tail mismatch: hits=%d inc=%v", len(hits), inc)
	}

	// 4. Claude Code + normal mid-flush tail -> earlier hit kept, incomplete=false.
	cid := "claude-midflush-001"
	fpC := env.writeFile(filepath.Join(claudeProj, cid+".jsonl"),
		fmt.Sprintf(`{"type":"user","sessionId":%q,"timestamp":"2026-12-23T21:03:00Z","message":{"role":"user","content":"CLAUDE_MIDFLUSH_OK"}}`, cid)+"\n"+`{"type":"assistant","sessionId":"claude-midflush-001","message":{"content":"partial`)
	if hits, inc := scanFallbackFileEventsWithStatus(ctx, "claude-code", "lap://claude-code/"+cid, fpC, []byte("claude_midflush_ok"), 5); len(hits) != 1 || inc {
		t.Fatalf("Claude mid-flush mismatch: hits=%d inc=%v", len(hits), inc)
	}
}

// A legacy mis-attributed fork whose rollout cannot be re-parsed cleanly must stay
// bound to its old session without holding codex:jsonl:dirwatermark back for every
// other session, and must still heal once the file becomes readable.
func TestCodexReattributeDeterministicFailureDoesNotWedgeWatermark(t *testing.T) {
	const (
		parentID = "019d2b24-1111-7000-8000-0000000000a1"
		childID  = "019d2b24-2222-7000-8000-0000000000a2"
	)
	head := strings.Join([]string{
		fmt.Sprintf(`{"timestamp":"2026-12-23T09:01:00Z","type":"session_meta","payload":{"id":%q,"forked_from_id":%q,"cwd":"/c"}}`, childID, parentID),
		codexMetaLine("2026-12-23T08:50:00Z", parentID, "/p"),
		codexToolCallLine("2026-12-23T09:01:01Z", "ctc_1", "call_1", "exec", "echo CHILD"),
	}, "\n") + "\n"
	bigMsg := codexMsgLine("2026-12-23T09:01:02Z", "big", "user", strings.Repeat("x", maxRawHydrateBytes+1024))

	for _, tc := range []struct {
		name string
		tail string
	}{
		{"corrupt_json_line", "{not json}\n"},
		{"rejected_oversized_line", bigMsg + "\n"},
		{"unfinished_tail", `{"timestamp":"2026-12-23T09:0`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newCodexTestEnv(t)
			st := env.openStore()
			parentURI := "lap://codex/" + parentID
			childPath := env.writeRollout("rollout-2026-12-23T09-01-00-"+childID+".jsonl", head+tc.tail)
			env.seedLegacy(st, parentURI, childPath, int64(len(head)), 1000)
			const oldWatermark = int64(1_000_000)
			env.seedDirWatermark(st, oldWatermark)

			for i := 0; i < 2; i++ {
				rep, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}})
				if err != nil {
					t.Fatal(err)
				}
				if !rep.CodexUpgradePending {
					t.Fatalf("un-healed fork must stay reported as pending, got %+v", rep)
				}
			}
			wm, err := st.GetTranscriptSource(ctx, "codex:jsonl:dirwatermark")
			if err != nil {
				t.Fatal(err)
			}
			if wm.MtimeMs <= oldWatermark {
				t.Fatalf("un-healable fork wedged dirwatermark at %d", wm.MtimeMs)
			}
			src, err := st.GetTranscriptSource(ctx, "codex:jsonl:"+childPath)
			if err != nil || src.SessionURI != parentURI || src.CursorToken != fmt.Sprint(len(head)) {
				t.Fatalf("failed re-attribution must not touch the existing binding: src=%+v err=%v", src, err)
			}

			env.writeFile(childPath, head)
			if _, err := SyncAll(ctx, st, SyncOptions{Drivers: []string{"codex"}}); err != nil {
				t.Fatal(err)
			}
			evs, err := st.ListTranscriptEvents(ctx, "lap://codex/"+childID)
			if err != nil || len(evs) != 1 || evs[0].TextSnippet != "exec echo CHILD" {
				t.Fatalf("fork must heal once readable: evs=%+v err=%v", evs, err)
			}
		})
	}
}
