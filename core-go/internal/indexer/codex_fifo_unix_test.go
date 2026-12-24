//go:build unix

package indexer

import (
	"context"
	"errors"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func TestCodexNonBlockingOpenRejectsFIFOWithoutBlocking(t *testing.T) {
	tmp := t.TempDir()
	fifoPath := filepath.Join(tmp, "rollout-fifo.jsonl")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("Mkfifo: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		ctx := context.Background()
		if _, _, err := openCodexVerifiedFile(ctx, fifoPath, nil); !errors.Is(err, ErrRawSourceChanged) {
			done <- err
			return
		}
		ev := store.TranscriptEvent{
			ID:          1,
			SessionURI:  "lap://codex/fifo-test",
			TurnID:      "ctc_1",
			Seq:         1,
			Role:        "assistant",
			Kind:        "tool_call",
			ToolName:    "exec",
			TextSnippet: "exec",
			RawFile:     fifoPath,
			RawOffset:   0,
			RawLen:      10,
		}
		if _, err := HydrateTranscriptEventTextWithOptions(ctx, "codex", ev, nil, HydrateOptions{
			AllowLegacyCodexProjection: true,
		}); !errors.Is(err, ErrRawSourceChanged) {
			done <- err
			return
		}
		if hits := scanFallbackFileEvents(ctx, "codex", "lap://codex/fifo-test", fifoPath, []byte("exec"), 5); len(hits) != 0 {
			done <- errors.New("expected 0 hits from FIFO fallback scan")
			return
		}
		done <- nil
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("FIFO rejection failed: %v", err)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("FIFO open blocked instead of failing fast with non-blocking open")
	}
}
