package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/rpc"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

// oneShotSlowBackend simulates a one-shot CLI driver (like codex/claude-code) that does not support in_turn steer.
type oneShotSlowBackend struct {
	delay time.Duration
}

func (b oneShotSlowBackend) Name() string { return "codex" }

func (b oneShotSlowBackend) RunTurn(ctx context.Context, _ *store.Session, prompt string, _ map[string]any, _ <-chan string) (*TurnResult, error) {
	select {
	case <-ctx.Done():
		return &TurnResult{Status: "interrupted"}, ctx.Err()
	case <-time.After(b.delay):
		return &TurnResult{Status: "completed", Output: "ran:" + prompt}, nil
	}
}

func TestPeerHostSteerQueueNextInterruptReplaceAndAutoDegrade(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()

	sess := &store.Session{
		SessionURI: "lap://codex/steer-p2-1",
		Driver:     "codex",
		Cwd:        tmpDir,
		Status:     "starting",
	}
	host, err := NewPeerHost(ctx, st, sess, oneShotSlowBackend{delay: 200 * time.Millisecond}, false)
	if err != nil {
		t.Fatalf("NewPeerHost: %v", err)
	}
	t.Cleanup(func() { _ = host.Stop(ctx) })

	// 1. Start turn 1 asynchronously.
	done1 := make(chan error, 1)
	go func() {
		_, err := host.SendTurn(ctx, TurnRequest{SessionURI: sess.SessionURI, Prompt: "turn-one"})
		done1 <- err
	}()

	var activeTurn string
	for i := 0; i < 40; i++ {
		if id := host.ActiveTurnID(); id != "" {
			activeTurn = id
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if activeTurn == "" {
		t.Fatalf("expected activeTurnId")
	}

	// 2. Mismatched expectedTurnId must return ErrTurnMismatchOrEnded.
	_, mismatchErr := host.Steer(ctx, SteerRequest{
		SessionURI:     sess.SessionURI,
		ExpectedTurnID: "turn_wrong",
		Message:        "nope",
		Strategy:       "inject",
	})
	var rpcErr *rpc.Error
	if !errors.As(mismatchErr, &rpcErr) || rpcErr.Code != rpc.ErrTurnMismatchOrEnded {
		t.Fatalf("expected ErrTurnMismatchOrEnded, got %v", mismatchErr)
	}

	// 3. inject on one-shot CLI backend auto-degrades to queue_next and runs automatically after turn 1.
	rcpt, err := host.Steer(ctx, SteerRequest{
		SessionURI:     sess.SessionURI,
		ExpectedTurnID: activeTurn,
		Message:        "follow-up-queued",
		Strategy:       "inject",
	})
	if err != nil {
		t.Fatalf("Steer inject auto-degrade failed: %v", err)
	}
	if rcpt.EffectiveStrategy != "queue_next" || rcpt.DeliveryStatus != "queued_for_next_turn" {
		t.Fatalf("expected auto-degrade to queue_next/queued_for_next_turn, got %+v", rcpt)
	}
	if err := <-done1; err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}

	// Wait for queued follow-up turn to finish and verify output.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if host.ActiveTurnID() == "" && host.LastOutput() == "ran:follow-up-queued" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if host.LastOutput() != "ran:follow-up-queued" {
		t.Fatalf("expected queued follow-up output 'ran:follow-up-queued', got %q", host.LastOutput())
	}

	// 4. Test interrupt_and_replace cancels active turn and immediately runs replacement.
	done2 := make(chan error, 1)
	go func() {
		_, err := host.SendTurn(ctx, TurnRequest{SessionURI: sess.SessionURI, Prompt: "to-be-cancelled"})
		done2 <- err
	}()
	activeTurn = ""
	for i := 0; i < 40; i++ {
		if id := host.ActiveTurnID(); id != "" {
			activeTurn = id
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	rcpt2, err := host.Steer(ctx, SteerRequest{
		SessionURI:     sess.SessionURI,
		ExpectedTurnID: activeTurn,
		Message:        "replacement-turn",
		Strategy:       "interrupt_and_replace",
	})
	if err != nil || rcpt2.EffectiveStrategy != "interrupt_and_replace" || rcpt2.DeliveryStatus != "degraded_interrupt" {
		t.Fatalf("interrupt_and_replace failed: rcpt=%+v err=%v", rcpt2, err)
	}
	<-done2 // cancelled turn returns
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if host.ActiveTurnID() == "" && host.LastOutput() == "ran:replacement-turn" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if host.LastOutput() != "ran:replacement-turn" {
		t.Fatalf("expected replacement output 'ran:replacement-turn', got %q", host.LastOutput())
	}
}

func TestManagerAdoptOnConflictError(t *testing.T) {
	st, _ := setupTestEnv(t)
	ctx := context.Background()
	mgr := NewManager(st)

	if err := st.UpsertSession(ctx, &store.Session{
		SessionURI: "lap://claude-code/active-adopt",
		Driver:     "claude-code",
		Ownership:  "attached",
		Status:     "running",
	}); err != nil {
		t.Fatal(err)
	}
	_, err := mgr.Adopt(ctx, AdoptRequest{
		SessionURI: "lap://claude-code/active-adopt",
		OnConflict: "error",
	})
	var rpcErr *rpc.Error
	if !errors.As(err, &rpcErr) || rpcErr.Code != rpc.ErrActiveWriterConflict {
		t.Fatalf("expected ErrActiveWriterConflict on active session with onConflict=error, got %v", err)
	}
}

func TestCodexBackendMultiTurnResume(t *testing.T) {
	tmp := t.TempDir()
	argsLog := filepath.Join(tmp, "args.log")
	fakeCodex := filepath.Join(tmp, "codex")
	script := `#!/bin/sh
echo "$@" >> "` + argsLog + `"
echo '{"thread_id":"thr_native_99","item":{"type":"agent_message","text":"ok"}}'
`
	if err := os.WriteFile(fakeCodex, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	b := CodexBackend{Binary: fakeCodex}
	sess := &store.Session{SessionURI: "lap://codex/s1", Driver: "codex", Cwd: tmp}

	// Turn 1: should use `exec --json --skip-git-repo-check -s workspace-write` and save nativeThreadId.
	if _, err := b.RunTurn(context.Background(), sess, "first prompt", nil, nil); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	if !strings.Contains(sess.CapabilitiesJSON, "thr_native_99") {
		t.Fatalf("expected nativeThreadId stored in CapabilitiesJSON, got %s", sess.CapabilitiesJSON)
	}

	// Turn 2: must use `exec resume --json --skip-git-repo-check ... thr_native_99 second prompt`
	// without unsupported `--full-auto` or `-C` flags.
	if _, err := b.RunTurn(context.Background(), sess, "second prompt", nil, nil); err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	logged, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(logged)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 invocations, got %d: %s", len(lines), string(logged))
	}
	if !strings.HasPrefix(lines[1], "exec resume --json --skip-git-repo-check") ||
		!strings.Contains(lines[1], "thr_native_99") ||
		strings.Contains(lines[1], "--full-auto") ||
		strings.Contains(lines[1], " -C ") {
		t.Fatalf("turn 2 did not resume native thread with valid codex exec resume flags: %s", lines[1])
	}
}

func TestStrictRPCValidationAndAliases(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()
	mgr := NewManager(st)
	t.Cleanup(func() { mgr.CloseAll(ctx) })

	// 1. Manager.Steer invalid strategy -> -32602
	_, err := mgr.Steer(ctx, SteerRequest{
		SessionURI: "lap://mock/s1",
		Message:    "hi",
		Strategy:   "bogus_strategy",
	})
	var rpcErr *rpc.Error
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32602 {
		t.Fatalf("expected -32602 for invalid steer strategy, got %v", err)
	}

	// 2. Manager.Adopt invalid onConflict -> -32602
	_, err = mgr.Adopt(ctx, AdoptRequest{
		SessionURI: "lap://codex/s1",
		OnConflict: "overwrite",
	})
	rpcErr = nil
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32602 {
		t.Fatalf("expected -32602 for invalid onConflict, got %v", err)
	}

	// 3. Manager.RouteMessage invalid delivery -> -32602
	_, err = mgr.RouteMessage(ctx, RouteMessageRequest{
		ToURI:    "lap://codex/s1",
		Body:     "hello",
		Delivery: "carrier_pigeon",
	})
	rpcErr = nil
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32602 {
		t.Fatalf("expected -32602 for invalid delivery, got %v", err)
	}

	// 4. Manager.RouteMessage empty body -> -32602
	_, err = mgr.RouteMessage(ctx, RouteMessageRequest{
		ToURI:    "lap://codex/s1",
		Body:     "   ",
		Delivery: "auto",
	})
	rpcErr = nil
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32602 {
		t.Fatalf("expected -32602 for empty body, got %v", err)
	}

	// 5. Manager.RouteMessage accepts "mailbox" alias -> queued_mailbox
	res, err := mgr.RouteMessage(ctx, RouteMessageRequest{
		ToURI:    "lap://codex/s-mailbox",
		Body:     "queued via alias",
		Delivery: "mailbox",
	})
	if err != nil || res.DeliveryActual != "queued_mailbox" {
		t.Fatalf("expected mailbox alias to succeed with queued_mailbox, got res=%+v err=%v", res, err)
	}

	// 6. PeerHost.handleRPC rejects empty prompt on turn.send with -32602
	spawned, err := mgr.StartHostedSession(ctx, SpawnRequest{
		Driver: "mock",
		Cwd:    tmpDir,
	})
	if err != nil {
		t.Fatalf("StartHostedSession: %v", err)
	}
	_, err = rpc.CallUnix(ctx, spawned.SocketPath, "turn.send", TurnRequest{
		SessionURI: spawned.SessionURI,
		Prompt:     "   ",
	})
	rpcErr = nil
	if !errors.As(err, &rpcErr) || rpcErr.Code != -32602 {
		t.Fatalf("expected -32602 for empty prompt over UDS, got %v", err)
	}
}
