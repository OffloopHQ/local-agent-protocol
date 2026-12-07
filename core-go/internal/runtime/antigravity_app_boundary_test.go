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

func TestAntigravityAppAndIDEBoundaryNeverInvokesAgyResume(t *testing.T) {
	st, tmpDir := setupTestEnv(t)
	ctx := context.Background()

	geminiHome := filepath.Join(tmpDir, "gemini")
	t.Setenv("LAP_GEMINI_HOME", geminiHome)
	t.Setenv("ANTIGRAVITY_CLI_HOME", filepath.Join(geminiHome, "antigravity-cli"))

	argsLog := filepath.Join(tmpDir, "agy-should-not-run.log")
	mockBin := writeMockAgyScript(t, `
echo "$*" >> "`+argsLog+`"
echo '{"conversation_id":"a4f5369e-a43c-441a-9af1-f70f73186c8a","result":"cli resumed ok"}'
`)
	t.Setenv("LAP_AGY_BIN", mockBin)

	mgr := NewManager(st)
	defer mgr.CloseAll(ctx)

	// 1. Create an UNINDEXED Antigravity App trajectory on disk (not in state.db yet!).
	appUUID := "90e81124-656a-4df7-a65c-a7019ff5a108"
	appBrain := filepath.Join(geminiHome, "antigravity", "brain", appUUID)
	if err := os.MkdirAll(appBrain, 0o755); err != nil {
		t.Fatalf("mkdir app brain: %v", err)
	}

	_, err := mgr.Adopt(ctx, AdoptRequest{
		SessionURI: "lap://antigravity/" + appUUID,
		OnConflict: "fork",
		Prompt:     "try to resume app uuid",
	})
	if err == nil {
		t.Fatalf("expected Adopt on unindexed App UUID to fail with ErrCapabilityUnsupported")
	}
	var rpcErr *rpc.Error
	if !errors.As(err, &rpcErr) || rpcErr.Code != rpc.ErrCapabilityUnsupported {
		t.Fatalf("expected rpc.ErrCapabilityUnsupported (-32004), got %T %v", err, err)
	}
	if !strings.Contains(err.Error(), "handoff") || !strings.Contains(err.Error(), "Sidecar") {
		t.Fatalf("expected actionable recovery routes in error, got: %v", err)
	}
	if _, statErr := os.Stat(argsLog); statErr == nil {
		t.Fatalf("agy CLI must NEVER be invoked for an App UUID!")
	}

	// 2. Indexed stopped observed App session: ValidateSendTurn and SendTurn both refuse upfront.
	now := time.Now().UnixMilli()
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       "lap://antigravity/" + appUUID,
		Driver:           "antigravity",
		Ownership:        "observed",
		Status:           "stopped",
		CapabilitiesJSON: `{"surface":"app"}`,
		UpdatedAt:        now,
	})
	if err := mgr.ValidateSendTurn(ctx, "lap://antigravity/"+appUUID); err == nil {
		t.Fatalf("expected ValidateSendTurn to reject observed stopped App session")
	}
	if _, err := mgr.SendTurn(ctx, TurnRequest{SessionURI: "lap://antigravity/" + appUUID, Prompt: "hello"}); err == nil {
		t.Fatalf("expected SendTurn to reject observed stopped App session")
	}
	if _, statErr := os.Stat(argsLog); statErr == nil {
		t.Fatalf("agy CLI must NEVER be invoked for indexed App session!")
	}

	// 3. Unindexed IDE UUID: also refused upfront without invoking agy.
	ideUUID := "11112222-3333-4444-5555-666677778888"
	if err := os.MkdirAll(filepath.Join(geminiHome, "antigravity-ide", "brain", ideUUID), 0o755); err != nil {
		t.Fatalf("mkdir ide brain: %v", err)
	}
	if _, err := mgr.Adopt(ctx, AdoptRequest{SessionURI: "lap://antigravity/" + ideUUID, Prompt: "resume ide"}); err == nil {
		t.Fatalf("expected Adopt on IDE UUID to fail upfront")
	}
	if _, statErr := os.Stat(argsLog); statErr == nil {
		t.Fatalf("agy CLI must NEVER be invoked for an IDE UUID!")
	}

	// 4. Stopped managed CLI session (lap://antigravity/sess-4130e15a966554ac) with nativeConversationId:
	//    Adopt MUST resolve nativeConversationId (a4f5369e-...) instead of passing sess-4130e15a966554ac!
	cliNativeID := "a4f5369e-a43c-441a-9af1-f70f73186c8a"
	if err := os.MkdirAll(filepath.Join(geminiHome, "antigravity-cli", "brain", cliNativeID), 0o755); err != nil {
		t.Fatalf("mkdir cli brain: %v", err)
	}
	managedURI := "lap://antigravity/sess-4130e15a966554ac"
	_ = st.UpsertSession(ctx, &store.Session{
		SessionURI:       managedURI,
		Driver:           "antigravity",
		Ownership:        "managed",
		Status:           "stopped",
		CapabilitiesJSON: `{"surface":"cli","nativeConversationId":"` + cliNativeID + `"}`,
		UpdatedAt:        now,
	})
	res, err := mgr.Adopt(ctx, AdoptRequest{
		SessionURI: managedURI,
		OnConflict: "fork",
		Prompt:     "continue cli session",
	})
	if err != nil {
		t.Fatalf("expected Adopt on stopped managed CLI session to succeed via nativeConversationId, got: %v", err)
	}
	if res.SessionURI != managedURI || res.Output != "cli resumed ok" {
		t.Fatalf("unexpected adopt result: %+v", res)
	}
	logged, err := os.ReadFile(argsLog)
	if err != nil {
		t.Fatalf("read argsLog: %v", err)
	}
	if !strings.Contains(string(logged), "--resume "+cliNativeID) || strings.Contains(string(logged), "sess-4130e15a966554ac") {
		t.Fatalf("expected agy --resume %s (not sess-4130e15a966554ac), got: %s", cliNativeID, string(logged))
	}
}
