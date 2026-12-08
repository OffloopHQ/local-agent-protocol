package indexer

import (
	"context"
	"encoding/base32"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"testing"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/driver"
	lapruntime "github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

func encodeGrokBotBlobName(sliceKey string) string {
	enc := base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString([]byte(sliceKey))
	return strings.ToLower(enc) + ".blob"
}

func TestGrokBotSyncDriverAndSecretCanary(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	appSupport := filepath.Join(tmp, "GrokBotAppSupport")
	persistDir := filepath.Join(appSupport, "sand-client-persistence")
	grokHome := filepath.Join(tmp, "grokbot-home")
	if err := os.MkdirAll(persistDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(grokHome, 0o755); err != nil {
		t.Fatal(err)
	}

	// Write desktop-status.json with current PID so appAlive == true.
	statusJSON := fmt.Sprintf(`{"version":1,"pid":%d,"appVersion":"1.9.0","startedAtMs":1796718823299,"signedIn":true}`, os.Getpid())
	if err := os.WriteFile(filepath.Join(appSupport, "desktop-status.json"), []byte(statusJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	daemonJSON := fmt.Sprintf(`{"pid":%d,"startedAt":1796726062269}`, os.Getpid())
	if err := os.WriteFile(filepath.Join(grokHome, "local-exec-daemon.json"), []byte(daemonJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	// Security canaries (0000 mode on Unix): MUST NEVER be opened or cause warnings.
	secretFile := filepath.Join(appSupport, "sand-secrets.json")
	if err := os.WriteFile(secretFile, []byte(`{"token":"DO-NOT-READ"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	nonAllowBlob := filepath.Join(persistDir, encodeGrokBotBlobName("sand.client.slice.account.grok%7Cuser_1.mcp.connect-logos"))
	if err := os.WriteFile(nonAllowBlob, []byte(`{"secret":"DO-NOT-READ"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if goruntime.GOOS != "windows" {
		_ = os.Chmod(secretFile, 0o000)
		_ = os.Chmod(nonAllowBlob, 0o000)
		t.Cleanup(func() {
			_ = os.Chmod(secretFile, 0o600)
			_ = os.Chmod(nonAllowBlob, 0o600)
		})
	}

	agentID := "28107604-B712-49E8-81EF-079E05F50F0B"
	rosterKey := "sand.client.slice.account.grok%7Cuser_1.roster.last-roster"
	rosterJSON := fmt.Sprintf(`{"schemaVersion":1,"value":{"rows":[{"id":%q,"name":"Grok Helper","title":"Daily Assistant","description":"Helps coordinate tasks","path":"/root/grok","lastActivityAt":1796726000000,"awaitingUserResponse":false,"harness":"sand","origin":"desktop"}]}}`, agentID)
	if err := os.WriteFile(filepath.Join(persistDir, encodeGrokBotBlobName(rosterKey)), []byte(rosterJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	selKey := "sand.client.slice.account.grok%7Cuser_1.selection.last-agent"
	selJSON := fmt.Sprintf(`{"schemaVersion":1,"value":{"agentId":%q}}`, agentID)
	if err := os.WriteFile(filepath.Join(persistDir, encodeGrokBotBlobName(selKey)), []byte(selJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	replicaKey := "sand.client.slice.account.grok%7Cuser_1.transcript.replicas." + agentID
	replicaPath := filepath.Join(persistDir, encodeGrokBotBlobName(replicaKey))
	replicaJSON := `{"schemaVersion":1,"value":{"persistedAt":1796726001000,"entries":[{"kind":"message","id":"m1","role":"user","content":"Check staging deploy","timestampMs":1796726000100,"requestId":"req-1","seq":1},{"kind":"send-message","id":"m2","message":{"type":"text","content":"Staging deploy is green."},"timestampMs":1796726000200,"requestId":"req-1","seq":2}]}}`
	if err := os.WriteFile(replicaPath, []byte(replicaJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("LAP_HOME", filepath.Join(tmp, "lap"))
	t.Setenv("LAP_GROKBOT_APP_SUPPORT", appSupport)
	t.Setenv("LAP_GROKBOT_HOME", grokHome)
	t.Setenv("LAP_GROKBOT_SKIP_APP_BUNDLE", "1")

	// 1. Driver probe detects version, persistence dir, and running desktop/daemon channels.
	probe := (driver.GrokBotDriver{}).Probe(ctx)
	if !probe.Installed || probe.Version != "1.9.0" || len(probe.Transcripts) != 1 {
		t.Fatalf("unexpected GrokBotDriver probe: %+v", probe)
	}

	// 2. Sync indexes roster + transcript replica cleanly with zero warnings.
	st, err := store.Open(ctx, filepath.Join(tmp, "lap", "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	rep := &SyncReport{}
	syncGrokBot(ctx, st, SyncOptions{}, rep)
	if len(rep.Warnings) != 0 {
		t.Fatalf("expected 0 warnings, got %v", rep.Warnings)
	}

	uri := "lap://grok-bot/" + agentID
	sess, err := st.GetSession(ctx, uri)
	if err != nil {
		t.Fatalf("expected grok-bot session %s: %v", uri, err)
	}
	if sess.Driver != "grok-bot" || sess.Ownership != "observed" || sess.Status != "idle" {
		t.Fatalf("unexpected session metadata: %+v", sess)
	}
	sum := store.SummarizeSession(*sess)
	if sum.CanSendTurn || sum.CanWakeFromIdle || sum.Title != "Daily Assistant" {
		t.Fatalf("unexpected session summary: %+v", sum)
	}

	evs, err := st.ListTranscriptEvents(ctx, uri)
	if err != nil || len(evs) != 2 {
		t.Fatalf("expected 2 indexed transcript events, got %d (err=%v)", len(evs), err)
	}

	// 3. Re-sync with unchanged replica is a zero-event no-op.
	rep2 := &SyncReport{}
	syncGrokBot(ctx, st, SyncOptions{}, rep2)
	if rep2.EventsIndexed != 0 {
		t.Fatalf("expected 0 events on warm unchanged re-sync, got %d", rep2.EventsIndexed)
	}

	// 4. ValidateSendTurn rejects observed Grok Bot session upfront.
	mgr := lapruntime.NewManager(st)
	if err := mgr.ValidateSendTurn(ctx, uri); err == nil {
		t.Fatalf("expected ValidateSendTurn to reject observed grok-bot session")
	}
}
