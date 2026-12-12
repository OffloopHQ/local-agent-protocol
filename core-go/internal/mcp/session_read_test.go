package mcpserver

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestSessionReadInboxBatchAndTinyBudget(t *testing.T) {
	cs, st, tmp := setupMCPTestClient(t)
	ctx := t.Context()
	const uri = "lap://claude-code/test-mail"
	path := filepath.Join(tmp, "test-mail.jsonl")
	if err := os.WriteFile(path, []byte(`{"type":"user","sessionId":"test-mail","message":{"role":"user","content":"fixture"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	caps, _ := json.Marshal(map[string]string{"transcriptPath": path})
	if err := st.UpsertSession(ctx, &store.Session{SessionURI: uri, Driver: "claude-code", Ownership: "observed", Status: "stopped", CapabilitiesJSON: string(caps)}); err != nil {
		t.Fatal(err)
	}
	if err := st.SendMessage(ctx, &store.Message{ID: "mail-id", FromURI: "lap://mock/sender", ToURI: uri, Body: "fixture"}); err != nil {
		t.Fatal(err)
	}
	read := func(args map[string]any) string {
		t.Helper()
		res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "session_read", Arguments: args})
		if err != nil || res.IsError {
			t.Fatalf("session_read failed: %v", err)
		}
		return firstText(t, res)
	}
	if !strings.Contains(read(map[string]any{"sessionUri": "test-mail", "view": "inbox", "format": "json"}), "mail-id") {
		t.Fatal("missing inbox entry")
	}
	if rows, err := st.ListTranscriptEvents(ctx, uri); err != nil || len(rows) != 0 {
		t.Fatal("inbox indexed transcript")
	}
	selectors := []string{uri, "lap://mock/missing", uri}
	var result struct {
		Sessions []struct {
			Session    store.SessionSummary
			EventCount int
			Error      string
		}
	}
	if err := json.Unmarshal([]byte(read(map[string]any{"sessionUris": selectors, "format": "json"})), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Sessions) != 3 || result.Sessions[1].Error == "" {
		t.Fatal("lost per-target error")
	}
	for _, i := range []int{0, 2} {
		row := result.Sessions[i]
		if row.Session.SessionURI != uri || row.Session.UnreadInbox != 1 || row.EventCount != 1 {
			t.Fatal("incorrect batch order, event or unread count")
		}
	}
	for _, limit := range []int{1, 2, 27, 28, 41} {
		text := read(map[string]any{"sessionUris": []string{uri}, "maxChars": limit})
		if len(text) == 0 || len(text) > limit || !utf8.ValidString(text) {
			t.Fatalf("invalid batch limit %d", limit)
		}
		text = limitInspectMarkdown(strings.Repeat("读", 40), limit)
		if len(text) > limit || !utf8.ValidString(text) {
			t.Fatalf("split UTF-8 at %d", limit)
		}
	}
}
