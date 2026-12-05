package rpc

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestUnixSocketRoundTrip(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "peer.sock")
	ln, err := ListenUnix(sock, func(_ context.Context, req Request) (any, *Error) {
		if req.Method == "ping" {
			return map[string]string{"pong": "ok"}, nil
		}
		return nil, &Error{Code: ErrCapabilityUnsupported, Message: "unknown method"}
	})
	if err != nil {
		t.Fatalf("ListenUnix: %v", err)
	}
	defer ln.Close()

	info, err := os.Stat(sock)
	if err != nil {
		t.Fatalf("stat sock: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 socket perm, got %o", info.Mode().Perm())
	}

	raw, err := CallUnix(context.Background(), sock, "ping", nil)
	if err != nil {
		t.Fatalf("CallUnix ping: %v", err)
	}
	var out map[string]string
	if err := json.Unmarshal(raw, &out); err != nil || out["pong"] != "ok" {
		t.Fatalf("unexpected ping response: %s", string(raw))
	}
}
