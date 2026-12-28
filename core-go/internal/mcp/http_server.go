package mcpserver

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/runtime"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

const (
	defaultMCPHTTPPath     = "/mcp"
	maxMCPHTTPPeekBodySize = 4 * 1024 * 1024
)

// HTTPOptions configures the opt-in Streamable HTTP MCP transport (`agents mcp --http`).
type HTTPOptions struct {
	Addr             string
	Path             string
	IncludeAllTools  bool
	AuthToken        string
	AllowNonLoopback bool
}

// ValidateHTTPListenAddr enforces loopback-only binding by default (127.0.0.1, localhost, ::1)
// unless allowNonLoopback is explicitly enabled.
func ValidateHTTPListenAddr(addr string, allowNonLoopback bool) error {
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" {
		return fmt.Errorf("HTTP listen address is required (e.g. 127.0.0.1:8787)")
	}
	host, port, err := net.SplitHostPort(trimmed)
	if err != nil {
		return fmt.Errorf("invalid HTTP listen address %q: %w (expected host:port such as 127.0.0.1:8787)", trimmed, err)
	}
	if strings.TrimSpace(port) == "" {
		return fmt.Errorf("HTTP listen address %q must include a port", trimmed)
	}
	if !allowNonLoopback {
		if host == "" || !isLoopbackHost(host) {
			return fmt.Errorf("refusing to bind non-loopback HTTP address %q (use 127.0.0.1:<port> or pass --allow-non-loopback explicitly)", trimmed)
		}
	}
	return nil
}

// ServeHTTPWithOptions starts an opt-in Streamable HTTP MCP server (supporting MCP 2025-11-25,
// MCP 2026-07-28, and OpenAI ChatGPT MCP Events SEP-3415) for use with openai/tunnel-client or
// local HTTP MCP clients.
func ServeHTTPWithOptions(ctx context.Context, version string, opts HTTPOptions) error {
	if err := ValidateHTTPListenAddr(opts.Addr, opts.AllowNonLoopback); err != nil {
		return err
	}
	path := strings.TrimSpace(opts.Path)
	if path == "" {
		path = defaultMCPHTTPPath
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}

	dbPath, err := paths.StateDBPath()
	if err != nil {
		return err
	}
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		return err
	}
	defer st.Close()

	mgr := runtime.NewManager(st)
	defer mgr.CloseAll(context.Background())

	srv, hub, sc := newServerWithHubAndSync(st, mgr, version, opts.IncludeAllTools)
	defer sc.drainMaintenance(400 * time.Millisecond)
	if err := hub.InitWatermarks(ctx, st); err != nil {
		return err
	}
	stopPoller := hub.StartPoller(ctx, srv, st, time.Second)
	defer stopPoller()

	mux := http.NewServeMux()
	mux.Handle(path, NewHTTPHandler(srv, hub, version, opts.AuthToken))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":      true,
			"version": version,
		})
	})

	ln, err := net.Listen("tcp", opts.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", opts.Addr, err)
	}
	httpSrv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	fmt.Fprintf(os.Stderr, "lap mcp streamable-http listening on http://%s%s\n", ln.Addr().String(), path)

	errCh := make(chan error, 1)
	go func() {
		errCh <- httpSrv.Serve(ln)
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
		return nil
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

// NewHTTPHandler returns an http.Handler serving Streamable HTTP MCP + OpenAI MCP Events
// (events/list, events/subscribe, events/unsubscribe) with optional Bearer token auth.
func NewHTTPHandler(srv *mcp.Server, hub *NotificationHub, version, authToken string) http.Handler {
	base := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
		return srv
	}, &mcp.StreamableHTTPOptions{
		JSONResponse: true,
	})
	trimmedToken := strings.TrimSpace(authToken)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if trimmedToken != "" {
			got := extractBearerToken(r.Header.Get("Authorization"))
			if subtle.ConstantTimeCompare([]byte(got), []byte(trimmedToken)) != 1 {
				w.Header().Set("WWW-Authenticate", "Bearer")
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}

		if r.Method != http.MethodPost {
			base.ServeHTTP(w, r)
			return
		}

		body, err := io.ReadAll(io.LimitReader(r.Body, maxMCPHTTPPeekBodySize+1))
		if err != nil {
			http.Error(w, "failed to read request body", http.StatusBadRequest)
			return
		}
		if len(body) > maxMCPHTTPPeekBodySize {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))

		method := peekJSONRPCMethod(body)
		if isEventsMethod(method) && hub != nil && hub.events != nil {
			serveEventsHTTPRequest(w, r, body, hub.events, version)
			return
		}

		if method == "initialize" || method == "server/discover" {
			rec := newBufferedResponseWriter()
			base.ServeHTTP(rec, r)
			writeAugmentedCapabilitiesResponse(w, rec)
			return
		}

		base.ServeHTTP(w, r)
	})
}

func extractBearerToken(header string) string {
	parts := strings.SplitN(strings.TrimSpace(header), " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return ""
	}
	return strings.TrimSpace(parts[1])
}

func peekJSONRPCMethod(body []byte) string {
	var env struct {
		Method string `json:"method"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return ""
	}
	return env.Method
}

func serveEventsHTTPRequest(w http.ResponseWriter, r *http.Request, body []byte, em *EventManager, version string) {
	msg, err := jsonrpc.DecodeMessage(body)
	if err != nil {
		writeJSONRPCErrorHTTP(w, http.StatusBadRequest, jsonrpc.CodeParseError, fmt.Sprintf("invalid JSON-RPC message: %v", err))
		return
	}
	req, ok := msg.(*jsonrpc.Request)
	if !ok {
		writeJSONRPCErrorHTTP(w, http.StatusBadRequest, jsonrpc.CodeInvalidRequest, "expected JSON-RPC request")
		return
	}
	resp, _ := em.HandleJSONRPC(r.Context(), req, version)
	wire, err := jsonrpc.EncodeMessage(resp)
	if err != nil {
		writeJSONRPCErrorHTTP(w, http.StatusInternalServerError, jsonrpc.CodeInternalError, fmt.Sprintf("encode response: %v", err))
		return
	}

	if sid := r.Header.Get("Mcp-Session-Id"); sid != "" {
		w.Header().Set("Mcp-Session-Id", sid)
	}
	accept := strings.ToLower(r.Header.Get("Accept"))
	if strings.Contains(accept, "text/event-stream") && !strings.Contains(accept, "application/json") && !strings.Contains(accept, "*/*") {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "event: message\ndata: %s\n\n", wire)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(wire)
}

func writeJSONRPCErrorHTTP(w http.ResponseWriter, status int, code int64, msg string) {
	resp := &jsonrpc.Response{
		Error: &jsonrpc.Error{Code: code, Message: msg},
	}
	wire, _ := jsonrpc.EncodeMessage(resp)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(wire)
}

type bufferedResponseWriter struct {
	header http.Header
	status int
	buf    bytes.Buffer
}

func newBufferedResponseWriter() *bufferedResponseWriter {
	return &bufferedResponseWriter{
		header: make(http.Header),
		status: http.StatusOK,
	}
}

func (b *bufferedResponseWriter) Header() http.Header { return b.header }
func (b *bufferedResponseWriter) WriteHeader(code int) {
	b.status = code
}
func (b *bufferedResponseWriter) Write(p []byte) (int, error) {
	return b.buf.Write(p)
}

func writeAugmentedCapabilitiesResponse(w http.ResponseWriter, rec *bufferedResponseWriter) {
	outBytes := rec.buf.Bytes()
	ct := strings.ToLower(rec.header.Get("Content-Type"))
	if rec.status >= 200 && rec.status < 300 {
		if strings.Contains(ct, "application/json") {
			if updated, ok := augmentJSONRPCResponseBytes(outBytes); ok {
				outBytes = updated
			}
		} else if strings.Contains(ct, "text/event-stream") {
			if updated, ok := augmentSSEResponseBytes(outBytes); ok {
				outBytes = updated
			}
		}
	}

	for k, vals := range rec.header {
		if strings.EqualFold(k, "Content-Length") {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(outBytes)))
	w.WriteHeader(rec.status)
	_, _ = w.Write(outBytes)
}

func augmentJSONRPCResponseBytes(raw []byte) ([]byte, bool) {
	msg, err := jsonrpc.DecodeMessage(raw)
	if err != nil {
		return raw, false
	}
	resp, ok := msg.(*jsonrpc.Response)
	if !ok || resp.Error != nil || len(resp.Result) == 0 {
		return raw, false
	}
	updatedResult, changed := augmentCapabilitiesWithEvents(resp.Result)
	if !changed {
		return raw, false
	}
	cp := *resp
	cp.Result = updatedResult
	wire, err := jsonrpc.EncodeMessage(&cp)
	if err != nil {
		return raw, false
	}
	return wire, true
}

func augmentSSEResponseBytes(raw []byte) ([]byte, bool) {
	lines := strings.Split(string(raw), "\n")
	changedAny := false
	for i, line := range lines {
		if strings.HasPrefix(line, "data:") {
			payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			if updated, ok := augmentJSONRPCResponseBytes([]byte(payload)); ok {
				lines[i] = "data: " + string(updated)
				changedAny = true
			}
		}
	}
	if !changedAny {
		return raw, false
	}
	return []byte(strings.Join(lines, "\n")), true
}
