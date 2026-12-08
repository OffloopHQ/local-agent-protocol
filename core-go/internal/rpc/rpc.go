package rpc

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"
)

const (
	ErrSessionNotFound        = -32001
	ErrTurnMismatchOrEnded    = -32002
	ErrActiveWriterConflict   = -32003
	ErrCapabilityUnsupported  = -32004
	ErrMaxDepthExceeded       = -32005
	ErrWorktreeConflict       = -32006
	ErrGateBlocked            = -32007
	ErrSchemaValidationFailed = -32008
)

type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type Response struct {
	JSONRPC string `json:"jsonrpc"`
	ID      any    `json:"id"`
	Result  any    `json:"result,omitempty"`
	Error   *Error `json:"error,omitempty"`
}

type Error struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

func (e *Error) Error() string {
	return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message)
}

type Handler func(ctx context.Context, req Request) (any, *Error)

// ListenUnix starts a Tier 1 Peer Unix Domain Socket server with 0600 permissions.
func ListenUnix(sockPath string, h Handler) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
		return nil, err
	}
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(sockPath, 0o600); err != nil && runtime.GOOS != "windows" {
		_ = ln.Close()
		return nil, err
	}

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveConn(conn, h)
		}
	}()
	return ln, nil
}

func serveConn(conn net.Conn, h Handler) {
	defer conn.Close()
	connCtx, cancelConn := context.WithCancel(context.Background())
	defer cancelConn()

	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	enc := json.NewEncoder(conn)
	var writeMu sync.Mutex
	var wg sync.WaitGroup

	for sc.Scan() {
		line := append([]byte(nil), sc.Bytes()...)
		if len(line) == 0 {
			continue
		}
		var req Request
		if err := json.Unmarshal(line, &req); err != nil {
			writeMu.Lock()
			_ = enc.Encode(Response{JSONRPC: "2.0", ID: 0, Error: &Error{Code: -32700, Message: "parse error"}})
			writeMu.Unlock()
			continue
		}
		wg.Add(1)
		go func(r Request) {
			defer wg.Done()
			if r.ID == nil {
				_, _ = h(connCtx, r)
				return
			}
			res, rpcErr := h(connCtx, r)
			if connCtx.Err() != nil {
				return
			}
			resp := Response{JSONRPC: "2.0", ID: r.ID}
			if rpcErr != nil {
				resp.Error = rpcErr
			} else {
				resp.Result = res
			}
			writeMu.Lock()
			_ = enc.Encode(resp)
			writeMu.Unlock()
		}(req)
	}
	cancelConn()
	wg.Wait()
}

// CallUnix sends a single JSON-RPC 2.0 NDJSON request over a Peer Unix Domain Socket.
func CallUnix(ctx context.Context, sockPath, method string, params any) (json.RawMessage, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", sockPath)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	done := make(chan struct{})
	defer close(done)
	if ctx.Done() != nil {
		go func() {
			select {
			case <-ctx.Done():
				_ = conn.SetDeadline(time.Now())
				_ = conn.Close()
			case <-done:
			}
		}()
	}

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	}

	var rawParams json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return nil, err
		}
		rawParams = b
	}
	req := Request{JSONRPC: "2.0", ID: 1, Method: method, Params: rawParams}
	b, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write(append(b, '\n')); err != nil {
		return nil, err
	}

	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	if !sc.Scan() {
		if err := sc.Err(); err != nil {
			return nil, err
		}
		return nil, errors.New("eof waiting for peer response")
	}

	var rawResp struct {
		Result json.RawMessage `json:"result"`
		Error  *Error          `json:"error"`
	}
	if err := json.Unmarshal(sc.Bytes(), &rawResp); err != nil {
		return nil, err
	}
	if rawResp.Error != nil {
		return nil, rawResp.Error
	}
	return rawResp.Result, nil
}
