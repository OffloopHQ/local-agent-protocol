package runtime

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/coder/websocket"
)

// RunCodexDesktop is an opt-in stdio adapter for a local Desktop launch.
// Desktop retains its own bundled executable and launch flags. The child
// lives only for this connection. No traffic or credentials are persisted.
func RunCodexDesktop(ctx context.Context, exe string, args []string) error {
	// An older or incompatible server may reject --listen. A native launch is
	// safe only before the first Desktop request has been consumed.
	connected := false
	err := bridgeCodexDesktop(ctx, exe, args, &connected)
	if connected || ctx.Err() != nil || err == nil {
		return err
	}
	fmt.Fprintln(os.Stderr, "LAP Desktop socket unavailable, using native stdio:", err)
	cmd := exec.CommandContext(ctx, exe, args...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	return cmd.Run()
}
func bridgeCodexDesktop(ctx context.Context, exe string, args []string, connected *bool) error {
	home, err := paths.HomeDir()
	if err != nil {
		return err
	}
	if err = paths.EnsureDir(home); err != nil {
		return err
	}
	dir, err := os.MkdirTemp(home, "desktop-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "control.sock")
	cmd := exec.Command(exe, append(args, "--listen", "unix://"+socket)...)
	cmd.Stderr = os.Stderr
	if err = cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait(); close(done) }()
	defer func() {
		_ = cmd.Process.Signal(os.Interrupt)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
	}()
	setup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var control *codexUnixWSClient
	for {
		select {
		case err := <-done:
			return fmt.Errorf("Codex Desktop app-server exited before connecting: %v", err)
		case <-setup.Done():
			return setup.Err()
		case <-time.After(20 * time.Millisecond):
			if _, err := os.Stat(socket); err == nil {
				control, err = dialCodexUnixWS(setup, socket)
				if err == nil {
					break
				}
			}
			continue
		}
		break
	}
	*connected = true
	defer control.Close()
	ws := control.ws
	ws.SetReadLimit(128 << 20)
	result := make(chan error, 2)
	go func() {
		r := bufio.NewReader(os.Stdin)
		for {
			line, err := r.ReadBytes('\n')
			if data := bytes.TrimSpace(line); len(data) > 0 {
				if werr := ws.Write(ctx, websocket.MessageText, data); werr != nil {
					result <- werr
					return
				}
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					err = nil
				}
				result <- err
				return
			}
		}
	}()
	go func() {
		for {
			_, msg, err := ws.Read(ctx)
			if err != nil {
				result <- err
				return
			}
			if _, err = os.Stdout.Write(append(msg, '\n')); err != nil {
				result <- err
				return
			}
		}
	}()
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case err := <-done:
		return err
	}
}
