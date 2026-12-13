//go:build !windows

package mcpserver

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
)

func brokerSupportedOS() bool { return true }

func acquireBrokerLock(lockPath string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func releaseBrokerLock(f *os.File) {
	if f == nil {
		return
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	_ = f.Close()
}

func spawnDetachedBrokerProcess(exePath, sockPath string) error {
	cmd := exec.Command(exePath, "mcp", "--broker-internal")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	env := append([]string{}, os.Environ()...)
	env = append(env, "LAP_MCP_BROKER_SOCK="+sockPath)
	cmd.Env = env

	devNull, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err == nil {
		cmd.Stdin = devNull
		cmd.Stdout = devNull
		cmd.Stderr = devNull
		defer devNull.Close()
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start detached mcp broker: %w", err)
	}
	_ = cmd.Process.Release()
	return nil
}
