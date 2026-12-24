//go:build !windows

package indexer

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// isDeepSeekHarnessSessionLockHeld performs an O(1) non-blocking shared flock probe on
// <sessionDir>/session.lock to determine whether a live DeepSeek Harness process currently
// owns write access to that session.
func isDeepSeekHarnessSessionLockHeld(sessionDir string) (held bool, known bool) {
	if strings.TrimSpace(sessionDir) == "" {
		return false, false
	}
	lockPath := filepath.Join(sessionDir, "session.lock")
	f, err := os.OpenFile(lockPath, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, true
		}
		return false, false
	}
	defer f.Close()

	err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
	if err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return true, true
		}
		return false, false
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	return false, true
}
