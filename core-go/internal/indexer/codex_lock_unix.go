//go:build !windows

package indexer

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// probeCodexWriterLocks inspects <codexHome>/thread-writer-locks/*.lock using
// non-blocking shared flock probes to determine which Codex thread IDs currently
// have an OS-kernel writer lock held by a live Codex process.
func probeCodexWriterLocks(codexHome string) (held map[string]struct{}, available bool) {
	held = map[string]struct{}{}
	if strings.TrimSpace(codexHome) == "" {
		return held, false
	}
	dir := filepath.Join(codexHome, "thread-writer-locks")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return held, false
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".lock") {
			continue
		}
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDONLY, 0)
		if err != nil {
			continue
		}
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
		if err != nil {
			if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
				if id := strings.TrimSuffix(name, ".lock"); id != "" {
					held[id] = struct{}{}
				}
			}
			_ = f.Close()
			continue
		}
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}
	return held, true
}

// isCodexWriterLockHeld performs an O(1) non-blocking flock probe on
// <codexHome>/thread-writer-locks/<threadID>.lock.
func isCodexWriterLockHeld(codexHome, threadID string) (held bool, known bool) {
	if strings.TrimSpace(codexHome) == "" || strings.TrimSpace(threadID) == "" {
		return false, false
	}
	dir := filepath.Join(codexHome, "thread-writer-locks")
	fi, err := os.Stat(dir)
	if err != nil || !fi.IsDir() {
		return false, false
	}
	p := filepath.Join(dir, threadID+".lock")
	f, err := os.OpenFile(p, os.O_RDONLY, 0)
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

// acquireExclusiveFlock acquires a non-blocking exclusive flock on path and
// returns a release closure. Used by lifecycle truth tests.
func acquireExclusiveFlock(path string) (release func(), err error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}
