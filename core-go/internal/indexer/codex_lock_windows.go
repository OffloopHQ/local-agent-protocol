//go:build windows

package indexer

import "errors"

func probeCodexWriterLocks(_ string) (map[string]struct{}, bool) {
	return map[string]struct{}{}, false
}

func isCodexWriterLockHeld(_, _ string) (bool, bool) {
	return false, false
}

func acquireExclusiveFlock(_ string) (func(), error) {
	return nil, errors.New("exclusive flock unsupported on windows")
}
