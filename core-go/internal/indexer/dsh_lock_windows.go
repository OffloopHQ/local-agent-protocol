//go:build windows

package indexer

// isDeepSeekHarnessSessionLockHeld falls back to unknown on Windows where DeepSeek Harness
// coordinates session write leases via named kernel semaphores rather than POSIX flock.
func isDeepSeekHarnessSessionLockHeld(_ string) (held bool, known bool) {
	return false, false
}
