//go:build windows

package mcpserver

import (
	"errors"
	"os"
)

func brokerSupportedOS() bool { return false }

func acquireBrokerLock(_ string) (*os.File, error) {
	return nil, errors.New("mcp broker is not supported on windows")
}

func releaseBrokerLock(_ *os.File) {}

func spawnDetachedBrokerProcess(_, _ string) error {
	return errors.New("mcp broker is not supported on windows")
}
