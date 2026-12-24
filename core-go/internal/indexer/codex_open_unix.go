//go:build unix

package indexer

import (
	"fmt"
	"os"
	"syscall"
)

// openRegularFileNonBlocking opens rawFile for read-only access without ever
// blocking on Unix FIFOs/named pipes, verifying regular-file type both before
// and on the opened file descriptor.
func openRegularFileNonBlocking(rawFile string) (*os.File, os.FileInfo, error) {
	preFI, err := os.Stat(rawFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil, ErrRawSourceMissing
		}
		return nil, nil, fmt.Errorf("%w: %w", ErrRawSourceUnavailable, err)
	}
	if !preFI.Mode().IsRegular() {
		return nil, nil, ErrRawSourceChanged
	}

	f, err := os.OpenFile(rawFile, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil, ErrRawSourceMissing
		}
		return nil, nil, fmt.Errorf("%w: %w", ErrRawSourceUnavailable, err)
	}
	fi, statErr := f.Stat()
	if statErr != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("%w: %w", ErrRawSourceUnavailable, statErr)
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, ErrRawSourceChanged
	}
	return f, fi, nil
}
