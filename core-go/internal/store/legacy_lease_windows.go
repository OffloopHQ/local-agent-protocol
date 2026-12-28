//go:build windows

package store

import (
	"errors"
	"os"
	"syscall"
	"unsafe"
)

func tryLockFileShared(f *os.File) (bool, error) {
	var ov syscall.Overlapped
	r1, _, err := procLockFileEx.Call(
		f.Fd(),
		uintptr(winLockfileFailImmediately),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&ov)),
	)
	if r1 != 0 {
		return true, nil
	}
	if err == winErrLockViolation {
		return false, nil
	}
	return false, err
}

func isDialDefiniteNoListener(err error) bool {
	return errors.Is(err, os.ErrNotExist)
}
