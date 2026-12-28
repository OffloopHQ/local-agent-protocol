//go:build !unix && !windows

package store

func availableDiskBytes(_ string) (uint64, error) {
	return 0, errDiskSpaceUnsupported
}
