package csi

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// blankProbe is how much of a disk must read as zeros, at each place looked at,
// before it is formatted.
const blankProbe = 1 << 20

// backupSuperblock is where ext4 keeps the first copy of its superblock.
const backupSuperblock = 128 << 20

// hasSerial reports whether the disk tells this serial. Only virtio disks tell
// one; any other disk passes.
func hasSerial(sysBlock, device, serial string) (bool, error) {
	told, err := os.ReadFile(filepath.Join(sysBlock, filepath.Base(device), "serial"))
	if os.IsNotExist(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("reading the serial of %s: %w", device, err)
	}
	return strings.TrimSpace(string(told)) == serial, nil
}

// formatCheck is what has to hold, besides there being no file system or
// partition table to be seen, before a disk is formatted.
type formatCheck struct {
	// Allowed says the volume was created empty by the driver.
	Allowed bool
	Serial  string
	// MinBytes is the size of the volume.
	MinBytes int64
	// SysBlock is /sys/class/block.
	SysBlock string
}

// verify returns nil only for a disk that is the volume's and reads as new.
func (c formatCheck) verify(device string) error {
	if !c.Allowed {
		return fmt.Errorf("refusing to format %s: the volume was not created empty (restored or pre-provisioned) and shows no file system", device)
	}
	switch matches, err := hasSerial(c.SysBlock, device, c.Serial); {
	case err != nil:
		return fmt.Errorf("refusing to format %s: %w", device, err)
	case !matches:
		return fmt.Errorf("refusing to format %s: its serial is not the volume's", device)
	}

	f, err := os.Open(device)
	if err != nil {
		return fmt.Errorf("refusing to format %s: %w", device, err)
	}
	defer func() { _ = f.Close() }()
	size, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("refusing to format %s: reading its size: %w", device, err)
	}
	if size <= 0 || size < c.MinBytes {
		return fmt.Errorf("refusing to format %s: it has %d bytes and the volume has %d", device, size, c.MinBytes)
	}
	// A used disk whose start was wiped still holds what can be recovered, so
	// look further in as well.
	found := make([]byte, min(size, blankProbe))
	zeros := make([]byte, len(found))
	last := size - int64(len(found))
	for _, offset := range []int64{0, backupSuperblock, size / 4, size / 2, size / 4 * 3, last} {
		if _, err := f.ReadAt(found, min(offset, last)); err != nil {
			return fmt.Errorf("refusing to format %s: reading it: %w", device, err)
		}
		if !bytes.Equal(found, zeros) {
			return fmt.Errorf("refusing to format %s: it holds data that is no known file system", device)
		}
	}
	return nil
}
