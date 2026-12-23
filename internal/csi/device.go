package csi

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"
)

// serialLength is how much of a volume's UUID the disk serial keeps.
const serialLength = 20

var errNoDevice = errors.New("the disk has not appeared")

// findDevice returns the block device of the volume with the serial, looking
// under devRoot (normally /dev). Volumes are virtio disks, named by their
// serial.
func findDevice(devRoot, serial string) (string, error) {
	if len(serial) != serialLength || strings.ContainsAny(serial, "/*?[") {
		return "", fmt.Errorf("invalid disk serial %q", serial)
	}
	device, err := filepath.EvalSymlinks(filepath.Join(devRoot, "disk", "by-id", "virtio-"+serial))
	if errors.Is(err, fs.ErrNotExist) {
		return "", errNoDevice
	}
	return device, err
}
