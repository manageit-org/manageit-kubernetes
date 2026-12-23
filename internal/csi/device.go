package csi

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// serialLength is how much of a volume's UUID the disk serial keeps.
const serialLength = 20

var errNoDevice = errors.New("the disk has not appeared")

// findDevice returns the block device of the volume with the serial, looking
// under devRoot (normally /dev). A virtio disk is named by its serial; a SCSI
// one carries the volume's UUID, which starts with it.
func findDevice(devRoot, serial string) (string, error) {
	if len(serial) != serialLength || strings.ContainsAny(serial, "/*?[") {
		return "", fmt.Errorf("invalid disk serial %q", serial)
	}
	byID := filepath.Join(devRoot, "disk", "by-id")
	device, err := filepath.EvalSymlinks(filepath.Join(byID, "virtio-"+serial))
	if err == nil {
		return device, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}

	entries, err := os.ReadDir(byID)
	if errors.Is(err, fs.ErrNotExist) {
		return "", errNoDevice
	}
	if err != nil {
		return "", err
	}
	var devices []string
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "scsi-") || strings.Contains(name, "-part") {
			continue
		}
		if id := name[strings.LastIndex(name, "_")+1:]; !strings.HasPrefix(id, serial) {
			continue
		}
		device, err := filepath.EvalSymlinks(filepath.Join(byID, name))
		if err != nil {
			return "", err
		}
		if !slices.Contains(devices, device) {
			devices = append(devices, device)
		}
	}
	switch len(devices) {
	case 0:
		return "", errNoDevice
	case 1:
		return devices[0], nil
	}
	return "", fmt.Errorf("several disks match serial %q: %s", serial, strings.Join(devices, ", "))
}
