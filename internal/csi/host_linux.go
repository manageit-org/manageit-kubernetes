//go:build linux

package csi

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"golang.org/x/sys/unix"
	mount "k8s.io/mount-utils"
	utilexec "k8s.io/utils/exec"
)

// xfsProfile is mkfs.xfs's description of what Linux 5.10 can mount.
const xfsProfile = "/usr/share/xfsprogs/mkfs/lts_5.10.conf"

type linuxHost struct {
	mounter *mount.SafeFormatAndMount
	resizer *mount.ResizeFs
}

func newHost() (Host, error) {
	exec := utilexec.New()
	return &linuxHost{
		mounter: mount.NewSafeFormatAndMount(mount.New(""), exec),
		resizer: mount.NewResizeFs(exec),
	}, nil
}

func (h *linuxHost) entry(path string) (*mount.MountPoint, error) {
	points, err := h.mounter.List()
	if err != nil {
		return nil, err
	}
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		path = resolved
	}
	// The last mount on a path is the one in effect.
	for i := len(points) - 1; i >= 0; i-- {
		if points[i].Path == path {
			return &points[i], nil
		}
	}
	return nil, nil
}

func (h *linuxHost) Mounted(path string) (bool, error) {
	entry, err := h.entry(path)
	return entry != nil, err
}

func (h *linuxHost) ReadOnly(path string) (bool, error) {
	entry, err := h.entry(path)
	if err != nil || entry == nil {
		return false, err
	}
	return slices.Contains(entry.Opts, "ro"), nil
}

// numbers returns the device number of a device file, or that of the device a
// mounted directory is on.
func numbers(path string) (uint64, error) {
	var stat unix.Stat_t
	if err := unix.Stat(path, &stat); err != nil {
		return 0, fmt.Errorf("stat %s: %w", path, err)
	}
	if stat.Mode&unix.S_IFMT == unix.S_IFBLK {
		return uint64(stat.Rdev), nil
	}
	return uint64(stat.Dev), nil
}

func (h *linuxHost) SameDevice(path, device string) (bool, error) {
	a, err := numbers(path)
	if err != nil {
		return false, err
	}
	b, err := numbers(device)
	if err != nil {
		return false, err
	}
	return a == b, nil
}

func (h *linuxHost) DeviceOf(path string) (string, error) {
	entry, err := h.entry(path)
	if err != nil {
		return "", err
	}
	if entry == nil {
		return "", fmt.Errorf("nothing is mounted on %s", path)
	}
	return entry.Device, nil
}

func (h *linuxHost) FormatAndMount(device, target, fsType string, options []string, verify func() error) error {
	format, err := h.mounter.GetDiskFormat(device)
	if err != nil {
		return fmt.Errorf("reading what is on %s: %w", device, err)
	}
	if format == "" {
		if slices.Contains(options, "ro") {
			return fmt.Errorf("%s has no file system and is to be mounted read only", device)
		}
		if err := verify(); err != nil {
			return err
		}
	} else if format != fsType {
		return fmt.Errorf("%s holds %q, not %q: not touching it", device, format, fsType)
	}
	if err := os.MkdirAll(target, 0o750); err != nil {
		return err
	}
	var formatOptions []string
	if fsType == "xfs" {
		// Newer defaults make file systems that older node kernels refuse.
		formatOptions = []string{"-c", "options=" + xfsProfile}
	}
	// This looks at the disk again and only formats a blank one.
	return h.mounter.FormatAndMountSensitiveWithFormatOptions(device, target, fsType, options, nil, formatOptions)
}

func (h *linuxHost) BindMount(source, target string, options []string, file bool) error {
	if file {
		if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
			return err
		}
		f, err := os.OpenFile(target, os.O_CREATE, 0o660)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	} else if err := os.MkdirAll(target, 0o750); err != nil {
		return err
	}
	return h.mounter.Mount(source, target, "", append([]string{"bind"}, options...))
}

// Unmount never removes anything that has content: CleanupMountPoint deletes
// only an empty directory or the file a device was bound to.
func (h *linuxHost) Unmount(path string) error {
	return mount.CleanupMountPoint(path, h.mounter, true)
}

func (h *linuxHost) Grow(device, mountPath string) error {
	need, err := h.resizer.NeedResize(device, mountPath)
	if err != nil || !need {
		return err
	}
	_, err = h.resizer.Resize(device, mountPath)
	return err
}

func (h *linuxHost) DeviceSize(device string) (int64, error) {
	f, err := os.Open(device)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()
	return f.Seek(0, io.SeekEnd)
}

func (h *linuxHost) Stats(path string) (Stats, error) {
	var stat unix.Stat_t
	if err := unix.Stat(path, &stat); err != nil {
		return Stats{}, err
	}
	if stat.Mode&unix.S_IFMT == unix.S_IFBLK {
		size, err := h.DeviceSize(path)
		return Stats{Block: true, TotalBytes: size}, err
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(path, &fs); err != nil {
		return Stats{}, err
	}
	block := int64(fs.Bsize)
	return Stats{
		TotalBytes:      int64(fs.Blocks) * block,
		AvailableBytes:  int64(fs.Bavail) * block,
		UsedBytes:       int64(fs.Blocks-fs.Bfree) * block,
		TotalInodes:     int64(fs.Files),
		AvailableInodes: int64(fs.Ffree),
		UsedInodes:      int64(fs.Files - fs.Ffree),
	}, nil
}
