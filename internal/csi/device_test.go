package csi

import (
	"cmp"
	"context"
	spec "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const serial = "0f9c2a11-7b3e-4a2d-9"

func link(t *testing.T, root, name, device string) {
	t.Helper()
	byID := filepath.Join(root, "disk", "by-id")
	if err := os.MkdirAll(byID, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, device), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, device), filepath.Join(byID, name)); err != nil {
		t.Fatal(err)
	}
}

func TestFindDevice(t *testing.T) {
	tests := []struct {
		name   string
		links  map[string]string
		device string
		fails  bool
	}{
		{name: "nothing", fails: true},
		{name: "virtio", links: map[string]string{"virtio-" + serial: "vdb"}, device: "vdb"},
		{name: "another virtio disk", links: map[string]string{"virtio-ffffffff-ffff-ffff-f": "vdb"}, fails: true},
		// A SCSI disk tells no serial to check the link against.
		{name: "scsi", links: map[string]string{"scsi-0QEMU_QEMU_HARDDISK_" + serial + "c41-112233445566": "sdb"}, fails: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			for name, device := range tt.links {
				link(t, root, name, device)
			}
			device, err := findDevice(root, serial)
			if tt.fails != (err != nil) || (!tt.fails && filepath.Base(device) != tt.device) {
				t.Fatal(device, err)
			}
		})
	}
	if _, err := findDevice(t.TempDir(), "short"); err == nil {
		t.Fatal("a short serial must be refused")
	}
}

// Formatting is the one thing that cannot be undone.
func TestFormatCheck(t *testing.T) {
	disk := func(t *testing.T, size, at int64, content string) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "vdb")
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()
		if err := f.Truncate(size); err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteAt([]byte(content), cmp.Or(at, 4096)); content != "" && err != nil {
			t.Fatal(err)
		}
		return path
	}
	sysBlock := func(t *testing.T, serial string) string {
		t.Helper()
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "vdb"), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "vdb", "serial"), []byte(serial+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	const size = 4 << 20

	tests := []struct {
		name    string
		check   formatCheck
		size    int64
		content string
		at      int64
		refused string
	}{
		{name: "a new disk", check: formatCheck{Allowed: true, Serial: serial, MinBytes: size}, size: size},
		{name: "not created empty", check: formatCheck{Serial: serial, MinBytes: size}, size: size, refused: "not created empty"},
		{name: "another disk", check: formatCheck{Allowed: true, Serial: "other", MinBytes: size}, size: size, refused: "serial"},
		{name: "too small", check: formatCheck{Allowed: true, Serial: serial, MinBytes: 2 * size}, size: size, refused: "bytes"},
		{name: "empty", check: formatCheck{Allowed: true, Serial: serial}, size: 0, refused: "bytes"},
		{name: "wiped start, data further in", check: formatCheck{Allowed: true, Serial: serial}, size: 256 << 20, at: backupSuperblock, content: "precious", refused: "holds data"},
		{name: "data at the end", check: formatCheck{Allowed: true, Serial: serial}, size: size, at: size - 100, content: "precious", refused: "holds data"},
		{name: "unknown data", check: formatCheck{Allowed: true, Serial: serial}, size: size, content: "precious", refused: "holds data"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.check.SysBlock = sysBlock(t, serial)
			err := tt.check.verify(disk(t, tt.size, tt.at, tt.content))
			if tt.refused == "" && err != nil {
				t.Fatal(err)
			}
			if tt.refused != "" && (err == nil || !strings.Contains(err.Error(), tt.refused)) {
				t.Fatalf("got %v, want %q", err, tt.refused)
			}
		})
	}
}

// A link that names another disk is not used, whatever that disk holds.
func TestStaleLink(t *testing.T) {
	root, sys := t.TempDir(), t.TempDir()
	link(t, root, "virtio-"+serial, "vdb")
	if err := os.MkdirAll(filepath.Join(sys, "vdb"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sys, "vdb", "serial"), []byte("another-disk"), 0o600); err != nil {
		t.Fatal(err)
	}
	node := &Node{opts: NodeOptions{DevRoot: root, SysBlock: sys, DeviceWait: 300 * time.Millisecond}}
	device, err := node.device(context.Background(), serial)
	if status.Code(err) != codes.Unavailable {
		t.Fatal(device, err)
	}
}

// Without a serial to compare, a link proves nothing.
func TestDiskWithoutSerial(t *testing.T) {
	root := t.TempDir()
	link(t, root, "virtio-"+serial, "vdb")
	node := &Node{opts: NodeOptions{DevRoot: root, SysBlock: t.TempDir(), DeviceWait: 300 * time.Millisecond}}
	if device, err := node.device(context.Background(), serial); status.Code(err) != codes.Unavailable {
		t.Fatal(device, err)
	}
	disk := filepath.Join(root, "vdb")
	if err := os.Truncate(disk, 4<<20); err != nil {
		t.Fatal(err)
	}
	check := formatCheck{Allowed: true, Serial: serial, SysBlock: t.TempDir()}
	if err := check.verify(disk); err == nil || !strings.Contains(err.Error(), "serial") {
		t.Fatal("would format it")
	}
}

func TestStagingHoldsAnotherDisk(t *testing.T) {
	root, sys := t.TempDir(), t.TempDir()
	link(t, root, "virtio-"+serial, "vdb")
	writeSerial(t, sys, "vdb", serial)
	host := newFakeHost()
	staging := filepath.Join(t.TempDir(), "staging")
	host.mounts[staging] = fakeMount{device: filepath.Join(root, "vdc")}
	node, err := NewNode(NodeOptions{ID: nodeA, Host: host, DevRoot: root, SysBlock: sys})
	if err != nil {
		t.Fatal(err)
	}
	_, err = node.NodeStageVolume(context.Background(), &spec.NodeStageVolumeRequest{
		VolumeId: "v", StagingTargetPath: staging, VolumeCapability: mountCapability(),
		PublishContext: map[string]string{keySerial: serial},
	})
	wantCode(t, err, codes.FailedPrecondition)
	if len(host.formats) != 0 {
		t.Fatal("formatted", host.formats)
	}
}
