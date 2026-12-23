//go:build linux

package csi

import (
	"context"
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	spec "github.com/container-storage-interface/spec/lib/go/csi"
)

// These tests format and mount real loop devices. They need root and run only
// when asked to, in a throwaway privileged container: see "make host-test".

func loopDevice(t *testing.T, size string) (string, string) {
	t.Helper()
	image := filepath.Join(t.TempDir(), "disk.img")
	run(t, "truncate", "-s", size, image)
	device := run(t, "losetup", "--find", "--show", image)
	t.Cleanup(func() { run(t, "losetup", "-d", device) })
	return device, image
}

func run(t *testing.T, name string, args ...string) string {
	t.Helper()
	out, err := exec.CommandContext(context.Background(), name, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %v: %v: %s", name, args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func hostTest(t *testing.T) Host {
	t.Helper()
	if os.Getenv("MANAGEIT_HOST_TEST") != "1" {
		t.Skip("set MANAGEIT_HOST_TEST=1 to format and mount loop devices")
	}
	host, err := newHost()
	if err != nil {
		t.Fatal(err)
	}
	return host
}

func allow() error { return nil }

func TestHostFileSystems(t *testing.T) {
	for _, fsType := range []string{"ext4", "xfs"} {
		t.Run(fsType, func(t *testing.T) {
			host := hostTest(t)
			device, image := loopDevice(t, "400M")
			dir := t.TempDir()
			staging, target := filepath.Join(dir, "staging"), filepath.Join(dir, "target")
			t.Cleanup(func() { _ = host.Unmount(target); _ = host.Unmount(staging) })

			if err := host.FormatAndMount(device, staging, fsType, nil, allow); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(staging, "file"), []byte("precious"), 0o600); err != nil {
				t.Fatal(err)
			}
			if fsType == "xfs" {
				// Older node kernels refuse the newer features.
				if info := run(t, "xfs_info", staging); !strings.Contains(info, "nrext64=0") || !strings.Contains(info, "bigtime=0") {
					t.Fatal("made with newer features than asked:", info)
				}
			}
			if same, err := host.SameDevice(staging, device); err != nil || !same {
				t.Fatal("same device", same, err)
			}

			if err := host.BindMount(staging, target, []string{"ro"}, false); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(target, "other"), nil, 0o600); err == nil {
				t.Fatal("a read only mount was written to")
			}
			if ro, err := host.ReadOnly(target); err != nil || !ro {
				t.Fatal("read only", ro, err)
			}
			if ro, err := host.ReadOnly(staging); err != nil || ro {
				t.Fatal("staging became read only", ro, err)
			}
			before, err := host.Stats(staging)
			if err != nil || before.TotalBytes == 0 || before.TotalInodes == 0 {
				t.Fatal(before, err)
			}

			run(t, "truncate", "-s", "800M", image)
			run(t, "losetup", "-c", device)
			if err := host.Grow(device, staging); err != nil {
				t.Fatal(err)
			}
			if after, err := host.Stats(staging); err != nil || after.TotalBytes <= before.TotalBytes {
				t.Fatal("did not grow", before.TotalBytes, after.TotalBytes, err)
			}

			for _, path := range []string{target, staging, staging} {
				if err := host.Unmount(path); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := os.Stat(staging); !os.IsNotExist(err) {
				t.Fatal("the directory was left", err)
			}

			// What is there stays, whatever is asked for.
			other := map[string]string{"ext4": "xfs", "xfs": "ext4"}[fsType]
			if err := host.FormatAndMount(device, staging, other, nil, allow); err == nil {
				t.Fatal("mounted or formatted over another file system")
			}
			if err := host.FormatAndMount(device, staging, fsType, nil, allow); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(filepath.Join(staging, "file")); err != nil || string(got) != "precious" {
				t.Fatal("data lost", string(got), err)
			}
		})
	}
}

func TestHostNeverFormatsAPartitionedDisk(t *testing.T) {
	host := hostTest(t)
	device, _ := loopDevice(t, "100M")

	// An MBR with one Linux partition, and nothing else.
	mbr := make([]byte, 512)
	mbr[450] = 0x83
	binary.LittleEndian.PutUint32(mbr[454:], 2048)
	binary.LittleEndian.PutUint32(mbr[458:], 100<<11-2048)
	mbr[510], mbr[511] = 0x55, 0xaa
	disk, err := os.OpenFile(device, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := disk.Write(mbr); err != nil {
		t.Fatal(err)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}

	verify := func() error { t.Fatal("a partitioned disk was taken for a blank one"); return nil }
	if err := host.FormatAndMount(device, filepath.Join(t.TempDir(), "s"), "ext4", nil, verify); err == nil {
		t.Fatal("formatted a partitioned disk")
	}
}

func TestHostBlockVolume(t *testing.T) {
	host := hostTest(t)
	device, _ := loopDevice(t, "100M")
	target := filepath.Join(t.TempDir(), "publish", "block")
	node := &Node{opts: NodeOptions{Host: host}}
	t.Cleanup(func() { _ = host.Unmount(target) })

	for range 2 {
		if err := host.BindMount(device, target, nil, true); err != nil {
			t.Fatal(err)
		}
		if same, err := host.SameDevice(target, device); err != nil || !same {
			t.Fatal("same device", same, err)
		}
		if stats, err := host.Stats(target); err != nil || !stats.Block || stats.TotalBytes != 100<<20 {
			t.Fatal(stats, err)
		}
		if _, err := node.NodeUnpublishVolume(context.Background(), &spec.NodeUnpublishVolumeRequest{VolumeId: "v", TargetPath: target}); err != nil {
			t.Fatal(err)
		}
	}
}
