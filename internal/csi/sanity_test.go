package csi

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/kubernetes-csi/csi-test/v5/pkg/sanity"
)

// TestSanity runs the CSI conformance suite against both services, a fake API
// and a fake operating system.
func TestSanity(t *testing.T) {
	api := newAPI(t)
	sysBlock := t.TempDir()
	driver, err := New(Options{
		Cloud: newCloud(t, api),
		Node: &NodeOptions{
			ID: nodeA, Host: newFakeHost(), DevRoot: devices(t, api, "srvA", sysBlock),
			SysBlock: sysBlock, DeviceWait: 2 * time.Second,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// A socket path has to be short, which a test's temporary directory is not.
	dir, err := os.MkdirTemp("", "csi")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	endpoint := "unix://" + filepath.Join(dir, "csi.sock")

	ctx, cancel := context.WithCancel(context.Background())
	listener, err := Listen(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- driver.Serve(ctx, listener) }()
	t.Cleanup(func() {
		cancel()
		if err := <-served; err != nil {
			t.Error(err)
		}
	})

	config := sanity.NewTestConfig()
	config.Address = endpoint
	config.TargetPath = filepath.Join(dir, "target")
	config.StagingPath = filepath.Join(dir, "staging")
	config.TestVolumeSize = giB
	config.TestVolumeExpandSize = 2 * giB
	config.IdempotentCount = 3
	sanity.Test(t, config)
}
