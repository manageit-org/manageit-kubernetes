package csi

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	spec "github.com/container-storage-interface/spec/lib/go/csi"
	manageit "github.com/manageit-org/manageit-cloud-go"
	"github.com/manageit-org/manageit-kubernetes/internal/cloud"
	"github.com/manageit-org/manageit-kubernetes/internal/fakeapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	nodeA = "aaaaaaaa-0000-0000-0000-000000000001"
	nodeB = "bbbbbbbb-0000-0000-0000-000000000002"
)

func newAPI(t *testing.T) *fakeapi.Server {
	t.Helper()
	api := fakeapi.New()
	t.Cleanup(api.Close)
	api.Servers = []manageit.Server{
		{ID: "srvA", Name: "node-a", SystemUUID: nodeA},
		{ID: "srvB", Name: "node-b", SystemUUID: nodeB},
	}
	return api
}

func newCloud(t *testing.T, api *fakeapi.Server) *cloud.Cloud {
	t.Helper()
	access, err := cloud.New(cloud.Config{
		Token: fakeapi.Token, Project: fakeapi.Project, BaseURL: api.URL,
		RequestsPerMinute: -1, PollInterval: time.Millisecond,
		Options: []manageit.Option{manageit.WithRetryPolicy(manageit.RetryPolicy{BaseDelay: time.Millisecond, MaxAttempts: 2})},
	})
	if err != nil {
		t.Fatal(err)
	}
	return access
}

func newController(t *testing.T) (*fakeapi.Server, *Controller) {
	t.Helper()
	api := newAPI(t)
	return api, NewController(newCloud(t, api))
}

func deadline(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func wantCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("got %v (%v), want %v", status.Code(err), err, code)
	}
}

func mountCapability() *spec.VolumeCapability {
	return &spec.VolumeCapability{
		AccessType: &spec.VolumeCapability_Mount{Mount: &spec.VolumeCapability_MountVolume{}},
		AccessMode: &spec.VolumeCapability_AccessMode{Mode: spec.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
}

func createRequest(name string) *spec.CreateVolumeRequest {
	return &spec.CreateVolumeRequest{
		Name:               name,
		CapacityRange:      &spec.CapacityRange{RequiredBytes: giB},
		VolumeCapabilities: []*spec.VolumeCapability{mountCapability()},
	}
}

func makeVolume(t *testing.T, c *Controller, name string) *spec.Volume {
	t.Helper()
	resp, err := c.CreateVolume(deadline(t), createRequest(name))
	if err != nil {
		t.Fatal(err)
	}
	return resp.Volume
}

func publish(ctx context.Context, c *Controller, volume, node string) (*spec.ControllerPublishVolumeResponse, error) {
	return c.ControllerPublishVolume(ctx, &spec.ControllerPublishVolumeRequest{VolumeId: volume, NodeId: node, VolumeCapability: mountCapability()})
}

func unpublish(ctx context.Context, c *Controller, volume, node string) error {
	_, err := c.ControllerUnpublishVolume(ctx, &spec.ControllerUnpublishVolumeRequest{VolumeId: volume, NodeId: node})
	return err
}

// fakeHost stands in for the operating system of a node.
type fakeHost struct {
	sync.Mutex
	formats map[string]string
	mounts  map[string]fakeMount
}

type fakeMount struct {
	device   string
	readOnly bool
	file     bool
}

func newFakeHost() *fakeHost {
	return &fakeHost{formats: map[string]string{}, mounts: map[string]fakeMount{}}
}

func (h *fakeHost) Mounted(path string) (bool, error) {
	h.Lock()
	defer h.Unlock()
	_, ok := h.mounts[path]
	return ok, nil
}

func (h *fakeHost) SameDevice(path, device string) (bool, error) {
	h.Lock()
	defer h.Unlock()
	return h.mounts[path].device == device, nil
}

func (h *fakeHost) ReadOnly(path string) (bool, error) {
	h.Lock()
	defer h.Unlock()
	return h.mounts[path].readOnly, nil
}

func (h *fakeHost) FormatAndMount(device, target, fsType string, options []string, verify func() error) error {
	h.Lock()
	defer h.Unlock()
	switch h.formats[device] {
	case "":
		if err := verify(); err != nil {
			return err
		}
		h.formats[device] = fsType
	case fsType:
	default:
		return errors.New("another file system")
	}
	if err := os.MkdirAll(target, 0o750); err != nil {
		return err
	}
	h.mounts[target] = fakeMount{device: device}
	return nil
}

func (h *fakeHost) BindMount(source, target string, options []string, file bool) error {
	h.Lock()
	defer h.Unlock()
	device := source
	if m, ok := h.mounts[source]; ok {
		device = m.device
	}
	var err error
	if file {
		err = os.WriteFile(target, nil, 0o600)
	} else {
		err = os.MkdirAll(target, 0o750)
	}
	h.mounts[target] = fakeMount{device: device, readOnly: len(options) > 0, file: file}
	return err
}

func (h *fakeHost) Unmount(path string) error {
	h.Lock()
	defer h.Unlock()
	delete(h.mounts, path)
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func (h *fakeHost) Grow(string, string) error { return nil }

func (h *fakeHost) DeviceOf(path string) (string, error) {
	h.Lock()
	defer h.Unlock()
	return h.mounts[path].device, nil
}

func (h *fakeHost) DeviceSize(device string) (int64, error) {
	info, err := os.Stat(device)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (h *fakeHost) Stats(path string) (Stats, error) {
	h.Lock()
	m := h.mounts[path]
	h.Unlock()
	if m.file {
		size, err := h.DeviceSize(m.device)
		return Stats{Block: true, TotalBytes: size}, err
	}
	return Stats{TotalBytes: 100, AvailableBytes: 60, UsedBytes: 40, TotalInodes: 10, AvailableInodes: 9, UsedInodes: 1}, nil
}

// devices keeps a fake /dev in step with what the API says is attached to the
// node.
func devices(t *testing.T, api *fakeapi.Server, server, sysBlock string) string {
	t.Helper()
	root := t.TempDir()
	byID := filepath.Join(root, "disk", "by-id")
	if err := os.MkdirAll(byID, 0o750); err != nil {
		t.Fatal(err)
	}
	api.VolumeChanged = func(v manageit.Volume) {
		path := filepath.Join(byID, "virtio-"+v.Serial)
		if v.Status != manageit.VolumeInUse || v.Server == nil || v.Server.ID != server {
			if v.Status == manageit.VolumeAvailable {
				_ = os.Remove(path)
			}
			return
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o600)
		if err == nil {
			err = errors.Join(f.Truncate(int64(v.Size)*giB), f.Close())
			writeSerial(t, sysBlock, filepath.Base(path), v.Serial)
		}
		if err != nil {
			t.Error(err)
		}
	}
	return root
}

// writeSerial stands in for what a virtio disk tells under /sys/class/block.
func writeSerial(t *testing.T, sysBlock, device, serial string) {
	t.Helper()
	dir := filepath.Join(sysBlock, device)
	if err := errors.Join(os.MkdirAll(dir, 0o750), os.WriteFile(filepath.Join(dir, "serial"), []byte(serial), 0o600)); err != nil {
		t.Error(err)
	}
}
