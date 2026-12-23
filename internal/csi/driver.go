// Package csi is the CSI driver for ManageIT Cloud volumes.
package csi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"sync"

	spec "github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/manageit-org/manageit-kubernetes/internal/cloud"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"k8s.io/klog/v2"
)

// DriverName is the name Kubernetes knows the driver by.
const DriverName = "csi.manageit.dev"

// Version is set at build time.
var Version = "dev"

// Options configures a driver. Cloud makes it serve the controller service and
// Node the node service; the node service never talks to the API.
type Options struct {
	Cloud *cloud.Cloud
	Node  *NodeOptions
}

// Driver serves the CSI services.
type Driver struct {
	spec.UnimplementedIdentityServer
	controller *Controller
	node       *Node
}

// New returns a driver.
func New(opts Options) (*Driver, error) {
	d := &Driver{}
	if opts.Cloud != nil {
		d.controller = NewController(opts.Cloud)
	}
	if opts.Node != nil {
		node, err := NewNode(*opts.Node)
		if err != nil {
			return nil, err
		}
		d.node = node
	}
	if d.controller == nil && d.node == nil {
		return nil, errors.New("neither a controller nor a node")
	}
	return d, nil
}

// Listen opens a unix:// or tcp:// endpoint, replacing a stale socket.
func Listen(ctx context.Context, endpoint string) (net.Listener, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}
	var config net.ListenConfig
	switch u.Scheme {
	case "unix":
		path := u.Path
		if path == "" {
			path = u.Opaque
		}
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		return config.Listen(ctx, "unix", path)
	case "tcp":
		return config.Listen(ctx, "tcp", u.Host)
	}
	return nil, fmt.Errorf("unsupported endpoint %q", endpoint)
}

// Serve answers requests until ctx ends.
func (d *Driver) Serve(ctx context.Context, listener net.Listener) error {
	server := grpc.NewServer(grpc.UnaryInterceptor(logErrors))
	spec.RegisterIdentityServer(server, d)
	if d.controller != nil {
		spec.RegisterControllerServer(server, d.controller)
	}
	if d.node != nil {
		spec.RegisterNodeServer(server, d.node)
	}
	stop := context.AfterFunc(ctx, server.GracefulStop)
	defer stop()
	if err := server.Serve(listener); err != nil && ctx.Err() == nil {
		return err
	}
	return nil
}

func logErrors(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	resp, err := handler(ctx, req)
	if err != nil {
		klog.ErrorS(err, "call failed", "method", info.FullMethod)
	} else {
		klog.V(4).InfoS("call done", "method", info.FullMethod)
	}
	return resp, err
}

// GetPluginInfo names the driver.
func (d *Driver) GetPluginInfo(context.Context, *spec.GetPluginInfoRequest) (*spec.GetPluginInfoResponse, error) {
	return &spec.GetPluginInfoResponse{Name: DriverName, VendorVersion: Version}, nil
}

// GetPluginCapabilities says what the plugin can do.
func (d *Driver) GetPluginCapabilities(context.Context, *spec.GetPluginCapabilitiesRequest) (*spec.GetPluginCapabilitiesResponse, error) {
	service := func(t spec.PluginCapability_Service_Type) *spec.PluginCapability {
		return &spec.PluginCapability{Type: &spec.PluginCapability_Service_{Service: &spec.PluginCapability_Service{Type: t}}}
	}
	return &spec.GetPluginCapabilitiesResponse{Capabilities: []*spec.PluginCapability{
		service(spec.PluginCapability_Service_CONTROLLER_SERVICE),
		{Type: &spec.PluginCapability_VolumeExpansion_{VolumeExpansion: &spec.PluginCapability_VolumeExpansion{Type: spec.PluginCapability_VolumeExpansion_ONLINE}}},
	}}, nil
}

// Probe reports that the process is serving.
func (d *Driver) Probe(context.Context, *spec.ProbeRequest) (*spec.ProbeResponse, error) {
	return &spec.ProbeResponse{Ready: wrapperspb.Bool(true)}, nil
}

// keyLocks allows one operation at a time on each volume, as CSI asks.
type keyLocks struct {
	mu   sync.Mutex
	held map[string]bool
}

func (l *keyLocks) lock(key string) (func(), error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held[key] {
		return nil, status.Errorf(codes.Aborted, "another operation on %s is in progress", key)
	}
	if l.held == nil {
		l.held = map[string]bool{}
	}
	l.held[key] = true
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		delete(l.held, key)
	}, nil
}

// supportedAccessMode reports whether a disk can be used this way: it is on one
// server at a time.
func supportedAccessMode(c *spec.VolumeCapability) bool {
	switch c.GetAccessMode().GetMode() {
	case spec.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
		spec.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY:
		return true
	}
	return false
}

func checkCapabilities(capabilities []*spec.VolumeCapability) error {
	if len(capabilities) == 0 {
		return status.Error(codes.InvalidArgument, "volume capabilities are required")
	}
	for _, c := range capabilities {
		if err := checkCapability(c); err != nil {
			return err
		}
	}
	return nil
}

func checkCapability(c *spec.VolumeCapability) error {
	switch {
	case c == nil:
		return status.Error(codes.InvalidArgument, "a volume capability is required")
	case c.GetBlock() == nil && c.GetMount() == nil:
		return status.Error(codes.InvalidArgument, "the access type must be mount or block")
	case !supportedAccessMode(c):
		return status.Errorf(codes.InvalidArgument, "access mode %s is not supported: a volume is used by one node at a time", c.GetAccessMode().GetMode())
	}
	if fs := c.GetMount().GetFsType(); fs != "" && fs != "ext4" && fs != "xfs" {
		return status.Errorf(codes.InvalidArgument, "file system %q is not supported: use ext4 or xfs", fs)
	}
	return nil
}
