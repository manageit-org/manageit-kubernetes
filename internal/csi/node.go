package csi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	spec "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// DefaultMaxVolumes is how many volumes a node takes. Every virtio disk uses a
// PCI slot, shared with the root disk and the network cards.
const DefaultMaxVolumes = 20

// NodeOptions configures the node service.
type NodeOptions struct {
	// ID is the machine's system UUID. Read it with SystemUUID.
	ID         string
	MaxVolumes int
	// DevRoot and SysBlock are /dev and /sys/class/block.
	DevRoot  string
	SysBlock string
	// DeviceWait is how long to wait for an attached disk to show up.
	DeviceWait time.Duration
	// Host does the mounting. Nil means this machine.
	Host Host
}

// Host is what the node service asks of the operating system.
type Host interface {
	// Mounted reports whether something is mounted on path.
	Mounted(path string) (bool, error)
	// SameDevice reports whether what is mounted on path is the device, either
	// as its file system or as the device file itself.
	SameDevice(path, device string) (bool, error)
	ReadOnly(path string) (bool, error)
	// FormatAndMount mounts the device on target, creating the file system
	// first if the disk has none and verify allows it. It never formats a disk
	// that has a file system or a partition table.
	FormatAndMount(device, target, fsType string, options []string, verify func() error) error
	// BindMount mounts a directory, or a device file if file is set.
	BindMount(source, target string, options []string, file bool) error
	// Unmount unmounts path if it is mounted and removes it.
	Unmount(path string) error
	// Grow makes the file system on mountPath as large as its device.
	Grow(device, mountPath string) error
	// DeviceOf returns the device mounted on path.
	DeviceOf(path string) (string, error)
	DeviceSize(device string) (int64, error)
	Stats(path string) (Stats, error)
}

// Stats describes a published volume.
type Stats struct {
	Block                                    bool
	TotalBytes, AvailableBytes, UsedBytes    int64
	TotalInodes, AvailableInodes, UsedInodes int64
}

// SystemUUID reads the machine's system UUID, which is what the API calls the
// server's system_uuid and Kubernetes the node's systemUUID.
func SystemUUID(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("reading the system UUID: %w", err)
	}
	id := strings.ToLower(strings.TrimSpace(string(data)))
	if len(id) != 36 {
		return "", fmt.Errorf("%s does not hold a UUID", path)
	}
	return id, nil
}

// Node is the CSI node service.
type Node struct {
	spec.UnimplementedNodeServer
	opts  NodeOptions
	locks keyLocks
}

// NewNode returns the node service.
func NewNode(opts NodeOptions) (*Node, error) {
	if opts.ID == "" {
		return nil, errors.New("the node has no ID")
	}
	if opts.MaxVolumes <= 0 {
		opts.MaxVolumes = DefaultMaxVolumes
	}
	if opts.DevRoot == "" {
		opts.DevRoot = "/dev"
	}
	if opts.SysBlock == "" {
		opts.SysBlock = "/sys/class/block"
	}
	if opts.DeviceWait == 0 {
		opts.DeviceWait = 60 * time.Second
	}
	if opts.Host == nil {
		host, err := newHost()
		if err != nil {
			return nil, err
		}
		opts.Host = host
	}
	return &Node{opts: opts}, nil
}

// NodeGetInfo names the node.
func (n *Node) NodeGetInfo(context.Context, *spec.NodeGetInfoRequest) (*spec.NodeGetInfoResponse, error) {
	return &spec.NodeGetInfoResponse{NodeId: n.opts.ID, MaxVolumesPerNode: int64(n.opts.MaxVolumes)}, nil
}

// NodeGetCapabilities says what the node service can do.
func (n *Node) NodeGetCapabilities(context.Context, *spec.NodeGetCapabilitiesRequest) (*spec.NodeGetCapabilitiesResponse, error) {
	var capabilities []*spec.NodeServiceCapability
	for _, t := range []spec.NodeServiceCapability_RPC_Type{
		spec.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
		spec.NodeServiceCapability_RPC_EXPAND_VOLUME,
		spec.NodeServiceCapability_RPC_GET_VOLUME_STATS,
	} {
		capabilities = append(capabilities, &spec.NodeServiceCapability{
			Type: &spec.NodeServiceCapability_Rpc{Rpc: &spec.NodeServiceCapability_RPC{Type: t}},
		})
	}
	return &spec.NodeGetCapabilitiesResponse{Capabilities: capabilities}, nil
}

func (n *Node) device(ctx context.Context, serial string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, n.opts.DeviceWait)
	defer cancel()
	for {
		device, err := findDevice(n.opts.DevRoot, serial)
		if err == nil {
			// A link that udev has not caught up with can name another disk.
			switch matches, err := hasSerial(n.opts.SysBlock, device, serial); {
			case err != nil:
				return "", status.Error(codes.Internal, err.Error())
			case matches:
				return device, nil
			}
		} else if !errors.Is(err, errNoDevice) {
			return "", status.Error(codes.Internal, err.Error())
		}
		select {
		case <-ctx.Done():
			return "", status.Errorf(codes.Unavailable, "no disk that tells the serial %s has appeared", serial)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func internal(err error, what string) error {
	return status.Errorf(codes.Internal, "%s: %v", what, err)
}

// NodeStageVolume formats a new volume and mounts it in its staging directory.
func (n *Node) NodeStageVolume(ctx context.Context, req *spec.NodeStageVolumeRequest) (*spec.NodeStageVolumeResponse, error) {
	id, staging, capability := req.GetVolumeId(), req.GetStagingTargetPath(), req.GetVolumeCapability()
	if id == "" || staging == "" {
		return nil, status.Error(codes.InvalidArgument, "a volume ID and a staging path are required")
	}
	if err := checkCapability(capability); err != nil {
		return nil, err
	}
	serial := req.GetPublishContext()[keySerial]
	if serial == "" {
		return nil, status.Error(codes.InvalidArgument, "the publish context has no disk serial")
	}
	unlock, err := n.locks.lock(id)
	if err != nil {
		return nil, err
	}
	defer unlock()

	device, err := n.device(ctx, serial)
	if err != nil {
		return nil, err
	}
	done := &spec.NodeStageVolumeResponse{}
	if capability.GetBlock() != nil {
		return done, nil
	}

	mounted, err := n.opts.Host.Mounted(staging)
	if err != nil {
		return nil, internal(err, "checking the staging path")
	}
	if mounted {
		same, err := n.opts.Host.SameDevice(staging, device)
		if err != nil {
			return nil, internal(err, "checking the staging path")
		}
		if !same {
			return nil, status.Errorf(codes.FailedPrecondition, "%s holds another disk", staging)
		}
		// Growing it may be what failed the last time.
		readOnly, err := n.opts.Host.ReadOnly(staging)
		if err != nil {
			return nil, internal(err, "checking the staging path")
		}
		if !readOnly {
			if err := n.opts.Host.Grow(device, staging); err != nil {
				return nil, internal(err, "growing the file system of volume "+id)
			}
		}
		return done, nil
	}

	fsType := capability.GetMount().GetFsType()
	if fsType == "" {
		fsType = req.GetVolumeContext()[paramFSType]
	}
	if fsType == "" {
		fsType = "ext4"
	}
	if fsType != "ext4" && fsType != "xfs" {
		return nil, status.Errorf(codes.InvalidArgument, "file system %q is not supported", fsType)
	}
	options := slices.Clone(capability.GetMount().GetMountFlags())
	if fsType == "xfs" {
		// A volume restored from a snapshot has its source's XFS UUID.
		options = append(options, "nouuid")
	}
	if capability.GetAccessMode().GetMode() == spec.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY {
		options = append(options, "ro")
	}
	sizeGB, _ := strconv.Atoi(req.GetPublishContext()[contextSize])
	check := formatCheck{
		Allowed:  req.GetVolumeContext()[contextMay] == "true",
		Serial:   serial,
		MinBytes: int64(sizeGB) * giB,
		SysBlock: n.opts.SysBlock,
	}
	if err := n.opts.Host.FormatAndMount(device, staging, fsType, options, func() error { return check.verify(device) }); err != nil {
		return nil, internal(err, "mounting volume "+id)
	}
	// A restored or grown volume can be larger than its file system.
	if !slices.Contains(options, "ro") {
		if err := n.opts.Host.Grow(device, staging); err != nil {
			return nil, internal(err, "growing the file system of volume "+id)
		}
	}
	return done, nil
}

// NodeUnstageVolume unmounts the staging directory.
func (n *Node) NodeUnstageVolume(_ context.Context, req *spec.NodeUnstageVolumeRequest) (*spec.NodeUnstageVolumeResponse, error) {
	if req.GetVolumeId() == "" || req.GetStagingTargetPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "a volume ID and a staging path are required")
	}
	unlock, err := n.locks.lock(req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	defer unlock()

	// A raw block volume has nothing mounted here, and the directory belongs
	// to the caller, so only a mounted path is touched.
	mounted, err := n.opts.Host.Mounted(req.GetStagingTargetPath())
	if err != nil {
		return nil, internal(err, "checking the staging path")
	}
	if mounted {
		if err := n.opts.Host.Unmount(req.GetStagingTargetPath()); err != nil {
			return nil, internal(err, "unmounting the staging path")
		}
	}
	return &spec.NodeUnstageVolumeResponse{}, nil
}

// NodePublishVolume makes a staged volume appear at a pod's path.
func (n *Node) NodePublishVolume(ctx context.Context, req *spec.NodePublishVolumeRequest) (*spec.NodePublishVolumeResponse, error) {
	id, target, staging, capability := req.GetVolumeId(), req.GetTargetPath(), req.GetStagingTargetPath(), req.GetVolumeCapability()
	if id == "" || target == "" || staging == "" {
		return nil, status.Error(codes.InvalidArgument, "a volume ID, a target path and a staging path are required")
	}
	if err := checkCapability(capability); err != nil {
		return nil, err
	}
	unlock, err := n.locks.lock(id)
	if err != nil {
		return nil, err
	}
	defer unlock()

	block := capability.GetBlock() != nil
	source := staging
	var device string
	if block {
		serial := req.GetPublishContext()[keySerial]
		if serial == "" {
			return nil, status.Error(codes.InvalidArgument, "the publish context has no disk serial")
		}
		if device, err = n.device(ctx, serial); err != nil {
			return nil, err
		}
		source = device
	} else {
		staged, err := n.opts.Host.Mounted(staging)
		if err != nil {
			return nil, internal(err, "checking the staging path")
		}
		if !staged {
			return nil, status.Errorf(codes.FailedPrecondition, "volume %s is not staged at %s", id, staging)
		}
		if device, err = n.opts.Host.DeviceOf(staging); err != nil {
			return nil, internal(err, "reading the staging path")
		}
	}

	options := []string{}
	if req.GetReadonly() || capability.GetAccessMode().GetMode() == spec.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY {
		options = append(options, "ro")
	}

	mounted, err := n.opts.Host.Mounted(target)
	if err != nil {
		return nil, internal(err, "checking the target path")
	}
	if mounted {
		same, err := n.opts.Host.SameDevice(target, device)
		if err != nil {
			return nil, internal(err, "checking the target path")
		}
		readOnly, err := n.opts.Host.ReadOnly(target)
		if err != nil {
			return nil, internal(err, "checking the target path")
		}
		if !same || (!block && readOnly != (len(options) > 0)) {
			return nil, status.Errorf(codes.AlreadyExists, "%s is in use differently", target)
		}
		return &spec.NodePublishVolumeResponse{}, nil
	}
	if err := n.opts.Host.BindMount(source, target, options, block); err != nil {
		return nil, internal(err, "publishing volume "+id)
	}
	return &spec.NodePublishVolumeResponse{}, nil
}

// NodeUnpublishVolume removes a volume from a pod's path.
func (n *Node) NodeUnpublishVolume(_ context.Context, req *spec.NodeUnpublishVolumeRequest) (*spec.NodeUnpublishVolumeResponse, error) {
	if req.GetVolumeId() == "" || req.GetTargetPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "a volume ID and a target path are required")
	}
	unlock, err := n.locks.lock(req.GetVolumeId())
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err := n.opts.Host.Unmount(req.GetTargetPath()); err != nil {
		return nil, internal(err, "unmounting the target path")
	}
	return &spec.NodeUnpublishVolumeResponse{}, nil
}

// NodeGetVolumeStats reports how full a volume is.
func (n *Node) NodeGetVolumeStats(_ context.Context, req *spec.NodeGetVolumeStatsRequest) (*spec.NodeGetVolumeStatsResponse, error) {
	path := req.GetVolumePath()
	if req.GetVolumeId() == "" || path == "" {
		return nil, status.Error(codes.InvalidArgument, "a volume ID and a volume path are required")
	}
	mounted, err := n.opts.Host.Mounted(path)
	if err != nil {
		return nil, internal(err, "checking the volume path")
	}
	if !mounted {
		return nil, status.Errorf(codes.NotFound, "no volume is at %s", path)
	}
	stats, err := n.opts.Host.Stats(path)
	if err != nil {
		return nil, internal(err, "reading the statistics")
	}
	response := &spec.NodeGetVolumeStatsResponse{Usage: []*spec.VolumeUsage{{
		Unit: spec.VolumeUsage_BYTES, Total: stats.TotalBytes, Available: stats.AvailableBytes, Used: stats.UsedBytes,
	}}}
	if !stats.Block {
		response.Usage = append(response.Usage, &spec.VolumeUsage{
			Unit: spec.VolumeUsage_INODES, Total: stats.TotalInodes, Available: stats.AvailableInodes, Used: stats.UsedInodes,
		})
	}
	return response, nil
}

// NodeExpandVolume grows the file system after the disk has grown.
func (n *Node) NodeExpandVolume(ctx context.Context, req *spec.NodeExpandVolumeRequest) (*spec.NodeExpandVolumeResponse, error) {
	id, path := req.GetVolumeId(), req.GetVolumePath()
	if id == "" || path == "" {
		return nil, status.Error(codes.InvalidArgument, "a volume ID and a volume path are required")
	}
	unlock, err := n.locks.lock(id)
	if err != nil {
		return nil, err
	}
	defer unlock()

	mounted, err := n.opts.Host.Mounted(path)
	if err != nil {
		return nil, internal(err, "checking the volume path")
	}
	if !mounted {
		return nil, status.Errorf(codes.NotFound, "no volume is at %s", path)
	}
	required := req.GetCapacityRange().GetRequiredBytes()
	if req.GetVolumeCapability().GetBlock() != nil {
		return &spec.NodeExpandVolumeResponse{CapacityBytes: required}, nil
	}
	stats, err := n.opts.Host.Stats(path)
	if err != nil {
		return nil, internal(err, "reading the volume path")
	}
	if stats.Block {
		return &spec.NodeExpandVolumeResponse{CapacityBytes: stats.TotalBytes}, nil
	}
	device, err := n.opts.Host.DeviceOf(path)
	if err != nil {
		return nil, internal(err, "reading the volume path")
	}
	// The guest learns of the new size a moment after the platform does.
	wait, cancel := context.WithTimeout(ctx, n.opts.DeviceWait)
	defer cancel()
	size, err := n.opts.Host.DeviceSize(device)
	for err == nil && size < required {
		select {
		case <-wait.Done():
			return nil, status.Errorf(codes.Unavailable, "the disk of volume %s has not grown yet", id)
		case <-time.After(200 * time.Millisecond):
		}
		size, err = n.opts.Host.DeviceSize(device)
	}
	if err != nil {
		return nil, internal(err, "reading the size of the disk")
	}
	if err := n.opts.Host.Grow(device, path); err != nil {
		return nil, internal(err, "growing the file system")
	}
	return &spec.NodeExpandVolumeResponse{CapacityBytes: size}, nil
}
