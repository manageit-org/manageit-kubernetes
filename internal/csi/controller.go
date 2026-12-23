package csi

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	spec "github.com/container-storage-interface/spec/lib/go/csi"
	manageit "github.com/manageit-org/manageit-cloud-go"
	"github.com/manageit-org/manageit-kubernetes/internal/cloud"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
)

const (
	giB = 1 << 30
	// The API's limits on a volume's size.
	minSizeGB = 1
	maxSizeGB = 1024
	// Marks a volume as made by this driver.
	volumeDescription = "Kubernetes volume, managed by " + DriverName

	// Keys used in parameters, the publish context and the volume context.
	paramType   = "type"
	paramFSType = "fsType"
	contextSize = "sizeGB"
	contextMay  = "format"
	keySerial   = "serial"

	// How often a volume that failed to be created is replaced.
	maxRecreates = 3

	// How many volumes are attached or detached at once. The platform works on
	// those of a server one by one, and a call that waits too long for its turn
	// there can get lost.
	maxMoves = 3
)

// Controller is the CSI controller service.
type Controller struct {
	spec.UnimplementedControllerServer
	cloud *cloud.Cloud
	locks keyLocks
	moves chan struct{}

	mu        sync.Mutex
	recreated map[string]int
}

// NewController returns the controller service for one project.
func NewController(c *cloud.Cloud) *Controller {
	return &Controller{cloud: c, moves: make(chan struct{}, maxMoves), recreated: map[string]int{}}
}

// detach asks for a volume to be detached, when its turn comes. The API takes it
// off whatever server it is on, so a volume that changed during the wait is left
// alone: the caller starts again from what it is now.
func (s *Controller) detach(ctx context.Context, seen *manageit.Volume) error {
	return s.move(ctx, func(waited bool) error {
		if waited {
			now, err := s.cloud.API.Volumes.Get(ctx, s.cloud.Project, seen.ID)
			if err != nil {
				return err
			}
			if now.Status != seen.Status || now.Server == nil || now.Server.ID != seen.Server.ID {
				return status.Errorf(codes.Aborted, "volume %s changed while its detach waited for others", seen.ID)
			}
		}
		_, err := s.cloud.API.Volumes.Detach(ctx, s.cloud.Project, seen.ID)
		return err
	})
}

// move runs call when its turn comes, and tells it whether it had to wait.
func (s *Controller) move(ctx context.Context, call func(waited bool) error) error {
	release, waited, err := s.turn(ctx)
	if err != nil {
		return err
	}
	defer release()
	return call(waited)
}

// turn waits until fewer than maxMoves others have a turn. It tells whether it
// had to wait, and the turn lasts until release is called.
func (s *Controller) turn(ctx context.Context) (release func(), waited bool, err error) {
	select {
	case s.moves <- struct{}{}:
	default:
		waited = true
		select {
		case s.moves <- struct{}{}:
		case <-ctx.Done():
			return nil, true, ctx.Err()
		}
	}
	return func() { <-s.moves }, waited, nil
}

// ControllerGetCapabilities says what the controller can do.
func (s *Controller) ControllerGetCapabilities(context.Context, *spec.ControllerGetCapabilitiesRequest) (*spec.ControllerGetCapabilitiesResponse, error) {
	var capabilities []*spec.ControllerServiceCapability
	for _, t := range []spec.ControllerServiceCapability_RPC_Type{
		spec.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		spec.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
		spec.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		spec.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		spec.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
	} {
		capabilities = append(capabilities, &spec.ControllerServiceCapability{
			Type: &spec.ControllerServiceCapability_Rpc{Rpc: &spec.ControllerServiceCapability_RPC{Type: t}},
		})
	}
	return &spec.ControllerGetCapabilitiesResponse{Capabilities: capabilities}, nil
}

// sizeGB rounds a capacity range up to whole GB.
func sizeGB(r *spec.CapacityRange) (int, error) {
	required, limit := r.GetRequiredBytes(), r.GetLimitBytes()
	if required < 0 || limit < 0 || (limit > 0 && limit < required) {
		return 0, status.Error(codes.InvalidArgument, "invalid capacity range")
	}
	if required > maxSizeGB*giB {
		return 0, status.Errorf(codes.OutOfRange, "a volume is at most %d GB", maxSizeGB)
	}
	size := int((required + giB - 1) / giB)
	size = max(size, minSizeGB)
	if limit > 0 && int64(size)*giB > limit {
		return 0, status.Errorf(codes.OutOfRange, "volumes are sized in whole GB: %d GB is over the limit", size)
	}
	return size, nil
}

func (s *Controller) volume(ctx context.Context, id string, notBefore time.Time) (*manageit.Volume, error) {
	if !cloud.ValidID(id) {
		return nil, status.Errorf(codes.NotFound, "volume %q does not exist", id)
	}
	volumes, err := s.cloud.Volumes(ctx, notBefore)
	if err != nil {
		return nil, apiError(err, "listing volumes")
	}
	for _, v := range volumes {
		if v.ID == id {
			return &v, nil
		}
	}
	// Only the API saying so makes a volume gone, not its absence from a list.
	v, err := s.cloud.API.Volumes.Get(ctx, s.cloud.Project, id)
	if err != nil {
		return nil, apiError(err, "reading volume "+id)
	}
	return v, nil
}

// next waits one poll interval and returns the volume as it is after it. All
// waits share the same list requests.
func (s *Controller) next(ctx context.Context, id string) (*manageit.Volume, error) {
	since := time.Now()
	if err := cloud.Sleep(ctx, s.cloud.Poll); err != nil {
		return nil, apiError(err, "waiting for volume "+id)
	}
	return s.volume(ctx, id, since)
}

// server finds the server whose system UUID is the node ID, or nil.
func (s *Controller) server(ctx context.Context, nodeID string) (*manageit.Server, error) {
	for _, notBefore := range []time.Time{time.Now().Add(-30 * time.Second), time.Now()} {
		servers, err := s.cloud.Servers(ctx, notBefore)
		if err != nil {
			return nil, apiError(err, "listing servers")
		}
		for _, server := range servers {
			if nodeID != "" && strings.EqualFold(server.SystemUUID, nodeID) {
				return &server, nil
			}
		}
	}
	return nil, nil
}

// CreateVolume creates a volume, or returns the one of the same name.
func (s *Controller) CreateVolume(ctx context.Context, req *spec.CreateVolumeRequest) (*spec.CreateVolumeResponse, error) {
	name := req.GetName()
	if name == "" || len(name) > 255 {
		return nil, status.Error(codes.InvalidArgument, "a name of at most 255 characters is required")
	}
	if err := checkCapabilities(req.GetVolumeCapabilities()); err != nil {
		return nil, err
	}
	size, err := sizeGB(req.GetCapacityRange())
	if err != nil {
		return nil, err
	}
	volumeType, fsType := "", ""
	for key, value := range req.GetParameters() {
		switch {
		case key == paramType:
			volumeType = value
		case key == paramFSType:
			fsType = value
		case strings.HasPrefix(key, "csi.storage.k8s.io/"):
		default:
			return nil, status.Errorf(codes.InvalidArgument, "unknown parameter %q", key)
		}
	}
	if fsType != "" && fsType != "ext4" && fsType != "xfs" {
		return nil, status.Errorf(codes.InvalidArgument, "file system %q is not supported: use ext4 or xfs", fsType)
	}

	unlock, err := s.locks.lock("name/" + name)
	if err != nil {
		return nil, err
	}
	defer unlock()

	snapshotID := ""
	if source := req.GetVolumeContentSource(); source != nil {
		if source.GetSnapshot() == nil {
			return nil, status.Error(codes.InvalidArgument, "a volume can be restored from a snapshot, not cloned from a volume")
		}
		snapshotID = source.GetSnapshot().GetSnapshotId()
	}

	volumes, err := s.cloud.Volumes(ctx, time.Now())
	if err != nil {
		return nil, apiError(err, "listing volumes")
	}
	var named []manageit.Volume
	for _, v := range volumes {
		if v.Name == name {
			named = append(named, v)
		}
	}

	var volume *manageit.Volume
	switch {
	case len(named) > 1:
		return nil, status.Errorf(codes.Aborted, "%d volumes are named %q: delete the extra ones", len(named), name)
	case len(named) == 1:
		volume = &named[0]
		if err := checkExisting(volume, req.GetCapacityRange(), volumeType, snapshotID != ""); err != nil {
			return nil, err
		}
		if volume.Status == manageit.VolumeError {
			return nil, s.discard(ctx, volume)
		}
	default:
		volume, err = s.createNew(ctx, name, size, volumeType, snapshotID, req.GetCapacityRange())
		if err != nil {
			return nil, err
		}
	}

	for volume.Status == manageit.VolumeCreating {
		volume, err = s.next(ctx, volume.ID)
		if err != nil {
			return nil, stillPending(err, "volume "+name)
		}
	}
	switch volume.Status {
	case manageit.VolumeError:
		return nil, s.discard(ctx, volume)
	case manageit.VolumeDeleting, manageit.VolumeErrorDeleting:
		return nil, status.Errorf(codes.Aborted, "volume %s is being deleted", volume.ID)
	}

	volumeContext := map[string]string{}
	if fsType != "" {
		volumeContext[paramFSType] = fsType
	}
	// Only a volume that was created empty may ever be formatted: a restored
	// one that shows no file system must be looked at, not overwritten.
	if snapshotID == "" {
		volumeContext[contextMay] = "true"
	}
	return &spec.CreateVolumeResponse{Volume: &spec.Volume{
		VolumeId:      volume.ID,
		CapacityBytes: int64(volume.Size) * giB,
		VolumeContext: volumeContext,
		ContentSource: req.GetVolumeContentSource(),
	}}, nil
}

func checkExisting(v *manageit.Volume, r *spec.CapacityRange, volumeType string, restored bool) error {
	bytes := int64(v.Size) * giB
	tooSmall := bytes < r.GetRequiredBytes()
	tooBig := r.GetLimitBytes() > 0 && bytes > r.GetLimitBytes()
	// A restored volume is as large as its snapshot at least, so one that is
	// larger than asked is not a different request.
	if tooSmall || (tooBig && !restored) || (volumeType != "" && v.VolumeType != "" && v.VolumeType != volumeType) {
		return status.Errorf(codes.AlreadyExists, "a volume named %q exists with %d GB and type %q", v.Name, v.Size, v.VolumeType)
	}
	return nil
}

// discard deletes a volume whose creation failed, so that the next call can
// start again. Only an empty one of this driver's qualifies.
func (s *Controller) discard(ctx context.Context, v *manageit.Volume) error {
	if v.Status != manageit.VolumeError || v.Server != nil || v.Description != volumeDescription {
		return status.Errorf(codes.Aborted, "volume %s is in state %s and needs a look", v.ID, v.Status)
	}
	s.mu.Lock()
	s.recreated[v.Name]++
	count := s.recreated[v.Name]
	s.mu.Unlock()
	if count > maxRecreates {
		return status.Errorf(codes.Aborted, "volume %s failed to be created %d times: not replacing it again", v.ID, count)
	}
	if err := s.cloud.API.Volumes.Delete(ctx, s.cloud.Project, v.ID); err != nil && !manageit.IsNotFound(err) {
		return status.Errorf(codes.Aborted, "deleting the failed volume %s: %v", v.ID, err)
	}
	return status.Errorf(codes.Aborted, "volume %s failed to be created and was deleted", v.ID)
}

func (s *Controller) createNew(ctx context.Context, name string, size int, volumeType, snapshotID string, r *spec.CapacityRange) (*manageit.Volume, error) {
	api := s.cloud.API
	if snapshotID != "" {
		if !cloud.ValidID(snapshotID) {
			return nil, status.Errorf(codes.NotFound, "snapshot %q does not exist", snapshotID)
		}
		snapshot, err := api.Snapshots.Get(ctx, s.cloud.Project, snapshotID)
		if err != nil {
			return nil, apiError(err, "reading snapshot "+snapshotID)
		}
		if snapshot.Source.Type != "volume" {
			return nil, status.Errorf(codes.InvalidArgument, "snapshot %s is of a server, not of a volume", snapshotID)
		}
		if snapshot.Status != manageit.SnapshotAvailable {
			return nil, status.Errorf(codes.Aborted, "snapshot %s is %s", snapshotID, snapshot.Status)
		}
		size = max(size, snapshot.Size)
		if r.GetLimitBytes() > 0 && int64(size)*giB > r.GetLimitBytes() {
			return nil, status.Errorf(codes.OutOfRange, "the snapshot needs %d GB, over the limit", size)
		}
		if volumeType == "" {
			volumeType = snapshot.VolumeType
		}
	}

	get := func(made *manageit.Volume) (*manageit.Volume, error) {
		return api.Volumes.Get(ctx, s.cloud.Project, made.ID)
	}
	find := func() (*manageit.Volume, error) {
		volumes, err := s.cloud.Volumes(ctx, time.Now())
		if err != nil {
			return nil, err
		}
		for _, v := range volumes {
			if v.Name == name && v.Description == volumeDescription {
				return &v, nil
			}
		}
		return nil, nil
	}
	volume, err := cloud.Create(find, func(attempt int) (*manageit.Volume, error) {
		key := s.cloud.Key(attempt, "volume", name, strconv.Itoa(size), volumeType, snapshotID)
		if snapshotID != "" {
			return api.Snapshots.CreateVolume(ctx, s.cloud.Project, snapshotID, manageit.VolumeFromSnapshotRequest{
				Name: name, Size: size, Description: volumeDescription, VolumeType: volumeType,
			}, key)
		}
		return api.Volumes.Create(ctx, s.cloud.Project, manageit.VolumeCreateRequest{
			Name: name, Size: size, Description: volumeDescription, VolumeType: volumeType,
		}, key)
	}, get)
	if err != nil {
		return nil, createError(err, "creating volume "+name)
	}
	klog.InfoS("volume created", "volume", volume.ID, "name", name, "sizeGB", volume.Size)
	return volume, nil
}

// DeleteVolume deletes a volume that is not attached.
func (s *Controller) DeleteVolume(ctx context.Context, req *spec.DeleteVolumeRequest) (*spec.DeleteVolumeResponse, error) {
	id := req.GetVolumeId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "a volume ID is required")
	}
	unlock, err := s.locks.lock(id)
	if err != nil {
		return nil, err
	}
	defer unlock()

	gone := &spec.DeleteVolumeResponse{}
	volume, err := s.volume(ctx, id, time.Now())
	if status.Code(err) == codes.NotFound {
		return gone, nil
	}
	if err != nil {
		return nil, err
	}

	switch {
	case volume.Status == manageit.VolumeAttaching || volume.Status == manageit.VolumeReserved ||
		(volume.Status == manageit.VolumeInUse && volume.Server != nil):
		return nil, status.Errorf(codes.FailedPrecondition, "volume %s is attached to a server", id)
	case volume.Status == manageit.VolumeAvailable && volume.Server != nil:
		// A server still on record stops the delete until the volume is
		// "detached". The API now clears it when an attach fails, but did not
		// always.
		if err := s.detach(ctx, volume); err != nil && !manageit.IsConflict(err) && !manageit.IsNotFound(err) {
			return nil, apiError(err, "clearing the failed attachment of volume "+id)
		}
		for volume.Status != manageit.VolumeAvailable || volume.Server != nil {
			volume, err = s.next(ctx, id)
			if err != nil {
				return nil, err
			}
			if volume.Status == manageit.VolumeInUse {
				return nil, status.Errorf(codes.Aborted, "volume %s is still attached", id)
			}
		}
	case volume.Status == manageit.VolumeDetaching || volume.Status == manageit.VolumeExtending || volume.Status == manageit.VolumeCreating:
		return nil, status.Errorf(codes.Aborted, "volume %s is %s", id, volume.Status)
	}

	// An "in-use" volume with no server is left to the API to decide: it may
	// have lost its server, or its server's deletion may still be running.
	err = s.cloud.API.Volumes.Delete(ctx, s.cloud.Project, id)
	switch {
	case err == nil || manageit.IsNotFound(err):
		return gone, nil
	case manageit.IsValidation(err):
		return nil, status.Errorf(codes.FailedPrecondition, "deleting volume %s: %v", id, err)
	}
	return nil, apiError(err, "deleting volume "+id)
}

// ControllerPublishVolume attaches a volume to a node.
func (s *Controller) ControllerPublishVolume(ctx context.Context, req *spec.ControllerPublishVolumeRequest) (*spec.ControllerPublishVolumeResponse, error) {
	id := req.GetVolumeId()
	switch {
	case id == "" || req.GetNodeId() == "":
		return nil, status.Error(codes.InvalidArgument, "a volume ID and a node ID are required")
	case req.GetReadonly():
		return nil, status.Error(codes.InvalidArgument, "read only attachments are not supported")
	}
	if err := checkCapability(req.GetVolumeCapability()); err != nil {
		return nil, err
	}
	unlock, err := s.locks.lock(id)
	if err != nil {
		return nil, err
	}
	defer unlock()

	volume, err := s.volume(ctx, id, time.Now())
	if err != nil {
		return nil, err
	}
	server, err := s.server(ctx, req.GetNodeId())
	if err != nil {
		return nil, err
	}
	if server == nil {
		return nil, status.Errorf(codes.NotFound, "no server of this project has the system UUID %s", req.GetNodeId())
	}

	asked := false
	for {
		mine := volume.Server != nil && volume.Server.ID == server.ID
		switch volume.Status {
		case manageit.VolumeInUse:
			switch {
			case mine:
				return published(volume)
			case volume.Server == nil:
				return nil, status.Errorf(codes.Aborted, "volume %s is attached, but the API does not say to which server: wait, or contact support if it stays so", id)
			}
			return nil, status.Errorf(codes.FailedPrecondition, "volume %s is attached to server %s", id, volume.Server.Name)
		case manageit.VolumeAttaching, manageit.VolumeReserved:
			if volume.Server != nil && !mine {
				return nil, status.Errorf(codes.FailedPrecondition, "volume %s is being attached to server %s", id, volume.Server.Name)
			}
		case manageit.VolumeAvailable:
			if asked {
				return nil, status.Errorf(codes.Unavailable, "attaching volume %s to server %s failed", id, server.Name)
			}
			// The turn lasts until the volume is attached. The API refuses a
			// volume that was attached elsewhere during the wait for it.
			release, _, err := s.turn(ctx)
			if err != nil {
				return nil, apiError(err, "attaching volume "+id)
			}
			defer release()
			if _, err := s.cloud.API.Volumes.Attach(ctx, s.cloud.Project, id, server.ID); err != nil {
				if manageit.IsValidation(err) {
					return nil, status.Errorf(codes.Unavailable, "the platform refused to attach volume %s for now: %v", id, err)
				}
				return nil, apiError(err, "attaching volume "+id)
			}
			asked = true
		case manageit.VolumeDetaching, manageit.VolumeExtending, manageit.VolumeCreating:
		default:
			return nil, status.Errorf(codes.FailedPrecondition, "volume %s is in state %s", id, volume.Status)
		}
		if volume, err = s.next(ctx, id); err != nil {
			return nil, err
		}
	}
}

func published(v *manageit.Volume) (*spec.ControllerPublishVolumeResponse, error) {
	if len(v.Serial) != serialLength {
		return nil, status.Errorf(codes.FailedPrecondition, "the API gave no disk serial for volume %s: the node cannot find the disk safely", v.ID)
	}
	return &spec.ControllerPublishVolumeResponse{PublishContext: map[string]string{
		keySerial:   v.Serial,
		contextSize: strconv.Itoa(v.Size),
	}}, nil
}

// ControllerUnpublishVolume detaches a volume from a node, and only from that
// node.
func (s *Controller) ControllerUnpublishVolume(ctx context.Context, req *spec.ControllerUnpublishVolumeRequest) (*spec.ControllerUnpublishVolumeResponse, error) {
	id, nodeID := req.GetVolumeId(), req.GetNodeId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "a volume ID is required")
	}
	unlock, err := s.locks.lock(id)
	if err != nil {
		return nil, err
	}
	defer unlock()

	done := &spec.ControllerUnpublishVolumeResponse{}
	volume, err := s.volume(ctx, id, time.Now())
	if status.Code(err) == codes.NotFound {
		return done, nil
	}
	if err != nil {
		return nil, err
	}
	var server *manageit.Server
	if nodeID != "" {
		if server, err = s.server(ctx, nodeID); err != nil {
			return nil, err
		}
	}

	asked := false
	for {
		attached := false
		switch volume.Status {
		case manageit.VolumeAvailable, manageit.VolumeCreating, manageit.VolumeDeleting:
			return done, nil
		case manageit.VolumeDetaching, manageit.VolumeExtending:
			// Wait for it to settle.
		case manageit.VolumeInUse, manageit.VolumeAttaching, manageit.VolumeReserved:
			attached = true
		case manageit.VolumeError, manageit.VolumeMaintenance, manageit.VolumeErrorDeleting, manageit.VolumeErrorExtending:
			if volume.Server == nil {
				return done, nil
			}
			attached = true
		default:
			return nil, status.Errorf(codes.Aborted, "volume %s is in state %s", id, volume.Status)
		}

		if attached {
			switch {
			case volume.Server == nil:
				return nil, status.Errorf(codes.Aborted, "volume %s is %s, but the API does not say on which server: wait, or contact support if it stays so", id, volume.Status)
			case nodeID != "" && server == nil:
				// The node may be a server whose machine was replaced, with the
				// disk still on it. Saying "detached" would be a guess.
				return nil, status.Errorf(codes.NotFound, "no server has the system UUID %s, and volume %s is attached to server %s", nodeID, id, volume.Server.Name)
			case server != nil && volume.Server.ID != server.ID:
				return done, nil
			}
			// Detaching in the middle of an attach would lose track of it.
			if volume.Status != manageit.VolumeAttaching && volume.Status != manageit.VolumeReserved {
				if asked {
					return nil, status.Errorf(codes.Aborted, "detaching volume %s failed", id)
				}
				err := s.detach(ctx, volume)
				switch {
				case manageit.IsNotFound(err):
					return done, nil
				case err != nil:
					// A refusal is not repeated here: the caller backs off.
					return nil, apiError(err, "detaching volume "+id)
				}
				asked = true
			}
		}
		if volume, err = s.next(ctx, id); err != nil {
			return nil, err
		}
	}
}

// ControllerExpandVolume grows a volume, attached or not.
func (s *Controller) ControllerExpandVolume(ctx context.Context, req *spec.ControllerExpandVolumeRequest) (*spec.ControllerExpandVolumeResponse, error) {
	id := req.GetVolumeId()
	if id == "" || req.GetCapacityRange() == nil {
		return nil, status.Error(codes.InvalidArgument, "a volume ID and a capacity range are required")
	}
	size, err := sizeGB(req.GetCapacityRange())
	if err != nil {
		return nil, err
	}
	unlock, err := s.locks.lock(id)
	if err != nil {
		return nil, err
	}
	defer unlock()

	volume, err := s.volume(ctx, id, time.Now())
	if err != nil {
		return nil, err
	}

	asked, atRest := false, 0
	for {
		settled := volume.Status == manageit.VolumeAvailable || volume.Status == manageit.VolumeInUse
		switch {
		case settled && volume.Size >= size:
			return &spec.ControllerExpandVolumeResponse{
				CapacityBytes:         int64(volume.Size) * giB,
				NodeExpansionRequired: req.GetVolumeCapability().GetBlock() == nil,
			}, nil
		case volume.Status == manageit.VolumeErrorExtending || volume.Status == manageit.VolumeError:
			return nil, status.Errorf(codes.Internal, "volume %s failed to grow: contact support", id)
		case settled && asked:
			// The status can lag behind the request for a moment.
			if atRest++; atRest >= 3 {
				return nil, status.Errorf(codes.Internal, "volume %s did not grow", id)
			}
		case settled:
			if volume.Bootable {
				return nil, status.Errorf(codes.FailedPrecondition, "volume %s is marked bootable, which the API does not grow", id)
			}
			if _, err := s.cloud.API.Volumes.Extend(ctx, s.cloud.Project, id, size); err != nil {
				return nil, apiError(err, "growing volume "+id)
			}
			asked = true
		}
		if volume, err = s.next(ctx, id); err != nil {
			return nil, err
		}
	}
}

// ValidateVolumeCapabilities confirms what an existing volume can do.
func (s *Controller) ValidateVolumeCapabilities(ctx context.Context, req *spec.ValidateVolumeCapabilitiesRequest) (*spec.ValidateVolumeCapabilitiesResponse, error) {
	if req.GetVolumeId() == "" || len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "a volume ID and volume capabilities are required")
	}
	if _, err := s.volume(ctx, req.GetVolumeId(), time.Now().Add(-time.Minute)); err != nil {
		return nil, err
	}
	if err := checkCapabilities(req.GetVolumeCapabilities()); err != nil {
		return &spec.ValidateVolumeCapabilitiesResponse{Message: fmt.Sprint(status.Convert(err).Message())}, nil
	}
	return &spec.ValidateVolumeCapabilitiesResponse{Confirmed: &spec.ValidateVolumeCapabilitiesResponse_Confirmed{
		VolumeContext:      req.GetVolumeContext(),
		VolumeCapabilities: req.GetVolumeCapabilities(),
		Parameters:         req.GetParameters(),
	}}, nil
}
