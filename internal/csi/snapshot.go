package csi

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"time"

	spec "github.com/container-storage-interface/spec/lib/go/csi"
	manageit "github.com/manageit-org/manageit-cloud-go"
	"github.com/manageit-org/manageit-kubernetes/internal/cloud"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/klog/v2"
)

const snapshotDescription = "Kubernetes volume snapshot, managed by " + DriverName

func csiSnapshot(s *manageit.Snapshot) *spec.Snapshot {
	return &spec.Snapshot{
		SnapshotId:     s.ID,
		SourceVolumeId: s.Source.ID,
		SizeBytes:      int64(s.Size) * giB,
		CreationTime:   timestamppb.New(s.CreatedAt),
		ReadyToUse:     s.Status == manageit.SnapshotAvailable,
	}
}

// CreateSnapshot takes a snapshot of a volume. The API answers before the disk
// has been read and does not say when it has, so this only succeeds once the
// snapshot is available: answering earlier would let a backup tool resume the
// application while the disk has yet to be copied.
func (s *Controller) CreateSnapshot(ctx context.Context, req *spec.CreateSnapshotRequest) (*spec.CreateSnapshotResponse, error) {
	name, source := req.GetName(), req.GetSourceVolumeId()
	if name == "" || len(name) > 255 || source == "" {
		return nil, status.Error(codes.InvalidArgument, "a name of at most 255 characters and a source volume are required")
	}
	for key := range req.GetParameters() {
		if !strings.HasPrefix(key, "csi.storage.k8s.io/") {
			return nil, status.Errorf(codes.InvalidArgument, "unknown parameter %q", key)
		}
	}
	unlock, err := s.locks.lock("snapshot/" + name)
	if err != nil {
		return nil, err
	}
	defer unlock()

	api := s.cloud.API
	snapshots, err := api.Snapshots.List(ctx, s.cloud.Project, manageit.SnapshotListOptions{})
	if err != nil {
		return nil, apiError(err, "listing snapshots")
	}
	var snapshot *manageit.Snapshot
	for i := range snapshots {
		if snapshots[i].Name != name {
			continue
		}
		if snapshots[i].Source.Type != "volume" || snapshots[i].Source.ID != source {
			return nil, status.Errorf(codes.AlreadyExists, "a snapshot named %q exists of another disk", name)
		}
		snapshot = &snapshots[i]
	}

	if snapshot == nil {
		if _, err := s.volume(ctx, source, time.Now()); err != nil {
			return nil, err
		}
		find := func() (*manageit.Snapshot, error) {
			snapshots, err := s.cloud.Snapshots(ctx, time.Now())
			if err != nil {
				return nil, err
			}
			for _, made := range snapshots {
				if made.Name == name && made.Source.ID == source {
					return &made, nil
				}
			}
			return nil, nil
		}
		snapshot, err = cloud.Create(find, func(attempt int) (*manageit.Snapshot, error) {
			return api.Snapshots.CreateFromVolume(ctx, s.cloud.Project, source,
				manageit.SnapshotCreateRequest{Name: name, Description: snapshotDescription},
				s.cloud.Key(attempt, "snapshot", name, source))
		}, func(made *manageit.Snapshot) (*manageit.Snapshot, error) {
			return api.Snapshots.Get(ctx, s.cloud.Project, made.ID)
		})
		if err != nil {
			return nil, createError(err, "taking a snapshot of volume "+source)
		}
		klog.InfoS("snapshot started", "snapshot", snapshot.ID, "volume", source)
	}

	for snapshot.Status == manageit.SnapshotCreating {
		since := time.Now()
		if err := cloud.Sleep(ctx, s.snapshotPoll()); err != nil {
			return nil, status.Errorf(codes.Aborted, "snapshot %s is still being made", snapshot.ID)
		}
		next, err := s.snapshot(ctx, snapshot.ID, since)
		if err != nil {
			return nil, stillPending(apiError(err, "reading the snapshot"), "snapshot "+snapshot.ID)
		}
		snapshot = next
	}
	if snapshot.Status != manageit.SnapshotAvailable {
		// Delete it: after a final error nobody would ask to.
		if err := api.Snapshots.Delete(ctx, s.cloud.Project, snapshot.ID); err != nil && !manageit.IsNotFound(err) {
			return nil, status.Errorf(codes.Aborted, "deleting the failed snapshot %s: %v", snapshot.ID, err)
		}
		return nil, status.Errorf(codes.Internal, "the snapshot of volume %s failed: %s", source, snapshot.FaultMessage)
	}
	return &spec.CreateSnapshotResponse{Snapshot: csiSnapshot(snapshot)}, nil
}

// snapshot reads a snapshot from a list all waits share.
func (s *Controller) snapshot(ctx context.Context, id string, notBefore time.Time) (*manageit.Snapshot, error) {
	snapshots, err := s.cloud.Snapshots(ctx, notBefore)
	if err != nil {
		return nil, err
	}
	for _, snapshot := range snapshots {
		if snapshot.ID == id {
			return &snapshot, nil
		}
	}
	return s.cloud.API.Snapshots.Get(ctx, s.cloud.Project, id)
}

// DeleteSnapshot deletes a snapshot.
func (s *Controller) DeleteSnapshot(ctx context.Context, req *spec.DeleteSnapshotRequest) (*spec.DeleteSnapshotResponse, error) {
	id := req.GetSnapshotId()
	if id == "" {
		return nil, status.Error(codes.InvalidArgument, "a snapshot ID is required")
	}
	if cloud.ValidID(id) {
		if err := s.cloud.API.Snapshots.Delete(ctx, s.cloud.Project, id); err != nil && !manageit.IsNotFound(err) {
			return nil, apiError(err, "deleting snapshot "+id)
		}
	}
	return &spec.DeleteSnapshotResponse{}, nil
}

// ListSnapshots lists the snapshots of volumes.
func (s *Controller) ListSnapshots(ctx context.Context, req *spec.ListSnapshotsRequest) (*spec.ListSnapshotsResponse, error) {
	start := 0
	if token := req.GetStartingToken(); token != "" {
		n, err := strconv.Atoi(token)
		if err != nil || n < 0 {
			return nil, status.Errorf(codes.Aborted, "invalid starting token %q", token)
		}
		start = n
	}
	api := s.cloud.API

	var found []manageit.Snapshot
	if id := req.GetSnapshotId(); id != "" {
		if cloud.ValidID(id) {
			snapshot, err := api.Snapshots.Get(ctx, s.cloud.Project, id)
			switch {
			case err == nil:
				found = []manageit.Snapshot{*snapshot}
			case !manageit.IsNotFound(err):
				return nil, apiError(err, "reading snapshot "+id)
			}
		}
	} else if source := req.GetSourceVolumeId(); source == "" || cloud.ValidID(source) {
		var err error
		found, err = api.Snapshots.List(ctx, s.cloud.Project, manageit.SnapshotListOptions{VolumeID: source})
		if err != nil {
			return nil, apiError(err, "listing snapshots")
		}
	}
	found = slices.DeleteFunc(found, func(snapshot manageit.Snapshot) bool {
		return snapshot.Source.Type != "volume" ||
			(req.GetSourceVolumeId() != "" && snapshot.Source.ID != req.GetSourceVolumeId())
	})
	slices.SortFunc(found, func(a, b manageit.Snapshot) int { return strings.Compare(a.ID, b.ID) })

	if start > len(found) {
		return nil, status.Errorf(codes.Aborted, "starting token %d is past the end", start)
	}
	end := len(found)
	response := &spec.ListSnapshotsResponse{}
	if limit := int(req.GetMaxEntries()); limit > 0 && start+limit < end {
		end = start + limit
		response.NextToken = strconv.Itoa(end)
	}
	for i := start; i < end; i++ {
		response.Entries = append(response.Entries, &spec.ListSnapshotsResponse_Entry{Snapshot: csiSnapshot(&found[i])})
	}
	return response, nil
}

// snapshotPoll is how often a snapshot being made is asked about. It takes
// minutes to hours, and requests are scarce: some 20 seconds.
func (s *Controller) snapshotPoll() time.Duration { return 7 * s.cloud.Poll }
