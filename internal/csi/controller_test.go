package csi

import (
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	spec "github.com/container-storage-interface/spec/lib/go/csi"
	manageit "github.com/manageit-org/manageit-cloud-go"
	"github.com/manageit-org/manageit-kubernetes/internal/fakeapi"
	"google.golang.org/grpc/codes"
)

func volumeCount(api *fakeapi.Server) int {
	api.Lock()
	defer api.Unlock()
	return len(api.Volumes)
}

func TestCreateVolume(t *testing.T) {
	t.Run("a lost answer does not make a second volume", func(t *testing.T) {
		api, c := newController(t)
		api.Faults = []*fakeapi.Fault{{Match: "POST /volumes", Lose: true}}
		makeVolume(t, c, "pvc-1")
		if n := volumeCount(api); n != 1 {
			t.Fatalf("%d volumes", n)
		}
	})

	t.Run("answers lost until the caller gives up", func(t *testing.T) {
		api, c := newController(t)
		api.Faults = []*fakeapi.Fault{{Match: "POST /volumes", Lose: true, Times: 2}}
		_, err := c.CreateVolume(deadline(t), createRequest("pvc-1"))
		// Anything else would tell the provisioner that nothing was created.
		wantCode(t, err, codes.Unavailable)
		makeVolume(t, c, "pvc-1")
		if n := volumeCount(api); n != 1 {
			t.Fatalf("%d volumes", n)
		}
	})

	t.Run("a request the API lost track of is looked for, not repeated", func(t *testing.T) {
		api, c := newController(t)
		api.Faults = []*fakeapi.Fault{{Match: "POST /volumes", Forget: true}}
		v := makeVolume(t, c, "pvc-1")
		if n := volumeCount(api); n != 1 {
			t.Fatalf("%d volumes", n)
		}
		api.Faults = []*fakeapi.Fault{{Match: "POST /snapshots", Forget: true}}
		if _, err := c.CreateSnapshot(deadline(t), &spec.CreateSnapshotRequest{Name: "snap-1", SourceVolumeId: v.VolumeId}); err != nil {
			t.Fatal(err)
		}
		api.Lock()
		defer api.Unlock()
		if len(api.Snapshots) != 1 {
			t.Fatalf("%d snapshots", len(api.Snapshots))
		}
	})

	t.Run("a failing platform", func(t *testing.T) {
		api, c := newController(t)
		api.Faults = []*fakeapi.Fault{{Match: "POST /volumes", Status: 500}}
		_, err := c.CreateVolume(deadline(t), createRequest("pvc-1"))
		wantCode(t, err, codes.Unavailable)
	})

	t.Run("a key that replays a deleted volume", func(t *testing.T) {
		api, c := newController(t)
		first := makeVolume(t, c, "pvc-1")
		if _, err := c.DeleteVolume(deadline(t), &spec.DeleteVolumeRequest{VolumeId: first.VolumeId}); err != nil {
			t.Fatal(err)
		}
		second := makeVolume(t, c, "pvc-1")
		if second.VolumeId == first.VolumeId || api.Volume(second.VolumeId) == nil {
			t.Fatalf("got the deleted volume %s again", second.VolumeId)
		}
	})

	t.Run("duplicate calls at once", func(t *testing.T) {
		api, c := newController(t)
		var wg sync.WaitGroup
		for range 5 {
			wg.Go(func() {
				_, err := c.CreateVolume(deadline(t), createRequest("pvc-1"))
				if err != nil {
					wantCode(t, err, codes.Aborted)
				}
			})
		}
		wg.Wait()
		if n := volumeCount(api); n != 1 {
			t.Fatalf("%d volumes", n)
		}
	})

	t.Run("a volume that fails to be created is replaced a few times only", func(t *testing.T) {
		api, c := newController(t)
		api.FailCreate = 100
		for range 8 {
			_, err := c.CreateVolume(deadline(t), createRequest("pvc-1"))
			wantCode(t, err, codes.Aborted)
		}
		if n := api.Count("DELETE", "/volumes/"); n != maxRecreates {
			t.Fatalf("replaced %d times", n)
		}
	})

	t.Run("capacity is rounded up to whole GB", func(t *testing.T) {
		_, c := newController(t)
		req := createRequest("pvc-1")
		req.CapacityRange = &spec.CapacityRange{RequiredBytes: giB + 1}
		resp, err := c.CreateVolume(deadline(t), req)
		if err != nil || resp.Volume.CapacityBytes != 2*giB {
			t.Fatal(resp, err)
		}
		req = createRequest("pvc-2")
		req.CapacityRange = &spec.CapacityRange{RequiredBytes: giB + 1, LimitBytes: giB + 2}
		_, err = c.CreateVolume(deadline(t), req)
		wantCode(t, err, codes.OutOfRange)
	})

	t.Run("a restored volume may not be formatted", func(t *testing.T) {
		_, c := newController(t)
		source := makeVolume(t, c, "pvc-1")
		if source.VolumeContext[contextMay] != "true" {
			t.Fatal("a new volume must be formattable")
		}
		snapshot, err := c.CreateSnapshot(deadline(t), &spec.CreateSnapshotRequest{Name: "snap-1", SourceVolumeId: source.VolumeId})
		if err != nil || !snapshot.Snapshot.ReadyToUse {
			t.Fatal(snapshot, err)
		}
		req := createRequest("pvc-2")
		req.VolumeContentSource = &spec.VolumeContentSource{Type: &spec.VolumeContentSource_Snapshot{
			Snapshot: &spec.VolumeContentSource_SnapshotSource{SnapshotId: snapshot.Snapshot.SnapshotId},
		}}
		restored, err := c.CreateVolume(deadline(t), req)
		if err != nil {
			t.Fatal(err)
		}
		if restored.Volume.VolumeContext[contextMay] != "" {
			t.Fatal("a restored volume must not be formattable")
		}
	})
}

func TestPublish(t *testing.T) {
	t.Run("again on the same node, and then on another", func(t *testing.T) {
		api, c := newController(t)
		v := makeVolume(t, c, "pvc-1")
		for range 2 {
			resp, err := publish(deadline(t), c, v.VolumeId, nodeA)
			if err != nil || len(resp.PublishContext[keySerial]) != serialLength {
				t.Fatal(resp, err)
			}
		}
		if n := api.Count("POST", "/attach"); n != 1 {
			t.Fatalf("attached %d times", n)
		}
		_, err := publish(deadline(t), c, v.VolumeId, nodeB)
		wantCode(t, err, codes.FailedPrecondition)
	})

	t.Run("a lost answer", func(t *testing.T) {
		api, c := newController(t)
		v := makeVolume(t, c, "pvc-1")
		api.Faults = []*fakeapi.Fault{{Match: "POST /attach", Lose: true}}
		_, err := publish(deadline(t), c, v.VolumeId, nodeA)
		wantCode(t, err, codes.Unavailable)
		if _, err := publish(deadline(t), c, v.VolumeId, nodeA); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("an attach that fails quietly can be tried again", func(t *testing.T) {
		api, c := newController(t)
		v := makeVolume(t, c, "pvc-1")
		api.FailAttach = 1
		_, err := publish(deadline(t), c, v.VolumeId, nodeA)
		wantCode(t, err, codes.Unavailable)
		if got := api.Volume(v.VolumeId); got.Status != manageit.VolumeAvailable || got.Server != nil {
			t.Fatal(got.Status, got.Server)
		}
		if _, err := publish(deadline(t), c, v.VolumeId, nodeA); err != nil {
			t.Fatal(err)
		}
	})

	// The API no longer leaves this behind, but records made before may have it.
	t.Run("an available volume with a server on record is deleted", func(t *testing.T) {
		api, c := newController(t)
		v := makeVolume(t, c, "pvc-1")
		api.Lock()
		api.Volumes[0].Server = &manageit.Ref{ID: "srvA", Name: "node-a"}
		api.Unlock()
		if _, err := c.DeleteVolume(deadline(t), &spec.DeleteVolumeRequest{VolumeId: v.VolumeId}); err != nil {
			t.Fatal(err)
		}
		if api.Volume(v.VolumeId) != nil {
			t.Fatal("not deleted")
		}
	})

	t.Run("an unknown node", func(t *testing.T) {
		_, c := newController(t)
		v := makeVolume(t, c, "pvc-1")
		_, err := publish(deadline(t), c, v.VolumeId, "cccccccc-0000-0000-0000-000000000003")
		wantCode(t, err, codes.NotFound)
	})
}

func attached(t *testing.T) (*fakeapi.Server, *Controller, string) {
	t.Helper()
	api, c := newController(t)
	v := makeVolume(t, c, "pvc-1")
	if _, err := publish(deadline(t), c, v.VolumeId, nodeA); err != nil {
		t.Fatal(err)
	}
	return api, c, v.VolumeId
}

func TestUnpublish(t *testing.T) {
	t.Run("from another node leaves the disk alone", func(t *testing.T) {
		api, c, id := attached(t)
		if err := unpublish(deadline(t), c, id, nodeB); err != nil {
			t.Fatal(err)
		}
		if n := api.Count("POST", "/detach"); n != 0 {
			t.Fatal("detached a disk of another node")
		}
	})

	t.Run("from a node that no server matches", func(t *testing.T) {
		api, c, id := attached(t)
		err := unpublish(deadline(t), c, id, "cccccccc-0000-0000-0000-000000000003")
		wantCode(t, err, codes.NotFound)
		if n := api.Count("POST", "/detach"); n != 0 {
			t.Fatal("detached without knowing the node")
		}
		if err := unpublish(deadline(t), c, id, nodeA); err != nil {
			t.Fatal(err)
		}
		// Detached: any node name will do now.
		if err := unpublish(deadline(t), c, id, "cccccccc-0000-0000-0000-000000000003"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("twice", func(t *testing.T) {
		api, c, id := attached(t)
		for range 2 {
			if err := unpublish(deadline(t), c, id, nodeA); err != nil {
				t.Fatal(err)
			}
		}
		if v := api.Volume(id); v.Status != manageit.VolumeAvailable {
			t.Fatal(v.Status)
		}
		if n := api.Count("POST", "/detach"); n != 1 {
			t.Fatalf("detached %d times", n)
		}
	})

	t.Run("a failed detach is reported, and works when tried again", func(t *testing.T) {
		api, c, id := attached(t)
		api.FailDetach = 1
		wantCode(t, unpublish(deadline(t), c, id, nodeA), codes.Aborted)
		if err := unpublish(deadline(t), c, id, nodeA); err != nil {
			t.Fatal(err)
		}
		if v := api.Volume(id); v.Status != manageit.VolumeAvailable {
			t.Fatal(v.Status)
		}
	})

	t.Run("a detach already under way is waited for", func(t *testing.T) {
		api, c, id := attached(t)
		api.Lock()
		api.SettleAfter = 4
		api.Unlock()
		if _, err := c.cloud.API.Volumes.Detach(deadline(t), fakeapi.Project, id); err != nil {
			t.Fatal(err)
		}
		if v := api.Volume(id); v.Status != manageit.VolumeDetaching || v.Server == nil {
			t.Fatal(v.Status, v.Server)
		}
		if err := unpublish(deadline(t), c, id, nodeA); err != nil {
			t.Fatal(err)
		}
		if v := api.Volume(id); v.Status != manageit.VolumeAvailable || v.Server != nil {
			t.Fatal(v.Status, v.Server)
		}
		if n := api.Count("POST", "/detach"); n != 1 {
			t.Fatalf("asked %d times", n)
		}
	})

	t.Run("a failed volume still on the node is detached first", func(t *testing.T) {
		api, c, id := attached(t)
		api.Lock()
		api.Volumes[0].Status = manageit.VolumeError
		api.Unlock()
		if err := unpublish(deadline(t), c, id, nodeA); err != nil {
			t.Fatal(err)
		}
		if v := api.Volume(id); v.Server != nil || api.Count("POST", "/detach") != 1 {
			t.Fatal("reported detached while on", v.Server)
		}
	})

	t.Run("a volume in use on no named server is never reported as detached", func(t *testing.T) {
		api, c, id := attached(t)
		api.Lock()
		api.Volumes[0].Server = nil
		api.Unlock()
		wantCode(t, unpublish(deadline(t), c, id, nodeA), codes.Aborted)
		_, err := publish(deadline(t), c, id, nodeA)
		wantCode(t, err, codes.Aborted)
		_, err = c.DeleteVolume(deadline(t), &spec.DeleteVolumeRequest{VolumeId: id})
		wantCode(t, err, codes.FailedPrecondition)
	})

	t.Run("a refused detach is not repeated", func(t *testing.T) {
		api, c, id := attached(t)
		api.Faults = []*fakeapi.Fault{{Match: "POST /detach", Status: 409, Times: 1000}}
		wantCode(t, unpublish(deadline(t), c, id, nodeA), codes.Aborted)
		if n := api.Count("POST", "/detach"); n != 1 {
			t.Fatalf("asked %d times", n)
		}
	})

	t.Run("the node's system UUID changed while attached", func(t *testing.T) {
		api, c, id := attached(t)
		api.Lock()
		api.Servers[0].SystemUUID = "dddddddd-0000-0000-0000-000000000004"
		api.Unlock()
		c.cloud = newCloud(t, api)
		wantCode(t, unpublish(deadline(t), c, id, nodeA), codes.NotFound)
		if n := api.Count("POST", "/detach"); n != 0 {
			t.Fatal("detached without knowing the node")
		}
	})

	t.Run("while the attach is still running", func(t *testing.T) {
		api, c := newController(t)
		v := makeVolume(t, c, "pvc-1")
		// Settles only after several more reads, however long they take.
		api.Lock()
		api.SettleAfter = 6
		api.Unlock()
		if _, err := c.cloud.API.Volumes.Attach(deadline(t), fakeapi.Project, v.VolumeId, "srvA"); err != nil {
			t.Fatal(err)
		}
		early, inUse := false, false
		api.VolumeChanged = func(got manageit.Volume) {
			if got.Status == manageit.VolumeInUse {
				inUse = true
				early = slices.ContainsFunc(api.Log, func(line string) bool { return strings.HasSuffix(line, "/detach") })
			}
		}
		if err := unpublish(deadline(t), c, v.VolumeId, nodeA); err != nil {
			t.Fatal(err)
		}
		if !inUse || early {
			t.Fatal("detached in the middle of the attach")
		}
		if got := api.Volume(v.VolumeId); got.Status != manageit.VolumeAvailable || got.Server != nil {
			t.Fatal(got.Status, got.Server)
		}
	})

	t.Run("deleting an attached volume is refused", func(t *testing.T) {
		_, c, id := attached(t)
		_, err := c.DeleteVolume(deadline(t), &spec.DeleteVolumeRequest{VolumeId: id})
		wantCode(t, err, codes.FailedPrecondition)
	})
}

func TestExpand(t *testing.T) {
	_, c, id := attached(t)
	req := &spec.ControllerExpandVolumeRequest{VolumeId: id, CapacityRange: &spec.CapacityRange{RequiredBytes: 3 * giB}}
	for range 2 {
		resp, err := c.ControllerExpandVolume(deadline(t), req)
		if err != nil || resp.CapacityBytes != 3*giB || !resp.NodeExpansionRequired {
			t.Fatal(resp, err)
		}
	}
}

// Draining a node detaches many volumes at once; they must not each poll.
func TestWaitsShareRequests(t *testing.T) {
	api, c := newController(t)
	c.cloud.Poll = 20 * time.Millisecond
	var ids []string
	for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"} {
		v := makeVolume(t, c, name)
		if _, err := publish(deadline(t), c, v.VolumeId, nodeA); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, v.VolumeId)
	}
	before := api.Count("GET", "/volumes")
	api.Lock()
	api.SettleAfter = 8
	api.Unlock()
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Go(func() {
			if err := unpublish(deadline(t), c, id, nodeA); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if n := api.Count("GET", "/volumes") - before; n > 40 {
		t.Fatalf("%d list requests to detach %d volumes", n, len(ids))
	}
}

func TestNoCredit(t *testing.T) {
	api, c := newController(t)
	api.Faults = []*fakeapi.Fault{{Match: "POST /volumes", Status: 402}}
	_, err := c.CreateVolume(deadline(t), createRequest("pvc-1"))
	// A final answer: nothing was created.
	wantCode(t, err, codes.FailedPrecondition)
	if n := api.Count("POST", "/volumes"); n != 1 || volumeCount(api) != 0 {
		t.Fatal(n, volumeCount(api))
	}
}

func TestSnapshotsArePolledSlowly(t *testing.T) {
	api, c := newController(t)
	c.cloud.Poll = 3 * time.Second
	if got := c.snapshotPoll(); got < 15*time.Second || got > 30*time.Second {
		t.Fatal(got)
	}

	// And the wait goes by it.
	c.cloud.Poll = time.Millisecond
	v := makeVolume(t, c, "pvc-1")
	c.cloud.Poll = 20 * time.Millisecond
	api.Lock()
	api.SettleAfter = 4
	api.Unlock()
	start := time.Now()
	if _, err := c.CreateSnapshot(deadline(t), &spec.CreateSnapshotRequest{Name: "snap-1", SourceVolumeId: v.VolumeId}); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < 3*c.snapshotPoll() {
		t.Fatal("polled faster than asked:", took)
	}
}
