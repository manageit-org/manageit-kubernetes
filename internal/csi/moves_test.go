package csi

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	spec "github.com/container-storage-interface/spec/lib/go/csi"
	manageit "github.com/manageit-org/manageit-cloud-go"
	"google.golang.org/grpc/codes"
)

func TestMovesAreLimited(t *testing.T) {
	s := NewController(nil)
	var running, most atomic.Int32
	var wg sync.WaitGroup
	for range 4 * maxMoves {
		wg.Go(func() {
			err := s.move(t.Context(), func(bool) error {
				n := running.Add(1)
				defer running.Add(-1)
				for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
				}
				time.Sleep(5 * time.Millisecond)
				return nil
			})
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if got := most.Load(); got != maxMoves {
		t.Errorf("%d calls ran at once, want %d", got, maxMoves)
	}
}

func TestMoveGivesUpItsPlaceInTheQueue(t *testing.T) {
	s := NewController(nil)
	for range maxMoves {
		s.moves <- struct{}{}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancel()
	err := s.move(ctx, func(bool) error { t.Error("called without a turn"); return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v", err)
	}
}

// takeAllTurns makes every attach and detach wait until release is called.
func takeAllTurns(c *Controller) (release func()) {
	for range maxMoves {
		c.moves <- struct{}{}
	}
	return func() {
		for range maxMoves {
			<-c.moves
		}
	}
}

func TestAttachWaitsForItsTurn(t *testing.T) {
	api, c := newController(t)
	v := makeVolume(t, c, "pvc-1")
	release := takeAllTurns(c)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := publish(ctx, c, v.VolumeId, nodeA)
	wantCode(t, err, codes.DeadlineExceeded)
	if n := api.Count("POST", "/attach"); n != 0 {
		t.Fatalf("attached %d times without a turn", n)
	}
	release()
	if _, err := publish(deadline(t), c, v.VolumeId, nodeA); err != nil {
		t.Fatal(err)
	}
}

func TestDetachAfterAWait(t *testing.T) {
	unpublish := func(c *Controller, id string) error {
		_, err := c.ControllerUnpublishVolume(deadline(t), &spec.ControllerUnpublishVolumeRequest{VolumeId: id, NodeId: nodeA})
		return err
	}
	// waiting runs call while no turn is free, and change before one is.
	waiting := func(c *Controller, call func() error, change func()) error {
		release := takeAllTurns(c)
		done := make(chan error, 1)
		go func() { done <- call() }()
		time.Sleep(100 * time.Millisecond)
		change()
		release()
		return <-done
	}

	t.Run("of a volume that is still there", func(t *testing.T) {
		api, c, id := attached(t)
		if err := waiting(c, func() error { return unpublish(c, id) }, func() {}); err != nil {
			t.Fatal(err)
		}
		if got := api.Volume(id); got.Status != manageit.VolumeAvailable {
			t.Fatal(got.Status)
		}
	})

	t.Run("of a volume somebody moved to another server", func(t *testing.T) {
		api, c, id := attached(t)
		err := waiting(c, func() error { return unpublish(c, id) }, func() {
			api.Lock()
			defer api.Unlock()
			api.Volumes[0].Server = &manageit.Ref{ID: "srvB", Name: "node-b"}
		})
		wantCode(t, err, codes.Aborted)
		if n := api.Count("POST", "/detach"); n != 0 {
			t.Fatal("took the volume off another server")
		}
		// The repeated call sees where it is now.
		if err := unpublish(c, id); err != nil || api.Count("POST", "/detach") != 0 {
			t.Fatal(err)
		}
	})

	t.Run("before a delete, of a volume attached meanwhile", func(t *testing.T) {
		api, c := newController(t)
		id := makeVolume(t, c, "pvc-1").VolumeId
		api.Lock()
		api.Volumes[0].Server = &manageit.Ref{ID: "srvA", Name: "node-a"}
		api.Unlock()
		err := waiting(c, func() error {
			_, err := c.DeleteVolume(deadline(t), &spec.DeleteVolumeRequest{VolumeId: id})
			return err
		}, func() {
			api.Lock()
			defer api.Unlock()
			api.Volumes[0].Status = manageit.VolumeInUse
		})
		wantCode(t, err, codes.Aborted)
		if api.Volume(id) == nil || api.Count("POST", "/detach") != 0 {
			t.Fatal("a volume in use was taken")
		}
	})
}

// An accepted attach still waits inside the platform, so the next one is sent
// only when a volume is attached, not when a call was answered.
func TestAttachKeepsItsTurnUntilTheVolumeIsAttached(t *testing.T) {
	api, c := newController(t)
	ids := make([]string, 3*maxMoves)
	for i := range ids {
		ids[i] = makeVolume(t, c, fmt.Sprintf("pvc-%d", i)).VolumeId
	}
	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Go(func() {
			if _, err := publish(deadline(t), c, id, nodeA); err != nil {
				t.Error(err)
			}
		})
	}
	finished := make(chan struct{})
	go func() { wg.Wait(); close(finished) }()
	most := 0
	for running := true; running; {
		select {
		case <-finished:
			running = false
		case <-time.After(time.Millisecond / 4):
		}
		n := 0
		api.Lock()
		for _, v := range api.Volumes {
			if v.Status == manageit.VolumeAttaching {
				n++
			}
		}
		api.Unlock()
		most = max(most, n)
	}
	if most == 0 || most > maxMoves {
		t.Errorf("%d volumes were attaching at once, want 1 to %d", most, maxMoves)
	}
	if len(c.moves) != 0 {
		t.Errorf("%d turns were not given back", len(c.moves))
	}
}
