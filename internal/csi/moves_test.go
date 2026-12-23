package csi

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMovesAreLimited(t *testing.T) {
	s := NewController(nil)
	var running, most atomic.Int32
	var wg sync.WaitGroup
	for range 4 * maxMoves {
		wg.Go(func() {
			err := s.move(t.Context(), func() error {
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
	err := s.move(ctx, func() error { t.Error("called without a turn"); return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v", err)
	}
}
