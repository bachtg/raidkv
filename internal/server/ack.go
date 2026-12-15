package server

import (
	"context"
	"sync"
)

// ackTracker knows how far the backup has the primary's wal, and lets a
// write in sync mode wait until the backup has it.
//
// The backup asks ReadWAL(from) only after it has applied and fsynced
// everything before from, so each ReadWAL call acks seq from-1.
type ackTracker struct {
	mu    sync.Mutex
	cond  *sync.Cond
	acked int64 // highest seq the backup has durably
}

func newAckTracker() *ackTracker {
	a := &ackTracker{}
	a.cond = sync.NewCond(&a.mu)
	return a
}

// observe records that the backup has every seq up to and including seq.
// Called on every ReadWAL.
func (a *ackTracker) observe(seq int64) {
	a.mu.Lock()
	if seq > a.acked {
		a.acked = seq
		a.cond.Broadcast()
	}
	a.mu.Unlock()
}

// wait blocks until the backup has seq, or ctx is done.
func (a *ackTracker) wait(ctx context.Context, seq int64) error {
	stop := context.AfterFunc(ctx, func() {
		a.mu.Lock()
		a.cond.Broadcast()
		a.mu.Unlock()
	})
	defer stop()

	a.mu.Lock()
	defer a.mu.Unlock()

	for a.acked < seq {
		if err := ctx.Err(); err != nil {
			return err
		}
		a.cond.Wait()
	}
	return nil
}
