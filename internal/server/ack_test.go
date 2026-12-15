package server

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// waitAsync runs wait in a goroutine and hands back its result.
func waitAsync(a *ackTracker, ctx context.Context, seq int64) <-chan error {
	done := make(chan error, 1)
	go func() { done <- a.wait(ctx, seq) }()
	return done
}

func mustBlock(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("wait returned %v, want it still blocked", err)
	case <-time.After(50 * time.Millisecond):
	}
}

func mustReturn(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("wait still blocked after 2s")
		return nil
	}
}

// wait returns at once for a seq the backup already has, even if its ctx is
// already done: the write is replicated, so it is not an error.
func TestAckWaitAlreadyAcked(t *testing.T) {
	a := newAckTracker()
	a.observe(10)

	for _, seq := range []int64{0, 5, 10} {
		if err := mustReturn(t, waitAsync(a, context.Background(), seq)); err != nil {
			t.Errorf("wait(%d) after observe(10) = %v, want nil", seq, err)
		}
	}

	done, cancel := context.WithCancel(context.Background())
	cancel()
	if err := mustReturn(t, waitAsync(a, done, 10)); err != nil {
		t.Errorf("wait(10) with a cancelled ctx after observe(10) = %v, want nil", err)
	}
}

// wait blocks until observe reaches its seq, and not before.
func TestAckWaitBlocksUntilObserved(t *testing.T) {
	a := newAckTracker()
	done := waitAsync(a, context.Background(), 5)
	mustBlock(t, done)

	a.observe(4) // close, but not there yet
	mustBlock(t, done)

	a.observe(5)
	if err := mustReturn(t, done); err != nil {
		t.Fatalf("wait(5) after observe(5) = %v, want nil", err)
	}
}

// An older ack (a backup restarting from an earlier seq) never moves acked back.
func TestAckObserveNeverGoesBack(t *testing.T) {
	a := newAckTracker()
	a.observe(10)
	a.observe(3)
	a.observe(0) // a fresh backup asks ReadWAL(from=1)

	if err := mustReturn(t, waitAsync(a, context.Background(), 10)); err != nil {
		t.Fatalf("wait(10) = %v, want nil: acked went back below 10", err)
	}
}

// wait gives up with ctx.Err() when its ctx is cancelled or times out,
// without needing another observe.
func TestAckWaitCtxDone(t *testing.T) {
	a := newAckTracker()
	a.observe(1)

	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		if err := mustReturn(t, waitAsync(a, ctx, 100)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("wait = %v, want DeadlineExceeded", err)
		}
	})

	t.Run("cancel while waiting", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		done := waitAsync(a, ctx, 100)
		mustBlock(t, done)
		cancel()
		if err := mustReturn(t, done); !errors.Is(err, context.Canceled) {
			t.Fatalf("wait = %v, want Canceled", err)
		}
	})

	t.Run("cancelled before wait", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := mustReturn(t, waitAsync(a, ctx, 100)); !errors.Is(err, context.Canceled) {
			t.Fatalf("wait = %v, want Canceled", err)
		}
	})
}

// Many writers waiting on different seqs all wake up once acked passes them,
// and one past acked keeps waiting.
func TestAckManyWaiters(t *testing.T) {
	a := newAckTracker()
	const n = 50

	var wg sync.WaitGroup
	errs := make([]error, n+1)
	for seq := int64(1); seq <= n; seq++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[seq] = a.wait(context.Background(), seq)
		}()
	}

	late, cancelLate := context.WithCancel(context.Background())
	defer cancelLate()
	lateDone := waitAsync(a, late, n+1)

	time.Sleep(20 * time.Millisecond) // let most of them reach cond.Wait
	a.observe(n)

	allDone := make(chan struct{})
	go func() { wg.Wait(); close(allDone) }()
	select {
	case <-allDone:
	case <-time.After(2 * time.Second):
		t.Fatal("some waiters still blocked after observe(n)")
	}
	for seq := 1; seq <= n; seq++ {
		if errs[seq] != nil {
			t.Errorf("wait(%d) = %v, want nil", seq, errs[seq])
		}
	}

	mustBlock(t, lateDone) // n+1 is not acked yet
}
