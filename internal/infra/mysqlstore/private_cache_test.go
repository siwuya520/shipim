package mysqlstore

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
)

func TestPrivateInitConcurrentAndTenantIsolated(t *testing.T) {
	c := newPrivateConvCache(4, time.Minute)
	var calls atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() {
			<-start
			a, b := uint64(3), uint64(7)
			if i%2 == 1 {
				a, b = b, a
			}
			tenant := "game"
			if i >= 32 {
				tenant = "other"
			}
			key := domain.NewConvKey(tenant, domain.PrivateConvID(a, b))
			if err := c.ensure(t.Context(), key, func() error { calls.Add(1); time.Sleep(time.Millisecond); return nil }); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	if calls.Load() != 2 || len(c.pending) != 0 || len(c.ready) != 2 {
		t.Fatalf("calls=%d pending=%d ready=%d", calls.Load(), len(c.pending), len(c.ready))
	}
}

func TestPrivateInitFailureExpiryAndEviction(t *testing.T) {
	c := newPrivateConvCache(2, time.Minute)
	a, b, d := domain.NewConvKey("game", "p:1:2"), domain.NewConvKey("game", "p:2:3"), domain.NewConvKey("game", "p:3:4")
	failed := errors.New("db failure")
	if err := c.ensure(t.Context(), a, func() error { return failed }); !errors.Is(err, failed) || len(c.ready) > 0 {
		t.Fatal("cached error")
	}
	calls := 0
	insert := func() error { calls++; return nil }
	for _, key := range []domain.ConvKey{a, a, b, d, a} {
		if err := c.ensure(t.Context(), key, insert); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 4 || len(c.ready) != 2 {
		t.Fatalf("calls=%d len=%d", calls, len(c.ready))
	}
	c.ready[a] = time.Now().Add(-time.Minute)
	if err := c.ensure(t.Context(), a, insert); err != nil || calls != 5 || len(c.ready) != 2 {
		t.Fatal("expired entry did not refresh")
	}
}

func TestPrivateWaiterCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	c := newPrivateConvCache(2, time.Minute)
	key := domain.NewConvKey("game", "p:1:2")
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- c.ensure(ctx, key, func() error {
			close(started)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	<-started
	waiter, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	err := c.ensure(waiter, key, func() error { t.Error("duplicate write"); return nil })
	close(release)
	if !errors.Is(err, context.DeadlineExceeded) || <-done != nil || len(c.ready) != 1 {
		t.Fatal("waiter cancellation affected owner")
	}
}
