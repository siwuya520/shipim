package disconnect

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestDisconnectBurst(t *testing.T) {
	const n = 10000
	var mu sync.Mutex
	seen := make([]bool, n)
	var active, peak int
	release := make(chan struct{})
	ready := make(chan struct{})
	q := New("burst", 4, func(_ context.Context, batch []Event) error {
		mu.Lock()
		if len(batch) == 0 || len(batch) > MaxBatch {
			t.Errorf("invalid batch size %d", len(batch))
		}
		for _, e := range batch {
			if seen[e.AtMs] {
				t.Errorf("duplicate event %d", e.AtMs)
			}
			seen[e.AtMs] = true
		}
		active++
		if active > peak {
			peak = active
			if peak == 4 {
				close(ready)
			}
		}
		mu.Unlock()
		<-release
		mu.Lock()
		active--
		mu.Unlock()
		return nil
	})
	for i := range n {
		q.Push(Event{AtMs: int64(i)})
	}
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Error("workers did not start")
	}
	close(release)
	q.Stop()
	mu.Lock()
	defer mu.Unlock()
	st := q.Stats()
	if st.Completed != n || st.Dropped+st.Failed != 0 || peak != 4 || st.Batches < 20 || st.Batches > 30 {
		t.Fatalf("peak=%d stats=%+v", peak, st)
	}
	t.Logf("peak=%d stats=%+v", peak, st)
}

func TestDisconnectQueueOverflowAndStop(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	q := newQueue("overflow", 1, 1, func(context.Context, []Event) error {
		once.Do(func() { close(started) })
		<-release
		return nil
	})
	q.Push(Event{})
	select {
	case <-started: // A single event must flush without waiting for Stop.
	case <-time.After(time.Second):
		close(release)
		q.Stop()
		t.Fatal("partial batch did not flush")
	}
	for range 2000 {
		q.Push(Event{})
	}
	close(release)
	q.Stop()
	q.Push(Event{})
	q.Stop()
	s := q.Stats()
	if s.Dropped <= 1 || s.Dropped+s.Completed != 2002 || s.Pending != 0 {
		t.Fatal(s)
	}
}
