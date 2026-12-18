package kafkabus

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestParallelSameKeyOrderAndIndependentRetry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	records := []*kgo.Record{kafkaTestRecord(0, 0, "a"), kafkaTestRecord(0, 1, "b"), kafkaTestRecord(0, 2, "a")}
	entered, other := make(chan struct{}), make(chan struct{})
	attempts := 0
	last, err := processPartitionRecords(ctx, records, time.Millisecond, time.Millisecond, make(chan struct{}, 2),
		func(ctx context.Context, key string, msgs []domain.Message) error {
			if key == "b" {
				select {
				case <-entered:
				case <-ctx.Done():
					return ctx.Err()
				}
				close(other)
				return nil
			}
			attempts++
			if len(msgs) != 2 || msgs[0].ServerMsgID != 1 || msgs[1].ServerMsgID != 3 {
				t.Errorf("wrong order or retry copy: %v", msgs)
				return domain.ErrStaleWriterEpoch
			}
			if attempts == 1 {
				close(entered)
				select {
				case <-other:
				case <-ctx.Done():
					return ctx.Err()
				}
				msgs[0].ServerMsgID = 100
				return errors.New("temporary")
			}
			return nil
		})
	if err != nil || last != records[2] || attempts != 2 {
		t.Fatalf("last=%v err=%v attempts=%d", last, err, attempts)
	}
}

func TestParallelFencingStopsAtFirstHole(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	records := []*kgo.Record{kafkaTestRecord(0, 10, "a"), kafkaTestRecord(0, 11, "b"), kafkaTestRecord(0, 12, "a"), kafkaTestRecord(0, 13, "c")}
	first, waiting := make(chan struct{}), make(chan struct{})
	var exited atomic.Bool
	slots := make(chan struct{}, 3)
	last, err := processPartitionRecords(ctx, records, time.Millisecond, time.Millisecond, slots,
		func(ctx context.Context, key string, _ []domain.Message) error {
			switch key {
			case "a":
				close(first)
				return nil
			case "b":
				select {
				case <-first:
				case <-ctx.Done():
					return ctx.Err()
				}
				select {
				case <-waiting:
				case <-ctx.Done():
					return ctx.Err()
				}
				return domain.ErrStaleWriterEpoch
			default:
				close(waiting)
				<-ctx.Done()
				exited.Store(true)
				return ctx.Err()
			}
		})
	if !errors.Is(err, domain.ErrStaleWriterEpoch) || last != records[0] || !exited.Load() || len(slots) != 0 {
		t.Fatalf("last=%v err=%v exited=%v slots=%d", last, err, exited.Load(), len(slots))
	}
}

func TestParallelLimitAcrossPartitions(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	slots := make(chan struct{}, 2)
	entered := make(chan struct{}, 6)
	release := make(chan struct{})
	var active, peak atomic.Int32
	var wg sync.WaitGroup
	for p := range int32(3) {
		wg.Go(func() {
			records := []*kgo.Record{kafkaTestRecord(p, 10, "a"), kafkaTestRecord(p, 11, "b")}
			last, err := processPartitionRecords(ctx, records, time.Millisecond, time.Millisecond, slots, func(ctx context.Context, _ string, _ []domain.Message) error {
				count := active.Add(1)
				defer active.Add(-1)
				for old := peak.Load(); old < count && !peak.CompareAndSwap(old, count); old = peak.Load() {
				}
				entered <- struct{}{}
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			if last != records[1] || err != nil {
				t.Errorf("part=%d err=%v", p, err)
			}
		})
	}
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(release)
	wg.Wait()
	if peak.Load() != 2 || len(slots) != 0 || len(entered) != 4 {
		t.Fatalf("peak=%d held=%d rest=%d", peak.Load(), len(slots), len(entered))
	}
}

func TestParallelRevocationDiscardsLateCompletion(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	entered := make(chan struct{}, 2)
	client := &cycleTestClient{paused: make(map[int32]bool)}
	c := newTestCycle(ctx, client, func(ctx context.Context, _ int32, _ string, _ []domain.Message) error {
		entered <- struct{}{}
		<-ctx.Done()
		return nil
	})
	c.slots = make(chan struct{}, 2)
	c.startPartitionBatch(Config{}, kgo.FetchTopicPartition{Topic: "test", FetchPartition: kgo.FetchPartition{Partition: 0, Records: []*kgo.Record{kafkaTestRecord(0, 0, "a"), kafkaTestRecord(0, 1, "b")}}})
	for range 2 {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if progress := c.removePartitions([]int32{0}); len(progress) != 0 {
		t.Fatalf("revoked progress %v", progress)
	}
	c.wg.Wait()
	c.commitProgress("test")
	if len(client.committed) != 0 || len(c.slots) != 0 {
		t.Fatal("late progress or leaked slot")
	}
}
