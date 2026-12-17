// Kafka 消费周期测试：用假 client 验证遇到围栏记录时停在处理前缀、不跨失败记录提交 offset，
// 以及一个分区重试时另一健康分区照常提交。纯内存假实现，无真实 Kafka。
package kafkabus

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Retains paused partitions' buffered records so polling past a failed record
// exercises the same scheduling boundary as the real client.
type cycleTestClient struct {
	batches   [][]kgo.FetchPartition
	paused    map[int32]bool
	committed []*kgo.Record
	onCommit  func()
}

func (c *cycleTestClient) PollRecords(ctx context.Context, _ int) kgo.Fetches {
	for len(c.batches) > 0 {
		parts := c.batches[0]
		var ready, paused []kgo.FetchPartition
		for _, part := range parts {
			if c.paused[part.Partition] {
				paused = append(paused, part)
			} else {
				ready = append(ready, part)
			}
		}
		c.batches[0] = paused
		if len(paused) == 0 {
			c.batches = c.batches[1:]
		}
		if len(ready) > 0 {
			return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: "test", Partitions: ready}}}}
		}
		break
	}
	<-ctx.Done()
	return nil
}

func (c *cycleTestClient) CommitRecords(ctx context.Context, rs ...*kgo.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.committed = append(c.committed, rs...)
	if c.onCommit != nil {
		c.onCommit()
	}
	return nil
}

func (c *cycleTestClient) PauseFetchPartitions(parts map[string][]int32) map[string][]int32 {
	for _, part := range parts["test"] {
		c.paused[part] = true
	}
	return parts
}

func (c *cycleTestClient) ResumeFetchPartitions(parts map[string][]int32) {
	for _, part := range parts["test"] {
		delete(c.paused, part)
	}
}

func (*cycleTestClient) AllowRebalance()         {}
func (*cycleTestClient) CloseAllowingRebalance() {}

func kafkaTestRecord(part int32, offset int64, key string) *kgo.Record {
	value, _ := json.Marshal(domain.Message{ServerMsgID: offset + 1})
	return &kgo.Record{Topic: "test", Partition: part, Offset: offset, Key: []byte(key), Value: value}
}

func newTestCycle(ctx context.Context, client *cycleTestClient, handler func(context.Context, int32, string, []domain.Message) error) *consumerCycle {
	cycleCtx, cancel := context.WithCancel(ctx)
	cycle := &consumerCycle{
		client: client, ctx: cycleCtx, cancel: cancel, handler: handler,
		parts: make(map[int32]*partitionState),
	}
	for _, part := range []int32{0, 1} {
		pCtx, pCancel := context.WithCancel(cycleCtx)
		cycle.parts[part] = &partitionState{ctx: pCtx, cancel: pCancel}
	}
	return cycle
}

// TestConsumerCycleStopsBeforePollingPastFencedRecord 验证遇到围栏错误记录后立即停止，只提交成功前缀且不跨失败 offset。
func TestConsumerCycleStopsBeforePollingPastFencedRecord(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	client := &cycleTestClient{
		paused: make(map[int32]bool),
		batches: [][]kgo.FetchPartition{
			{{Partition: 0, Records: []*kgo.Record{kafkaTestRecord(0, 10, "one"), kafkaTestRecord(0, 11, "two")}}},
			{{Partition: 0, Records: []*kgo.Record{kafkaTestRecord(0, 12, "three")}}},
		},
	}
	var processed []string
	cycle := newTestCycle(ctx, client, func(_ context.Context, _ int32, key string, _ []domain.Message) error {
		processed = append(processed, key)
		if key == "two" {
			return domain.ErrStaleWriterEpoch
		}
		return nil
	})
	cycle.run(Config{Topic: "test", MaxWait: time.Millisecond, MaxBatch: 10})
	if ctx.Err() != nil || len(processed) != 2 || len(client.batches) != 1 {
		t.Fatalf("consumption did not stop at the fenced record: processed %v, remaining batches %d", processed, len(client.batches))
	}
	for _, rec := range client.committed {
		if rec.Offset >= 11 {
			t.Fatalf("committed offset %d across a failed record", rec.Offset)
		}
	}
	progress := cycle.removePartitions([]int32{0})
	if len(progress) != 1 || progress[0].Offset != 10 {
		t.Fatalf("revocation may only commit the successful prefix, got %v", progress)
	}
}

// TestConsumerCycleRetriesOnePartitionWhileAnotherCommits 验证失败分区原地重试期间，健康分区的正常记录仍被提交。
func TestConsumerCycleRetriesOnePartitionWhileAnotherCommits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	client := &cycleTestClient{
		paused:   make(map[int32]bool),
		onCommit: cancel,
		batches: [][]kgo.FetchPartition{{
			{Partition: 0, Records: []*kgo.Record{kafkaTestRecord(0, 1, "slow")}},
			{Partition: 1, Records: []*kgo.Record{kafkaTestRecord(1, 7, "healthy")}},
		}},
	}
	cycle := newTestCycle(ctx, client, func(_ context.Context, part int32, _ string, _ []domain.Message) error {
		if part == 0 {
			return errors.New("database unavailable")
		}
		return nil
	})
	cycle.run(Config{Topic: "test", MaxWait: time.Millisecond, MaxBatch: 10, RetryInitial: time.Millisecond})
	if len(client.committed) != 1 || client.committed[0].Partition != 1 || client.committed[0].Offset != 7 {
		t.Fatalf("healthy partition should commit while another retries, got %v", client.committed)
	}
}
