// MergerPool 合批器测试：验证分片按 key 串行保序、定时器驱动的批量合批以及 Stop 排空。
// 纯内存实现，无外部存储或网络依赖。
package actor

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestMergerPoolSerialOrderAndBatching 验证同一 key 的提交严格保序，且批量合批显著减少下游调用次数。
func TestMergerPoolSerialOrderAndBatching(t *testing.T) {
	var mu sync.Mutex
	received := make(map[string][]int)
	batchCalls := 0

	pool := NewMergerPool[int](8, 256, 20, 25*time.Millisecond, func(_ context.Context, key string, batch []int) {
		mu.Lock()
		defer mu.Unlock()
		batchCalls++
		received[key] = append(received[key], batch...)
	})

	for i := 1; i <= 55; i++ {
		pool.Submit("group:1", i)
		pool.Submit("group:2", i*10)
	}
	pool.Stop()

	mu.Lock()
	defer mu.Unlock()
	if len(received["group:1"]) != 55 || len(received["group:2"]) != 55 {
		t.Fatalf("unexpected counts: g1=%d g2=%d", len(received["group:1"]), len(received["group:2"]))
	}
	for i := 0; i < 55; i++ {
		if received["group:1"][i] != i+1 {
			t.Fatalf("group:1 out of order at %d: got %d", i, received["group:1"][i])
		}
		if received["group:2"][i] != (i+1)*10 {
			t.Fatalf("group:2 out of order at %d: got %d", i, received["group:2"][i])
		}
	}
	if batchCalls >= 55 {
		t.Fatalf("expected batching to reduce calls significantly, got %d", batchCalls)
	}
}
