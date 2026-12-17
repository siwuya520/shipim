// Roomwire 内容寻址路由块测试：验证大群按 2048 上限切块与 LRU 缓存淘汰、Key 摘要校验，
// 以及哈希分桶下单人重连只失效单个桶。纯内存实现，无外部依赖。
package roomwire

import (
	"errors"
	"testing"
)

// TestBuildBlocksAndLRUCache 验证 5000 个目标按 2048 切块，且 LRU 块缓存按最近访问淘汰最久未用块。
func TestBuildBlocksAndLRUCache(t *testing.T) {
	targets := make([]Target, 5000)
	for i := range targets {
		targets[i] = Target{
			UserID: uint64(10000 + i),
			ConnID: uint64(50000 + i),
			MinSeq: int64(i % 10),
		}
	}
	blocks := BuildBlocks("group:alliance-1", 3, targets)
	if len(blocks) != 3 {
		t.Fatalf("expected 3 blocks (2048+2048+904), got %d", len(blocks))
	}
	if len(blocks[0].Targets) != 2048 || len(blocks[1].Targets) != 2048 || len(blocks[2].Targets) != 904 {
		t.Fatalf("unexpected block sizes: %d, %d, %d", len(blocks[0].Targets), len(blocks[1].Targets), len(blocks[2].Targets))
	}

	cache := NewBlockCache(2)
	for _, b := range blocks[:2] {
		if err := cache.Install(b); err != nil {
			t.Fatalf("install: %v", err)
		}
	}
	// Touch block 0 so block 1 becomes LRU
	if _, err := cache.Get(blocks[0].Key); err != nil {
		t.Fatalf("get block 0: %v", err)
	}
	// Installing block 2 evicts block 1
	if err := cache.Install(blocks[2]); err != nil {
		t.Fatalf("install block 2: %v", err)
	}
	if _, err := cache.Get(blocks[1].Key); !errors.Is(err, ErrBlockMissing) {
		t.Fatalf("expected block 1 evicted, got %v", err)
	}
	if _, err := cache.Get(blocks[0].Key); err != nil {
		t.Fatalf("expected block 0 retained, got %v", err)
	}
}

// TestBlockDigestValidation 验证安装块时 Key 与内容摘要不符会返回 ErrKeyMismatch。
func TestBlockDigestValidation(t *testing.T) {
	b := Block{
		Key:     Key{1, 2, 3},
		ConvID:  "g1",
		Targets: []Target{{UserID: 1, ConnID: 2}},
	}
	cache := NewBlockCache(8)
	if err := cache.Install(b); !errors.Is(err, ErrKeyMismatch) {
		t.Fatalf("expected ErrKeyMismatch, got %v", err)
	}
}

// TestHashBucketBlocksIsolateSingleReconnect 验证单人切 WiFi 换 ConnID 只使 1 个哈希桶指纹失效，其余桶继续命中缓存。
func TestHashBucketBlocksIsolateSingleReconnect(t *testing.T) {
	targets := make([]Target, 4000)
	for i := range targets {
		targets[i] = Target{UserID: uint64(10000 + i), ConnID: uint64(50000 + i)}
	}
	before := BuildHashBucketBlocks("g:corp-all", targets)
	if len(before) < 4 {
		t.Fatalf("expected >=4 hash buckets for 4000 members, got %d", len(before))
	}

	// 模拟 1 名员工切 WiFi 重连换了 ConnID
	targets[10].ConnID = 99999999
	after := BuildHashBucketBlocks("g:corp-all", targets)
	if len(after) != len(before) {
		t.Fatalf("bucket count changed: %d vs %d", len(before), len(after))
	}

	changed := 0
	for i := range before {
		if before[i].Key != after[i].Key {
			changed++
		}
	}
	// 核心断言：单人切网重连仅使 1 个桶指纹失效，其余桶 100% 继续命中缓存！
	if changed != 1 {
		t.Fatalf("expected exactly 1 bucket invalidated on single reconnect, got %d/%d", changed, len(before))
	}
}
