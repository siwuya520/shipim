// Package actor 提供按 key 分片的串行 Actor 与窗口合批（Change Merger）基础设施。
// 会话分发（internal/conv）用它把同一会话（conv_id）的消息固定路由到单个分片协程，
// 在无锁前提下保序聚合，再按“数量或时间”双阈值合批下发，兼顾低延迟与高吞吐。
package actor

import (
	"context"
	"hash/fnv"
	"sync"
	"time"
)

// BatchHandler 在归属分片 Actor 单协程内串行处理同一 key（如 conv_id）聚合后的批次消息。
type BatchHandler[T any] func(ctx context.Context, key string, batch []T)

// MergerPool 融合了 JuggleIM 的 Sharded Actor 串行思想与 Plato 的 Change Merger 窗口合批机制：
//   - 相同 key（conv_id）通过 FNV-1a 固定路由到同一个分片协程的缓冲 channel，天然无锁保序；
//   - 双条件触发刷批：同一会话攒满 maxBatch 条（如 50 条）或到达 maxWait 窗口（如 15ms）立刻合批下发，
//     在低负载时保持毫秒级低延迟，在万人热群刷屏时自动将吞吐放大一个数量级。
type MergerPool[T any] struct {
	shards   []*shard[T]        // 分片数组：每个元素对应一个后台协程，按 key 哈希取模选中
	maxBatch int                // 数量阈值：单会话达到该条数立即触发刷批
	maxWait  time.Duration      // 时间阈值：超过该窗口立即刷出，保证稀疏消息低延迟
	handler  BatchHandler[T]    // 刷批回调，由分片协程串行调用
	ctx      context.Context    // 生命周期上下文，取消时通知所有分片停机并排空在途消息
	cancel   context.CancelFunc // 触发停机的取消函数，由 Stop 调用
	wg       sync.WaitGroup     // 等待所有分片协程退出的等待组
}

// envelope 是塞进 channel 里的单条数据：带着 key（如 conv_id），分片协程才知道把 item 归到哪个会话的合批切片里。
type envelope[T any] struct {
	key  string // 分片与合批依据（这里就是 conv_id）
	item T      // 实际数据（这里就是 domain.Message）
}

// shard 代表一个分片，对应后台 1 个固定协程，从这个带缓冲的 channel 里串行取数据。
type shard[T any] struct {
	inbox chan envelope[T] // 带缓冲的 channel（容量由 inboxSize 指定，如 2048）
}

// NewMergerPool 创建包含 shardCount 个串行分片 Actor 的窗口聚合池。
func NewMergerPool[T any](shardCount, inboxSize, maxBatch int, maxWait time.Duration, handler BatchHandler[T]) *MergerPool[T] {
	// 非正的边界参数统一回退到默认值，保证零值调用也能稳定工作
	if shardCount <= 0 {
		shardCount = 32
	}
	if inboxSize <= 0 {
		inboxSize = 1024
	}
	if maxBatch <= 0 {
		maxBatch = 100
	}
	if maxWait <= 0 {
		maxWait = 50 * time.Millisecond
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &MergerPool[T]{
		shards:   make([]*shard[T], shardCount),
		maxBatch: maxBatch,
		maxWait:  maxWait,
		handler:  handler,
		ctx:      ctx,
		cancel:   cancel,
	}
	for i := range p.shards {
		p.shards[i] = &shard[T]{inbox: make(chan envelope[T], inboxSize)}
		p.wg.Add(1)
		go p.runShard(p.shards[i])
	}
	return p
}

// Submit 按 key 哈希写入对应分片的缓冲 channel，保证同会话严格串行有序。
// select 同时监听 ctx.Done，避免停机后永久阻塞在已满的 channel 上；写入成功返回 true。
func (p *MergerPool[T]) Submit(key string, item T) bool {
	idx := hashKey(key) % uint32(len(p.shards))
	select {
	case p.shards[idx].inbox <- envelope[T]{key: key, item: item}:
		return true
	case <-p.ctx.Done(): // 停机中：放弃写入，让 Stop 能及时收尾
		return false
	}
}

// TrySubmit 以“尽力而为”方式入队：分片已满时不等待，立即返回 false，由调用方决定丢弃或重投。
// 先查 ctx.Err 再走 select default，确保停机后不再接收新任务且永不阻塞调用方。
func (p *MergerPool[T]) TrySubmit(key string, item T) bool {
	if p.ctx.Err() != nil {
		return false
	}
	idx := hashKey(key) % uint32(len(p.shards))
	select {
	case p.shards[idx].inbox <- envelope[T]{key: key, item: item}:
		return true
	default: // 分片 channel 已满：best-effort 语义下直接放弃本条
		return false
	}
}

// Stop 取消上下文并等待所有分片排空残留批次后优雅退出，不丢在途消息。
func (p *MergerPool[T]) Stop() {
	p.cancel()
	p.wg.Wait()
}

// runShard 是单个分片 Actor 的主事件循环：完全单协程操作 pending map，零锁开销。
func (p *MergerPool[T]) runShard(s *shard[T]) {
	defer p.wg.Done()
	pending := make(map[string][]T)
	ticker := time.NewTicker(p.maxWait)
	defer ticker.Stop()

	// flushKey 摘出该 key 的整批交给 handler；先 delete 再调用，避免回调重入导致重复刷出
	flushKey := func(k string) {
		batch := pending[k]
		if len(batch) == 0 {
			return
		}
		delete(pending, k)
		p.handler(p.ctx, k, batch)
	}
	// flushAll 遍历刷出所有待处理 key，用于时间窗口到期与停机排空两条路径
	flushAll := func() {
		for k := range pending {
			flushKey(k)
		}
	}

	for {
		select {
		case env := <-s.inbox:
			pending[env.key] = append(pending[env.key], env.item)
			// 数量条件命中：热群刷屏时无需苦等窗口到期，攒够即发
			if len(pending[env.key]) >= p.maxBatch {
				flushKey(env.key)
			}
		case <-ticker.C:
			// 时间条件命中：低频会话在 maxWait 内准时下发，控制长尾延迟
			flushAll()
		case <-p.ctx.Done():
			// 停机时把缓冲 channel 里剩下的消息全部处理完再退出
			for {
				select {
				case env := <-s.inbox:
					pending[env.key] = append(pending[env.key], env.item)
				default: // channel 已排空：刷出最后残留批次后结束该分片
					flushAll()
					return
				}
			}
		}
	}
}

// hashKey 用 FNV-1a 将 key（conv_id）映射为 32 位哈希，取模后选中固定分片，确保同会话恒定路由。
func hashKey(key string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return h.Sum32()
}
