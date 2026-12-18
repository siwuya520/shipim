package mysqlstore

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shipim/shipim/internal/domain"
)

// 只缓存双方私聊行已存在的事实，权限与摘要仍以数据库为准。
// 仅写成功才入缓存。多个 Worker 同时冷启动时仍由 MySQL 唯一键兜底。
type privateConvCache struct {
	writes  atomic.Uint64
	mu      sync.Mutex
	ttl     time.Duration
	ready   map[domain.ConvKey]time.Time
	fifo    []domain.ConvKey
	next    int
	pending map[domain.ConvKey]*privateInit
}

type privateInit struct {
	done chan struct{}
	err  error
}

func newPrivateConvCache(limit int, ttl time.Duration) privateConvCache {
	if limit <= 0 || ttl <= 0 {
		return privateConvCache{}
	}
	return privateConvCache{
		ttl:     ttl,
		ready:   make(map[domain.ConvKey]time.Time),
		fifo:    make([]domain.ConvKey, 0, limit),
		pending: make(map[domain.ConvKey]*privateInit),
	}
}

func (c *privateConvCache) ensure(ctx context.Context, key domain.ConvKey, insert func() error) error {
	if c.ready == nil {
		return insert()
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.mu.Lock()
		if time.Now().Before(c.ready[key]) {
			c.mu.Unlock()
			return nil
		}
		if prev := c.pending[key]; prev != nil {
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-prev.done:
				// 发起请求的客户端若已取消，其他请求使用自己的上下文重试。
				if errors.Is(prev.err, context.Canceled) || errors.Is(prev.err, context.DeadlineExceeded) {
					continue
				}
				return prev.err
			}
		}
		call := &privateInit{done: make(chan struct{})}
		c.pending[key] = call
		c.mu.Unlock()

		c.writes.Add(1)
		call.err = insert()
		c.mu.Lock()
		delete(c.pending, key)
		if call.err == nil {
			if _, exists := c.ready[key]; !exists {
				if len(c.fifo) < cap(c.fifo) {
					c.fifo = append(c.fifo, key)
				} else {
					delete(c.ready, c.fifo[c.next])
					c.fifo[c.next] = key
					c.next = (c.next + 1) % len(c.fifo)
				}
			}
			c.ready[key] = time.Now().Add(c.ttl)
		}
		close(call.done)
		c.mu.Unlock()
		return call.err
	}
}

// privateInitReq 表示一次冷启动私聊初始化请求，供组提交批处理器合并为单条多行 INSERT。
type privateInitReq struct {
	appID  string
	convID string
	u1, u2 uint64
	done   chan error
}

// privateInitBatcher 将并发的冷启动私聊初始化合并为批量多行 INSERT，大幅降低 InnoDB 事务与 fsync 次数。
type privateInitBatcher struct {
	ch       chan privateInitReq
	stopCh   chan struct{}
	wg       sync.WaitGroup
	stopOnce sync.Once
	flushFn  func(context.Context, []privateInitReq) error
}

func newPrivateInitBatcher(workers int, flushFn func(context.Context, []privateInitReq) error) *privateInitBatcher {
	if workers <= 0 {
		workers = 4
	}
	b := &privateInitBatcher{
		ch:      make(chan privateInitReq, 2048),
		stopCh:  make(chan struct{}),
		flushFn: flushFn,
	}
	for range workers {
		b.wg.Add(1)
		go b.loop()
	}
	return b
}

func (b *privateInitBatcher) submit(ctx context.Context, appID, convID string, u1, u2 uint64) error {
	req := privateInitReq{
		appID:  appID,
		convID: convID,
		u1:     u1,
		u2:     u2,
		done:   make(chan error, 1),
	}
	select {
	case b.ch <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-b.stopCh:
		return errors.New("mysqlstore: conv store closed")
	}
	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *privateInitBatcher) loop() {
	defer b.wg.Done()
	const maxBatch = 128
	const maxWait = 2 * time.Millisecond
	batch := make([]privateInitReq, 0, maxBatch)
	for {
		batch = batch[:0]
		select {
		case req := <-b.ch:
			batch = append(batch, req)
		case <-b.stopCh:
			return
		}
		timer := time.NewTimer(maxWait)
	collect:
		for len(batch) < maxBatch {
			select {
			case req := <-b.ch:
				batch = append(batch, req)
			case <-timer.C:
				break collect
			case <-b.stopCh:
				break collect
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		// 按主键顺序 (app_id, u1, conv_id) 排序，避免并发批量写入产生 InnoDB 间隙锁死锁。
		sort.Slice(batch, func(i, j int) bool {
			if batch[i].appID != batch[j].appID {
				return batch[i].appID < batch[j].appID
			}
			if batch[i].u1 != batch[j].u1 {
				return batch[i].u1 < batch[j].u1
			}
			return batch[i].convID < batch[j].convID
		})
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := b.flushFn(flushCtx, batch)
		cancel()
		for _, req := range batch {
			req.done <- err
		}
	}
}

func (b *privateInitBatcher) stop() {
	if b == nil {
		return
	}
	b.stopOnce.Do(func() {
		close(b.stopCh)
		b.wg.Wait()
	})
}

// PrivateInitWrites 统计首次初始化和失效重建时发起的 SQL 次数，含失败尝试。
func (s *ConvStore) PrivateInitWrites() uint64 { return s.privateConvs.writes.Load() }
