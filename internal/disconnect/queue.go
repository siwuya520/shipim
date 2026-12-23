// Package disconnect 为网关断线上报和 State 到期清理提供独立的有界批处理队列。
// 过载时依靠在线租约兜底，避免 epoll 和时间轮等待下游网络 I/O。
package disconnect

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shipim/shipim/internal/domain"
)

const (
	MaxBatch     = 512
	capacity     = 65536
	maxWait      = 10 * time.Millisecond
	drainTimeout = 2 * time.Second
)

// Event 保存旧连接身份。AtMs 和 RPC 的 SentAtMs 均取自同一个网关。
type Event struct {
	Session domain.Session `json:"session"`
	AtMs    int64          `json:"at_ms"`
}

// Stats 按事件计数。Failed 表示结果未确认的批次内事件数，可能包含部分成功。
type Stats struct {
	Pending                             int
	Batches, Completed, Dropped, Failed uint64
}

type Queue struct {
	mu                                  sync.RWMutex
	closed                              bool
	in                                  chan *Event
	done                                chan struct{}
	cancel                              context.CancelFunc
	batches, completed, dropped, failed atomic.Uint64
}

func (q *Queue) Stats() Stats {
	if q == nil {
		return Stats{}
	}
	return Stats{
		Pending: len(q.in), Batches: q.batches.Load(), Completed: q.completed.Load(),
		Dropped: q.dropped.Load(), Failed: q.failed.Load(),
	}
}

func New(name string, workers int, deliver func(context.Context, []Event) error) *Queue {
	return newQueue(name, capacity, workers, deliver)
}

func newQueue(name string, size, workers int, deliver func(context.Context, []Event) error) *Queue {
	if workers < 1 {
		panic("disconnect: need at least one worker")
	}
	ctx, cancel := context.WithCancel(context.Background())
	q := &Queue{in: make(chan *Event, size), done: make(chan struct{}), cancel: cancel}
	jobs := make(chan []Event)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for batch := range jobs {
				err := ctx.Err()
				if err == nil {
					q.batches.Add(1)
					err = deliver(ctx, batch)
				}
				count := uint64(len(batch))
				if err == nil {
					q.completed.Add(count)
					continue
				}
				n := q.failed.Add(count)
				if n == count || n/10000 != (n-count)/10000 {
					log.Printf("%s: %d events in failed batches, relying on leases: %v", name, n, err)
				}
			}
		})
	}
	go func() {
		defer close(q.done)
		defer cancel()
		var reported uint64
		for first := range q.in {
			jobs <- q.collect(first)
			if n := q.dropped.Load(); n > reported && (reported == 0 || n-reported >= 1000) {
				log.Printf("%s: dropped %d events, relying on leases", name, n)
				reported = n
			}
		}
		close(jobs)
		wg.Wait()
	}()
	return q
}

// 单协程攒批，避免低流量时多个 worker 各自等待不足一批的事件。
func (q *Queue) collect(first *Event) []Event {
	batch := make([]Event, 1, min(MaxBatch, len(q.in)+1))
	batch[0] = *first
	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	for len(batch) < MaxBatch {
		select {
		case item, ok := <-q.in:
			if !ok {
				return batch
			}
			batch = append(batch, *item)
		case <-timer.C:
			return batch
		}
	}
	return batch
}

func (q *Queue) Push(e Event) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if !q.closed {
		select {
		case q.in <- &e:
			return
		default:
		}
	}
	q.dropped.Add(1)
}

// Stop 使用独立于服务退出信号的上下文冲刷尾批，超过预算取消在途调用。
func (q *Queue) Stop() {
	if q == nil {
		return
	}
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		close(q.in)
	}
	q.mu.Unlock()
	timer := time.NewTimer(drainTimeout)
	defer timer.Stop()
	select {
	case <-q.done:
	case <-timer.C:
		q.cancel()
	}
}
