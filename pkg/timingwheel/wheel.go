// Package timingwheel 提供 O(1) 哈希分层时间轮定时器。
// 网关用它统一托管海量连接的心跳超时与本地租约到期任务，替代 Go 原生四叉堆定时器，
// 避免几十万连接各自建定时器造成的堆锁竞争与唤醒潮汐。
package timingwheel

import (
	"container/list"
	"sync"
	"time"
)

// Task 表示挂载在时间轮某个槽位双向链表中的定时任务节点。
type Task struct {
	key      string        // 任务唯一键（如 "hb:<connID>" 或 "lease:<connID>"）
	rounds   int           // 距离触发还需转过的圈数（0 表示指针转到本槽即触发）
	slot     int           // 所属槽位下标 [0, slotNum-1]
	fn       func()        // 到期执行的回调函数
	elem     *list.Element // 双向链表节点指针，用于 O(1) 取消或重置
	canceled bool          // 逻辑取消标记，防止回调执行与取消竞态
}

// Wheel 是 O(1) 哈希分层时间轮，用于替代 Go 原生四叉堆定时器（O(logN)）：
//   - 单后台 Ticker 协程统一驱动，避免几十万连接产生海量定时器堆锁竞争与唤醒潮汐；
//   - Set（新增/心跳续期）与 Cancel 均为严格 O(1) 时间复杂度；
//   - 通过 rounds 圈数字段支持任意超长延迟，不受槽位总数限制。
type Wheel struct {
	mu       sync.Mutex       // 保护下列全部字段，临界区内只做内存操作
	interval time.Duration    // 单格滴答精度（如 100ms）
	slotNum  int              // 环形槽位总数（如 512 格）
	curSlot  int              // 当前时钟指针所指槽位
	slots    []*list.List     // 每个槽位挂一条任务双向链表
	index    map[string]*Task // key -> Task 哈希索引，支撑 O(1) 重置与取消
	stopCh   chan struct{}    // 关闭即通知滴答协程退出
	stopped  bool             // 幂等停机标记，防止重复关闭通道
	wg       sync.WaitGroup   // 等待滴答协程真正退出
}

// New 创建指定滴答间隔与槽位数的时间轮实例。
// 非正参数回退到 100ms/512 格默认值；由网关启动时构造一次。
func New(interval time.Duration, slotNum int) *Wheel {
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	if slotNum <= 0 {
		slotNum = 512
	}
	slots := make([]*list.List, slotNum)
	for i := range slots {
		slots[i] = list.New()
	}
	return &Wheel{
		interval: interval,
		slotNum:  slotNum,
		slots:    slots,
		index:    make(map[string]*Task),
		stopCh:   make(chan struct{}),
	}
}

// Start 启动唯一的后台滴答推进协程。
// 由网关启动时调用一次；多调用会起多个驱动协程，破坏单协程推进假设。
func (w *Wheel) Start() {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		ticker := time.NewTicker(w.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				w.tick()
			case <-w.stopCh: // 收到停机信号立即退出，不再推进指针
				return
			}
		}
	}()
}

// Stop 优雅停止时间轮并等待滴答协程退出。
// 由服务关闭流程调用；通过 stopped 标记保证幂等。
func (w *Wheel) Stop() {
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return
	}
	w.stopped = true
	close(w.stopCh)
	w.mu.Unlock()
	w.wg.Wait()
}

// Set 以 O(1) 复杂度新增或重置（如心跳续期）一个带 key 的定时任务。
// 若同名 key 已存在，先 O(1) 从原槽位双向链表摘除，再按新延迟重新计算目标槽位与圈数。
// 由心跳保活与本地租约续期路径调用。
func (w *Wheel) Set(key string, delay time.Duration, fn func()) {
	if delay < w.interval {
		delay = w.interval
	}
	// 向上取整换算为所需滴答格数，保证不会提前触发
	ticks := int((delay + w.interval - 1) / w.interval)

	w.mu.Lock()
	if w.stopped { // 停机后拒绝新任务，避免写入不再有人驱动的槽位
		w.mu.Unlock()
		return
	}
	if old, ok := w.index[key]; ok { // 同名覆盖：置取消标记并摘除旧节点，防止旧回调被执行
		old.canceled = true
		w.slots[old.slot].Remove(old.elem)
		delete(w.index, key)
	}
	rounds := (ticks - 1) / w.slotNum
	slot := (w.curSlot + ticks) % w.slotNum
	task := &Task{
		key:    key,
		rounds: rounds,
		slot:   slot,
		fn:     fn,
	}
	task.elem = w.slots[slot].PushBack(task)
	w.index[key] = task
	w.mu.Unlock()
}

// Cancel 按 key 以 O(1) 复杂度取消未到期的定时任务。
// 由连接断开与踢人路径调用。
func (w *Wheel) Cancel(key string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	task, ok := w.index[key]
	if !ok {
		return false
	}
	task.canceled = true
	w.slots[task.slot].Remove(task.elem)
	delete(w.index, key)
	return true
}

// Len 返回当前时间轮内尚未到期的活跃任务数。
func (w *Wheel) Len() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.index)
}

// tick 指针前进 1 格：仅扫描当前槽位链表，将 rounds==0 的到期任务摘出并在锁外执行回调，
// 防止回调函数内部再次调用 Set/Cancel 引发重入死锁。
func (w *Wheel) tick() {
	var due []func()
	w.mu.Lock()
	w.curSlot = (w.curSlot + 1) % w.slotNum
	bucket := w.slots[w.curSlot]
	for e := bucket.Front(); e != nil; {
		next := e.Next()
		task := e.Value.(*Task)
		if task.canceled { // 已被 Cancel/Set 摘除的节点在此兜底清理
			bucket.Remove(e)
		} else if task.rounds > 0 {
			// 未到触发圈数，圈数减 1 留在原槽等待下一轮
			task.rounds--
		} else {
			bucket.Remove(e)
			delete(w.index, task.key)
			if task.fn != nil {
				due = append(due, task.fn)
			}
		}
		e = next
	}
	w.mu.Unlock() // 先释放锁，回调在锁外执行，允许回调内重入 Set/Cancel

	for _, fn := range due {
		fn()
	}
}
