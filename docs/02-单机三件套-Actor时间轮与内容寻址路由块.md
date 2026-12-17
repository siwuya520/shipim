# 模块二：单机三件套 —— Actor 分片、时间轮、内容寻址路由块

> **阅读指南**：`docs/05` 讲 State 的连接生命周期，`docs/07` 讲分发路线图，本文是把其中三个"单机基础件"拆开做深度讲解。
> 三者都在 `pkg/` 下，都是纯算法组件，都可以脱离业务单独测试。
> **本文排在 Gateway 之前（编号 02）**，因为后面三个模块都要用到它：时间轮在 State、Actor 在 Dispatcher、Roomwire 在 Gateway 和 Dispatcher。
> 建议顺序：先读第 0 节理解共同点，再按 `actor → timingwheel → roomwire` 逐个啃。第 5 节是面试速查表。
>
> **配套阅读**：[专题九](./09-热点公会-有序成员变更与版本围栏.md) 讲的是同一个问题的第三条路——热点公会不用路由块，改用 Gateway 常驻订阅 + 成员版本围栏。第 3.13 节是两者的交接点。

---

## 0. 为什么把这三个放一起

它们解决的是三个看起来毫不相关的问题：

| 模块 | 原始问题 | 规模量级 |
|---|---|---|
| `pkg/actor` | 同一会话的消息必须串行，但不同会话要能并发 | 万级会话/秒 |
| `pkg/timingwheel` | 20 万连接各自的心跳与租约超时怎么管 | 20 万定时器 |
| `pkg/roomwire` | 一条群消息要发给 5000 人，路由元数据太大 | 5000 目标/消息 |

但如果把它们抽象一层，会发现做的是同一件事：

> **把"查找或排序"换成"一次计算"。**

| 模块 | 原来要做什么 | 换成什么 | 代价 |
|---|---|---|---|
| actor | 加锁保证同会话串行 | `hash(key) % shards` → 固定协程 | 分片数变化要重新分布 |
| timingwheel | 按到期时间排序（堆） | `(cur + ticks) % slots` → 固定槽位 | 精度受 `interval` 限制 |
| roomwire | 每次传输完整成员名单 | `sha256(内容)` → 32 字节指纹 | 内容不可变，变更即换 key |

三个都是 **O(1) 映射**。这是本文的主线：**凡是能算出来的，就不要存、不要排、不要查。**

---

## 1. `pkg/actor`：同一会话串行 + 合批

### 1.1 要解决什么

`transfer` 消费 Kafka 后，要把消息推给在线用户。这里有两个硬约束：

1. **同一会话的消息必须保序**。seq 101 不能比 seq 100 先到 Gateway。
2. **不能一条消息一次 RPC**。5000 人群刷屏时，每条消息都要发给 6 台网关，逐条发会把 RPC 打爆。

最直觉的写法是加锁：

```go
// 反面示例
mu.Lock()
for _, msg := range msgs {
	push(msg)
}
mu.Unlock()
```

三个问题：

- 锁是全局的，**不同会话互相阻塞**。A 群在推 5000 人，B 群的单聊要排队。
- 持锁做网络 IO，**锁等待时间不可控**。下游一个慢网关就能拖住整个进程。
- 锁的粒度无法自适应。会话越多，争抢越严重。

### 1.2 换成路由：`hash(key) % shards`

```go
func (p *MergerPool[T]) TrySubmit(key string, item T) bool {
	if p.ctx.Err() != nil {
		return false
	}
	idx := hashKey(key) % uint32(len(p.shards))
	select {
	case p.shards[idx].inbox <- envelope[T]{key: key, item: item}:
		return true
	default:
		return false
	}
}

func hashKey(key string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return h.Sum32()
}
```

关键点：**同一个 `conv_id` 永远落到同一个 shard，而每个 shard 只有一个协程在消费。**

所以"串行"不再由锁保证，而由"单协程"这个物理事实保证。**不同 shard 之间完全无锁并发。**

用 FNV-1a 而不是 `crc32` 或 `md5`，是因为它足够快（几十 ns）、分布够均匀，而且不需要密码学强度。

### 1.3 协程私有的 `pending`：锁消失的地方

```go
func (p *MergerPool[T]) runShard(s *shard[T]) {
	defer p.wg.Done()
	pending := make(map[string][]T)   // ← 这个 map 只有本协程能碰
	ticker := time.NewTicker(p.maxWait)
	defer ticker.Stop()

	flushKey := func(k string) {
		batch := pending[k]
		if len(batch) == 0 {
			return
		}
		delete(pending, k)          // 先删再调，防回调重入重复刷
		p.handler(p.ctx, k, batch)
	}
	...
}
```

`pending` 是函数局部变量，**没有任何其他协程能访问它**，所以：

- 不需要 `sync.Mutex`
- 不需要 `sync.Map`
- 不需要原子操作

这是整个设计最省的地方。如果换成全局 `map[convID][]Message` + `RWMutex`，每次 append 都要加解锁，20 万 QPS 下锁本身就成了瓶颈。

### 1.4 双阈值刷批：数量 + 时间

```go
for {
	select {
	case env := <-s.inbox:
		pending[env.key] = append(pending[env.key], env.item)
		if len(pending[env.key]) >= p.maxBatch {   // 条件一：攒够了
			flushKey(env.key)
		}
	case <-ticker.C:
		flushAll()                                  // 条件二：时间到
	case <-p.ctx.Done():
		...                                          // 停机排空
	}
}
```

两个阈值各管一种场景：

| 场景 | 消息间隔 | 哪个阈值生效 | 效果 |
|---|---|---|---|
| 热群刷屏 | 2ms | `maxBatch=50`（约 100ms 攒满） | 吞吐放大，一次 RPC 带 50 条 |
| 冷群单聊 | 5s | `maxWait=15ms` | 延迟封顶 15ms，不会等到 50 条 |

项目配置（`cmd/worker/main.go`）：

```go
ChangeMergerBatch: 50,
ChangeMergerWait:  15 * time.Millisecond,
```

**`15ms` 这个值有一个容易被忽略的副作用**：它同时决定了 `GetGroupHeader` 的调用频率上限。

```
1000ms ÷ 15ms = 66.7 次/秒/群
```

一个 5000 人的群，不管刷屏到 500 msg/s 还是只有 5 msg/s，下游 `loadGroupMeta` 最多被调 66 次/秒。**这个窗口在无意中充当了限流器**，详见 `docs/07`。

### 1.5 `TrySubmit` 满即丢：为什么敢丢

```go
select {
case p.shards[idx].inbox <- envelope[T]{...}:
	return true
default:                          // ← 队列满，直接返回 false
	return false
}
```

调用方（`submitOnlineBatch`）的处理：

```go
if !d.actorPool.TrySubmit(scopedKey, m) {
	d.metrics.DroppedPushBatches.Add(1)
	return
}
```

**敢丢的原因是：在线推送是 best-effort，消息已经落库了。**

```
Kafka → transfer → CommitBatchTx（落库、发号）→ 这里才推送
```

推送失败只影响"实时性"，不影响"消息存在"。客户端下次 `Sync` 按 `seq` 补拉即可。

如果这里改成阻塞等待，后果是：慢分片会反压 `runCommitShard`，进而反压 Kafka 消费，最终**拖慢落库主链路**。用丢一批推送换主链路不停，这个交换是明确的。

### 1.6 一个隐含约束：`handler` 是同步执行的

```go
p.handler(p.ctx, k, batch)   // 在 runShard 的单协程内同步调用
```

这意味着 **`handler` 里做多久的 IO，这个分片就被阻塞多久**。

而 `handler` 是 `handleLargeGroupMergedBatch`，里面有：

- `GetGroupHeader`（一次 MySQL 点查）
- `getOrBuildGroupRoute`（可能一次 Redis 批量查）
- `pushGroupFrames`（N 次 gRPC）

假设单批 handler 耗时 5ms，16 个分片：

```
16 ÷ 5ms = 3,200 批/秒 的吞吐上限
```

这是 `pkg/actor` 的真实容量特征：**分片数决定并发度，handler 耗时决定单分片吞吐，两者相乘是上限。**

面试被问"16 个分片够不够"，答案不是拍一个数字，而是这个公式。

### 1.7 面试点

1. **为什么用哈希分片而不是锁？** 串行由单协程保证，不产生锁争用；不同分片完全并发。
2. **分片数怎么定？** 分片数 = 期望并发度，吞吐 = 分片数 ÷ handler 耗时。
3. **为什么是双阈值？** 数量阈值管吞吐，时间阈值管延迟，单一阈值必然牺牲一头。
4. **丢了怎么办？** 消息已落库，靠 `Sync` 补拉。丢弃只在"实时性"这一层降级。
5. **`pending` 为什么不用 `sync.Map`？** 它是协程私有变量，根本不存在并发访问。
6. **扩容分片会怎样？** `hash % shards` 会变，同一个会话可能换分片。但同一时刻只会在一个分片里处理，不破坏串行——只是可能短暂乱序（旧分片还有未刷出的批）。

---

## 2. `pkg/timingwheel`：20 万连接的超时管理

### 2.1 问题本质

每个连接都有两个超时：

- **心跳超时**：45 秒没收到完整帧就断开
- **重连宽限租约**：10 秒内允许同设备接管

20 万连接就是 40 万个定时器。Go 原生 `time.AfterFunc` 用的是**四叉堆**（`runtime.timer`），每次增删是 `O(log N)`。

40 万个定时器堆在一起，有两个具体问题：

1. **堆锁竞争**：所有 timer 共享少量 P 的 timer 堆，插入删除要拿锁
2. **唤醒潮汐**：如果大量连接同时建立（比如开服瞬间），它们的超时时间几乎相同，会在同一时刻**同时到期**，一次性唤醒几十万个 goroutine

第 2 个问题更致命。定时器本身的开销可以接受，但"同一毫秒内 20 万个回调"会把调度器打满。

> **⚠️ 与当前代码对账（读源码时必须知道）**：`pkg/timingwheel` 现在真正承接的是 **`leaseKey` 的 10 秒断线宽限**（`HandleDisconnectSession` → `ReconnectLease` → `expireLease`），20 万连接是 20 万个定时器，不是 40 万。
>
> **45 秒心跳超时不在时间轮里**，它由 Gateway 的 `scanFrameProgress` 每秒遍历一次 `g.conns` 完成（详见 [03-gateway 心跳一节](03-gateway-接入层设计.md)）。State 里确实还留着 `hbKey` 那套时间轮心跳（`resetHeartbeat`），但它只挂在 gRPC `OnFrame` 这条「网关直投原始帧」的路径上；当前 Gateway 是本地回 Pong、从不调用 `OnFrame`，所以那条路径不生效。
>
> 下面的算法讲解仍然成立（它解释的是「为什么不能用 Go 原生 timer」），只是「40 万」这个数字来自设计意图，不是现状。

### 2.2 三种解法对比

| 方案 | 插入 | 删除 | 每秒推进成本 | 适用规模 |
|---|---|---|---|---|
| 遍历扫描 | O(1) | O(1) | **O(N)** 全表扫 | 千级以下 |
| 最小堆 | O(log N) | O(log N) | O(log N) 取堆顶 | 万级 |
| 时间轮 | **O(1)** | **O(1)** | O(每格任务数) | 十万级以上 |

时间轮的核心优势不是"插入更快"，而是**推进成本只和"当前格里的任务数"有关，与总任务数无关**。

20 万个任务分散在 512 个槽里，平均每格 390 个。每秒推进 10 格，只处理 3900 个——而不是遍历 20 万个。

### 2.3 钟面模型：从零理解

想象一个钟面，有 512 个刻度，指针每 100ms 走一格。

```
        0
   511      1
 510          2
    ...    ...
 258          4
      257 256
```

**放一个 3 秒后触发的任务：**

```
3 秒 = 3000ms
要走几格 = 3000 / 100 = 30 格
落在哪个槽 = (当前指针位置 + 30) % 512
```

指针走 30 格之后正好扫到那个槽，任务触发。

**这就是全部原理。** 没有排序、没有堆、没有比较，只有一次加法和一次取模。

```go
ticks := int((delay + w.interval - 1) / w.interval)   // 向上取整，保证不提前
slot := (w.curSlot + ticks) % w.slotNum
```

`(delay + interval - 1) / interval` 是向上取整的标准写法。为什么必须向上？因为如果 250ms 的任务按 2 格算（200ms）就会**提前触发**，而提前触发比延迟触发危险得多（比如租约还没到期就被踢）。

### 2.4 `rounds`：延迟超过一圈怎么办

512 格 × 100ms = 51.2 秒一圈。如果任务要 5 分钟后触发呢？

**加一个圈数字段。**

```go
rounds := (ticks - 1) / w.slotNum
slot := (w.curSlot + ticks) % w.slotNum
```

验证三个边界：

| `ticks` | `rounds` | `slot` | 实际触发时机 |
|---|---|---|---|
| 1 | `0/512 = 0` | `cur+1` | 指针走 1 格即触发 |
| 512 | `511/512 = 0` | `cur` | 指针走满一圈回到 `cur` 触发（512 格） |
| 513 | `512/512 = 1` | `cur+1` | 走 1 格（rounds 减到 0），再走一圈，共 513 格 |

`rounds` 的递减在 `tick` 里：

```go
if task.canceled {
	bucket.Remove(e)              // 已被取消，兜底清理
} else if task.rounds > 0 {
	task.rounds--                 // 还没到圈数，留在原槽等下一圈
} else {
	bucket.Remove(e)
	delete(w.index, task.key)
	due = append(due, task.fn)    // 到期，收集回调
}
```

**注意 `(ticks-1)` 这个减一**：`ticks=512` 时如果不减一，`rounds = 512/512 = 1`，就会变成"走两圈才触发"，多等 51.2 秒。减一是让"正好一圈"算作本圈触发。

### 2.5 代码逐段

**结构：**

```go
type Wheel struct {
	mu       sync.Mutex
	interval time.Duration    // 单格精度，如 100ms
	slotNum  int              // 槽位数，如 512
	curSlot  int              // 当前指针
	slots    []*list.List     // 每格一条双向链表
	index    map[string]*Task // key → Task，支撑 O(1) 取消
	stopCh   chan struct{}
	stopped  bool
	wg       sync.WaitGroup
}
```

为什么每格用 `list.List` 而不是 `[]*Task`？

因为**取消要 O(1)**。`Cancel` 时手里只有 key，通过 `index` 拿到 `*Task`，再通过 `task.elem` 直接 `Remove`。数组做不到 O(1) 中间删除。

**`Set` 的覆盖语义：**

```go
if old, ok := w.index[key]; ok {   // 同名 key 已存在
	old.canceled = true            // 标记失效
	w.slots[old.slot].Remove(old.elem)
	delete(w.index, key)
}
```

宽限续期走的就是这个路径：同一个连接重连时用同一个 `leaseKey` 再 `Set` 一次，旧的被摘掉、新的放进去，**全程 O(1)**，不用先 `Cancel` 再 `Add`。

**`Cancel`：**

```go
task, ok := w.index[key]
if !ok {
	return false
}
task.canceled = true
w.slots[task.slot].Remove(task.elem)
delete(w.index, key)
```

连接断开时调用，避免已关闭的连接还留着定时器。

### 2.6 回调为什么必须在锁外执行

```go
func (w *Wheel) tick() {
	var due []func()
	w.mu.Lock()
	...                                   // 扫描、摘除、收集
	w.mu.Unlock()                         // ← 先解锁
	for _, fn := range due {
		fn()                              // ← 再执行
	}
}
```

如果回调在锁内执行，而回调里又调了 `Set` 或 `Cancel`（它们都要 `w.mu.Lock()`），就会**死锁**。

而项目里的回调恰好会这么做：

```go
s.wheel.Set(hbKey(k), s.cfg.HeartbeatTimeout, func() {
	gw.KickConn(k.connID)             // 踢连接
})
```

`KickConn` 触发连接关闭 → 关闭流程里会 `Cancel` 相关定时器 → 死锁。

**"收集到期任务 → 解锁 → 批量执行"** 是这个模式的通用写法，`sync.Map` 的 `Range` 回调、事件总线的分发都是同一个套路。

### 2.7 单层 vs 多层：包注释和实现对不上

包注释写的是"哈希分层时间轮"，但实现是**单层 + `rounds`**。

真正的分层时间轮（Kafka 的 `TimerWheel` 是典型）长这样：

```
第一层：20 格 × 1ms = 20ms
第二层：20 格 × 20ms = 400ms
第三层：20 格 × 400ms = 8s
...
```

任务先放最细的层，超出一圈就"降级"到粗层。好处是**长延迟任务不需要每圈都减 `rounds`**。

单层的劣势：一个 1 小时的任务，`rounds = 360000/512 ≈ 703`，指针每转一圈都要把它 `rounds--` 一次，转 703 圈才触发。**每次转圈都要遍历到它**。

但实际影响很小，因为：

- 本项目的延迟量级是 10~45 秒，最多 9 圈
- 每格的任务数平均只有几百
- 一次 `rounds--` 就是一条指令

**所以单层 + `rounds` 在这个延迟范围内是够用的**，多层的复杂度不值得。这是个合理的工程取舍，但文档应该说实话。

### 2.8 项目里的两个用途

```go
// internal/state/service.go
func (s *Service) resetHeartbeat(gw domain.GatewayControl, k sessionKey) {
	s.wheel.Set(hbKey(k), s.cfg.HeartbeatTimeout, func() {
		gw.KickConn(k.connID)                 // 45s 无完整帧 → 踢
	})
}

s.wheel.Set(leaseKey(k), s.cfg.ReconnectLease, func() {
	s.expireLease(k)                          // 10s 宽限期结束 → CAS 解绑
})
```

key 的构造：

```go
func hbKey(k sessionKey) string    { return fmt.Sprintf("hb:%s:%d", k.gwID, k.connID) }
func leaseKey(k sessionKey) string { return fmt.Sprintf("lease:%s:%d", k.gwID, k.connID) }
```

**带 `gwID` 是必要的**：State 是多实例的，不同 Gateway 的 `connID` 不会重复，但加上 `gwID` 让 key 的含义自解释，也避免未来 `connID` 生成策略变化时冲突。

### 2.9 一个语义边界：`Set` 取消不了"已到期未执行"的回调

`tick` 里已经 `delete(w.index, task.key)` 并放进 `due`，然后释放锁。此时如果有 `Set` 进来，`index` 里找不到旧任务，所以不会重复注册——但 `due` 里的旧回调**照样会执行**。

所以：**`Set` 能保证"不会有两个定时器同时存在"，但不能保证"旧回调一定不执行"。**

后果是什么？`expireLease` 会执行，但它内部有 CAS 保护：

```go
// 核对 (app_id, uid, device_id, gateway_id, conn_id, generation) 全匹配才删除
```

如果用户已经重连，`generation` 变了，CAS 失败，不删。**所以这个语义边界被下游的幂等保护兜住了。**

这是分布式系统里常见的一层套一层：定时器不保证精确一次，业务用 CAS 保证幂等。

### 2.10 面试点

1. **为什么不直接用 `time.AfterFunc`？** 20 万个 timer 会造成堆锁竞争和同时到期的唤醒潮汐。
2. **时间轮为什么是 O(1)？** 插入是加法和取模，推进只扫当前格，与总任务数无关。
3. **延迟超过一圈怎么办？** `rounds` 圈数，指针每转一圈减一。
4. **回调为什么在锁外？** 回调里会调 `Set`/`Cancel`，锁内执行必然死锁。
5. **为什么每格用链表不用数组？** `Cancel` 需要 O(1) 中间删除，靠 `list.Element` 指针。
6. **单层和多层的区别？** 多层避免长延迟任务每圈被遍历；本项目延迟 ≤ 45s，单层够用。
7. **定时器精度？** 最差 `interval`，`Set` 里向上取整保证不提前触发。

---

## 3. `pkg/roomwire`：内容寻址路由块

### 3.1 从一条群消息说起

群里 `u100002` 发了句话，要送到 5000 个在线成员手里。

中台（`internal/conv` 的 Dispatcher）手里有两张表：

| 表 | 内容 | 用途 |
|---|---|---|
| 成员表 | 群 `g:1001` 有哪些 `uid` | 决定发给**谁** |
| 路由表 | `uid` → `(gatewayID, connID)` | 决定从**哪条连接**发 |

**关键约束：中台自己发不了消息。** 它不持有任何一条用户 TCP 连接，真正握着 socket 的是 Gateway。中台只能通过 RPC 告诉 Gateway："把这帧发给 connID 是 900002、900004… 的这些连接。"

如果每条消息都带完整清单：

```
5000 个 connID × 8 字节 = 40 KB
```

一个热闹的群每秒 50 条消息，就是 **2 MB/s 的纯路由元数据**，而消息本身可能只有 200 字节。

所以思路是：

> **第一次把名单完整送过去，让 Gateway 存下来；之后每次只送一个"引用"。**

这个"引用"就是 `roomwire.Key`（32 字节）。**存下来的那份名单，就叫"块"。**

### 3.2 两种标识：从零理解

"标识"就是**给一份数据起的名字**，用来以后能找到它。取名字有两种思路。

**位置寻址：名字 = 地址**

快递柜格口号 `A-01-03`、酒店房间号 `1208`、数组下标 `arr[3]`、数据库主键 `id=123`。

特点：**名字由外部指定，和内容无关。**

快递柜 `A-01-03` 里今天放你的快递，明天可能放别人的。格口号不变，里面的东西会变。

**内容寻址：名字 = 指纹**

身份证号、指纹、Git 的 commit hash、Docker image 的 digest、IPFS 的 CID。

特点：**名字由内容自己算出来，内容一变名字必变。**

| | 位置寻址（`block-1`） | 内容寻址（`a3f9c1…`） |
|---|---|---|
| 名字由谁产生 | 中台分配 | 任何人从内容算出 |
| 内容变了 | 名字不变 | 名字必变 |
| 缓存怎么知道过期 | 靠 TTL / 主动通知 / 版本比对 | 不需要知道，查不到就是过期 |
| 能不能自校验 | 不能 | 能（`Install` 里重算比对） |
| 代价 | 每次失效都要有人广播 | 数据不可变，旧块只能 LRU 淘汰 |

**为什么这个区别是本质的：**

> 位置寻址的隐含前提是"**有人会通知我东西变了**"。内容寻址把这个前提删掉了——内容自己就是名字，变化自己就是通知。

在 100 台 Gateway、几万个活跃群的规模下，"通知所有缓存失效"是非常贵的操作。内容寻址把这件事转成了"算个哈希"这个纯本地操作。

### 3.3 块是什么

```go
// Key 是路由块的 32 字节 SHA-256 内容寻址指纹。
type Key [32]byte

// Target 表示大群/频道中的一个在线接收连接，紧凑编码仅占 24 字节。
type Target struct {
	UserID uint64 // 8B  这是谁
	ConnID uint64 // 8B  发到哪条连接
	MinSeq int64  // 8B  入群水位，早于这个 seq 的消息不推给他
}

// Block 表示同一会话在同一台网关上的一批只读接收目标分块（最多 2,048 人）。
type Block struct {
	Key           Key      // 32B 内容指纹，作为缓存键与安装时的校验依据
	ConvID        string   // 所属会话 ID
	MemberVersion uint64   // 成员版本号；哈希分桶模式为 0
	Targets       []Target // 本块接收目标，最多 2048 个
}
```

一个 `Target` 正好 24 字节。一个块放 2048 个，就是：

```
2048 × 24 = 49,152 字节
```

为什么卡在 2048？因为单帧上限是 `64KiB - 1`，49152 装得下，再留出 JSON 包装和其他字段的余量：

```go
MaxTargetsPerBlock = 2048
```

**两个容易搞错的点：**

1. **块不落库**。它是纯内存的、可随时重算的中间产物。Gateway 重启，块全丢，中台下次推送发现 miss，重新 `InstallBlock` 就行。
2. **块不是"群的成员表"**。成员表在 MySQL 里，是全量、跨网关的。块是"**某台网关上，这个群的一部分在线接收目标**"的快照，只含在线的人。

### 3.4 块是"按网关切"的

```go
// buildBlocksByGateway 按网关聚合「成员 -> ConnID/UserID/入群水位」，再用内容寻址哈希切成块。
func buildBlocksByGateway(scopedConv string, members map[uint64]int64,
	userRoutes map[uint64][]domain.DeviceRoute) (map[string][]roomwire.Block, int) {

	perGW := make(map[string][]roomwire.Target)
	for uid, devRoutes := range userRoutes {
		minSeq, isMem := members[uid]
		if !isMem {          // 路由指向的已非群成员，跳过
			continue
		}
		for _, r := range devRoutes {
			perGW[r.GatewayID] = append(perGW[r.GatewayID], roomwire.Target{
				UserID: uid,
				ConnID: r.ConnID,
				MinSeq: minSeq,
			})
		}
	}
	byGW := make(map[string][]roomwire.Block, len(perGW))
	for gwID, targets := range perGW {
		byGW[gwID] = roomwire.BuildHashBucketBlocks(scopedConv, targets)
	}
	return byGW, totalTargets
}
```

先按 `GatewayID` 分组，**然后每台网关各自切自己的块**。Gateway A 只需要知道"我这台机器上该发给谁"。

所以 5000 人分散在 3 台网关上，块是这样分的：

```mermaid
flowchart TB
  D["中台 Dispatcher<br/>成员表 5000 人 + 路由表"] -->|"按 GatewayID 聚合"| A
  D -->|"按 GatewayID 聚合"| B
  A["Gateway A · 在线 4096 人"] --> A1["块1 · 2048 人"]
  A --> A2["块2 · 2048 人"]
  B["Gateway B · 在线 904 人"] --> B1["块3 · 904 人"]
```

### 3.5 `Key` 怎么算出来

```go
func ComputeKey(convID string, memberVersion uint64, targets []Target) Key {
	h := sha256.New()
	var hdr [16]byte
	binary.LittleEndian.PutUint64(hdr[0:8], uint64(len(convID)))  // 长度前缀
	binary.LittleEndian.PutUint64(hdr[8:16], memberVersion)
	h.Write(hdr[:])
	h.Write([]byte(convID))

	var rec [24]byte
	for _, t := range targets {
		binary.LittleEndian.PutUint64(rec[0:8], t.UserID)
		binary.LittleEndian.PutUint64(rec[8:16], t.ConnID)
		binary.LittleEndian.PutUint64(rec[16:24], uint64(t.MinSeq))
		h.Write(rec[:])
	}
	var out Key
	copy(out[:], h.Sum(nil))
	return out
}
```

**`hdr` 里塞 `len(convID)` 是为了防拼接歧义**：如果只写 `convID` 再接 targets，`("ab", [c])` 和 `("a", [bc])` 可能算出同一个哈希。先写长度就消除了这个可能。这是哈希协议的基本纪律。

三个性质：

1. **不可逆**。从 key 反推不出任何成员，连"这个群有几个人"都推不出来。
2. **不含位置信息**。它不表示"第几块"，只表示"内容是什么"。
3. **碰撞概率可忽略**。256 位，比连续中十次彩票还低。

**实测一个容易被忽略的细节：**

```
Key 二进制：32 字节
Key JSON  ：110 字节  [45,70,69,102,134,30,57,78,35,151,...]
```

因为项目内部 gRPC 用 JSON 编码（`grpc.ForceServerCodec(jsonCodec{})`），而 Go 的 `encoding/json` 把 `[32]byte` 编码成**数字数组**，不是 base64。

所以"只传 32B"是二进制层面的说法，**线上实际是 110 字节**。这不影响结论（对比 92KB 仍是三个数量级），但被追问时要说得清。

### 3.6 热路径与冷路径：实测差 210 倍

两个 RPC 的分工完全不同。

**热路径 —— 每条消息都走：**

```go
// PushByBlockReq 表示按 32B 路由块指纹在网关本机扇出推送的请求。
type PushByBlockReq struct {
	Key      roomwire.Key `json:"key"`       // 32 字节指纹
	ConvID   string       `json:"conv_id"`   // 所属会话
	Seq      int64        `json:"seq"`       // 消息序号，用于过滤 target.MinSeq
	FrameRaw []byte       `json:"frame_raw"` // 已预编码的完整 LTV 帧
}
```

**只有四个字段，一个 Target 都没有。**

**冷路径 —— 只在缓存未命中时走：**

```go
// InstallBlockReq 表示向网关安装内容寻址路由块的请求。
type InstallBlockReq struct {
	Block roomwire.Block `json:"block"` // 含完整 Targets
}
```

实测（2048 目标，200 字节消息帧）：

```
PushByBlockReq   整个 JSON：    438 字节
InstallBlockReq  整个 JSON： 92,344 字节
冷路径 / 热路径 = 210.8 倍
```

**这就是整个模块的全部价值：把每条消息的成本从 92KB 压到 438 字节。**

### 3.7 冷启动：miss → install → 重推

```go
// internal/conv/dispatcher.go  pushGroupFrames
for _, frame := range frames {
	for _, blk := range blocks {
		attempted, dropped, missing := gw.PushByBlock(ctx, blk.Key, scopedKey, minSeq, frame)
		if missing {
			if err := gw.InstallBlock(ctx, blk); err != nil {
				continue                                  // 装失败就放弃这一帧
			}
			d.metrics.RoomwireInstalls.Add(1)
			attempted, dropped, _ = gw.PushByBlock(ctx, blk.Key, scopedKey, minSeq, frame)
		} else {
			d.metrics.RoomwireHotPushes.Add(1)
			d.metrics.SavedMetadataBytes.Add(int64(roomwire.RawTargetBytes(len(blk.Targets))))
		}
	}
}
```

Gateway 那边为什么第一次推不了：

```go
func (g *Gateway) PushByBlock(_ context.Context, key roomwire.Key, convID string,
	seq int64, frame protocol.ImmutableFrame) (attempted, dropped int, missing bool) {

	block, err := g.blocks.Get(key)
	if err != nil {
		return 0, 0, true        // ← 缓存里没这个 key，告诉中台"我没有"
	}
	if block.ConvID != convID {
		return 0, 0, true
	}
	...
}
```

**Gateway 只收到一个哈希，没法从哈希变出 2048 个 ConnID。** 哈希是单向的。所以它只能说"我没有"，等中台把名单送过来。

一次冷启动的完整 RPC 序列：

```
① Dispatcher → Gateway   PushByBlock(key, seq, frame)     438 B
② Gateway → Dispatcher   {attempted:0, missing:true}      ~30 B
③ Dispatcher → Gateway   InstallBlock(block)             92 KB
④ Gateway → Dispatcher   {err:""}                         ~20 B
⑤ Dispatcher → Gateway   PushByBlock(key, seq, frame)     438 B
⑥ Gateway → Dispatcher   {attempted:2048, dropped:0}      ~40 B
```

**6 次 RPC 才完成第一条消息。** 之后每条消息只有 ⑤⑥ 两步。

**装块时会自校验：**

```go
func (c *BlockCache) Install(b Block) error {
	if len(b.Targets) > MaxTargetsPerBlock {
		return ErrBlockTooLarge
	}
	expected := ComputeKey(b.ConvID, b.MemberVersion, b.Targets)
	if b.Key != expected {
		return ErrKeyMismatch          // 自己重算一遍，对不上就拒收
	}
	...
}
```

**这条校验在位置寻址里根本不可能存在**——编号是外部给的，你没法用内容去验证它。只有内容寻址才能做到"收到什么就自己验一遍"。

### 3.8 为什么不能"把 key 和 targets 一起发"

**因为中台不知道某台网关有没有这个块。**

三台网关，同一时刻三种状态：

| 网关 | 状态 |
|---|---|
| Gateway A | 已缓存该块 → 命中，零额外传输 |
| Gateway B | 刚重启，缓存全空 → 必须装一次 |
| Gateway C | LRU 满了，这个块被淘汰 → 必须重装 |

LRU 淘汰是 Gateway 自己的内存压力决定的，**中台完全无法预测**。

所以"合并发送"只能是两种之一：

1. **每条消息都带完整名单** → 等于放弃块机制，回到 92KB/条
2. **中台自己维护"哪台网关有哪些块"** → 撞上三个坑：
   - Gateway 重启，中台表里还记着"有"——**立刻过期**
   - LRU 淘汰，中台无从知晓
   - 100 台网关 × 几万个活跃群，这张表本身就是分布式状态同步问题

**而 `missing` 标记是唯一权威的信息源**——网关自己知道自己有没有。

**这就是 CPU cache 在做的事：**

| CPU | 本项目 |
|---|---|
| 主存 | 中台 Dispatcher |
| CPU 核 | Gateway |
| cache line | `roomwire.Block` |
| 地址 / 标签 | `roomwire.Key` |
| cache miss | `missing = true` |
| 从主存取整行 | `InstallBlock` |

CPU 也从不"把地址和数据一起发"，因为**地址每次都要，数据只在 miss 时要**。

再抽象一层：

> **块是"状态"，消息是"事件"。**
>
> - 状态：群成员在这台网关上是谁。变化慢、可复用、可缓存、与具体消息无关。
> - 事件：第 101 条消息发生了。每帧一次、不可复用、必须实时。

把状态塞进事件里，就是让**每条消息都背着整个群成员表跑**。

**为什么不做"中台主动预装"？**

中台确实知道哪些网关有成员（`buildBlocksByGateway` 就是按 `GatewayID` 分的组），理论上可以成员一变就推。但没这么做，因为：

- 群里可能一整天没人说话，但成员天天在变。预装的话每次变更都要推 92KB，**纯浪费**
- lazy 只在"真的要发消息"时付一次成本，冷门群永远不付

代价是第一条消息多一个 RTT。但这个代价基本为零，因为**分发发生在消息落库之后**——客户端本来就在等 Kafka 那一圈（几十毫秒）。

### 3.9 两种切块方式：实测失效范围

**连续切片 `BuildBlocks`：**

```go
func BuildBlocks(convID string, memberVersion uint64, targets []Target) []Block {
	dedup := sortAndDedupTargets(targets)
	for start := 0; start < len(dedup); start += MaxTargetsPerBlock {
		end := start + MaxTargetsPerBlock
		...
		blocks = append(blocks, Block{
			Key:           ComputeKey(convID, memberVersion, part),
			MemberVersion: memberVersion,
			Targets:       part,
		})
	}
	return blocks
}
```

按 UserID 排序后每 2048 个切一段。问题在于：**中间插一个人，后面所有位置都后移。**

实测（5000 人，真实 `ComputeKey`）：

```
A0 初始    3 块 / 5000 人 / 120000 字节
   块1  key=c4ef19f9d9cd…  targets=2048
   块2  key=699f5704d092…  targets=2048
   块3  key=9b888a53e101…  targets= 904

A1 中间插入 u102501（version 仍为 1）
   块1  key=7ebc29a0162a…
   块2  key=eb12c102181a…
   块3  key=0e4834b74fe0…
   → 失效 3/3 块
```

一个人插进去，后面 3750 个人的"排名"全部 +1。块的内容是"某一段排名"，所以三块内容全变，三块 SHA-256 全变。

这就是代码注释里"**连续切片前移导致全块雪崩失效**"的字面意思。

**更隐蔽的一刀：`memberVersion`**

```
A2 同一份内容，但 version 提到 2
   块1  key=4ca9b903775f…
   块2  key=30e70a7a8f2d…
   块3  key=ec1d40725598…
   → 失效 3/3 块
```

内容一个字没改，只把 `memberVersion` 从 1 改成 2，三个 key 全变了。

**所以 `BuildBlocks` 里的 `memberVersion` 本质是"显式版本号寻址"**——只要成员动一下，中台就把 version+1，所有块全部重装。它退化成了位置寻址的效果。

这也解释了为什么它的注释写"适用于游戏联盟群等成员**极稳定**的场景"。

**哈希分桶 `BuildHashBucketBlocks`：**

```go
func BuildHashBucketBlocks(convID string, targets []Target) []Block {
	dedup := sortAndDedupTargets(targets)
	numBuckets := (len(dedup) + 1023) / 1024      // 每桶约 1024 人
	buckets := make([][]Target, numBuckets)
	for _, t := range dedup {
		idx := int(t.UserID % uint64(numBuckets))  // ← 按 UserID 取模分桶
		buckets[idx] = append(buckets[idx], t)
	}
	for _, b := range buckets {
		...
		blocks = append(blocks, Block{
			Key:           ComputeKey(convID, 0, part),   // ← version 传 0，纯内容
			MemberVersion: 0,
			Targets:       part,
		})
	}
	return blocks
}
```

实测：

```
B0 初始    5 块 / 5000 人 / 120000 字节
   块1  key=a64ef50a5db9…  targets=1000
   块2  key=4b80468d4442…  targets=1000
   块3  key=8cb5866d83e2…  targets=1000
   块4  key=25b46b791527…  targets=1000
   块5  key=0971f47ee83c…  targets=1000

B1 中间插入 u102501（u102501 % 5 = 1）
   块1  key=a64ef50a5db9…  targets=1000   ← 没变
   块2  key=2798802b155d…  targets=1001   ← 只有这块变
   块3  key=8cb5866d83e2…  targets=1000   ← 没变
   块4  key=25b46b791527…  targets=1000   ← 没变
   块5  key=0971f47ee83c…  targets=1000   ← 没变
   → 失效 1/5 块
```

`u102501 % 5 = 1`，只落进第 2 桶。其他 4 个桶的成员列表一个字节都没动，key 一个字节都没变。

**对比总结：**

| 操作 | `BuildBlocks` | `BuildHashBucketBlocks` |
|---|---|---|
| 插入 1 人（version 不变） | 3/3 失效，重传 120,024 B | 1/5 失效，重传 24,024 B |
| 插入 1 人（version+1） | 3/3 失效 | 1/5 失效 |
| 单人重连（只换 ConnID） | 1/3 失效（位置没变） | 1/5 失效 |

**注意"单人重连"那一行**：连续切片只失效 1/3 而不是 3/3，因为重连**不改变排序位置**，没有位移。

> 所以连续切片怕的不是"变更"，是"**改变顺序的变更**"（增、删）。

### 3.10 `routeCache`：三级策略

`getOrBuildGroupRoute` 是中台侧的路由缓存，缓存的是**已经算好的块**：

```go
type cachedGroupRoute struct {
	mode          domain.FanoutMode               // 扩散模式，变了整体失效
	memberVersion uint64                          // 群成员代次，变了整体失效
	expiresAt     time.Time                       // TTL 到期时刻
	members       map[uint64]int64                // uid -> 入群 seq
	userRoutes    map[uint64][]domain.DeviceRoute // uid -> 各端 (GatewayID, ConnID)
	dirtyUIDs     map[uint64]struct{}             // 路由变了但还没补的 uid
	byGateway     map[string][]roomwire.Block     // 算好的块
	totalTargets  int
}
```

**第一级：完全命中**

```go
cached, ok := d.routeCache[ck]
if ok && cached.mode == mode &&
	cached.memberVersion == gm.MemberVersion &&
	now.Before(cached.expiresAt) &&
	len(cached.dirtyUIDs) == 0 {
	snap := cloneGatewayBlocks(cached.byGateway)
	return snap                              // 零 IO，零重算
}
```

四个条件分别防四类失效：

| 条件 | 防什么 |
|---|---|
| `cached.mode == mode` | 扩散模式从 RouteBlock 切到 LocalRoom |
| `memberVersion == gm.MemberVersion` | 有人进群/退群，成员表变了 |
| `now.Before(expiresAt)` | 兜底 TTL，防 `dirtyUIDs` 漏标（订阅通知丢失） |
| `len(dirtyUIDs) == 0` | 有人上下线换了网关，路由变了 |

**第二级：增量补丁（脏 UID ≤ 64）**

```go
canPatch := ok && cached.mode == mode && cached.memberVersion == gm.MemberVersion &&
	now.Before(cached.expiresAt) &&
	len(cached.dirtyUIDs) > 0 && len(cached.dirtyUIDs) <= maxIncrementalDirtyUIDs

patchedRoutes, err := d.routes.BatchGetUserRoutes(ctx, ck.AppID, dirtySlice)  // 只查脏的
for _, uid := range dirtySlice {
	if devs := patchedRoutes[uid]; len(devs) > 0 {
		cur.userRoutes[uid] = devs
	} else {
		delete(cur.userRoutes, uid)
	}
	delete(cur.dirtyUIDs, uid)
}
cur.byGateway, cur.totalTargets = buildBlocksByGateway(scopedConv, cur.members, cur.userRoutes)
```

**注意最后一行**：`buildBlocksByGateway` 传的是**全部** `cur.userRoutes`，所以块是全量重算的。

这是有意为之：**省的是 IO，不是 CPU**。查 1 个 uid 的路由要一次 Redis 往返（约 0.5ms），而重算 5000 人的块是纯内存哈希（约 50μs）。

**第三级：全量重建**

```go
uids := make([]uint64, 0, len(gm.Members))
for uid, minSeq := range gm.Members {
	uids = append(uids, uid)
	membersCopy[uid] = minSeq
}
userRoutes, err = d.routes.BatchGetUserRoutes(ctx, ck.AppID, uids)   // 查全部 5000 个
```

脏 UID 从哪来？靠订阅回调，**只标脏不重建**：

```go
func (d *Dispatcher) onUserRouteChanged(appID string, uid uint64, _ string) {
	for ck := range d.uidGroups[uk] {           // 反向索引：这用户在哪些群的缓存里
		if entry, ok := d.routeCache[ck]; ok {
			entry.dirtyUIDs[uid] = struct{}{}   // 只打标记
		}
	}
}
```

**为什么克隆只浅拷贝：**

```go
func cloneGatewayBlocks(src map[string][]roomwire.Block) map[string][]roomwire.Block {
	out := make(map[string][]roomwire.Block, len(src))
	for k, v := range src {
		cp := make([]roomwire.Block, len(v))
		copy(cp, v)          // 只复制 Block 结构体
		out[k] = cp          // Targets 的底层数组是共享的
	}
	return out
}
```

`Block.Targets` 是 `[]Target`，`copy` 只复制 slice header（指针+长度+容量），**2048 个 Target 的数组是共享的**。

安全的原因是 **Block 不可变**。内容寻址的前提就是"内容变了就换 key"，所以一个 key 对应的 Targets 永远不会被原地修改。

**这是内容寻址的第二个红利：缓存命中时连深拷贝都不用做。** 如果是位置寻址（可变块），每 10 秒要给 5000 人深拷贝一次 120KB，GC 压力会很难看。

**淘汰是 FIFO，不是 LRU：**

```go
func (d *Dispatcher) trimRouteCacheLocked(now time.Time) {
	for key, entry := range d.routeCache {
		if !now.Before(entry.expiresAt) {
			d.removeRouteLocked(key)          // ① 先清过期
		}
	}
	for len(d.routeCache) > maxCachedGroups || d.routeCacheWeight > maxRouteCacheWeight {
		var oldest domain.ConvKey
		var expires time.Time
		for key, entry := range d.routeCache {
			if expires.IsZero() || entry.expiresAt.Before(expires) {
				oldest, expires = key, entry.expiresAt    // ② 找最早过期的
			}
		}
		d.removeRouteLocked(oldest)
	}
}
```

**命中时不更新 `expiresAt`**，所以"最早过期"= "最早创建"。这是 FIFO。

不做 LRU 的理由：容量压力来自"群太多"，不是"热点分布不均"；而且 LRU 要在每次命中时加锁改链表，在 50 条/秒的热路径上是不必要的开销。

**容量限制（这是个真实的瓶颈）：**

```go
maxCachedGroups     = 128       // 最多 128 个群
maxRouteCacheWeight = 150000    // 成员数 + 目标连接数
```

一个 5000 人群、每人 1 台设备，权重是 `5000 + 5000 = 10000`：

```
150000 ÷ 10000 = 15 个满员大群
```

**只要有 16 个 5000 人大群同时活跃，缓存就开始互相淘汰。** 被淘汰的群下条消息进来 → 全量重建 → `BatchGetUserRoutes(5000 个 uid)`。

100 个活跃大群时，稳态下几乎每个群每条消息都在重建：

```
100 群 × 66 批/秒 × 5000 个 uid = 3300 万次/秒的 Redis 查询
```

Redis 直接被打穿。**这是这套设计里最先崩的地方，而且不是 MySQL 的问题，是本地缓存容量配小了。**

### 3.11 三重校验，以及它挡不住什么

```go
func (g *Gateway) PushByBlock(...) (attempted, dropped int, missing bool) {
	block, err := g.blocks.Get(key)
	...
	for _, tgt := range block.Targets {
		if seq > 0 && seq <= tgt.MinSeq {
			continue                                   // ① 入群水位
		}
		c, ok := g.GetConn(tgt.ConnID)
		if !ok {
			dropped++
			continue
		}
		if c.BoundUID() != tgt.UserID {
			dropped++                                  // ② 连接归属
			continue
		}
		if expectedApp != "" {
			sessApp := c.SessionSnapshot().AppID
			if sessApp != "" && domain.NormalizeAppID(sessApp) != expectedApp {
				dropped++                              // ③ 租户
				continue
			}
		}
		attempted++
		if !c.Enqueue(frame) {
			dropped++
		}
	}
}
```

**三重校验防的是"发错人"：** ConnID 被复用、跨租户串号、入群前的消息。

**防不住的是"名单本身过期"：**

如果块是 30 秒前算的，这期间有人退群了，他的 `ConnID` 在 Gateway 上仍然是合法连接，`BoundUID` 匹配、`AppID` 匹配、`MinSeq` 也通过。**消息照样会推给他。**

这是越权推送，比"少推"严重得多。`MinSeq` 只挡"入群之前"的消息，挡不住"退群之后"的。

**所以准确的说法是：**

> roomwire 不能证明"退群提交后，所有在途帧都绝不会投递"。它只能把窗口从"整个 TTL"缩到"一次 `GetGroupHeader` 的时间"。

面试时把这句话说出来，比声称"我们有三重校验所以安全"要可信得多。

### 3.12 为什么直播间模式不能用于群聊

直播间走的是 `FanoutModeLocalRoom`：

```go
for _, frame := range frames {
	for _, gw := range d.gateways.AllGateways() {
		attempted, dropped := gw.BroadcastLocalRoom(ctx, scopedKey, frame)
	}
}
```

**注意这是"遍历所有网关逐个 RPC"，不是 Kafka 广播。** 成本是 `G` 次 RPC。

对比一下投递份数：

| 会话 | 有成员的网关 | 广播投递 | 精确投递 | 浪费率 |
|---|---|---|---|---|
| 单聊（2 人） | 2 | 100 | 2 | **98%** |
| 小群（20 人） | 5 | 100 | 5 | 95% |
| 大群（5000 人） | 50 | 100 | 50 | 50% |

**IM 里 90% 的消息是单聊和小群。** 全走广播，绝大部分流量在做无效投递。

除了浪费，还有三个语义缺失：

| 需求 | 群聊 | 直播间 |
|---|---|---|
| 不能漏推 | 必须保证（靠补拉兜底） | 丢一条无所谓 |
| 不能推给已退群的人 | 必须保证 | 没有"成员"概念 |
| 入群前消息不可见 | `MinSeq` 过滤 | 不需要 |
| 未读数 / 已读回执 | 需要 | 不需要 |
| Gateway 重启恢复 | 靠中台重推 | 客户端重新订阅即可 |

`BroadcastLocalRoom` 的实现里**没有 `MinSeq`、没有三重校验、没有块指纹**，就是纯粹的"本地有这个房间就推"。这不是偷懒，是因为直播间**本来就不需要这些语义**。

（直播间也不是没有权限——`handleJoinRoomFrame` 里 `VerifyTenantRoomToken` 校验了租户级房间令牌。区别只是**入房时校验一次**，推送时零校验。）

**所以正解是按会话类型选策略：**

```
单聊         →  PushDirect(connIDs)          精确到连接，2 个目标
小群(≤200)   →  PushDirect(connIDs)          精确到连接，几十个目标
大群(>200)   →  PushByBlock(key)             精确到网关 + 块，2048/块
直播间       →  BroadcastLocalRoom(roomID)   广播到所有网关，本地过滤
```

### 3.13 第三条路：热点公会的订阅索引（已实现）

本节原本是"如果要做订阅索引，难点是什么"的推演。**现在这套机制已经落地了**，实现见 [专题九](./09-热点公会-有序成员变更与版本围栏.md)。这里只保留与 roomwire 的对比，以及当初推演和最终实现的差异。

一个自然的替代设计是：Gateway 本地记 `g:100 → 本机连接集合`，中台记 `g:100 → 有订阅者的网关`。成员上下线时增量维护，推送时只发那几台。

**这个方案的投递份数和 roomwire 完全一样**，不是"广播"。两者的真正差异在：

| | Roomwire（推导式） | 订阅索引（维护式） |
|---|---|---|
| 网关集合从哪来 | 每次从成员表 + 路由表**算** | 变更时**增量改** |
| 中台是否持有状态 | 无（`routeCache` 是可丢弃的推导缓存） | **有**（必须与真实订阅一致） |
| 跨 transfer 实例 | 各算各的，不需要同步 | 需要共享存储或事件同步 |
| 过期后的后果 | **多推**（推给已退群的人） | **漏推**（新上线的人收不到） |
| 成本位置 | 推送时算块 + miss 时传 92KB | 变更时写索引 + 推送时读索引 |

**当初推演的四个难点，最终是这样解决的：**

| 推演中的难点 | 实际实现 |
|---|---|
| 索引存哪？transfer 多实例怎么共享 | 存 **Redis**，所有 key 用 `{guild-directory}` hash tag 压到同一 slot，Lua 原子操作 |
| 加/删顺序（宁可残留不可缺失） | 不靠顺序，靠 **epoch + sequence CAS**：旧实例的写入直接返回 -1 |
| 最后一人判断是竞态的 | **不让 State 判断**。Gateway 自己算 `len(targets) > 0`，只上报结果 |
| 死网关残留 | **ZADD score = now+30** 的租约，每 5 秒续，读取时 `ZREMRANGEBYSCORE` 清理 |

**推演里没料到、实现中必须补的一件事：漏推怎么办。**

订阅索引的固有风险是"新上线的人不在索引里"。roomwire 靠 TTL 重算自愈，订阅索引没有这个自愈能力。

最终的解法不是在索引层补，而是在**投递层加版本围栏**：

```text
消息携带"发号时刻的 member_version"
Gateway 名单版本对不上 → 要么刷新，要么拒投
```

这样"索引过期"不再是"静默漏推"，而是"明确的版本不匹配"——要么修好再推，要么整批丢弃靠 Sync 补。**把不确定的漏推，变成了确定的丢批。**

**订阅索引相对 roomwire 真正省的是什么？**

不是 TTL 重建（roomwire 的 TTL 到期只重算不重传，因为内容寻址下 key 不变）。省的是**每批一次 `GetGroupHeader`**：

```
roomwire 稳态：每批 1 次 GetGroupHeader（MySQL 点查）+ 内存命中
订阅索引稳态：每批 0 次查询，直接读 Redis 的网关集合
```

66 次/秒/群 × 100 个热点群 = 6600 QPS 的 MySQL 点查。**调 TTL 解决不了这个**，因为 `GetGroupHeader` 是用来比对 `member_version` 的，每批都得查。

**决策变量是三个比值，不是网关总数：**

| 变量 | 含义 | 偏向订阅索引 | 偏向 roomwire |
|---|---|---|---|
| `R_msg` | 该群每秒消息数 | 高 | 低 |
| `R_chg` | 每秒跨 0/1 边界的变更数 | 低 | 高 |
| `G_active` | 有成员的网关数 | 大 | 小 |

| 场景 | 建议 |
|---|---|
| 单聊 | 设备路由直推，两种索引都不引入 |
| 冷小群（<200 人） | 设备路由直推，块机制 miss 成本不划算 |
| 高频大群（成员稳定） | 订阅索引更优——索引几乎不动 |
| 成员剧烈变动（游戏房间） | roomwire 更优——不维护索引，变更即换 key |
| 批量变更（解散群、批量踢人） | roomwire 更优——一次 version+1 vs N 次通知 |

**两者可以共存，而且项目里就是这么做的**：订阅索引决定**发给哪些网关**，块决定**发给哪些 connID**。它们不是互斥的架构，是两层不同的索引。

不过热点公会路径没有用块——它直接在 Gateway 本地维护 `targets` 切片，用 `member_version` 做围栏。块的价值在"名单传输"，而热点公会的名单是**常驻**的，不需要每次传。这是第三条路的取舍：**用常驻内存换掉名单传输，用版本围栏补上过期风险。**

### 3.14 面试点

1. **为什么要内容寻址不用编号？** 编号需要"有人通知失效"，内容寻址让缓存自动正确。
2. **32 字节存的是什么？** SHA-256 摘要，不可逆、不含位置信息；线上 JSON 编码后是 110 字节。
3. **为什么不在 PushByBlock 里带 Targets？** 中台不知道网关缓存状态，带就得每条都带 92KB。
4. **miss 之后为什么要重推？** 第一次 attempted=0，消息没发出去。
5. **为什么连续切片会全失效？** 中间插入导致后续所有块内容位移。
6. **为什么要哈希分桶？** 把影响面从 100% 降到 1/N，因为按 UserID 取模不受位置影响。
7. **三重校验够不够？** 不够。它防"发错人"，防不了"名单过期"。
8. **直播间为什么不能用于群聊？** 成本是 G，且缺 MinSeq、校验、重启恢复。
9. **routeCache 为什么是 FIFO 不是 LRU？** 命中不改 `expiresAt`，容量压力来自群数不是热点分布。
10. **最先崩的是哪里？** `maxCachedGroups=128`，不是 MySQL。

---

## 4. 三个模块的共同模式

把三个模块放在一起，会发现三种反复出现的模式。

**模式一：用映射替代查找**

| 问题 | 传统解法 | 本项目的解法 |
|---|---|---|
| 同会话串行 | 加锁 | `hash(key) % shards` |
| 定时器排序 | 最小堆 | `(cur + ticks) % slots` |
| 路由元数据 | 每次传全量 | `sha256(内容)` |

三者都是 O(1) 的确定性映射。**代价都是"失去灵活性"**：分片数不能随便变、精度受 interval 限制、内容不能原地改。

**模式二：不可变 + 内容寻址**

`Block` 不可变，所以：

- 缓存命中可以浅拷贝（共享 `Targets` 底层数组）
- `Install` 可以自校验（重算 SHA-256 比对）
- TTL 重建不重传（内容没变，key 就没变）

**如果块是可变的，这三条全部失效。**

**模式三：单协程私有状态**

`runShard` 的 `pending` map 是函数局部变量，`tick` 的 `due` 切片也是。**没有其他协程能访问，所以不需要任何同步原语。**

这是"用结构消除并发"而不是"用锁管理并发"。

**模式四：用版本替代查询**

这条不在三个单机组件里，但和 roomwire 是同一个思路的延伸，值得放在一起看。

| 问题 | 传统解法 | 本项目的解法 |
|---|---|---|
| 这份名单还能不能用？ | 投递前查一次成员表 | 消息带 `member_version`，比一下 |
| 谁决定踢人生效点？ | 调用方读 `max_seq` 传进去 | 服务端在顺序点上分配 `Boundary` |
| 网关集合怎么保持一致？ | 加锁判断"最后一人" | epoch + sequence CAS，读时再校验 |

roomwire 用 `sha256(内容)` 让缓存**自动正确**；版本围栏用 `member_version` 让名单**自动失效**。两者都在做同一件事：

> **不通知、不查询，让数据结构自己携带"我是否还有效"。**

区别是 roomwire 管的是"元数据块"，版本围栏管的是"权限边界"。详见 [专题九](./09-热点公会-有序成员变更与版本围栏.md)。

---

## 5. 面试速查

**一句话版本：**

> 三个组件都在做同一件事——**把"查找/排序"换成"一次计算"**。
> actor 用 `hash(key)%N` 换掉锁，时间轮用 `(cur+ticks)%N` 换掉堆，roomwire 用 `sha256(内容)` 换掉"通知失效"。

**数字速查：**

| 项目 | 数值 |
|---|---|
| actor 分片数 / 批阈值 | 16 / 50 条 或 15ms |
| actor 吞吐上限 | 分片数 ÷ handler 耗时（16 ÷ 5ms = 3200 批/秒） |
| 时间轮精度 / 槽位 | 100ms / 512 格（一圈 51.2s） |
| 心跳超时 / 重连宽限 | 45s / 10s |
| 块容量 | 2048 目标 × 24B = 49,152 B |
| Key 大小 | 32B 二进制 / 110B JSON |
| 热路径 / 冷路径 | 438 B / 92,344 B（210 倍） |
| 路由缓存 | 10s TTL / 128 群 / 150,000 权重 |
| 连续切片 vs 分桶（插 1 人） | 3/3 失效 vs 1/5 失效 |

**最容易被问倒的三个问题：**

1. **"块过期了推给已退群的人怎么办？"**
   → 普通大群确实挡不住。三重校验只挡入群前，`roomwire.Target` 只有 `MinSeq`、没有 `MaxSeq`，窗口最多 10 秒（`routeCache` TTL）。
   → 热点公会走另一条路：成员变更进 Kafka 有序流，每条消息携带 `member_version`，网关版本不匹配就刷新或拒投。**同一个问题，两条路径两个答案**，见 [专题九](./09-热点公会-有序成员变更与版本围栏.md) 第 1、6 节。

2. **"20 万连接为什么不用 time.AfterFunc？"**
   → 堆锁竞争 + 同时到期的唤醒潮汐。时间轮把推进成本与总任务数解耦。

3. **"16 个 actor 分片够不够？"**
   → 看 handler 耗时。分片数决定并发度，handler 耗时决定单分片吞吐，相乘是上限。

---

## 6. 延伸阅读

- 协议与流式解码：[`docs/01-protocol-协议与流式解码.md`](./01-protocol-协议与流式解码.md)
- Gateway 接入层：[`docs/03-gateway-接入层设计.md`](./03-gateway-接入层设计.md)
- State 连接生命周期：[`docs/05-state-连接生命周期与时间轮设计.md`](./05-state-连接生命周期与时间轮设计.md)
- 分发路线图：[`docs/07-conv-dispatcher-多租户分级分发与会话设计.md`](./07-conv-dispatcher-多租户分级分发与会话设计.md)
- 热点公会（订阅索引 + 版本围栏）：[`docs/09-热点公会-有序成员变更与版本围栏.md`](./09-热点公会-有序成员变更与版本围栏.md)
- 源码：`pkg/actor/shard.go` · `pkg/timingwheel/wheel.go` · `pkg/roomwire/block.go`
