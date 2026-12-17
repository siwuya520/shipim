# 模块三：Gateway 长连接接入层（从 `main.go` 出发，一步步顺完代码与设计）

> **阅读指南**：严格按程序真实调用链从头顺到底——从 `main.go` 启动网关，一路追进 `Start()` → `scanFrameProgress()` & `serveListener()` → `handleEpollRead()` → `StreamDecoder.Feed()` → `dispatchFrame()` → `procQueue` → `runConnProcLoop()` → `processOrderedFrame()`（上行读链 + 单连接保序），再追进 `PushByBlock()` → `Conn.Enqueue()` → `flushLoop()` → `writeFull()` & `Conn.Close()`（下行写链 + 背压），最后收口到系统级设计（慢连接、富媒体、TLS、重连风暴）与 Linux 6.6 Docker 1 万真连接实测。代码块摘出关键路径，完整实现以旁边的源码链接为准。
>
> **如果只想先抓骨架**：读 `0.1`（Gateway 负责什么）和 `0.2`（五套机制分别归谁），再读 `2.4`（上行保序）和 `3.2`（下行保序 + 背压）。这四节就是「网关为什么长这样」的全部答案，其余是细节展开。

---


## 0. 先看全景：Gateway 内部读写双链路

```mermaid
flowchart LR
  subgraph ReadPath["上行读路径（空闲零读协程）"]
    direction LR
    SOCK1["客户端 TCP Socket"] -->|"① Accept + 关Nagle + 非阻塞"| EP["② Linux epoll<br/>EPOLLIN | EPOLLONESHOT"]
    EP -->|"③ EpollWait(256) 批量捞事件"| WCH["④ 缓冲 channel workCh"]
    WCH -->|"⑤ 固定工作池 [8,128]<br/>每协程复用 4KB buf"| HREAD["⑥ handleEpollRead<br/>非阻塞 syscall.Read"]
    HREAD -->|"⑦ 2B 长度头拆粘包/半包"| DEC["StreamDecoder.Feed"]
    DEC -->|"⑧ 仅完整帧刷新 lastFrame"| DISP["dispatchFrame<br/>Ping 直接本地回包"]
    DISP -->|"⑨ 其余命令全部入队"| PROC["procQueue（上限 64 帧）<br/>+ runConnProcLoop 单飞<br/>↑ 单连接上行保序"]
    PROC -->|"⑩ bizSem(512) 节点级并发上限"| ROUTE["processOrderedFrame<br/>Verify / Reconnect / Join / Leave 本地处理"]
    ROUTE -->|"鉴权 / 重连"| ST["State 控制 RPC"]
    ROUTE -->|"发消息 / 补拉 / 已读 / 撤回"| WK["Worker 业务 RPC"]
    ROUTE -->|"进退房"| ROOM["网关本地房间表"]
  end

  subgraph WritePath["下行写路径（空闲零写协程 + 零拷贝扇出）"]
    direction LR
    DISP2["Conv 分发器"] -->|"⑨ 32B指纹 + 1份ImmutableFrame"| RW["⑩ 本地 512块 O(1) LRU"]
    RW -->|"⑪ 核验连接身份、租户、入群水位"| ENQ["⑫ 写队列<br/>256KiB / 256 帧上限"]
    DISP2 -->|"热点公会批次"| GUILD["PushGuild<br/>检查本地成员版本"]
    GUILD -->|"校验连接代数和租约"| ENQ
    ENQ -->|"⑬ 队列空→非空时懒启动"| FLUSH["⑭ 短命 flushLoop<br/>换批无锁 writeFull"]
    FLUSH -->|"⑮ 累计 egressBytes"| SOCK2["客户端 TCP Socket"]
  end
```

---


## 0.1 Gateway 到底负责什么：13 条职责清单

Gateway 接收客户端的 TCP 长连接，并通过内部 RPC 与 State、Worker 交互。下面列出 13 项主要职责。

| #  | 职责            | 具体做什么                                                             | 关键实现                                         |
| -- | ------------- | ----------------------------------------------------------------- | -------------------------------------------- |
| 1  | **接住公网连接**    | `Accept` → `SetNoDelay` → 非阻塞 → 注册 epoll（`EPOLLONESHOT`）          | `serveListener`                              |
| 2  | **字节流还原成帧**   | LTV 增量解码，处理半包和粘包，帧体长度上限 `64KiB-1`                                 | `StreamDecoder.Feed`                         |
| 3  | **单连接上行保序**   | 每连接一条 FIFO `procQueue`，`processing` 单飞保证同时只有一个消费协程                | `enqueueProcFrame` / `runConnProcLoop`       |
| 4  | **节点级限流**     | `bizSem`（默认 512）挡住整个节点的下游调用并发                                     | `runConnProcLoop`                            |
| 5  | **本地鉴权**      | Verify / Reconnect 调 State，成功后把 `Session` 落到连接上                   | `handleVerifyFrame` / `handleReconnectFrame` |
| 6  | **租约续期与本地止损** | 默认每 10 秒分批向 State 续租，明确被吊销或本地租约过期时关连接                             | `renewOnce` / `scanFrameProgress`            |
| 7  | **业务转发**      | Uplink / Sync / Read / Recall → Worker gRPC                       | `handleBizFrame`                             |
| 8  | **本地房间表**     | `rooms` / `connRoom`，Join/Leave，单连接最多 8 个房间                       | `handleJoinRoomFrame` / `BroadcastLocalRoom` |
| 9  | **下行投递**      | `PushDirect` / `BroadcastLocalRoom` / `PushByBlock` / `PushGuild` | 见 3.1                                        |
| 10 | **下行保序与背压**   | `writeQueue` 上限 256 KiB / 256 帧，超限直接踢慢连接                          | `Enqueue` / `flushLoop` / `writeFull`        |
| 11 | **出口计量**      | 累计 `egressBytes`，给 Navigator 算带宽折扣                                | `flushLoop`                                  |
| 12 | **优雅停机**      | `draining` 摘流 → 停 `Accept` → 有序断连                                 | `Stop`                                       |
| 13 | **心跳本地应答**    | `CmdPing` → `CmdPong` 直接回，不鉴权、不落库、不进 `procQueue`；任意完整帧都刷新 `lastFrame` | `dispatchFrame` / `scanFrameProgress`        |

反过来，**Gateway 明确不负责**这些事（面试时这句最容易被追问，说清楚反而加分）：

- **不落库、不分配 `seq`**：消息持久化和会话序号在 Worker 的 Transfer 侧，Gateway 只是搬运工。
- **群权限来自 Worker 和成员存储。** MsgCore 核验发言权限，Transfer 应用有序成员变更。开启热点公会功能时，Gateway 维护本机在线成员快照，并在下行时核对成员版本。
- **不做消息幂等**：`client_msg_id` 去重在 MsgCore 的 Redis 层。
- **不做跨连接排序**：`procQueue` 只保证**同一连接内**上行顺序。会话级顺序靠 Kafka 同分区 + Dispatcher 串行 + `seq`，不是 Gateway 的事。
- **不保证下行必达**：在线推送是尽力而为，超限就踢，漏的靠 `Sync` 补拉。

---

## 0.2 五套机制分别在哪个进程、解决什么

这是整个项目最容易混的一组概念。它们长得很像（都是队列/都是轮子），但归属进程和解决的问题完全不同：

| 机制                             | 在哪个进程                    | 解决什么              | 队列上限                            | 协程模型              |
| ------------------------------ | ------------------------ | ----------------- | ------------------------------- | ----------------- |
| **`procLoop` + `procQueue`**   | **Gateway**              | **单连接内上行保序**      | 64 帧（`MaxPendingFramesPerConn`） | 懒启动，队列空即退出        |
| **`writeQueue` + `flushLoop`** | **Gateway**              | **单连接内下行保序 + 背压** | 256 KiB / 256 帧                 | 懒启动，排空即退出         |
| `actor.MergerPool`             | Worker（`-role=transfer`） | 单会话内**跨连接**合批     | 每 shard inbox 2048              | 16 个固定 shard 协程常驻 |
| `timingwheel`                  | State                    | 海量连接的超时管理         | 单层 512 槽                        | 单 tick 协程         |
| `roomwire`                     | Worker 构建 + Gateway 缓存   | 大群路由元数据压缩         | Gateway 侧 512 块 LRU             | 无独立协程             |

**三句话记住区别：**

1. **Gateway 的两个队列方向相反**：`procQueue` 是「客户端 → 我 → 下游」，`writeQueue` 是「下游 → 我 → 客户端」。它们**不能合并**，因为失败语义不同——上行超限意味着客户端在灌包（攻击/失控），下行超限意味着客户端不读（弱网/卡死），两者都要踢，但计的是不同指标（`droppedSlowConns` vs 直接 `Close`）。
2. **Gateway 的两个队列都只保「单连接」顺序**，不保会话顺序。会话顺序是 Worker 的事。
3. **只有 Gateway 的队列是懒启动的**。`actor` 的 shard 协程是常驻的，因为它要跨连接合批，必须一直活着等 `maxWait` 到期。

---

## 一、从 `cmd/gateway/main.go` 出发：创建并启动独立 Gateway 进程

入口定位：[cmd/gateway/main.go](../cmd/gateway/main.go) · [internal/rpcx/transport.go](../internal/rpcx/transport.go)

```go
// 摘录装配过程，省略错误处理与监听参数。
transport, err := rpcx.LoadTransport(*dev, "gateway")
stateCli, err := rpcx.NewFailoverStateClient(advRPC, *stateGRPC, transport)
workerCli, err := rpcx.NewBalancedWorkerRouterClient(*workerGRPC, transport)
gw := gateway.New(gateway.Config{Biz: workerCli, RequireTenantRoomAccess: !*dev, HotGuilds: *hotGuilds}, stateCli)
grpcSrv := transport.NewServer()
rpcx.RegisterGatewayServer(grpcSrv, gw)
```

- 默认按生产模式启动，内部 gRPC 校验证书和调用角色；本机调试显式使用 `--dev`。公网 TCP LTV 入口和用于回推的内部 gRPC 是两个监听器。独立进程默认 `--max-conn=50000`，开启 epoll。热点公会由 `--hot-guilds` 开启。
- `Gateway` 持有 `conns[connID]`、`blocks`、`rooms`、`connRoom`；`Conn` 持有独立解码器、会话、进度时间戳及读写相关队列。Linux 的整数描述符由 `FDGuard` 管理，epoll 事件以 64 位 `connID` 作为连接身份。
- 独立进程通过 gRPC 调用控制面和 Worker；测试可以给 Gateway 注入内存实现，覆盖相同的接入入口。

---

## 二、顺着 `gw.Start()` 往下追：启动监听、巡检与事件循环

函数定位：[Gateway.Start](../internal/gateway/gateway.go#L551) · [renewOnce / renewBatch](../internal/gateway/gateway.go#L1324) · [scanFrameProgress](../internal/gateway/gateway.go#L1403)

```go
func (g *Gateway) Start() error {
    ln, err := net.Listen("tcp", g.cfg.ListenAddr)
    if err != nil { return err }
    g.ln = ln
    g.addr.Store(ln.Addr().String())

    g.wg.Add(1)
    go g.scanFrameProgress() // ① 完整帧进展与本地租约过期巡检

    if g.cb != nil {
        g.wg.Add(1)
        go g.renewLeasesLoop() // ② 周期性批量续租
    }
    if g.guilds != nil {
        g.wg.Add(1)
        go g.runGuildSubscriptions() // ③ 后台加载和维护热点公会名单
    }
    return g.serveListener(ln) // ④ 启动 epoll 主循环或标准 TCP 读路径
}
```


### 2.1 完整帧巡检与会话续租

#### 1) `scanFrameProgress()` 检查空闲、鉴权期限和租约

```go
// 默认每秒巡检一次，先收集到期连接，再在锁外关闭。
now := time.Now()
cutoff := now.Add(-g.cfg.FrameProgressTimeout).UnixNano()
authCutoff := now.Add(-g.cfg.AuthTimeout).UnixNano()
nowMs := now.UnixMilli()
var stale, leaseExpired []*Conn

g.mu.RLock()
for _, c := range g.conns {
    if c.lastFrame.Load() < cutoff {          // ① 只认完整帧时间，半包不刷新 lastFrame
        stale = append(stale, c)
        continue
    }
    sess := c.SessionSnapshot()
    if sess.UserID == 0 {
        if c.createdAt < authCutoff { stale = append(stale, c) }
        continue
    }
    if sess.LeaseUntilMs > 0 && nowMs > sess.LeaseUntilMs { // 本地租约到期
        leaseExpired = append(leaseExpired, c)
    }
}
g.mu.RUnlock()

// 关键：收集完立刻释放 g.mu.RLock，在锁外执行 Close / KickConnWithNotice（避免 Close 内删 g.conns 拿写锁死锁！）
for _, c := range stale        { c.Close() }
for _, c := range leaseExpired { _ = g.KickConnWithNotice(g.ctx, c.id, 0, domain.KickNotice{Code: 401, Reason: "lease_expired"}) }
```

- **完整帧进度。** epoll 与标准 TCP 路径都只在解出完整帧时更新 `lastFrame`。标准 TCP 路径还会在每次读取前重设 `SetReadDeadline`。半包不会刷新 `lastFrame`，距上一帧超过默认 45 秒后，通常在下一次巡检关闭连接。巡检默认每秒一次，半包占用的总内存见 5.2。
- **鉴权超时。** 未认证连接从建立时起默认有 5 秒完成鉴权，Ping 不延长此期限。
- **本地租约过期。** 已认证连接超过 `LeaseUntilMs` 后，`ActiveSession` 拒绝新业务帧。巡检发现过期时关闭连接，未先被判为 `stale` 的连接会尝试发送 `lease_expired` 通知。
- **锁外关闭。** 先在 `g.mu.RLock` 内收集连接，解锁后再关闭。注销连接时 `Close` 会获取 `g.mu` 写锁。

#### 2) 分批平滑续租：`renewOnce()` → `renewBatch()`（消峰防雪崩 + 单批故障隔离）

```go
// renewLeasesLoop 按 LeaseRenewInterval 周期性触发批量续租，由 Start 拉起，ctx 取消时退出。
func (g *Gateway) renewLeasesLoop() {
	defer g.wg.Done()
	ticker := time.NewTicker(g.cfg.LeaseRenewInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			g.renewOnce()
		case <-g.ctx.Done():
			return
		}
	}
}


func (g *Gateway) renewOnce() {
    nowMs := time.Now().UnixMilli()
    var items []domain.SessionLeaseItem
    var expired []*Conn

    // ① 持 RLock 快扫连接表，把已过期连接与待续租会话分开收集
    g.mu.RLock()
    for _, c := range g.conns {
        sess := c.SessionSnapshot()
        if sess.UserID == 0 { continue }
        if sess.LeaseUntilMs > 0 && nowMs > sess.LeaseUntilMs {
            expired = append(expired, c)
            continue
        }
        items = append(items, domain.SessionLeaseItem{
            AppID: sess.AppID, ConnID: c.id, UserID: sess.UserID,
            DeviceID: sess.DeviceID, Generation: sess.Generation,
        })
    }
    g.mu.RUnlock()

    for _, c := range expired {
        _ = g.KickConnWithNotice(g.ctx, c.id, 0, domain.KickNotice{Code: 401, Reason: "lease_expired"})
    }
    if len(items) == 0 || g.cb == nil { return }

    // ② 按 LeaseRenewBatchSize（默认 512）分批，将多批均匀打散在前 50% 续租周期内
    batchSize := g.cfg.LeaseRenewBatchSize
    numBatches := (len(items) + batchSize - 1) / batchSize
    var pace time.Duration
    if numBatches > 1 {
        pace = g.cfg.LeaseRenewInterval / time.Duration(numBatches*2)
    }
    for start := 0; start < len(items); start += batchSize {
        if g.ctx.Err() != nil { return }
        if start > 0 && pace >= time.Millisecond {
            timer := time.NewTimer(pace)
            select {
            case <-timer.C:
            case <-g.ctx.Done():
                timer.Stop(); return
            }
        }
        end := min(start+batchSize, len(items))
        g.renewBatch(items[start:end]) // ③ 单批独立 RPC，某批失败不影响其余批次
    }
}

func (g *Gateway) renewBatch(batch []domain.SessionLeaseItem) {
    res, err := g.cb.RenewSessions(g.ctx, g, batch)
    if err != nil { return } // 仅放弃本批，下一轮继续重试
    revokedSet := make(map[uint64]struct{}, len(res.RevokedConnIDs))
    for _, cid := range res.RevokedConnIDs {
        revokedSet[cid] = struct{}{}
        _ = g.KickConnWithNotice(g.ctx, cid, 0, domain.KickNotice{Code: 401, Reason: "session_revoked"})
    }
    if res.LeaseUntilMs > 0 {
        for _, it := range batch {
            if _, isRevoked := revokedSet[it.ConnID]; isRevoked { continue }
            if c, ok := g.GetConn(it.ConnID); ok {
                c.extendLeaseIfMatch(it.Generation, res.LeaseUntilMs) // ④ 核对 Generation，防旧续租写回新会话
            }
        }
    }
}
```

- **批量和错峰。** 5 万条会话按 512 条分成约 98 批。正常多批场景的额外等待按半个续租周期均摊，单批不加等待。RPC 串行执行，实际一轮时长还要加上每批 RPC 耗时。
- **回写时校验代数。** `extendLeaseIfMatch` 只给同一代会话更新更晚的截止时间。旧请求的迟到结果可能对应同一连接上的旧会话，代数检查会挡住这次回写。[续租测试](../internal/gateway/lease_renew_test.go)

#### 3) 已经可以直接踢人，为什么还需要续租

Gateway 持有 TCP 连接和本地 `Session`，State 通过 Redis 管理权威设备路由和会话代数。**主动踢线追求尽快关闭旧连接，续租和本地到期负责收敛漏掉的踢线。** 续租成功也会延长 Redis 设备路由的有效期，其他服务才能继续把该设备当作在线目标。

以同一设备的新登录顶掉旧连接为例。旧手机连接在 `gw-1`，新连接在 `gw-2`。State 先更新 Redis 中的路由和代数，再尝试通知 `gw-1` 关闭旧连接。不同设备 ID 可以各持一条在线路由。

| 机制   | 当前实现                                                                                                                                                    |
| ---- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 主动踢线 | 通知到达时，旧网关按 `ConnID + Generation` 找到目标并关闭，通常无需等到下一轮续租。                                                                                                   |
| 待踢记录 | 顶号的路由替换会在 Redis 保存 `PendingKick`。后续同设备 Verify / Reconnect 可以读到仍保留的记录并补踢。当前 `pushKickToRoute` 在找到网关控制句柄后忽略 `KickConnWithNotice` 的返回值，因此待踢记录可能在未确认断连时被清理。 |
| 续租核验 | Gateway 默认每 10 秒批量请求 State。Redis 校验租户、用户、设备、网关、连接和代数，并检查封禁。明确被吊销的连接收到 `session_revoked` 后关闭。RPC 或 Redis 暂时失败时保留原截止时间。                                   |
| 本地到期 | State 默认发放 30 秒租约。假设第 20 秒最后一次续租成功，截止时间为第 50 秒。后续请求持续失败，Gateway 超过这个时间就拒绝新业务帧，并通过本地巡检关闭连接。截止时间取最后一次成功回写的 State 截止时间，取决于批次时机和 RPC 耗时。                    |

本地 TCP 仍存在时，旧会话也可能已经失去业务权限。生产 Worker 有独立的 Redis 会话校验，旧代数的发消息或补拉请求可以在物理断线前被拒绝。同样，Gateway 宕机来不及上报断连时，`GetUserRoutes` 和 `BatchGetUserRoutes` 会过滤已经过期的设备路由。

客户端 `Ping/Pong` 说明 TCP 与 Gateway 可以往返，Gateway 到 State 的续租用于核验会话授权和延长设备路由。租约时长也不同于断线后供重连复用的宽限期。

**三个时钟不要混，它们各管一段**

| 时钟 | 默认值 | 谁刷新 | 到期后果 | 归谁管 |
|---|---|---|---|---|
| `lastFrame` | 45s | 客户端发来**任意完整帧**（心跳或业务帧） | `c.Close()` | Gateway 本地巡检 |
| `createdAt` | 5s | 无法刷新，鉴权成功后不再检查 | `c.Close()` | Gateway 本地巡检 |
| `LeaseUntilMs` | 30s | Gateway → State 的续租 RPC（每 10s） | `KickConnWithNotice(lease_expired)` | State 发租约，Gateway 判定 |

**心跳（`CmdPing`）到底在干什么**

先划清边界：**它不是用来续约的。** 续约是 Gateway 到 State 的内部 RPC，客户端完全感知不到；心跳是客户端到 Gateway 的端到端报文。两者刷新的是两个不同的时钟，见上表。

**一、它解决的是「连接还占着，但已经不能用了」**

Plato 讲义把公网长连接的异常断开归成两类：**被中间设备回收**，和**底层 IP 变了**。前者靠心跳，后者只能靠快速重连 + 状态继承。

| 断开场景 | 谁断的 | 两端能不能感知 | 心跳有没有用 |
|---|---|---|---|
| 运营商为节约成本，周期性清理无收发的连接 | 运营商设备发 FIN | **两端都以为是对方断的**，最难排查 | ✅ 有用 |
| 数据中心多层网关（LB、NAT）清理不活跃连接 | 网关设备发 FIN | 同上 | ✅ 有用 |
| 室内 WiFi ↔ 户外移动信号切换、基站切换 | 链路层重建 | 客户端能感知 | ⚠️ 挡不住，但能更快发现 |
| 高速移动进入其他运营商漫游区，**被分配新 IP** | 网络层 IP 变了 | 客户端能感知 | ❌ 挡不住，传输层必然断 |
| 隧道 / 地铁 / 山区弱网 | 丢包、超时 | 两端都可能是「假活」 | ⚠️ 只能探测，不能阻止 |

关键点：**中间设备回收空闲连接时，是往两端都发 FIN 的**。所以客户端看到「服务端断了我」，服务端看到「客户端断了我」，双方互相甩锅，日志里根本查不出真凶。这是心跳存在的第一性理由——不是为了「测活」，是为了**让链路上永远有包，从根上不给中间设备回收的理由**。

Plato 的原文说得很直白：

> 只要保证在整个链路上周期性的收发一条空消息，即可防止资源的回收，**但前提是消息收发的周期要小于整个链路最小回收周期**。

这句话就是心跳间隔的全部设计依据。周期必须小于「链路上最短的那个空闲回收时间」，而这个时间你控制不了（运营商各地不同、企业网关策略不同），所以只能取一个足够保守的值。

**二、为什么必须客户端发、服务端只回**

Plato 明确否掉了服务端主动发：

> 谁来发送消息，如果是服务端那么每一次都要遍历一遍所有的 socket，这是巨大的耗时，因此只能由客户端主动发起心跳消息。

算一下就清楚：20 万连接，服务端若每 30 秒主动扫一遍全部 socket 发 Ping，就是每秒 6600 次写系统调用，还要处理 6600 次超时判定；而且这个扫描是**集中式**的，一个协程/线程遍历 20 万个 fd，本身就是热点。反过来，客户端各自定时发，成本天然摊到 20 万个客户端上，服务端只做「收到就刷新时间戳」这一件 O(1) 的事。

所以本项目的形状是对的：客户端发 `CmdPing`，Gateway 本地回 `CmdPong`，Gateway 侧**从不主动下发 Ping**。

**三、心跳的三个作用**

1. **刷新 `lastFrame`**，让空闲连接不被 45s 判死。注意：**任何完整帧都会刷新它**，所以活跃用户发消息本身就等于心跳，只有「什么都不发」的连接才需要专门发 Ping。Plato 也把这条写成优化项：「每次收发消息都可以当作一次心跳，来减少心跳次数」。
2. **穿透 NAT / 防火墙**。家用路由器 NAT 表项通常 60s ~ 5min 老化，链路上长时间没有包，中间设备会静默丢弃映射，之后双向都不通，而两端 TCP 状态还都是 `ESTABLISHED`。注意这里有个不对称：**映射被丢弃时不会有任何 FIN**，两端完全无感，只能靠心跳后的 Pong 超时来发现。
3. **让客户端自己确认链路可用**。TCP 半开时客户端本地毫无感知，只有发出 Ping 并等到 Pong 才知道。Plato 把「心跳包的 RTT」直接列进了网关健康度指标，和「消息收发失败率」「重连次数」并列——心跳 RTT 是弱网最灵敏的探针。

**四、为什么 Gateway 本地回、还不进 `procQueue`**

- 心跳没有业务语义，不需要鉴权、落库、查群成员，转发给 Worker 纯属浪费。
- 频率高：以 30 秒一次估算，20 万连接就是每秒约 6600 次。全打到 Worker 上会挤占真正的业务容量。
- 如果进了 `procQueue`，业务帧在等 `bizSem` 时心跳会排在后面，RTT 从 1ms 涨到几百 ms，客户端会误判弱网甚至触发重连。

**五、TCP keepalive 替代不了它**

keepalive 是内核层探测，对端内核回 ACK 即可，**不会让 `Feed` 解出任何帧**，所以 `lastFrame` 不会更新，45s 照样踢。它只能发现「对端主机不可达」，发现不了「对端进程卡死」。而且 keepalive 的默认值是 2 小时，改到分钟级要动系统参数，容器里还经常被镜像默认值覆盖——不如自己在应用层做。

**六、心跳间隔该设多少：从「链路最小回收周期」倒推**

Plato 只给了一条硬约束：**间隔 < 链路上最短的那个空闲回收周期**。这个值你控制不了（各省运营商、各企业网关策略都不同，常见 60s ~ 5min），所以只能取保守值。工程上还要加一条软约束：

```text
客户端心跳间隔 × (1 + 允许连续丢包数) + 抖动 < 服务端判定超时
```

按本项目 45s 判定超时反推：

| 客户端间隔 | 丢 1 个包后的间隔 | 会不会被 45s 判死 | 适用场景 |
|---|---|---|---|
| 30s | 60s | ❌ **会断** | 不成立 |
| 20s | 40s | ✅ 安全 | 推荐值 |
| 15s | 30s | ✅ 还能再扛一次 | 弱网 / 移动端 |
| 10s | 20s | ✅ 余量很大 | 但 20 万连接 = 2 万帧/秒，带宽不划算 |

**这就是为什么「30 秒一次」在本项目里是个危险值**：文档其他章节按 30s 估算流量，但 30s 间隔只剩 15s 余量，客户端一次丢包（地铁、电梯、切基站）就会踩到 45s 线，被服务端当死连接踢掉，用户看到的是「莫名其妙掉线重连」。要么把心跳降到 20s，要么把 `FrameProgressTimeout` 抬到 60s 以上，二选一。

**七、为什么心跳必须加随机抖动**

Plato 给的方案是 `每 5 分钟 + 30s 随机`，原因写在定时器那一节：

> 心跳的定时器维护是一个巨大的开销，它将跟持有的长连接数量保持一致水平扩展，如果在某一段时间有大量的用户登陆，就会导致定时器的触发点出现**潮汐现象**。严重情况下会导致系统直接卡死，因为回调协程被直接唤醒，造成调度潮汐，CPU 利用率被直接拉满。

两个层次的潮汐：

1. **网络层潮汐**：开服、版本更新、机房切换后，20 万客户端在几分钟内陆续登录。如果都从「登录成功」起算 30s，Ping 就按登录批次成簇到达。平均值 6600/s 很安全，尖峰可能是几万/s。
2. **定时器潮汐**：如果每个连接挂一个定时器，这些定时器也会同时到期，回调被同时唤醒。Go 原生 timer 是四叉堆，插入/删除 O(logN)，20 万个定时器在登录潮汐时既有内存开销又有堆调整开销，所以 Plato 换成时间轮 O(1)。

**本项目用的是第三种解法：集中巡检，不给每条连接挂定时器。**

```go
// gateway.go:1405  巡检周期 = min(1s, 45/2, 5/2) = 1s
interval := max(20*time.Millisecond, min(time.Second, g.cfg.FrameProgressTimeout/2, g.cfg.AuthTimeout/2))
ticker := time.NewTicker(interval)
...
for _, c := range g.conns {                 // 一把 RLock 扫全表
    if c.lastFrame.Load() < frameCutoff {   // 只做一次原子读
        stale = append(stale, c)
    }
}
```

- **成本**：20 万次原子读约 10ms，摊到 1 秒里是单核 1% 左右；内存上零额外开销（时间戳本来就在 `Conn` 里）。
- **收益**：没有 20 万个 timer 对象，也没有「定时器同时到期」的调度潮汐。连接再多也只是遍历变长，不会出现回调风暴。
- **代价**：精度只有 1 秒（所以实际断开是 45~46s）；连接数到百万级时单次遍历会到几十毫秒，那时要把 `g.conns` 分片、多协程并行扫。

顺带说清一个容易混淆的点：`internal/state` 里确实有一套时间轮心跳（`HeartbeatTimeout` 默认也是 45s，`resetHeartbeat` → `wheel.Set(hbKey(k), ...)` → 超时 `gw.KickConn`），但它挂在 `Service.HandleFrame` 这条「网关把原始帧直投 State」的路径上，入口是 gRPC `OnFrame`。**当前 Gateway 的 `dispatchFrame` 是本地回 Pong，从不调用 `OnFrame`**，所以这条心跳路径在现网不生效，属于 Plato 式架构的遗留实现。

要区分开：同一个时间轮上还挂着 `leaseKey` 的 10 秒断线宽限倒计时（`HandleDisconnectSession` → `ReconnectLease` → `expireLease`），那条是**活的**，Gateway 断开连接时通过 `OnDisconnectSession` 触发。所以「State 的时间轮在管心跳」这个说法不准确——它管的是**断线宽限**，心跳兜底在 Gateway 的 `lastFrame` 巡检和租约到期。

**八、本项目实际怎么设的（对着代码看）**

| 项 | 值 | 位置 | 能不能配 |
|---|---|---|---|
| `DefaultFrameProgressTimeout` | `45 * time.Second` | `gateway.go:27` | 常量 |
| `Config.FrameProgressTimeout` | 0 时兜底 45s | `gateway.go:452` | 只能改代码 |
| `cmd/gateway/main.go` 构造 `Config` | **没有传这个字段** | `main.go:98` | 也没有 flag / env |
| 巡检周期 | `min(1s, 45/2, 5/2)` = **1s** | `gateway.go:1405` | 随上面两个值联动 |
| 判定条件 | `lastFrame < now - 45s` | `gateway.go:1412` | — |
| 实际断开窗口 | **45s ~ 46s** | 巡检粒度决定 | — |
| 标准 TCP 路径第二道闸 | `SetReadDeadline(now + 45s)` | `reactor_linux.go:270` | 同上 |
| 客户端侧间隔 | **无内置 ticker** | `sdk/client.go` 只有 `Ping(ctx)` | 业务自己定 |

两个结论：

1. **45s 在生产环境是写死的。** 没有 `--frame-timeout` 之类的开关，想调只能改代码重编译。对一个接入层参数来说这不太合理——不同业务（游戏公会战 vs 普通社交）对空闲容忍度不一样，建议补 flag。
2. **两条读路径的超时兜底不完全对称。** epoll 路径（默认）只有 1s 巡检一道闸；标准 TCP 路径（`UseEpoll=false`）的 `readLoop` 每次读前还会 `SetReadDeadline(now + 45s)`，多一道内核级打断。但巡检在两种模式下都跑，所以**最终断开时间都是 45~46s**，差异只是 TCP 模式下阻塞 `Read` 会被内核提前踢醒，不会傻等。注意 `readLoop` 的 deadline 是「每次 `Read` 返回就重置」，所以慢慢滴字节（slowloris）能拖住 deadline，但拖不住 `lastFrame`——巡检照样在 45s 收掉它。

**当前实现的一个空白**：`internal/sdk` 只提供手动 `Ping(ctx)`，没有内置心跳 ticker；Gateway 侧也不主动下发 Ping。所以业务层必须自己定时调用（建议 20s，加 ±20% 抖动），否则纯空闲连接 45 秒后会被 `scanFrameProgress` 关掉。

代码定位：[Gateway 续租](../internal/gateway/gateway.go#L1379) · [State 踢线回调](../internal/state/service.go#L504) · [Redis 路由与会话校验](../internal/infra/redisstore/stores.go#L545) · [Worker 上行会话校验](../internal/msgcore/service.go#L81) · [State 连接生命周期](05-state-连接生命周期与时间轮设计.md)

---


### 2.2 `Start()` 调的第二个函数：`serveListener(ln)`（Linux `EPOLLONESHOT` 主骨架）

函数定位：[reactor\_linux.go](../internal/gateway/reactor_linux.go) · [fd\_guard.go](../internal/gateway/fd_guard.go)（`gateway` 仅支持 Linux，`//go:build linux`）

```go
// 1) 事件数据槽携带 64 位全局唯一 connID（Fd 存低 32 位，Pad 存高 32 位），彻底移除 fdToConn
func makeConnEpollEvent(connID uint64) syscall.EpollEvent {
    lowFd, highPad := EncodeConnIDEvent(connID)
    return syscall.EpollEvent{
        Events: syscall.EPOLLIN | syscall.EPOLLONESHOT | syscall.EPOLLRDHUP,
        Fd:     lowFd,
        Pad:    highPad,
    }
}

// 2) Accept 注册阶段：单次持 fdMu 完成首次 EPOLL_CTL_ADD 与关闭解绑钩子绑定，防注册途中并发 Close 漏删
ev := makeConnEpollEvent(c.id)
err := c.fdGuard.RegisterAndBind(
    func(fd int) error { return syscall.EpollCtl(epfd, syscall.EPOLL_CTL_ADD, fd, &ev) },
    func(fd int) { _ = syscall.EpollCtl(epfd, syscall.EPOLL_CTL_DEL, fd, nil) },
)
```

**为什么要同时做「64 位 `connID` 事件编码」+「`FDGuard` 互斥锁」？（拆解两类 Linux FD 复用竞态）**：

- **竞态 1（已返回旧事件误派发给新连接）**：`EpollWait` 批量捞出事件后，连接 A 关闭释放整数 `fd=7`，内核在 `Accept` 时瞬间把 `fd=7` 复用给新连接 B。若事件只存裸 `fd` 并查 `fdToConn[7]`，旧事件就会误分发给新连接 B。
  - **解法**：`EPOLL_CTL_ADD` 与每次 `EPOLL_CTL_MOD` 都把 64 位 Snowflake `connID` 编码进 `EpollEvent(Fd, Pad)`，`EpollWait` 返回后按 `DecodeConnIDEvent(event.Fd, event.Pad)` 查 `GetConn`；旧连接已关闭或已移除，绝不可能命中复用 `fd=7` 的新连接 B。
- **竞态 2（在途 `syscall.Read` / `EPOLL_CTL_MOD` 与 `Close` 并发导致跨连接串读）**：即便事件查对了旧连接 A，若工作协程正要对 A 执行 `syscall.Read(7)` 或 `EPOLL_CTL_MOD(7)`，同时另一协程对 A 调用 `raw.Close()` 归还 `fd=7` 且被新连接 B 复用，旧协程就会直接把新连接 B 的数据读走（或把 B 的 epoll 注册改坏）。
  - **解法**：引入 `FDGuard`（[fd\_guard.go](../internal/gateway/fd_guard.go)）用同一把 `fdMu` 严格串行化以下三类系统调用：
    1. `RegisterAndBind`：持锁完成首次 `EPOLL_CTL_ADD` 并保存 `detachFn`；
    2. `WithFD`：仅包裹微秒级非阻塞 `syscall.Read` 和 `EPOLL_CTL_MOD`（帧解码、业务派发、`Close` 均在锁外，严防死锁）；
    3. `DetachAndInvalidate`：关闭时先持 `fdMu` 执行 `EPOLL_CTL_DEL` 并将 `fd = -1` 置失效，释放锁后再调用 `raw.Close()`；返回后保证不再有任何协程能通过 `WithFD` 触碰旧 `fd`；
    4. **`TCPConn.Write` 故意不持 `fdMu`**，交由 Go 标准库内部 `poll.fdMutex` 管理，避免慢连接发送缓冲满卡住 `Write` 时阻塞 `Close()`。

**补充：64 位 `connID` 是怎么塞进 epoll 事件的**

两个竞态解决的是不同环节，别混：竞态 1 是「**事件 → 连接**」查错了对象，竞态 2 是「**连接 → fd**」时句柄已被复用。前者靠事件编码，后者靠 `FDGuard`，缺一不可。

Linux `epoll_event.data` 在内核里是个 union（`epoll_data_t`），可以当 `ptr`/`fd`/`u32`/`u64` 用，**内核不解释内容，只负责原样搬运**。

Go 的 `syscall.EpollEvent` 用**最后两个 `int32` 字段**覆盖这 8 字节：`Fd` 是低 4 字节，`Pad` 是高 4 字节。名字叫 `Pad` 是历史遗留——它当年是为了把结构体撑到内核要求的长度而加的字段，但内核确实会把 `data` 的第二个 32 位字原样填进来，**所以它承载的是真实数据，不是无意义的填充**。

各架构的实际布局并不相同，因为内核 `struct epoll_event` 只在 x86-64 上是 packed（12 字节），其余架构是 16 字节：

| 架构 | Go 里的定义 | 结构体大小 | `data` 的 8 字节在哪 |
|---|---|---:|---|
| amd64 / 386 | `Events, Fd, Pad` | 12 | 紧接 `Events`，无额外填充 |
| arm64 / riscv64 / s390x | `Events, _, Fd, Pad` | 16 | 跳过一个 `_` 对齐字段 |
| arm / ppc64le | `Events, PadFd, Fd, Pad` | 16 | 跳过一个 `PadFd` 对齐字段 |

**共同点：`Fd` + `Pad` 永远恰好覆盖 `data` 的 8 字节。** 真正叫「填充」的是那个 `_` / `PadFd` 字段，不是 `Pad`——这是最容易看错的地方。

```go
func EncodeConnIDEvent(connID uint64) (lowFd int32, highPad int32) {
	return int32(uint32(connID)), int32(uint32(connID >> 32))
}

func DecodeConnIDEvent(lowFd int32, highPad int32) uint64 {
	return uint64(uint32(lowFd)) | (uint64(uint32(highPad)) << 32)
}
```

注意 `int32(uint32(x))` 这层看起来多余的转换——**它是必须的**：connID 高 32 位可能 ≥ `0x80000000`，直接转 `int32` 会变成负数；但内核只是原样搬运 4 字节，回来再 `uint32()` 转回去，位模式完全不变，只是 Go 的类型系统需要这一道。

**字节序也不影响正确性**：大端机（如 s390x）上 `data` 的高 4 字节落在低地址，于是 `Fd` 变成高位、`Pad` 变成低位。但 `Encode` / `Decode` 是同一套映射的正反操作——写进 `Fd` 的那 4 字节，读回来还在 `Fd`——位模式原样往返。关键在于**代码从不把 `data` 当成一个 `u64` 整体去读**，否则就会踩到字节序。

**为什么这样就根治了**：fd 是内核分配的「槽位号」，关掉 7 号下一个 `accept` 立刻可能拿回 7 号；connID 是雪花算法生成的 64 位单调值，**永不复用**。旧事件带的是 `A1`，A 关闭时 `g.conns[A1]` 已删，查不到就丢弃；B 的 key 是 `B1`，两者永远不可能相等。

**顺带收益**：`fdToConn` 这张 map 被彻底删除。20 万连接时它本来要存 20 万个条目、每次读事件加锁查一次；现在一张 `g.conns` 同时承担「事件派发」和「遍历」，少一张表、少一把锁、少一处不一致的可能。

> **一句话**：fd 是「句柄」，用完就该还；connID 是「身份」，跟着连接一辈子。把身份当句柄用，就会串流。


**这一站一定要吃透的 5 个核心设计点**：

1. **3 种 `fd` 别搞混 & `connFD` 是怎么从 `raw` 里取出来的**：
   - `listenFD`（1 个，接听端口）、`epfd`（1 个，内核红黑树大管家）、`connFD`（N 个，每 `Accept` 一次新建 1 个，全部挂进同一个 `epfd`）。标准 TCP 路径直接使用 `net.Conn` 读写，传给 `registerConn` 的 `0` 是占位值。
   - **`connFD` 怎么赋值的？** `raw`（`*net.TCPConn`）里面本来就套娃藏着私有字段 `conn -> fd(*netFD) -> pfd(poll.FD) -> Sysfd`（`ln.Accept()` 调内核 `accept4()` 时就存进去了）。因为是小写私有字段，Go 提供了官方口子 `sc.Control(func(fd uintptr) { connFD = int(fd) })`——**Go 标准库在 `Control()` 内部先给 `fd` 加引用锁防并发关闭，再同步调用你的回调函数，亲自把自己藏着的 `Sysfd` 喂进参数 `fd`**，闭包顺手抄给外面的 `connFD`（相比老写法 `tcpConn.File()`，零 `dup`、零额外 fd 开销）。
2. **LT / ET / `EPOLLONESHOT` 与非阻塞模式（快递柜比喻一次吃透）**：
   - **LT（水平触发，默认）**：只要快递柜（内核缓冲）还有字节，每次 `EpollWait` 都反复提醒（最稳绝不漏数据，但多线程不加锁会重复派发）；
   - **ET（边缘触发，`EPOLLET`）**：仅在状态跳变（空→有 / 新包到达）时提醒 **1 次**，没读完剩的数据永远烂在柜里，**必须配非阻塞 + `for` 循环读到 `EAGAIN`**，但**依然防不住**正在读前 40B 时新来 60B 派给第二个协程；
   - **`EPOLLONESHOT`（叠加在 LT/ET 上的独占静默开关）**：`EpollWait` 吐出 `fd=7` 那一刻内核自动把它静默上锁，绝不再派发第二次；直到当前协程彻底读完调 `EpollCtl(EPOLL_CTL_MOD, 7)` 才解锁；
   - **为什么必须非阻塞（`SetNonblock`）？** 阻塞模式下读空内核会死等挂起，32 个玩家发完包就足以把 32 个工作协程全卡死；非阻塞读空瞬间返回 **`EAGAIN`**，立刻 `break` 释放协程服务其他几万玩家！
   - **为什么不加 `EPOLLONESHOT` 会撞出 2 个协程？** 对着上面代码看：`EpollWait` 协程往 `workCh <- c(fd=7)` 塞完立刻转回第 2 圈 `EpollWait`（绝不等工作协程读完）；若第 1 个协程还没把前 40B 读完或刚好又到了后 60B，第 2 圈 `EpollWait` 又会塞第二份 `c(fd=7)` 进 `workCh` 被闲着的第 2 个协程抢走，导致两个协程同时对同一个 `c.decoder.buf` 并发拆包、字节乱序甚至 `[后60B][前40B]` 错位！
   - **ShipIM 的组合是 LT、`EPOLLONESHOT` 和非阻塞读。** 读协程在短读或 `EAGAIN` 后结束本轮并重新启用事件。如果仍有可读数据，LT 会再通知。

| epoll 组合                             | 触发特点                     | 多线程工作池安不安全              | 典型代表                            |
| ------------------------------------ | ------------------------ | ----------------------- | ------------------------------- |
| **单线程 + LT**                         | 有数据就一直通知                 | 单线程无并发                  | Redis                           |
| **单线程 + ET + 非阻塞**                   | 仅变化时通知 1 次，必须读到 `EAGAIN` | 单线程无并发                  | Nginx、Go `netpoller`            |
| **多线程池 + LT/ET（无 ONESHOT）**          | 读一半或来新包就再触发              | **不安全**（2 协程抢读乱流）       | ❌ 避坑反例                          |
| **多线程池 + LT + `EPOLLONESHOT` + 非阻塞** | 触发 1 次即静默，读完 `MOD` 激活    | 同一注册只派发一次，重新启用后仍能读到残余字节 | ✅ **ShipIM `reactor_linux.go`** |

1. **为什么不用 Go 默认 `netpoller`？** Go 标准库虽底层也是 epoll，但每连接仍常驻 1 个读协程 + 4KB 缓冲；1 万连接时，自建 `EPOLLONESHOT` 服务端仅 **40 个固定协程 / 3.12 KB/连 / P99 13.15ms**，Go 默认模式则是 **10,007 协程 / 7.55 KB/连 / P99 295.56ms**。
2. **破除 65535 误区**：服务端单端口靠四元组区分连接不受 65535 限制，容量测试应核对实际的文件描述符上限、监听队列和连接跟踪容量，包括 `ulimit -n`、`fs.file-max`、`somaxconn` 和适用时的 `nf_conntrack_max`。
3. **全网关读缓冲复用**：每个固定工作协程循环外独占 1 块 `4KB buf`（8 核共 32×4KB = 128KB），读完已拷进连接自己的 `decoder`，下一次读取复用这块临时缓冲。解码器累积字节和正文拷贝仍可能申请堆内存。

---


### 2.3 工作池里紧接着调的函数：`handleEpollRead` → `StreamDecoder.Feed`

函数定位：[Gateway.handleEpollRead](../internal/gateway/reactor_linux.go#L167) · [FDGuard](../internal/gateway/fd_guard.go)

```go
// 仅在 fdMu 内做单次微秒级非阻塞 syscall.Read；拆包、业务派发和 Close 全部在锁外
active, _ := c.fdGuard.WithFD(func(fd int) error {
    n, readErr = syscall.Read(fd, buf)
    return nil
})
if !active { return } // 连接已 DetachAndInvalidate，绝不触碰可能被复用的旧 fd
// ... 锁外 c.decoder.Feed(buf[:n]) 与 g.dispatchFrame(c, f) ...

// 读完后在 fdMu 内重新挂回 EPOLLONESHOT（同样携带 64 位 connID）
ev := makeConnEpollEvent(c.id)
active, modErr := c.fdGuard.WithFD(func(fd int) error {
    return syscall.EpollCtl(epfd, syscall.EPOLL_CTL_MOD, fd, &ev)
})
if active && modErr != nil { c.Close() }
```

1. `FDGuard.WithFD` 内执行当前一次非阻塞 `syscall.Read`，锁外把字节交给 `StreamDecoder.Feed`。
2. 凑出完整帧才更新 `lastFrame`。短读或 `EAGAIN` 后结束本轮；`EINTR` 重试。读取错误或 EOF 在锁外关闭连接。
3. 连接仍有效时，在 `FDGuard.WithFD` 内调用 `EPOLL_CTL_MOD` 重新启用事件（重新编码 64 位 `connID`）。关闭时，`FDGuard.DetachAndInvalidate` 先在 `fdMu` 内完成 `EPOLL_CTL_DEL` 并将 `fd` 置为 `-1`，锁外再调用 `raw.Close()`（并发验证见 [fd\_guard\_test.go](../internal/gateway/fd_guard_test.go)）。

低频半包只暂存在解码器里，读协程可以先去处理其他连接。等后续字节到齐后，完整帧进入 `dispatchFrame`。

`StreamDecoder.Feed` 用 LTV 的两字节长度字段判断帧是否收齐。完整帧的正文独立拷贝，剩余半包留到下一次读取。缓冲需要增长时先申请配额，全部消费完成且无残留时释放缓冲。[解码器](../pkg/protocol/frame.go#L247)

---

### 2.4 完整帧之后（上）：`dispatchFrame` → `procQueue` → `runConnProcLoop`（单连接上行保序）

函数定位：[dispatchFrame / enqueueProcFrame / runConnProcLoop / processOrderedFrame](../internal/gateway/gateway.go#L649)

#### 1) 先看问题：为什么不能「解出帧就直接处理」

2.2 / 2.3 里的工作池是**多个协程共享**的。同一条连接的两批字节，完全可能被派给两个不同的工作协程：

```text
时间线（没有 procQueue 的情况）：

客户端连发两条：  [Uplink 消息A] [Sync g:100]
                        │              │
TCP 到达内核：     第一次 EPOLLIN    第二次 EPOLLIN
                        │              │
工作池派发：        协程 #3         协程 #17
                        │              │
                        ├─ 并发调用 Worker.HandleUplink(A)
                        │              └─ 并发调用 Worker.HandleSync(g:100)
                        ▼
                  结果：Sync 的处理可能先于 Uplink 受理
```

`EPOLLONESHOT` 负责同一连接的读事件派发。业务 FIFO 负责按线上字节顺序受理上行帧。即使 Uplink 已返回受理回执，随后处理的 Sync 也仍可能早于 Transfer 落库。

#### 2) 三级结构：分流 → 入队 → 出队

```go
// 第一级：dispatchFrame —— 只做分流，不做业务
func (g *Gateway) dispatchFrame(c *Conn, f protocol.Frame) {
	switch f.Cmd {
	case protocol.CmdPing:
		// 心跳直接本地回包，故意不进队列：
		// 业务队列积压时心跳仍要能立刻回，否则客户端会误判断线
		if id := protocol.RequestID(f.Payload); id != 0 {
			g.replyJSON(c, protocol.CmdPong, struct{}{}, nil, id)
		} else if pong, err := protocol.Encode(protocol.CmdPong, nil); err == nil {
			_ = c.Enqueue(pong)
		}
	default:
		// 其余全部命令（Verify / Reconnect / Uplink / Sync / Join / Leave ...）
		// 一律进单连接 FIFO，保证"客户端发出来的顺序 = 服务端处理的顺序"
		g.enqueueProcFrame(c, f)
	}
}

// 第二级：enqueueProcFrame —— 入队 + 单飞拉起
func (g *Gateway) enqueueProcFrame(c *Conn, f protocol.Frame) {
	if c.closed.Load() { // 锁外先看一眼，省一次抢锁
		return
	}
	c.procMu.Lock()
	if c.closed.Load() { // 锁内复查：排队等锁期间可能已被 Close
		c.procMu.Unlock()
		return
	}
	if len(c.procQueue) >= g.cfg.MaxPendingFramesPerConn { // 默认 64
		c.procMu.Unlock()
		c.Close() // 客户端灌包：不排队、不扩容，直接踢
		return
	}
	c.procQueue = append(c.procQueue, f)
	needStart := !c.processing // 单飞：已有消费协程在跑就不再拉第二个
	if needStart {
		c.processing = true
	}
	c.procMu.Unlock()

	if needStart {
		go g.runConnProcLoop(c) // 注意：必须在解锁之后启动，否则新协程一上来就抢锁会白等
	}
}

// 第三级：runConnProcLoop —— 出队 + 节点级限流
func (g *Gateway) runConnProcLoop(c *Conn) {
	for {
		c.procMu.Lock()
		if c.closed.Load() || len(c.procQueue) == 0 {
			c.processing = false // 队列空了就复位标志并退出，空闲连接零协程
			c.procMu.Unlock()
			return
		}
		f := c.procQueue[0]
		c.procQueue[0] = protocol.Frame{} // 把槽位置零：否则 f.Payload 的底层数组会被这个 slice 一直引用，GC 回收不掉
		c.procQueue = c.procQueue[1:]
		if len(c.procQueue) == 0 {
			c.procQueue = nil // 置 nil 而不是 [:0]：让整个底层数组可回收
		}
		c.procMu.Unlock()

		select {
		case g.bizSem <- struct{}{}: // 全节点最多 512 个并发下游调用
			g.processOrderedFrame(c, f)
			<-g.bizSem
		case <-g.ctx.Done(): // 停机时立刻退出，不再消费
			return
		}
	}
}
```

#### 3) 为什么这么写：五个必须说清楚的点

**① 为什么是「懒启动 + 空即退出」，而不是「每连接一个常驻协程」？**

如果每连接常驻一个 `procLoop`，10 万连接就是 10 万协程，2KB 栈起步就是 200MB，且绝大多数时间在 `select` 上空转。当前写法是：队列空 → `processing = false` → 协程 `return`。**空闲连接的上行协程数是 0**，和 2.2 的「空闲零读协程」是同一个设计哲学。

这也解释了为什么 `Conn` 上要有一个 `processing bool` 而不是用 `sync.Once` 或者 `atomic.Bool`：它和 `procQueue` 必须在**同一把 `procMu` 下读写**，否则会出现「协程 A 判断 `processing==false` 准备退出、协程 B 同时判断 `processing==false` 准备拉起」的双协程竞争——那正好破坏了保序。

**② `MaxPendingFramesPerConn = 64` 是防什么？**

默认上限是每连接 64 个待处理业务帧。客户端发送过快或下游处理变慢时，队列满后继续入队会触发关连接。Ping 走本地应答路径。该阈值约束单连接的积压帧数，解码缓冲与节点内所有业务队列的占用要另算。

**③ `bizSem`（默认 512）是节点级闸门，不是连接级**

`procQueue` 限的是「一条连接能积压多少」，`bizSem` 限的是节点同时处理的非 Ping 帧数，等待信号量的积压仍由各连接的队列管理。两层缺一不可：

- 只有 `procQueue` 时，每条连接仍有一个消费协程。1 万条活跃连接可能同时推进各自的头部请求。加上 `bizSem` 后，默认只有 512 个非 Ping 帧可以同时进入处理逻辑。
- 只有 `bizSem` 没有 `procQueue`：同一连接的帧仍然会并发（不同协程抢到信号量后各跑各的），顺序照样乱。

**④ 队列空时为什么要 `c.procQueue = nil` 而不是 `[:0]`？**

`[:0]` 保留了底层数组。`procQueue` 里存的是 `protocol.Frame`（`Cmd uint16` + `Payload []byte`，一个 slice header 24B，加上对齐约 32B/个）。如果只做 `[:0]`，那个可能已经扩容到 64 容量的数组会一直被 `Conn` 引用，每条连接白占约 2KB，10 万连接就是 200MB 的死内存。置 `nil` 让整个数组可回收，下次 `append` 重新分配（一次 append 的成本远低于常驻内存）。

**⑤ 为什么 `Close()` 要在解锁之后调？**

`enqueueProcFrame` 在 `procMu` 里发现队列超限，先 `Unlock` 再 `c.Close()`。因为 `Close` 内部会走 `FDGuard.DetachAndInvalidate`（拿 `fdMu`）、`g.mu.Lock()`（从 `g.conns` 删除）。Go 的 `sync.Mutex` 不可重入，持 `procMu` 去拿别的锁虽然不会自锁，但会造成**锁顺序反转**：如果另一条路径是「先 `g.mu` 再 `procMu`」，两边就会死锁。统一规则是：**任何 `Close()` 都放在所有业务锁之外**，这和 2.1 里 `scanFrameProgress` 先收集切片、锁外再 `Close` 是同一个道理。

#### 4) 出队之后：`processOrderedFrame` 做最后一道分流

```go
func (g *Gateway) processOrderedFrame(c *Conn, f protocol.Frame) {
	if c.closed.Load() {
		return
	}
	switch f.Cmd {
	case protocol.CmdVerifyReq:
		g.handleVerifyFrame(c, f.Payload) // 首包登录：还没 Session，不能过 ActiveSession
	case protocol.CmdReconnectReq:
		g.handleReconnectFrame(c, f.Payload) // 断线重连：同样不需要已有 Session
	case protocol.CmdJoinRoom:
		g.handleJoinRoomFrame(c, f.Payload) // 房间操作：本地内存表，不走 RPC
	case protocol.CmdLeaveRoom:
		g.handleLeaveRoomFrame(c, f.Payload)
	default:
		// 其余全部是业务帧，必须先过"本地有效会话"校验
		sess, ok := c.ActiveSession(time.Now().UnixMilli())
		if !ok {
			// 未认证 / 租约过期 / 连接已关，统一回 401 再关连接
			g.replyJSONSafe(c, protocol.CmdVerifyAck, domain.VerifyAck{
				Code:    401,
				Message: "unauthenticated or session lease expired",
			}, nil)
			c.Close()
			return
		}
		g.handleBizFrame(c, sess, f)
	}
}
```

普通业务请求先通过 `ActiveSession` 的本地会话检查。

```go
func (c *Conn) ActiveSession(nowMs int64) (domain.Session, bool) {
	if c.closed.Load() {
		return domain.Session{}, false // ① 连接没关
	}
	c.sessMu.RLock()
	sess := c.session // 拷一份快照再解锁，避免持锁做后续判断
	c.sessMu.RUnlock()
	if sess.UserID == 0 {
		return domain.Session{}, false // ② 已完成认证
	}
	// 本地租约截止时间已过，拒绝继续放行任何业务帧
	if sess.LeaseUntilMs > 0 && nowMs > sess.LeaseUntilMs {
		return domain.Session{}, false // ③ 本地租约没过期
	}
	return sess, true
}
```

注意 **Verify / Reconnect 走的是 `case` 分支而不是 `default`**：这两类帧出现的时刻，连接上还没有 `Session`，如果也去过 `ActiveSession`，首包登录永远返回 401。

#### 5) 这一节必须划清的边界

`procQueue` 保证同一条 TCP 连接的**入队帧**按线上顺序处理。Ping 直接应答。下面是另外几层的顺序语义。

| 它不保证                | 实际由谁保证                                       |
| ------------------- | -------------------------------------------- |
| 同一用户两台设备的帧谁先谁后      | 不保证，也不需要——跨设备顺序由 `seq` 决定                    |
| 同一个群里 A 和 B 的消息谁先落库 | Kafka 同分区（`ScopedConvID` 做 key）+ Transfer 串行 |
| 一条消息在客户端看到的最终位置     | Worker 分配的会话 `seq`                           |
| 客户端超时重传后新旧请求的先后     | 服务端按 `client_msg_id` 幂等，顺序由 `seq` 兜底         |

还有一个**有意为之的取舍**：`runConnProcLoop` 在持有 `bizSem` 期间，如果 `processOrderedFrame` 里的 RPC 要 500ms，这条连接的后续帧就在 `procQueue` 里干等。Worker 整体变慢时，多条连接的待处理队列都可能积压。队列满后继续入队会关闭这条连接，节点级并发仍由 `bizSem` 限制。

---

### 2.5 完整帧之后（下）：请求关联、权限与房间操作

2.4 讲的是「帧怎么排队、按什么顺序被处理」。这一节讲「轮到某一帧时，具体怎么处理、回包怎么对上号」。

函数定位：[Gateway.processOrderedFrame](../internal/gateway/gateway.go#L721) · [handleBizFrame](../internal/gateway/gateway.go#L804) · [请求关联字段](../pkg/protocol/request_id.go) · [SDK 等待表](../internal/sdk/client.go)

| 命令                            | 处理位置                               | 回包规则                                   |
| ----------------------------- | ---------------------------------- | -------------------------------------- |
| Ping                          | Gateway 本地应答（**不进 `procQueue`**）   | 新 SDK 的 Pong 回传请求编号，旧 Ping 仍收到空载荷 Pong |
| Verify / Reconnect            | 调 State 校验并绑定，Gateway 保存本地 Session | 回传原 `request_id`；并行或迟到响应由 SDK 按请求及连接匹配 |
| Uplink / Sync / Read / Recall | Gateway 校验本地有效会话，再调 Worker         | 请求响应带 `request_id`；多端已读推送不带该字段         |
| Join / Leave Room             | 按连接顺序在 Gateway 本地处理                | 生产房间票据绑定租户、用户和房间；发布频道消息前须入房            |

没有 `request_id` 的旧请求仍保留旧回包形状。先升级 Gateway，再升级 SDK，避免新 SDK 等不到相关响应。

**为什么 `request_id` 必须由 Gateway 原样回传？** 客户端可能在同一条连接上并发等待多个请求。入队的业务帧仍按 FIFO 处理，本地应答和服务端主动推送可以穿插。`request_id` 是客户端等待表的键——`correlatedReply` 从请求 payload 里抠出它，再塞进响应帧。丢了它，客户端就无法把响应配回对应的 `Future`，只能靠超时重试。注意它**不是幂等键**：重试时客户端会换一个新的 `request_id`，幂等靠 `client_msg_id`。

---

## 三、下行写链：中台推消息给网关，怎么一路写到客户端网卡？

中台编码 `ImmutableFrame` 后按目标复用，同一条推送数据无需为每个连接重新编码；每连接仍有独立写队列和背压。


### 3.1 Gateway 的四个下行入口

- **私聊、小群和业务直推**走 `PushDirect(ctx, connIDs, frame)`。[直推入口](../internal/gateway/gateway.go#L1189)
- **直播频道**走 `BroadcastLocalRoom(ctx, roomID, frame)`，按本机 `g.rooms[roomID]` 向订阅连接广播。[房间广播](../internal/gateway/gateway.go#L1083)
- **普通大群**默认走 `PushByBlock`。Worker 比对群头的成员版本后选路由块，Gateway 按块校验连接身份、租户和入群下界。[路由块推送](../internal/gateway/gateway.go#L1210)
- **已切流的热点公会**走 `PushGuild`。State 登记目标 Gateway，Worker 直接推送，Gateway 核对批次版本与本地名单，再校验目标连接的身份、代数和租约。版本落后时短暂等待刷新，名单超前或等不到可用版本时丢在线帧，客户端可按权限补拉。[热点公会投递](../internal/gateway/guild.go#L426) · [预热与切流](07-conv-dispatcher-多租户分级分发与会话设计.md#第-4-站热点公会预热与切流)

以下摘录 Roomwire 路径。

```go
func (g *Gateway) PushByBlock(_ context.Context, key roomwire.Key, convID string, seq int64, frame protocol.ImmutableFrame) (attempted, dropped int, missing bool) {
    block, err := g.blocks.Get(key) // 查本地 512 块 O(1) 双向链表 LRU；缺块返 missing=true 触发中台 InstallBlock 自愈
    if err != nil || block.ConvID != convID { return 0, 0, true }
    expectedApp := domain.ParseConvKey(convID).AppID // block.ConvID 为 "<app_id>|<conv_id>" 作用域键，防多租户碰撞
    for _, tgt := range block.Targets {
        if seq > 0 && seq <= tgt.MinSeq { continue } // 核验 1：不推入群可见下界之前的老消息
        c, ok := g.GetConn(tgt.ConnID)
        if !ok || c.BoundUID() != tgt.UserID { dropped++; continue } // 核验 2：连接当前绑定用户仍与目标一致
        if expectedApp != "" && c.SessionSnapshot().AppID != "" && domain.NormalizeAppID(c.SessionSnapshot().AppID) != expectedApp {
            dropped++; continue // 核验 3：租户边界强隔离
        }
        attempted++
        if !c.Enqueue(frame) { dropped++ } // ← 紧接着往下看 Conn.Enqueue
    }
    return attempted, dropped, false
}
```


### 3.2 顺着 `PushByBlock` 往下追：`Conn.Enqueue` → `flushLoop` → `writeFull` & `Conn.Close`

函数定位：[Conn.Enqueue / queueFrame](../internal/gateway/gateway.go#L252) · [flushLoop](../internal/gateway/gateway.go#L301)

```go
// Enqueue 进入 enqueueFor。热点公会还在 enqueueFor 内核对目标会话。
func (c *Conn) Enqueue(frame protocol.ImmutableFrame) bool {
    return c.enqueueFor(frame, domain.UserKey{}, 0)
}

func (c *Conn) queueFrame(frame protocol.ImmutableFrame) (accepted, slow, flush bool) {
    c.writeMu.Lock()
    defer c.writeMu.Unlock()
    if c.closed.Load() { return false, false, false }
    if len(c.writeQueue) >= MaxWriteQueueItems || c.writeBytes+frame.Len() > MaxWriteQueueBytes {
        return false, true, false // 返回后由 enqueueFor 锁外关闭慢连接
    }
    c.writeQueue = append(c.writeQueue, frame)
    c.writeBytes += frame.Len()
    flush = !c.flushing
    c.flushing = true
    return true, false, flush // 需要时由 enqueueFor 启动 flushLoop
}

func (c *Conn) flushLoop() {
    for {
        c.writeMu.Lock()
        if c.closed.Load() || len(c.writeQueue) == 0 {
            c.flushing = false; c.writeMu.Unlock(); return // 排空立刻退出释放协程栈
        }
        batch := c.writeQueue                // 换批无锁写出：一次摘走整批立刻解锁，不阻塞上游 Enqueue
        c.writeQueue = nil; c.writeBytes = 0
        c.writeMu.Unlock()

        for _, frame := range batch {
            if c.closed.Load() { return }
            _ = c.raw.SetWriteDeadline(time.Now().Add(DefaultWriteTimeout)) // 20s 写超时防死链
            n, err := writeFull(c.raw, frame.Bytes()) // ← 紧接着看 writeFull
            if n > 0 { c.gw.egressBytes.Add(int64(n)) } // 累计下行字节，供 Navigator 算带宽折扣
            if err != nil { c.Close(); return }
        }
    }
}

func writeFull(w net.Conn, data []byte) (int, error) {
    // 必须循环写完！写入循环推进已发送的字节数，遇到底层错误后停止
    total := 0
    for total < len(data) {
        n, err := w.Write(data[total:])
        total += n
        if err != nil { return total, err }
    }
    return total, nil
}

func (c *Conn) Close() {
    c.closeWithFinalFrame(protocol.ImmutableFrame{})
}
```

`closeWithFinalFrame` 先用 CAS 保证只关闭一次；再由 `FDGuard` 解除 epoll 注册并使 fd 失效，清理连接队列，以短写超时处理待发帧或踢线帧，然后关闭 TCP 连接。已认证连接会携会话快照上报断连。

### 3.3 上行队列与下行队列对照（最容易混的一组）

两条链的结构几乎一模一样（都是「有界队列 + 单飞标志 + 懒启动消费协程」），但语义完全不同：

| 维度       | `procQueue` / `runConnProcLoop`   | `writeQueue` / `flushLoop`         |
| -------- | --------------------------------- | ---------------------------------- |
| **方向**   | 客户端 → 网关 → 下游                     | 下游 → 网关 → 客户端                      |
| **保护锁**  | `procMu`                          | `writeMu`                          |
| **单飞标志** | `processing`                      | `flushing`                         |
| **上限**   | `64` 帧（`MaxPendingFramesPerConn`） | `256 KiB` 或 `256` 帧（先到先算）          |
| **超限动作** | `c.Close()`，不计慢连接指标               | `droppedSlowConns++` 后 `c.Close()` |
| **超限含义** | 客户端**灌包**（失控/攻击）                  | 客户端**不读**（弱网/卡死/零窗口）               |
| **外部限流** | `bizSem`（节点级 512）                 | 无（每条连接独立写，靠上限兜底）                   |
| **消费内容** | 可变 `Frame`（含 `Payload []byte`）    | 不可变 `ImmutableFrame`（可跨连接共享）       |
| **保序对象** | 单连接内**上行**顺序                      | 单连接内**下行**顺序                       |
| **协程寿命** | 队列空即退出                            | 排空即退出                              |

**当前字节预算覆盖什么？**

上行按单连接队列帧数和全节点业务并发限制。解码残留字节与已经排队的 `Payload` 没有整机字节配额。下行的 256 KiB 限制作用于 `writeQueue`，`flushLoop` 已摘走并正在写出的批次单独持有。

---

## 四、结合本项目的 TCP 高频八股 & 系统级架构设计


### 4.1 结合 Gateway 必问的 6 个 TCP 底层八股（每条直接对应项目痛点）

1. **三次握手 & 半/全连接队列（对应重连风暴建连超时）**
   - **为什么不是两次握手？** 防止客户端发出的历史滞留旧 `SYN` 绕半天突然到达服务端，若两次握手直接建立连接，服务端会白白分配内核资源傻等死连接；
   - **半连接队列（`tcp_max_syn_backlog`）与全连接队列（`somaxconn`）**：收到 `SYN` 进半连接队列，收到第 3 次 `ACK` 移入全连接队列等业务 `Accept()` 取走。5 万人重连风暴时如果 `somaxconn` 太小或 `Accept` 慢，全连接队列打满会直接丢 `ACK` 导致玩家建连超时。
2. **四次挥手、`TIME_WAIT(2MSL)` vs 线上大量 `CLOSE_WAIT`（对应连接泄漏排查）**
   - **为什么主动关闭方必须等 `2MSL`？** ① 确保最后发出的 `ACK` 如果丢了，还能收到对端重传的 `FIN` 并再回一次 `ACK`；② 让本次连接滞留在公网上的旧迷路包自然消亡，防止新连接复用同一四元组串到脏数据；
   - **线上突然出现大量 `CLOSE_WAIT` 怎么回事？** 说明服务端（被动关闭方）收到了客户端发来的 `FIN`，但**业务代码迟迟没调 `conn.Close()`**（比如忘写 `Close()` 或锁死锁卡住了）。排障直接 `ss -antp | grep CLOSE-WAIT` + `pprof goroutine?debug=2` 定位卡在哪一行。咱们网关在 `EPOLLRDHUP`、`Read()==0` 和 `Write` 失败时都会立刻调 CAS 幂等的 `c.Close()`，杜绝 `CLOSE_WAIT` 泄漏。
3. **MTU(1500B) → MSS(1460B) → 粘包/拆包 & 为什么关 Nagle**
   - 以太网单帧最大传输单元 **MTU = 1500 字节**，扣掉 20B IP 头 + 20B TCP 头 = **MSS = 1460 字节**。超过 1460B 的大包（如 64KB）必被拆成约 45 个分段（所以需要 `StreamDecoder` 拼半包）；小于 1460B 的小包（IM 心跳 4B、聊天 200B）若开 Nagle 撞上对端 Delayed ACK 会互相死等 **40～200ms**（所以 `Accept` 后必设 `SetNoDelay(true)`）。
4. **流量控制（`rwnd`）vs 拥塞控制（`cwnd`）—— 慢连接 256 KiB 被踢的底层原因！**
   - **流量控制（防撑爆对端）**：靠接收方通告的滑动窗口 `rwnd`。当弱网/卡死客户端不调 `Read` 时，它的接收缓冲满 → 通告 **`rwnd = 0`（零窗口）** → 网关内核发送缓冲迅速被顶满 → `flushLoop` 阻塞在 `Write` → 网关应用层 `c.writeQueue` 积压触及 **`256 KiB / 256帧`** 触发主动踢断保整机！
   - **拥塞控制（防打爆公网链路）**：靠发送方维护的 `cwnd`（慢启动指数翻倍 → 达阈值 `ssthresh` 进拥塞避免线性增长 → 收到 3 个重复 ACK 触发快重传 & 快恢复减半；若发生超时重传 RTO 则把 `cwnd` 打回 1）。实际发送窗口取 `min(rwnd, cwnd)`。
5. **TCP 队头阻塞（HOL）& 切网断连（为什么 `State` 要做 10s 重连租约，战斗服用 KCP/QUIC？）**
   - TCP 保证字节流严格按序：一旦第 1 个分段在公网丢包，后面已经到达网卡的第 2～10 个分段会被内核死死卡住不交给 `Read()`，直到第 1 个包重传成功（弱网高抖动）；
   - 且 TCP 强绑定四元组，手机从 WiFi 切 4G 换了源 IP 必然断连（这就是咱们 `State` 做 **10s 宽限租约 + `prev_conn_id` 跨网关无缝接管** 的原因；实时帧同步游戏战斗则常在 UDP 上叠 KCP 或用 QUIC 的 Connection ID 实现切网不断连、独立流无队头阻塞）。
6. **TCP 已经有 ACK 和超时重传了，为什么 IM 应用层还要做 `client_msg_id` 幂等和超时重传？**
   - TCP 的 ACK 只证明**字节到达了对方操作系统内核的接收缓冲区**，**不证明**业务进程读出来了、也不证明写进 Kafka/MongoDB 了。例如内核回 TCP ACK 之后，业务进程还可能在写入 Kafka 前退出。应用层用 `UplinkAck` 确认受理。调用方重试时沿用 `client_msg_id`，服务端按这个业务键去重。

### 4.2 网关级系统架构设计补齐

1. **为什么慢连接直接踢断、服务端不做下行超时重传？**  
   服务端若为 10 万在线连接为每条群消息维护应用层 ACK 重传队列，弱网广播会瞬间把内存打爆。IM 遵循**推拉结合**：上行超时后，调用方可以沿用 `client_msg_id` 重试。下行推送尽力而为，待写队列超限时关闭慢连接。在可见范围内的已持久化消息可通过 `Sync` 分页补拉。
2. **富媒体分离、TLS 卸载与优雅停机防重连风暴**：
   - **富媒体**：图片/语音/视频走独立 HTTP 上传 OSS+CDN，长连接只发几百字节 JSON URL，绝不堵死 64KB 帧上限和网关带宽；
   - **TLS**：当前 Gateway 接入实现为 TCP LTV；公网加密属于部署设计，需与客户端接入方式一起验证。生产内部 gRPC 已启用双向 TLS。
   - **优雅停机与重连风暴**：`Gateway.Stop()`（[Gateway.Stop](../internal/gateway/gateway.go#L576)）先置 `draining=true` 摘流再停 `Accept`、有序断连；工程上可在客户端加**指数退避 + 随机抖动**错峰；当前 SDK 优先尝试候选列表，防惊群雪崩。

---


## 五、Linux 6.6 Docker 10,000 真连接历史 A/B 实测 & 面试口述

> **历史验收记录。** 2026-12-02 的 Docker Desktop Linux/amd64 联调通过了全量竞态测试，进程 `/proc/<pid>/fdinfo` 可见 `EPOLLONESHOT`。下表为历史 10,000 连接 A/B 记录。

> 实测环境：服务端独立进程隔离统计，Linux 6.6 容器限 `--cpus=8`、`ulimit -n 65536`，10,000 条真实鉴权 TCP 长连接，95% 正常收包 + 5% 故意不读慢客户端（开关 `-epoll` A/B 对比）

| 实测指标（纯 Gateway + State 服务端）      | **Linux `EPOLLONESHOT` (`-epoll=true`)** | **标准 Go `netpoller` (`-epoll=false`)** | 实测提升                       |
| -------------------------------- | ---------------------------------------: | -------------------------------------: | -------------------------- |
| **10,000 空闲连接服务端协程数**            |         **`40` 个（`+0` 增量，`0.000` 协程/连）** |  `10,007` 个（`+10,000` 增量，`1.000` 协程/连） | **协程降 99.6%（250 倍）**       |
| **10,000 连接堆内存增量（`HeapAlloc`）**  |            **`+30.51 MB`（`3.12 KB/连接`）** |              `+73.78 MB`（`7.55 KB/连接`） | **内存省 58.6%**              |
| **9,500 正常连接 × 10 波次真实广播**       |    **`345,823` 帧/秒（`85.75 MB/s`，275ms）** |      `233,652` 帧/秒（`57.94 MB/s`，407ms） | **吞吐提升 +48.0%**            |
| **端到端 TCP 广播延迟 P50 / P95 / P99** |     **`6.24ms` / `11.30ms` / `13.15ms`** |    `83.68ms` / `289.63ms` / `295.56ms` | **P99 暴降 95.6%（快 22.5 倍）** |
| **慢连接背压后服务端协程数**                 |                          **`40` 个（零泄漏）** |                              `9,549` 个 | 无协程暴涨与泄漏                   |

- **8 核 16 GiB 怎么定 `MaxConn`**  
  独立 Gateway 默认最多 5 万连接。上面的历史数据覆盖 1 万连接和指定广播负载，用于比较 epoll 与标准读协程的开销。生产容量需在目标机型上分别观察 Go 堆、进程与容器内存、TCP 缓冲、鉴权重连和活跃群扇出，再按延迟和容灾要求留余量。不能由空闲堆增量直接推出 20 万连接容量。
- **1 万真连接压测怎么测的（口语版）**：
  > 我在 Linux Docker 里限死 8 核并把 `ulimit -n` 调到 65536，把网关服务端和压测客户端拆成两个独立进程防止数据互相污染。压测端并发建 1 万条走完真实鉴权的 TCP 长连接，其中 95% 正常收包、5% 故意不读模拟弱网慢客户端，先测空闲时服务端的纯协程数和堆内存，再发 10 波广播靠帧里埋的时间戳算端到端 P99 延迟，最后打一波突发流量验证慢客户端被精准踢断且无协程泄漏，同一套环境开关 `-epoll` 跑 A/B 对照得出结论。

### 5.1 单连接解码缓冲按需分配

`newConn` 为连接创建空解码器并绑定 Gateway 的共享读缓冲预算。初始 `buf` 为 `nil`，没有收到数据或已消费完全部字节的连接不持有解码字节数组。连接对象、队列正文和内核套接字缓冲各有内存开销。

epoll 的 4 KiB 临时读缓冲由每个读工作协程复用。8 核配置下按 32 个读工作协程计算，这部分约 128 KiB。标准 TCP 模式的 `readLoop` 每条连接持有 4 KiB 临时读缓冲。[epoll 工作池](../internal/gateway/reactor_linux.go#L41) · [标准 TCP 读循环](../internal/gateway/reactor_linux.go#L264)

### 5.2 当前半包与鉴权前保护

- **共享解码预算。** 默认每个 Gateway 的解码缓冲记账上限为 256 MiB。扩容前申请额度，额度不足时关连接。预算统计解码器持有的切片容量，扩容期间的旧数组、业务队列中的完整帧正文和内核缓冲有各自的内存开销。
- **鉴权前限额。** 默认最多同时保留 5,000 条未鉴权连接，鉴权前帧体长度上限为 4 KiB，握手期限为 5 秒。鉴权后的帧体上限保留 `64 KiB - 1 B`，以兼容现有的大帧上行。
- **统一巡检。** 已鉴权连接的未完成帧按普通的完整帧进度超时处理，默认 45 秒。连接表由一把读写锁保护，巡检只收集到期连接，关闭和续租 RPC 在锁外执行。

代码定位：[解码缓冲](../pkg/protocol/frame.go#L247) · [Gateway 配置](../internal/gateway/gateway.go#L72) · [连接巡检](../internal/gateway/gateway.go#L1403) · [上行正文限制](../internal/msgcore/service.go#L29)

---

## 六、面试速答：Gateway 负责什么 / 两个队列怎么讲

### 6.1 「你们网关负责什么？」（30 秒版）

> 网关承载客户端 TCP 长连接，并把会话控制交给 State、业务处理交给 Worker。
>
> **接连接。** Linux epoll 用 `EPOLLONESHOT` 和固定读工作池复用读取协程。历史 1 万连接测试中，epoll 模式服务端共 40 个协程。  
> **解协议。** LTV 长度前缀增量解码，处理半包和粘包。帧体按鉴权状态限长，所有连接的解码缓冲共享预算。  
> **管会话。** Verify / Reconnect 由 State 确认。Gateway 每 10 秒分批续租，主动踢线负责快速撤销，续租拒绝和本地到期兜底。Worker 另做权威会话和业务权限校验。  
> **转发和投递。** 非 Ping 上行帧按单连接 FIFO 处理。下行支持直推、房间广播、Roomwire 块、热点公会四种入口，每连接保持独立写队列。
>
> Transfer 负责消息持久化和分配会话序号。热点公会的 Gateway 用本机名单版本做在线投递校验。

### 6.2 「为什么要两个队列？」（追问版）

> 因为上行和下行是两个方向，失败语义不一样。
>
> **上行 `procQueue`**：`EPOLLONESHOT` 只保证同一个 fd 不被两个协程同时读，但管不了「读完之后的业务处理顺序」。同一条连接的两帧可能落到两个工作协程，`Uplink` 和紧跟的 `Sync` 就可能并发处理。即使 FIFO 已保住受理顺序，消息还是要等 Transfer 落库后才能同步到。所以每连接一条 64 帧的 FIFO，加一个 `processing` 单飞标志，队列空就退出协程——空闲连接零协程。超 64 帧说明客户端在灌包，直接踢。
>
> **下行 `writeQueue`**：上限是 256 KiB 或 256 帧，先到先算。帧数防的是「4 字节心跳堆 6 万帧炸切片」，字节数防的是「大 Sync 响应撑爆内存」。超限说明客户端不读——弱网或者零窗口——计一次 `droppedSlowConns` 然后踢。
>
> 两者都只保**单连接内**顺序。会话级顺序不在网关：靠 Kafka 同分区（`ScopedConvID` 做 key）+ Transfer 串行 + Worker 分配的 `seq`。

### 6.3 「网关做限流吗？」（陷阱题）

> Gateway 的 `bizSem` 默认允许 512 个非 Ping 帧同时进入处理逻辑，涵盖 State 或 Worker RPC 以及本地房间操作。单连接排队帧数另有上限。
>
> Gateway 先核对本地连接会话，MsgCore 再校验会话、发送者的群成员资格和禁言状态，并处理消息内容。若要按用户限制每秒发送次数，需要额外的业务策略。

---
