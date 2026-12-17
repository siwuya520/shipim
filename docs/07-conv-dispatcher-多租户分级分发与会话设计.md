# 模块七：Conv & Dispatcher 多租户分级分发与会话管理（从 `main.go` 出发，顺完消息扇出与缓存一致性）

> **阅读指南**：接上 `CommitBatchTx` 提交后的处理。先分清摘要投影与在线分发，再跟着 `OnCommittedBatch → TrySubmit → handleLargeGroupMergedBatch` 看私聊、小群、长期大群与直播频道分别怎么推。

---

## 0. 先看全景：落库消息进门后的完整分发路线图

```mermaid
flowchart TB
  TR["MongoDB Timeline 已提交"] --> INDEX["projection_due_at 待投影"]
  INDEX --> PROJ["后台 ProjectRange<br/>MySQL 摘要或稀疏 @"]
  PROJ --> MARK["推进 projected_seq"]
  TR --> DISP["OnCommittedBatch<br/>有界在线分片队列"]
  DISP -->|"私聊 / 小群"| DIRECT["查多端 Redis 路由<br/>按网关 PushDirect"]
  DISP -->|"大群 / 频道"| ACTOR["按租户会话分片<br/>TrySubmit 合批"]
  ACTOR -->|"长期大群"| BLOCK["成员版本 + 脏用户 + TTL<br/>Roomwire 内容寻址路由块"]
  ACTOR -->|"直播频道本地房间模式"| ROOM["BroadcastLocalRoom<br/>网关按本机房间表下发"]
  DISP -.->|"队列满丢在线通知"| SYNC["客户端可按权限补拉持久历史"]
  ACTOR -.->|"队列满"| SYNC
  BIZ["业务服 game 角色"] -->|"BizGroupPush"| DIRECT
```

---

## 一、从 `cmd/worker/main.go` 出发：创建 `Dispatcher` 与 16 分片合批池

入口定位：[cmd/worker/main.go](../cmd/worker/main.go) · [internal/conv/dispatcher.go](../internal/conv/dispatcher.go)

```go
dispatcher := conv.NewDispatcher(conv.Config{
    LargeGroupThreshold: 200,
    ActorShards:         16,
    ChangeMergerBatch:   50,
    ChangeMergerWait:    15 * time.Millisecond,
}, bundle.Convs, bundle.Routes, gwPool)
msgSvc.SetDownlinkHook(dispatcher)
pipe := transfer.NewDurable(bundle.Bus, bundle.Timeline, dispatcher)
```

- **投影与 256 槽分片互斥锁**：`StartProjectionRecovery` 独立扫描 `projection_due_at` 待投影会话（绝不触碰 `writer_epoch`）。`Dispatcher` 将会话权限字段（`min_seq`/`max_seq`/`member_status`/`membership_version`）与摘要投影字段（`summary_seq`/`last_msg_*`/`unread_at_count`）物理分离：私聊和小群通过 `ApplyConvSummary` 做成员级 CAS 写扩散（中途宕机重放绝不双计 `@`，也不会覆盖踢群/重入群权限）；超过 200 人单向升级为大群读扩散（`DiffusionWrite -> DiffusionRead` 只升不降，维护会话级 `ConvHead` 摘要 + `im_conv_mentions` 稀疏 `@` 表，踢群时冻结离群前可见快照）。进程内通过按 `ConvKey` 哈希的 **256 槽分片锁 `projLocks`** 保证同一会话的实时投影与后台补偿投影严格串行，同时允许不同会话 256 路完全并发。
- **在线分发**：按 `app_id|conv_id` 进有界分片队列。队列满时记录丢批数并放弃本次在线通知，Timeline 仍可补拉。业务服 `BizGroupPush` 是在线直推，它自身没有聊天历史。

---

## 二、顺着 `OnCommittedBatch` 往下追：小群直推 → 大群合批 → 房间广播

### 第 1 站：`OnCommittedBatch` → `processOnlinePushBatch`

1. 私聊按参与者查 Redis 在线设备，包含发送者的其他设备（Sendbox）；同一批帧按目标网关聚合。
2. 小群按群成员和入群可见序号切批。刷新群头版本有助于识别踢人、退群以及成员变更；历史访问由 MySQL 可见上下界裁剪。
3. 达到读扩散条件的大群，或直播频道本地房间模式，走合批池。频道在生产入口需先通过租户房间票据完成入房，才能发言。

### 第 2 站：`MergerPool.TrySubmit` → `runShard`（有界队列与降级）

函数定位：[pkg/actor/shard.go](../pkg/actor/shard.go)

- 在线分发用非阻塞 `TrySubmit`，单分片协程维护自己的待合批列表。默认到 50 条或由 15ms 定时器触发刷批；15ms 是聚合参数，下游 RPC 或队列积压仍会增加实际延迟。
- 队列满时不阻塞落库，也不承诺按礼物、房管和普通弹幕分级必达。活动奖励、到账等关键事件如需必达，应走可靠业务记录及独立重试，并单独做容量验证。
- 多端已读走 `PushReadSync`。通知沿用 `CmdReadAck` 命令但不带 `request_id`，已读请求的同步回包会携带编号。

### 第 3 站：`handleLargeGroupMergedBatch` → `getOrBuildGroupRoute` → Roomwire

函数定位：[分发与缓存](../internal/conv/dispatcher.go) · [路由块](../pkg/roomwire/block.go) · [Gateway 下发](../internal/gateway/gateway.go)

| 分支 | 发生了什么 | 缺数据或超载时怎么办 |
|---|---|---|
| **长期大群，`FanoutModeRouteBlock`** | 按网关与成员分桶，生成内容寻址路由块；热推使用 32B 指纹和预编码帧。按入群可见序号拆批，网关再检查连接与目标身份 | 网关块缺失时 `InstallBlock` 后重试本次推送。错过的持久消息从 `Sync` 补拉 |
| **直播频道，`FanoutModeLocalRoom`** | Dispatcher 按网关广播房间 ID 和帧；Gateway 按本机入房名单下发，RPC 中不携带观众名单 | 队列满可丢在线通知；关键业务事件如需端到端可靠性应单独设计 |

**缓存命中条件**：同租户与会话、扇出模式与 `MemberVersion` 一致、TTL 未到、没有待更新用户。Redis Pub/Sub 路由变更按用户标脏；默认最多 64 个脏用户可走局部路由修补，其他情况走全量重建。

**缓存容量**：路由缓存默认 10 秒 TTL，最多 128 个群，按「成员条目 + 在线目标」合计限制为 150,000。修补或写入时清理过期和超限条目，同时清掉用户反向索引。成员快照缓存也限制为 128 个群，单群超过 20,000 个成员时不缓存快照。Gateway 的路由块 LRU 是另一层缓存。

---

### 第 4 站：热点公会预热与切流

1. 游戏后端用同一个 `event_id` 调用 `SubmitGuild(prepare)` 并查询 `GuildEvent`。Gateway 开启 `--hot-guilds` 后约每 5 秒拉取目录，在后台装载名单。装载成功且本机有在线成员时，Gateway 经 State 在 Redis 登记当前成员版本、网关代次和租约。等待期间消息继续走普通推送。
2. `SubmitGuild(activate)` 按当前群成员的在线设备路由确定目标网关，检查这些网关是否已登记同一成员版本。任何目标缺少有效登记时返回 `FailedPrecondition`，此时可用原 `event_id` 重试。检查通过后提交 Kafka。Transfer 按会话顺序复核成员版本并确定切换序号。如果成员变更先于激活事件生效，激活事件记录为拒绝，下一次激活使用新的 `event_id`。切流后新上线或重启的网关通过后台刷新恢复登记。
3. 热点推送只在批次版本与本机名单版本一致时下发。网关名单已经是 v42 时，迟到的 v41 批次会放弃在线投递。消息仍在持久化时间线内，客户端调用 `Sync` 时可在自己的可见区间内补拉。名单落后时，网关最多等 200 ms 获取新版本，并限制待处理批数和总字节数。

Gateway 会在计数变化时记录 `guild failures`，分别统计目录读取失败、成员名单刷新失败、State 登记或续租失败，以及本机名单版本超前导致的丢批。

这一站的完整机制——有序提交 `commitOrdered`、`Boundary` 的三道校验、Gateway 版本围栏的三个分支、Redis 订阅索引的 epoch/sequence/租约、两阶段激活的漂移校验——见 [专题九](./09-热点公会-有序成员变更与版本围栏.md)。本节只给分发视角的路线图。

---

## 三、生产级深度架构设计（面试追问）

1. **万人群会不会每条消息查一次全量成员？** 先用 MySQL 群头版本比对本地快照，版本一致时复用成员表。Redis 查在线设备；成员变化或路由变化会触发重建或修补。缓存的作用是减少读放大，补拉权限始终按持久化的会话边界判断。
2. **单人切网是否只变一块？** 路由块按稳定输入做指纹，目标变化通常只影响对应分桶；跨网关迁移、分桶数量变化或缓存淘汰可能影响更多块。容量和命中率以真实流量验证。
3. **JuggleIM 怎么做？** 开源版群分发根据成员规模选择直发或进入分级队列，再对目标分组。ShipIM 借鉴这个调度粒度，并用 Roomwire 复用网关推送的名单。开源版资料可以用来比较分发职责，不用来证明其商业集群拓扑。[JuggleIM 群分发源码](https://github.com/juggleim/im-server/blob/master/services/group/services/dispatchservice.go)
4. **哪时需要单独扩容？** 优先观察推送丢批、投影积压、路由重建开销和热群 P99。先用 Worker 的 `msgcore` / `transfer` 角色隔离资源，再决定是否单独部署投影或分发。

---

## 四、本轮验收怎么验证？

- `TestE2E_LargeGroup_RoomwireBlocks_And_KickRevocation` 覆盖大群推送、缓存热命中与踢人后的历史截断。
- `TestGRPC_LiveRoom_RoomToken_Quota_And_CrossGWReconnectResubscribe` 覆盖跨租户票据拒绝、未入房发言拒绝、配额检查与跨网关重订阅。
- `TestFault03b_04` / `TestFault05_06` 覆盖 100 人群中断重放零双计 `@`、踢群与重入群 `membership_version` 隔离、单向扩散模式升级及大群踢出冻结快照防预览泄露。
- `TestDispatcherShardedProjectionLockConcurrency` 验证 256 槽按 `ConvKey` 分片锁支撑多会话并发投影。
- `TestAsyncDispatcherNeverBlocksTransferOnSlowGateway` 验证在线分发隔离；端到端吞吐和热点群容量另做压测。

---

## 五、三个单机组件单独看

本节把 Sharded Actor 和 Roomwire 当作分发路线上的两个节点。它们各自的内部机制——`hash(key)%N` 为什么能替代锁、`pending` 为什么不用加锁、连续切片为什么会导致全块失效、哈希分桶怎么把影响面降到 1/N、`routeCache` 的三级命中策略与容量上限、三重校验挡不住什么——见 [02-单机三件套-Actor时间轮与内容寻址路由块.md](02-单机三件套-Actor时间轮与内容寻址路由块.md) 第 1、3 节。
