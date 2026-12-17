# 模块六：MsgCore & MsgTransfer 消息流水线与分桶存储（从 `main.go` 出发，一步步顺完一条消息）

> **阅读指南**：以玩家 1001 发出「晚上 8 点打 BOSS」为例，从 `Gateway → Worker.HandleUplink` 追到 Redis 幂等、Kafka 受理、MongoDB 事务、下行投递和 SDK 补拉。最后用同一条消息区分受理、持久化、推送和已读。

---

## 0. 先看全景：4 组 ID / 序号分工 + 全链路时序图

| 字段 | 谁决定 | 解决什么问题 |
|---|---|---|
| **`client_msg_id`** | 客户端 | 同一条业务消息重试时保持不变；服务端按租户、发送者和会话做逻辑去重 |
| **`server_msg_id`** | Worker 的 Snowflake | 标识服务端消息；生产多个发号 Worker 要分配不同的 `--node-id` |
| **`seq`** | MongoDB Timeline 提交 | 同一租户、会话内排序和补拉的依据；不同会话的 `seq` 不能互比 |
| **`min_seq / max_seq`** | MySQL 用户会话 | 控制入群前与离群后的历史可见范围 |

`request_id` 单独用于一条连接上的请求和响应配对。超时重试用新的 `request_id`，消息幂等仍用原来的 `client_msg_id`。

```mermaid
sequenceDiagram
  autonumber
  participant C1 as 发送方 SDK
  participant GW as Gateway
  participant MC as Worker MsgCore
  participant R as Redis
  participant K as Kafka
  participant TR as Worker MsgTransfer
  participant M as MongoDB Timeline
  participant D as Dispatcher
  participant C2 as 接收方 SDK

  C1->>GW: 上行 client_msg_id 和 request_id
  GW->>MC: HandleUplink
  MC->>R: Reserve 幂等键
  MC->>K: 按租户和会话写入，等待 acks=all
  MC-->>GW: accepted 和 server_msg_id
  GW-->>C1: UplinkAck 携带原 request_id
  K->>TR: 同分区消费并按会话合批
  TR->>M: 事务核对 writer_epoch、去重、发号、写桶、推进可读水位
  TR-->>K: 成功后推进消费位点
  TR->>D: 投递可读消息到尽力而为的推送队列
  D-->>C2: 经 Gateway 在线推送
  C2->>GW: SyncConvs 分页发现落后会话
  C2->>GW: Sync 固定 UntilSeq，逐页补拉
  GW->>MC: HandleSync
  MC->>M: 按权限边界读区间
  GW-->>C2: SyncAck 携带 request_id、NextSeq、More
```

---

## 一、从 `cmd/worker/main.go` 出发：装配真实中间件与流水线

入口定位：[cmd/worker/main.go](../cmd/worker/main.go) · [internal/infra/bundle.go](../internal/infra/bundle.go)

```go
// 摘录主路径，省略启动错误与资源关闭。
dispatcher.StartProjectionRecovery(bundle.Timeline)
pipe := transfer.NewDurable(bundle.Bus, bundle.Timeline, dispatcher)
err := pipe.Start(ctx)
```

- `--role=all` 同时处理 RPC、批消费和投影；`--role=msgcore` 处理请求，`--role=transfer` 承担批消费、投影恢复和撤回 Outbox。三者共用同一个 Worker 程序。
- 生产 Kafka 主题预建。Worker 校验每个分区至少 3 个副本、`min.insync.replicas ≥ 2`、禁用非同步副本选主，生产者显式使用 `acks=all`。本地 `--dev` 可使用单 broker，创建失败会报告。
- MongoDB 事务强依赖支持多文档事务的副本集或 `mongos` 路由：启动时通过 `CheckTopologySupportsTransactions` 校验拓扑，**Standalone 单节点直接返回 `ErrTransactionsUnsupported` 拒绝启动，严禁静默降级为非事务更新**。Compose 的 `--replSet rs0` 单节点副本集用于本地与集成验证，生产容灾需按多节点副本集验收。

---

## 二、顺着上行写链往下追：`HandleUplink` → Kafka → MongoDB 事务

### 第 1 站：`msgcore.Service.HandleUplink`（权限、幂等与受理确认）

函数定位：[internal/msgcore/service.go](../internal/msgcore/service.go) · [Redis 幂等](../internal/infra/redisstore/stores.go)

1. 校验会话、租户和发送权限，检查消息与编码后的大小；大载荷在入口尽早返回 `413`。
2. Redis `Reserve` 返回已有结果、占位冲突或新占位。并发处理中返回 `409 request_in_flight`；重试若只命中早期受理结果，会查询 MongoDB 绑定，已写入时返回规范的消息 ID 和 `seq`。
3. `Publish` 成功后返回 `accepted`；Kafka 不可用时返回 `503`。请求方如果超时且不知道结果，可以带同一个 `client_msg_id` 重试。重试的退避策略由调用方决定。

| 信号 | 已经发生的事 | 接下来还可能失败 |
|---|---|---|
| **`accepted`** | Kafka 已确认，返回 `server_msg_id` | 消费、MongoDB 提交、在线推送 |
| **`committed` / 正数 `seq`** | Timeline 已持久提交；重试可查到规范绑定 | 对方当时在线、网关入队及客户端实际收到 |
| **网关入队 / 客户端收到 / 用户已读** | 分别表示写队列接纳、应用收到、用户已读 | 三层语义独立；当前没有给发送方提供可靠的逐消息送达回执 |

### 第 2 站：`EventBus.SubscribeWithLifecycle` → `handlePartitionBatch`（消费位点与所有权）

函数定位：[Kafka 消费](../internal/infra/kafkabus/event_bus.go) · [Transfer](../internal/transfer/pipeline.go)

- 分区键是 `app_id|conv_id`。同分区按连续成功位置提交 Kafka offset，失败批次不能被后面的成功批次跨过；分区之间可独立推进。
- 接入 `OnPartitionsAssigned` / `OnPartitionsRevoked`（仅提交已完成连续位点）/ `OnPartitionsLost`（严禁盲提交位点）。分区再均衡时由新持有者认领会话 `writer_epoch`；旧消费者遇到 `ErrStaleWriterEpoch` 或 `ErrPartitionOwnershipLost` 立即终止重试，**绝不自动重新抢占 epoch**。事务成功但 offset 未提交时允许重放，由 Mongo 去重。
- 在线推送和 MySQL 投影各自处理。在线队列满会丢本次通知；Mongo 可读水位已经提交，客户端仍可补拉。后台扫描 `projection_due_at`，成功写完摘要或稀疏 `@` 后再推进 `projected_seq`（绝不触碰 `writer_epoch`）。

### 第 3 站：`TimelineStore.CommitBatchTx`（正式路径在 MongoDB 发号）

函数定位：[internal/infra/mongostore/timeline_store.go](../internal/infra/mongostore/timeline_store.go)

- 在单个 MongoDB 副本集事务（`Snapshot` 读关注 + `Majority` 写关注，内置 `TransientTransactionError` 与 `UnknownTransactionCommitResult` 重试，回调内零外部副作用）内完成：
  1. 对 `im_conv_heads` 执行带 `writer_epoch` 条件的 `FindOneAndUpdate(..., { $inc: { write_version: 1 } })` 实写围栏，使并发 `ClaimWriterEpoch` 必然触发真实的 WiredTiger 写冲突回滚；
  2. 查询 `im_msg_index` 去重、为新消息分配连续 `seq` 并绑定、Write-Once 写入 100 条分桶 `im_msg_buckets`、推进 `committed_seq`/`readable_seq`。
- `SeqAllocator.Malloc` 与 `seq_malloc.lua` 保留给显式注入外部发号器的兼容和故障注入路径：同实例通过 `pendingAllocSeq` 原地复用已分配未绑定序号，遇到超时无主孤儿空洞时在当前写代数下通过 `RecordSeqSkipWithEpoch`（强校验目标序号未绑定且未落槽）安全条件封口；正式 Worker 通过 `NewDurable` 装配，统一由 MongoDB 事务发号。
- 借鉴 OpenIM 的分批和独立推送设计。ShipIM 的受理、持久水位和下行边界以上述代码为准。[OpenIM 批处理与推送源码](https://github.com/openimsdk/open-im-server/blob/main/internal/msgtransfer/online_history_msg_handler.go)

### 第 4 站：100 条分桶与独立的投影进度

函数定位：[分桶结构](../internal/infra/mongostore/bucket_schema.go) · [Mongo 事务与读区间](../internal/infra/mongostore/timeline_store.go)

- 每桶最多 100 条，桶号按 `(seq-1)/100` 计算；例如 `1–100` 在桶 0，`101–200` 在桶 1。减少历史存储的文档和索引条目，实际节省比例取决于桶填充情况与索引布局。
- `committed_seq` 表示连续可读水位，`projected_seq` 表示已完成摘要等投影的水位。两者的差值描述投影积压；即使投影故障，已提交历史也可读。

---

## 三、顺着离线补拉、已读与撤回往下追

### 第 5 站：`HandleSyncConvs` → `HandleSync`（先对账，再补正文）

函数定位：[SDK](../internal/sdk/client.go) · [消息服务](../internal/msgcore/service.go) · [MySQL 会话分页](../internal/infra/mysqlstore/conv_store.go)

1. SDK 用 `AfterConvID` 逐页请求会话目录，MySQL 按 `(app_id, user_id, conv_id)` 键集分页；Worker 每页只批量查这批会话水位，结果再受响应字节预算限制。
2. SDK 本地比较可读水位和自己的 `syncCursor`，每页请求无需上传整张游标表。服务端仍处理旧客户端提供的 `KnownCursors`；即使一页全部过滤，游标也能标记已经扫描的位置。
3. 正文补拉第一页确定 `UntilSeq`，后续翻页沿用；服务端同时叠加 `MinSeq/MaxSeq`、条数和字节预算。已封口的空位可由末页游标跨过。
4. 每个 `SyncAck` 先按 `request_id` 和连接配对，再校验 `ConvID` 后更新相应 `syncCursor`。在线推送只更新见过的序号和展示去重集合，避免错误跳过未补齐的历史。

**追问：`g:1` 的请求 7 超时，重试变成请求 9，排在 `g:2` 的请求 8 后面，会乱序吗？**

| 阶段 | SDK 怎么处理 |
|---|---|
| 发出 `Sync(g:1, req=7)` 和 `Sync(g:2, req=8)` | 两个请求各自等回包，两个会话分别维护补拉游标 |
| `req=7` 超时 | `SyncAll` 返回错误，移除请求 7 的等待项。SDK 不自动重传 |
| 调用方再次执行 `SyncAll(g:1)` | 若请求 9 是下一次调用的编号，它只会接收请求 9 的回包，并从 `g:1` 已确认的位置续拉 |
| 迟到的 `ACK(req=7)` 抵达 | 等待项已经移除，SDK 忽略它，两个游标都不会因此推进 |

`request_id` 只关联一次调用。请求 8 可以在请求 9 前完成，`g:1` 内仍按该会话的 `seq` 拉取消息。单次 `SyncAll` 的后续页沿用 `UntilSeq`；超时后重新调用会保留此前确认的游标，并重新取得本轮上界。

### 第 6 站：`HandleReadReport` & `HandleRecall`

- **已读**：按当前可读水位及权限收窄客户端上报，用单调游标更新已读状态。多端同步使用不带请求 ID 的通知，SDK 不把它当作另一条已读请求的响应。
- **撤回**：校验身份、目标消息与两分钟窗口。服务端更新历史，并通过持久化撤回 Outbox 发布控制事件；失败由后台重试。

--- 

## 四、如何验收这条链路？

| 用例 | 核验点 |
|---|---|
| `TestRealInfra_FullClusterE2E` | Kafka → MongoDB 序号 `1 → 2`，MySQL 键集分页，踢人后补拉被截断 |
| `TestRealKafkaRejectsSingleReplicaInProduction` / `TestRealKafkaPublishesToDurableTopic` | 单副本配置被拒；三副本主题可写，本机测试停掉一个 broker 后仍写入 |
| `TestLateSyncReplyDoesNotAdvanceAnotherConversation` / `TestDeltaSyncPagesWithoutSendingLargeCursorMap` | 跨会话迟到 ACK 被丢弃；模拟 5,000 个本地游标，请求仍按页发送 |
| `TestReadNotificationDoesNotCompleteReadRequest` | 多端通知与本次已读 ACK 独立 |
| `TestFault01_02_03a` / `TestFault03b_04` / `TestFault07_08` / `TestStandaloneFallbackExplicitlyRejected` | 绑定失败复用、Malloc 超时安全封口、Worker 崩溃重放、落库后水位失败投影自愈、Kafka 重平衡旧实例禁重抢、事务中途切主写冲突中止、Standalone 非事务降级显式拒绝 |
