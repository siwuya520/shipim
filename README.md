# ShipIM — 面向游戏与泛社交场景的分布式 IM 消息引擎

> 融合 **GourmetShip（真实业务与 Roomwire/epoll 生产实践）**、**Plato（接入层拆解与连接状态机）**、**OpenIM（异步批流水线、Seq 分配与 100 条分桶 Timeline）**、**JuggleIM（大群分级分发、Actor 串行与统一会话管理）** 工程精华，采用 DDD 依赖倒置设计的 Go 分布式 IM 项目。

---

## 一、核心架构亮点（方案 A：4 进程中台形态 × 四源技术融合）

> **部署拓扑（逻辑 5 模块 → 中台 4 进程）**：
> - **进程 1 `Login`（内嵌 `Navigator`）**：账号登录 + 兼容现网 `/v1/im/agent` 无锁调度（逻辑零耦合，大流量时可一键独立拆出）
> - **进程 2 `Gateway`（对应中台 `Agent`）**：公网长连接 + Linux `EPOLLONESHOT` + 256KiB 写背压 + 哈希分桶路由块 LRU + 本地直播间表
> - **进程 3 `State`**：独立控制层（严格鉴权 + O(1) 时间轮心跳 + 10s 重连租约 + 多端路由）
> - **进程 4 `Worker`（聚合 `MsgCore` + `Kafka→MsgTransfer` + `Conv/Dispatcher`）**：幂等、防回退 Seq、100 条分桶、固定高水位补拉、多租户双模式分发与 `BizGroupPush`

1. **中台 Login 内嵌长连接调度（`internal/login` + `internal/navigator` — Plato IPConfig × GourmetShip Login V2）**
   - 后台 Watch 刷新 **Copy-on-Write 不可变快照**（`atomic.Pointer`），在线请求完全无锁（修复 Plato 原版并发读写竞态）。
   - 5 采样滑动窗口平滑下行带宽（修复冷启动除 5 偏差），按 `剩余连接数 × clamp(1 - 平滑下行速率/安全预算, 0, 1)` 加权抽取，强制返回**跨实例/跨故障域多候选 + TTL**（修复 GourmetShip 同实例假主备）。
2. **高并发网关与状态解耦（`internal/gateway` + `internal/state` — Plato × GourmetShip Epoll）**
   - **仅支持 Linux 的原生 `EPOLLONESHOT` Reactor**（`//go:build linux`，`reactor_linux.go` + `fd_guard.go`），空闲连接零常驻读写协程；`EpollEvent(Fd, Pad)` 直接携带 **64 位唯一 `connID`** 彻底移除 `fdToConn`，`FDGuard` 串行化非阻塞 `Read`/`EPOLL_CTL_*`/关闭摘除且不锁 `TCPConn.Write`（避免慢写阻塞 `Close()`）。
   - **数据面与控制面彻底分离**：心跳在 Gateway 本地应答，业务帧经单连接有界 FIFO 直连 Worker；活跃会话通过 **分批平滑续租**（默认 `512` 条/批，均匀打散在 50% 续租周期内，单批故障隔离）向 State 刷新租约。
   - **256KiB / 256 帧慢连接写队列背压保护** + 按需懒 flush 协程 + 45s 完整帧进展守卫；`State` 采用 **O(1) 分层时间轮**管理 **10s 断线重连宽限租约**，Redis Cluster 使用同槽位 `{app_id:uid}` Lua 实现同连接重绑幂等、独立不带 TTL 的代数键、`pending_kick` 持久化补踢与全身份 CAS 解绑。
3. **消息可靠流水线与分桶 Timeline（`internal/msgcore` + `internal/transfer` — OpenIM × Plato × GourmetShip）**
   - 严格区分 `client_msg_id`（幂等）、`server_msg_id`（Snowflake）、`seq`（会话时序）、`min_seq/max_seq`（权限边界）与 `request_id`（单连接请求回包匹配）。
   - Kafka 按 `(app_id, conv_id)` 分区保序并接入 `OnPartitionsAssigned/Revoked/Lost` 生命周期回调。`MsgTransfer` 在 MongoDB 副本集事务中统一完成发号、去重、Write-Once 写桶和推进可读水位，启动时强校验拓扑**显式拒绝 Standalone 非事务降级**。
   - 事务内对 `im_conv_heads` 执行带 `writer_epoch` 条件的写版本号递增，触发真实的 WiredTiger 写冲突围栏阻止旧消费者写入；Kafka 仅在 Timeline 提交后按连续成功位点确认 offset。投影任务通过 `projection_due_at` 索引调度，不触碰 `writer_epoch`。
   - **100 条/文档分桶存储**（`BucketSize=100`）+ **固定高水位 `UntilSeq` 增量补拉**（防并发翻页漂移，强制 `< 60KiB` 单包预算）。
4. **大群分级分发、Actor 批聚合与 Roomwire 路由块（`internal/conv` + `pkg/roomwire` + `pkg/actor` — JuggleIM × GourmetShip）**
   - 权限字段（`min_seq/max_seq/member_status/membership_version`）与摘要字段（`summary_seq/last_msg_*/unread_at_count`）物理分离，成员级 CAS 摘要投影支持中断重放零双计；`Dispatcher` 使用 **256 槽按 `ConvKey` 分片投影锁**，保证同会话实时与补偿严格串行且多会话并行无阻塞。
   - 超过 200 人单向升级为**纯读扩散**（`DiffusionWrite -> DiffusionRead` 只升不降，踢群时冻结离群可见快照），通过 `Sharded Actor` 执行 **Change Merger 微批聚合**。
   - **`Roomwire` 内容寻址路由块**：按 `(app_id, conv_id)` 作用域与 Gateway 将接收者以 2,048 目标分块做 `SHA-256` 指纹缓存，热推送只传 32B 指纹 + 单份预编码不可变 LTV 帧；网关未命中触发按需 `InstallBlock`。
   - 群路由缓存按 `member_version`、脏用户和 TTL 更新，限制条目及目标数；历史补拉按 `user_max_seq` 截断。
   - 同步提供 **Sendbox 多端同步**、**已读多端同步**、**2 分钟撤回 Outbox** 及游戏服内部 **`BizGroupPush`** 接口。

---

## 二、快速运行与验证

### 1. 运行全量单元测试 + E2E 故障注入测试
```bash
go test -v -count=1 ./...
```

### 2. 验证 Linux `EPOLLONESHOT` Reactor 交叉编译
```bash
GOOS=linux GOARCH=amd64 go build ./...
```

### 3. 按模块独立进程部署（内部 100% 走真实 HTTP/2 gRPC + etcd 自动发现）
```bash
# 先启动真实基础设施（etcd / Redis / Kafka / MongoDB / MySQL）
docker compose -f deploy/docker-compose.yml up -d

# 分别独立启动 4 个微服务进程（可在不同终端或不同机器独立水平扩容）
go run ./cmd/worker --dev  --grpc=127.0.0.1:9300 --role=all
go run ./cmd/state --dev   --grpc=127.0.0.1:9200 --worker-grpc=127.0.0.1:9300
go run ./cmd/gateway --dev --svc-id=gw-1 --node-id=1 --zone=zone-a --tcp=127.0.0.1:9001 --grpc=127.0.0.1:9101 --state-grpc=127.0.0.1:9200 --worker-grpc=127.0.0.1:9300
go run ./cmd/gateway --dev --svc-id=gw-2 --node-id=2 --zone=zone-b --tcp=127.0.0.1:9002 --grpc=127.0.0.1:9102 --state-grpc=127.0.0.1:9200 --worker-grpc=127.0.0.1:9300
go run ./cmd/login --dev   --http=127.0.0.1:18080

# （可选）单独横向扩容 Kafka 批消费持久化节点
go run ./cmd/worker --dev --role=transfer

# 运行真实全栈中间件集成测试（需先启动上方 docker compose）
SHIPIM_REAL_INFRA=1 go test -v -count=1 ./internal/infra/...
```

Docker Desktop 下可以在 PowerShell 执行 `./deploy/run-linux-tests.ps1`。测试使用独立的 Compose 项目，在 Linux/amd64 容器内运行全量测试、Go 竞态检测和真实中间件联调。

---

### 4. 生产配置与升级顺序

- 四个命令默认按生产配置启动。仅本机联调时使用上面的 `--dev`（或设置 `SHIPIM_DEV_MODE=1`）。
- Login 需要 `SHIPIM_TOKEN_SECRET`、`SHIPIM_PARTNER_SECRET`、`SHIPIM_MYSQL_DSN`。State 使用相同的 `SHIPIM_TOKEN_SECRET`，生产 Login 应通过 HTTPS 入口暴露。
- Gateway、State 和 Worker 各自设置 `SHIPIM_RPC_TLS_CA`、`SHIPIM_RPC_TLS_CERT`、`SHIPIM_RPC_TLS_KEY`。服务证书的 URI SAN 分别为 `spiffe://shipim/internal/gateway`、`spiffe://shipim/internal/state`、`spiffe://shipim/internal/worker`，客户端验证地址对应的 IP/DNS SAN。证书需允许客户端和服务端用途。业务推送与管理 RPC 分别需要 `game`、`operator` 角色。
- 生产预建 Worker 使用的 Kafka topic，至少 3 副本，并设置 `min.insync.replicas >= 2`，禁用不干净的 leader 选举。发送结果 `accepted` 表示 Kafka 已确认。返回正数 `seq` 或 `committed` 表示已写入 Timeline。在线通知和接收方实际送达各自独立。
- 先升级 Gateway，再升级 Go SDK。新 SDK 使用 `request_id` 匹配回包。内部 mTLS 切换需协调 Gateway、State、Worker 及其调用方。生产房间票据由业务方使用 `SignTenantRoomToken` 签发，Gateway 从 `SHIPIM_ROOM_SECRET` 读取验签密钥，用户连接先入房才能在频道发言。

## 三、本机实测验证结果（Docker Desktop Linux/amd64 / Go 1.26.0）

2026-12-02，全量 `go vet` 与 `go test -race -count=1` 通过。下表将本轮回归与已有的容量记录分开标注，详细用例见 [系统总览](docs/00-系统总览与面试导航.md)。

| 验证项 | 结果 | 关键实测证据 |
|---|---|---|
| 核心基础库单测（`protocol` / `timingwheel` / `roomwire` / `actor` / `navigator`） | **PASS** | 粘包/拆包、超长帧拒收、多轮时间轮、LRU 淘汰、并发无锁调度均通过 |
| `TestE2E_Auth_PrivateChat_Idempotency_MultiDevice_Recall` | **PASS** | 空 Token 返回 401；相同 `client_msg_id` 连发去重返回 `Seq=1`；手机/PC Sendbox 多端同步、已读清零、撤回闭环通过 |
| `TestE2E_GatewayFailover_And_ReconnectGraceLease` | **PASS** | 强杀 `gw-1` 后客户端自动切至 `gw-2`，在租约内携带 `prev_conn_id` 触发 `reused_lease` 无缝接管 |
| `TestE2E_SeqFailoverNoRollback_BucketStorage_And_FrozenWatermarkSync` | **PASS** | 150 条消息仅占 **2 个分桶文档**；兼容路径注入 Redis Failover 后 Seq 向上跳变至 `1150+` 无回退；离线客户端 `SyncAll` 跨空洞精准拉回全部 200 条 |
| `TestE2E_LargeGroup_RoomwireBlocks_And_KickRevocation` | **PASS** | 3,000 人大群触发 Roomwire 热缓存命中；踢人后不再推送且历史补拉被 `user_max_seq` 截断（`limited=true`）；游戏 `BizGroupPush` 正常送达 |
| 真实中间件与 Linux `EPOLLONESHOT` | **PASS** | etcd、Redis、Kafka、MongoDB、MySQL 联调通过；进程 `fdinfo` 确认 epoll 注册 |
| SDK 回包、会话对账与多端已读 | **PASS** | 迟到回包不串会话；模拟 5,000 个本地游标时请求仍分页；跨端已读通知不抢请求 ACK |
| mTLS、房间权限和 etcd 恢复 | **PASS** | 拒绝明文及错误角色，拒绝跨租户票据与未入房发言；etcd 租约恢复与压缩后重读通过 |
| Kafka 生产受理校验 | **PASS** | 单副本配置被拒；三 broker 验证中停止一台后仍能写 |
| 11 项故障注入验收套件（`fault_injection_acceptance_test.go` / `fd_guard_test.go` / `timeline_store_test.go`） | **PASS** | 覆盖绑定失败复用、Malloc 超时封口、Worker 崩溃、水位读取失败补偿、100 人群中断重放零双计、踢群/重入群代数隔离、单向扩散切换、重平衡禁重抢、事务中途切主围栏、同 UID/会话 ID 多租户隔离、epoll FD 复用零串读、多 State/Worker 切换与 `pending_kick` 补踢、Standalone MongoDB 拒绝降级 |
| 分批平滑续租与 256 槽分片投影锁单测 | **PASS** | `TestGatewayRenewOnceBatchesAndIsolatesErrors` 验证分批续租与单批故障隔离；`TestDispatcherShardedProjectionLockConcurrency` 验证跨会话并发投影 |
| 10,000 人群 × 100 波次 Roomwire 基准测试 | **历史记录** | 100 条消息压缩为 **1 个分桶文档**；哈希分桶安装 10 块、热命中 870 次，单机内网路由元数据从 **22.89 MB 省下 19.91 MB（降低 87.0%）** |
| 10,000 真实 TCP 长连接 A/B 压测（Linux 6.6 Docker `--cpus=8`） | **历史记录** | **`EPOLLONESHOT`** vs **标准 Go `netpoller`**：服务端协程 **`40` vs `10,007`（降 99.6%）**；单连接堆内存 **`3.12 KB` vs `7.55 KB`（省 58.6%）**；95,000 帧真实广播吞吐 **`34.58 万` vs `23.37 万` 帧/秒（+48%）**；**P99 延迟 `13.15ms` vs `295.56ms`（快 22 倍）** |

---

## 四、深度技术文档（含架构图 / 前置知识 / 四源源码对照 / 逐行代码映射）

- **[docs/architecture-viewer.html](docs/architecture-viewer.html)** — **高清交互架构图查看器**：双击浏览器打开，支持全部 6 张架构图滚轮放大、拖拽平移与导出 SVG
0. **[docs/00-系统总览与面试导航.md](docs/00-系统总览与面试导航.md)** — **推荐先读**：4 进程全景图、**全项目模块职责大纲**、六大核心技术决策总表、实测验收清单、30 秒口述稿与简历 STAR 模板
1. [docs/01-protocol-协议与流式解码.md](docs/01-protocol-协议与流式解码.md) — **协议层入门**：为什么要自定义协议、LTV 帧格式与 2 字节长度取舍、`StreamDecoder` 滑动窗口解帧、TCP 粘包/拆包四形态、1024/16KB 缓冲策略、Plato 14 字节固定头对照
2. [docs/02-单机三件套-Actor时间轮与内容寻址路由块.md](docs/02-单机三件套-Actor时间轮与内容寻址路由块.md) — **三个基础件的深度专题**：`hash(key)%N` 替代锁、`(cur+ticks)%N` 替代堆、`sha256(内容)` 替代名单传输；含实测体积与失效范围对比，以及「为什么不走全网关广播」「三重校验挡不住什么」等面试追问
3. [docs/03-gateway-接入层设计.md](docs/03-gateway-接入层设计.md) — 五服务/四进程演进、`EPOLLONESHOT`、LTV 增量解码、256KiB 写背压与 `flushLoop`、内容寻址路由块 5,000 人案例与直播间本地房间对比
4. [docs/04-navigator-调度引擎设计.md](docs/04-navigator-调度引擎设计.md) — `atomic.Pointer` 无锁不可变快照、5 点滑动窗口带宽调权、跨实例/跨 Zone 真备选
5. [docs/05-state-连接生命周期与时间轮设计.md](docs/05-state-连接生命周期与时间轮设计.md) — 连接状态机、O(1) 分层时间轮、严格鉴权顺序、10s 断线重连宽限租约与条件删除防误删路由
6. [docs/06-msgcore-transfer-消息流水线与分桶存储设计.md](docs/06-msgcore-transfer-消息流水线与分桶存储设计.md) — 消息与请求 ID 分工、Kafka 受理、MongoDB 事务发号与分桶、会话对账和固定高水位 `Sync`
7. [docs/07-conv-dispatcher-多租户分级分发与会话设计.md](docs/07-conv-dispatcher-多租户分级分发与会话设计.md) — **内嵌 Go GMP/Channel/Map/GC/LRU/一致性哈希八股** → 丝滑引出按 `app_id` 收敛的两大正交模式、Sharded Actor Change Merger、Sendbox 与已读多端同步
8. [docs/08-通读指南.md](docs/08-通读指南.md) — **按依赖顺序的阅读路线**：五阶段（协议 → 单机组件 → 接入层 → 控制面 → 消息核心 → 传输装配）+ 三条数据流主线 + 概念速查表
9. [docs/09-热点公会-有序成员变更与版本围栏.md](docs/09-热点公会-有序成员变更与版本围栏.md) — **踢人与消息的顺序问题**：成员变更进 Kafka 同分区、Transfer 在顺序点分配 `Boundary`、消息携带 `member_version`、Gateway 版本围栏、Redis 订阅索引的 epoch/sequence/租约，以及两阶段 activate 与灰度顺序

## 五、目录结构索引

- [api/proto/shipim.proto](api/proto/shipim.proto) — 统一调度、长连接信令、Roomwire 与业务 gRPC 协议契约
- [pkg/protocol/frame.go](pkg/protocol/frame.go) — 增量非阻塞 LTV 编解码与零拷贝 `ImmutableFrame`
- [pkg/timingwheel/wheel.go](pkg/timingwheel/wheel.go) — O(1) 分层时间轮
- [pkg/roomwire/block.go](pkg/roomwire/block.go) — 2048 目标 SHA-256 路由分块与 LRU 缓存
- [pkg/actor/shard.go](pkg/actor/shard.go) — 分片串行 Actor + Change Merger 窗口批聚合
- [internal/navigator/scheduler.go](internal/navigator/scheduler.go) — 无锁不可变快照 + 带宽调权 + 跨实例多候选调度
- [internal/gateway/reactor_linux.go](internal/gateway/reactor_linux.go) / [internal/gateway/fd_guard.go](internal/gateway/fd_guard.go) — Linux `EPOLLONESHOT` 64 位 `connID` Reactor 与 `FDGuard` 并发互斥
- [internal/gateway/gateway.go](internal/gateway/gateway.go) — 连接池、256KiB 写背压、完整帧进展检查、分批平滑续租、Roomwire 扇出
- [internal/state/service.go](internal/state/service.go) — 鉴权绑定、多端路由与代数撤销、10s 重连宽限租约
- [internal/msgcore/service.go](internal/msgcore/service.go) — 幂等受理、固定高水位 `Sync`、已读与撤回 Outbox
- [internal/transfer/pipeline.go](internal/transfer/pipeline.go) — 分区批消费、MongoDB 事务统一发号/绑定/分桶与写代数围栏
- [internal/conv/dispatcher.go](internal/conv/dispatcher.go) — 256 槽分片投影锁、读写扩散分级分发、局部失效路由缓存与 `BizGroupPush`
- [internal/sdk/e2e_test.go](internal/sdk/e2e_test.go) / [internal/sdk/fault_injection_acceptance_test.go](internal/sdk/fault_injection_acceptance_test.go) — 全链路端到端与 11 项故障注入验收测试套件
- [deploy/docker-compose.yml](deploy/docker-compose.yml) / [deploy/init.sql](deploy/init.sql) — 生产基础设施与 MySQL 表结构
