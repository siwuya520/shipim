# 模块五：State 连接生命周期控制层（从 `main.go` 出发，一步步顺完一条连接的一生）

> **阅读指南**：State 处理鉴权、租约续期、断连与踢线，Gateway 持有 TCP 连接。沿着 `VerifySession → BindOrReuseSession → RenewSessions → OnDisconnectSession → ReconnectSession` 看清状态分别存在网关、Redis 和本地时间轮的哪一层。

---

## 0. 先看全景：连接状态机与 `State` 在四进程中的定位

```mermaid
stateDiagram-v2
  [*] --> Connected: TCP 建连
  Connected --> Active: VerifySession 验签并绑 Redis 路由，Gateway 保存 Session 后回 ACK
  Connected --> Closed: 鉴权失败或完整帧进展超时
  Active --> Active: Gateway 批量 RenewSessions 延长活跃租约
  Active --> Grace: 正常断连，记录重连宽限租约
  Grace --> Active: 新 Gateway 验签，Redis 复用 prev_conn_id
  Grace --> Closed: 宽限期结束，CAS 条件解绑
  Active --> Closed: 顶号、封禁或活跃租约过期
  Closed --> [*]
```

---

## 一、从 `cmd/state/main.go` 出发：创建独立 `State` 进程并接入 gRPC 与 `etcd`

入口定位：[cmd/state/main.go](../cmd/state/main.go) · [state_rpc.go](../internal/rpcx/state_rpc.go)

- 生产 State 使用与 Login 一致的 `SHIPIM_TOKEN_SECRET`，启动时校验密钥和内部 gRPC 证书。本机可显式启用 `--dev` 使用开发令牌。
- `StateService` 接收 Gateway 的鉴权、重连、分批续租与断连 RPC。调用端证书需有 `gateway` 角色；`KickUser` / `BanUser` 只授权给 `operator`。无状态 State 通过 `GatewayPool` 动态解析目标网关地址，任一 State 实例均可向连接所在 Gateway 下发踢线通知。
- State 和 Worker 的端点写 `/shipim/services/{role}/{svc_id}`；Gateway 显式地址可作初始种子，也会监听对应 etcd 前缀。注册租约失效会重建，监听中断或进度被压缩会全量重读并校正本地快照。

---

## 二、顺着鉴权线往下追：先绑路由，再回 ACK

### 第 1 站：`VerifySession` → `HandleVerifyWithAddr`

函数定位：[internal/state/service.go](../internal/state/service.go)

1. 检查 `user_id`、`device_id` 与令牌，并从令牌提取权威 `app_id`。
2. `RouteStore.BindOrReuseSession` 用 Redis 原子操作绑定设备路由、分配或复用合适的会话代数，并记录待踢的旧连接。协议重试能处理首次写 Redis 后 State 失联的情况。
3. State 返回 `VerifyAck` 和权威 Session。Gateway 先设置本地会话，再回客户端；新设备第一次成功应答之后已有可用路由。
4. 之后发送、补拉、已读与撤回走 **Gateway → Worker**。普通业务 RPC 不需要经 State 转发每个包；Worker 对会话做 Redis 校验。

### 第 2 站：活跃租约与完整帧守卫各解决什么？

| 时钟 | 默认值 | 作用 |
|---|---:|---|
| **Gateway 完整帧进展** | 45 秒 | 处理空连接、长时间半包和没有应用层活跃的连接 |
| **活跃会话租约** | 30 秒 | Gateway 每 10 秒按默认 `512` 条/批分批平滑调用 `RenewSessions` 续约（均匀打散在前 50% 周期内，单批故障隔离）；活跃租约到期时 Gateway 踢断 |
| **断连重连宽限** | 10 秒 | 断连后保留短期路由状态，供同设备携 `prev_conn_id` 跨网关接管 |

Ping/Pong 在 Gateway 本地处理。短暂的 State 故障期间，已经认证的连接可在已有租约内继续走 Worker；如果租约持续无法续上，网关会停止使用它。状态验证因 Redis 不可用返回失败时，Worker 走拒绝路径。

---

## 三、顺着 `OnDisconnectSession` 往下追：跨网关接管与 Redis Lua CAS

### 第 3 站：断连进入宽限期，新网关申请接管

1. Gateway 关闭连接时上报已知 Session。State 为匹配身份的旧路由建立宽限期，并用本地时间轮安排清理回调。
2. SDK 在新 Gateway 上携带 `prev_conn_id`，State 再验签。Redis 原子核对租户、用户、设备、连接和租约；成功时返回 `reused_lease`，并绑定新连接。
3. 同一设备重新登录时，新代数使旧连接在 Worker 侧失效。待踢通知放在共享路由状态，另一个 State 实例可在重试时补处理。

### 第 4 站：`expireLease` → `UnbindDevice`（旧定时器为什么不会删新路由？）

函数定位：[State 租约回调](../internal/state/service.go) · [Redis 路由 Lua](../internal/infra/redisstore/stores.go) · [时间轮](../pkg/timingwheel/wheel.go)

清理时核对 `(app_id, uid, device_id, gateway_id, conn_id, generation)`。Redis Cluster 所有相关键使用同槽位 Hash Tag `{app_id:uid}`（路由哈希、独立不带 TTL 的单调代数键、`pending_kick` 列表），保证 Lua 脚本单槽原子执行。若旧回调到期前用户已经重连，同一个设备的路由已换成新连接或新代数，CAS 不删除。Redis Lua 比对连接标识时保留字符串语义，避免 64 位整数经 Lua 浮点数截断。

---

## 四、系统级架构设计补齐（多端、离线与故障演练）

1. **多端共存与同端互踢**：同一账号的不同 `device_id` 可以同时在线，同一设备标识的替换由新代数与待踢状态控制。
2. **State 重启**：共享 Redis 路由帮助新实例处理续租、重连和待踢；不依赖启动时全表扫描重建所有心跳。此时 Gateway 会按已有租约执行。
3. **离线系统通知**：当前实现以会话对账和正文补拉恢复消息。APNs、FCM 或厂商系统通知可以另接推送服务，并单独验证通知幂等与送达范围。
4. **验收用例**：`TestFault11_MultiStateAndWorkerFailover_PendingKickRecovery_And_StaleUnbindProtection` 验证故障切换、待踢恢复与迟到解绑；`TestE2E_SessionEpochRevocation_Relogin_Fencing_Ban_And_StateOutageIsolation` 验证会话代数与故障期间的租约边界。

---

## 五、时间轮的实现细节单独看

本节只讲了"State 用时间轮管两个超时"，时间轮本身为什么是 O(1)、`rounds` 圈数怎么算、回调为什么必须在锁外执行、单层与多层时间轮的差别，见 [02-单机三件套-Actor时间轮与内容寻址路由块.md](02-单机三件套-Actor时间轮与内容寻址路由块.md) 第 2 节。
