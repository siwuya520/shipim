# 模块四：Login 内嵌 Navigator 调度引擎（从 `cmd/login/main.go` 出发，一步步顺完代码与设计）

> **阅读指南**：先顺着 Gateway 的 `RegisterGateway → WatchGateways → Scheduler.ReportNode` 看后台写入，再沿 `HandleLogin → HandleAgent → Dispatch → ConnectWithFailover` 看玩家如何拿到可用网关。

---

## 0. 先看全景：后台写路径与在线读路径

```mermaid
flowchart LR
  GW["Gateway<br/>每秒上报负载与地址"] -->|"Lease / KeepAlive"| ETCD["etcd 注册表"]
  ETCD -->|"Get + Watch(rev+1)<br/>中断后全量校正"| SCHED["Scheduler<br/>五点带宽窗口"]
  SCHED --> SNAP["atomic.Pointer<br/>本地不可变快照"]
  CLIENT["玩家客户端"] -->|"渠道票据"| LOGIN["Login 验票 + MySQL 账号"]
  LOGIN -->|"签发租户令牌"| CLIENT
  CLIENT -->|"/v1/im/agent"| AGENT["校验令牌后就地调度"]
  SNAP --> AGENT
  AGENT -->|"主候选、可用备选、TTL"| CLIENT
```

---

## 一、从 `cmd/login/main.go` 与 `cmd/gateway/main.go` 出发

入口定位：[Login](../cmd/login/main.go) · [Gateway](../cmd/gateway/main.go) · [etcd Registry](../internal/infra/etcdreg/registry.go)

```go
// 摘录注册和订阅入口，省略错误处理。
stopWatch, err := reg.WatchGateways(ctx, nav)
stopReg, err := reg.RegisterGateway(ctx, gw, 10, time.Second)
```

- **为什么合署进 Login？** 登录与网关寻址是相邻入口；`/v1/im/agent` 验签后读取本地快照，在线选点无需访问渠道 SDK、MySQL 或 etcd。
- **账号鉴权**：生产 Login 缺少访问令牌密钥、渠道验票密钥或 MySQL 账号存储会拒绝启动。业务层缺验票器也无法凭非空票据签发正式令牌。本机演示需显式开启 `--dev`。

---

## 二、顺着后台上报线往下追：Gateway 负载如何变成无锁快照？

### 第 1 站：`RegisterGateway` → `gw.SnapshotNode()`

1. Gateway 申请默认 10 秒租约，写入 `/shipim/gateways/{app_id}/{svc_id}/tcp`。节点记录包含客户端 TCP 地址、对内 RPC 地址、连接数、区和下行速率。
2. 默认每秒更新快照，后台续租。更新核对当前租约归属；失去租约后重新申请并注册。正在使用同一注册键的另一个活跃实例不会被直接覆盖。
3. `SnapshotNode` 用两个采样时刻间写出的字节差计算下行速率，Scheduler 再用五个样本平滑。一个包可能扇出给许多接收端，出口比单次上行更接近网关的容量约束。

### 第 2 站：`WatchGateways` → `Scheduler.ReportNode` → `rebuildSnapshotLocked`

- 首次全量 `Get` 并记下 revision，从 `revision+1` 订阅，接收新增、更新和删除。Watch 关闭、返回错误或 revision 已压缩时，重新 `Get`，补发本地缺失的删除与更新，随后接上新的 Watch。
- 后台用锁更新统计并重新生成不可变快照，前台 `Dispatch` 只读 `atomic.Pointer`。连接数剩余量乘带宽折扣得到候选权重。

```text
remain = max(0, MaxConn - ConnNum)
factor = clamp(1 - smoothEgress / SafeEgressBudget, 0, 1)
weight = remain * factor
```

未配置下行预算时，带宽折扣为 1；未配置连接上限时按源码的默认权重规则处理。

---

## 三、顺着在线选点线往下追：玩家怎么拿到主备网关？

### 第 3 站：`HandleLogin` → `HandleAgent`

函数定位：[internal/login/service.go](../internal/login/service.go)

登录票据通过验证后，用 `(app_id, partner, pid)` 解析或创建账号，再签发有时限的访问令牌。寻址用令牌里的租户决定候选范围。`WorkerSvcID` 是逻辑实例 ID，`--workers` 填 ID 列表；地址和故障切换由 Gateway、State 的 Worker 路由器处理。

### 第 4 站：`Scheduler.Dispatch` → `weightedPick`

1. 过滤错租户、错协议、正在摘流、连接满或上报过期的节点，优先主池。
2. 优先已指定且健康的亲和节点，其余按权重抽主候选。
3. 最多再给一个不同 `SvcID` 的备选，优先跨 Zone。只有同 Zone 健康节点时可降级选同区；没有独立备选时只返回一个候选。默认候选 TTL 为 30 秒。

### 第 5 站：`Client.ConnectWithFailover`

SDK 依序尝试候选，可在新网关携带 `prev_conn_id` 恢复同设备会话。生产灰度时仍应验证客户端如何刷新过期候选和避免集中重试。

---

## 四、面试高频追问

1. **etcd 一抖动，在线寻址会一起失败吗？** 寻址读最后一份内存快照，过期节点会被过滤。后台全量校正和重建 Watch 后恢复更新；所有候选都过期时会返回不可用。
2. **State 和 Worker 的地址也能动态发现吗？** 可以。`WatchServiceEndpoints` 监听 `/shipim/services/{role}/{svc_id}`。显式配置可作初始种子；Gateway 的 `FailoverStateClient` 支持传输故障切换，State 与 Worker 使用 `GatewayPool` 监听网关端点，`WorkerRouterClient` 按会话的 `WorkerSvcID` 亲和路由，且仅对读请求和携带 `ClientMsgID` 的幂等写请求跨实例容错重试。
3. **怎么验收恢复？** `TestRealRegistryRestoresRevokedLease` 人为撤销租约并验证重新注册。`TestRealRegistryRelistsAfterCompactedWatch` 制造 revision 压缩，验证旧端点删除和新端点补齐。[真实 etcd 验收](../internal/infra/etcdreg/registry_test.go)
