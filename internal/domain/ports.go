// Package domain 的端口（ports）部分集中声明业务层与基础设施之间的接口契约，
// 通过依赖倒置隔离存储驱动与外部系统：Session/Route/Timeline/Conv 等 Store 由 infra 层实现，
// 业务包只面向这里的接口编程，从而可替换 memory/mysql/redis/mongo/etcd/kafka 等后端。
package domain

import (
	"context"
	"time"

	"github.com/shipim/shipim/pkg/protocol"
	"github.com/shipim/shipim/pkg/roomwire"
)

// ============================================================
// DDD 依赖倒置端口（基础设施抽象接口，隔离业务逻辑与具体存储驱动）
// ============================================================

// TokenAuthenticator 在 Verify / Reconnect / /v1/im/agent 时校验用户访问令牌。
// 由 Gateway 建连/重连鉴权与 /v1/im/agent 入口调用；生产实现见本包 HMACTokenAuth。
type TokenAuthenticator interface {
	// Validate 校验指定租户与用户的访问令牌是否合法且未过期。
	Validate(ctx context.Context, appID string, userID uint64, token string) error
}

// PartnerVerifier 核验登录请求中的外部渠道票据（签名真实性、有效期及 app_id/partner/pid 绑定关系）。
type PartnerVerifier interface {
	// VerifyPartnerTicket 验证外部渠道签发的登录票据真实性、有效期与主体归属。
	VerifyPartnerTicket(ctx context.Context, appID, partner, pid, ptoken string) error
}

// AccountStore 持久化 (app_id, partner, pid) -> user_id 的唯一账号映射（依赖数据库唯一约束处理并发注册，消除多副本重启漂移）。
type AccountStore interface {
	// ResolveOrCreateUser 按 (app_id, partner, pid) 原子查询已有 UserID，不存在时创建并返回唯一 UserID。
	ResolveOrCreateUser(ctx context.Context, appID, partner, pid string) (uint64, error)
}

// BizRouter 定义已鉴权业务帧的统一路由接口。
type BizRouter interface {
	// HandleUplink 处理客户端上行发消息请求并返回受理回执。
	HandleUplink(ctx context.Context, sess Session, req UplinkMsg) UplinkAck
	// HandleSync 处理单会话消息增量拉取请求并返回消息列表与水位。
	HandleSync(ctx context.Context, sess Session, req SyncReq) SyncAck
	// HandleSyncConvs 处理用户会话列表分页同步请求并返回会话摘要列表。
	HandleSyncConvs(ctx context.Context, sess Session, req SyncConvsReq) SyncConvsAck
	// HandleReadReport 处理客户端已读回执上报请求并返回最新已读水位。
	HandleReadReport(ctx context.Context, sess Session, req ReadReportReq) ReadReportAck
	// HandleRecall 处理客户端消息撤回请求并返回撤回结果回执。
	HandleRecall(ctx context.Context, sess Session, req RecallReq) RecallAck
}

// SessionValidator 供 Worker 在处理客户端业务请求时执行会话代数围栏（Fencing）与封禁状态核验。
type SessionValidator interface {
	// ValidateSession 校验当前会话是否仍处于有效代数、租约未过期且用户未被封禁。
	ValidateSession(ctx context.Context, sess Session) error
}

// RouteStore 持久化租户隔离的多端在线路由表、独立不归零单设备代数与待踢旧连接记录。
type RouteStore interface {
	// BindDevice 绑定设备在线路由并分配单调递增的设备会话代数。
	BindDevice(ctx context.Context, route DeviceRoute) (uint64, error)
	// SwapDevice 原子替换同一设备的在线路由，返回新分配的代数以及被替换的旧路由信息。
	SwapDevice(ctx context.Context, route DeviceRoute) (newGen uint64, prev *DeviceRoute, err error)
	// BindOrReuseSession 在单个原子操作内完成：同连接幂等重绑、断线宽限租约复用判定、新代数分配以及待踢旧连接持久化。
	BindOrReuseSession(ctx context.Context, route DeviceRoute, prevConnID uint64) (BindSessionResult, error)
	// AckPendingKick 在旧连接确认被精确踢断后清理对应的待踢补偿记录。
	AckPendingKick(ctx context.Context, appID string, userID uint64, deviceID string, kickedConnID uint64, kickedGen uint64) error
	// UnbindDevice 仅当 (AppID, UserID, DeviceID, GatewayID, ConnID, Generation) 匹配时条件删除路由，杜绝延迟解绑误删新连接。
	UnbindDevice(ctx context.Context, appID string, userID uint64, deviceID string, gatewayID string, connID uint64, generation uint64) error
	// GetUserRoutes 查询指定租户下单个用户的全部在线设备路由。
	GetUserRoutes(ctx context.Context, appID string, userID uint64) ([]DeviceRoute, error)
	// BatchGetUserRoutes 批量查询指定租户下多个用户的在线设备路由映射（userID -> 设备路由列表）。
	BatchGetUserRoutes(ctx context.Context, appID string, userIDs []uint64) (map[uint64][]DeviceRoute, error)
	// ValidateSession 核验会话对应的路由代数、连接标识、租约及用户封禁状态。
	ValidateSession(ctx context.Context, sess Session) error
	// RenewDeviceLeases 批量续约指定网关下的一组会话租约，返回已失效或被吊销的连接 ID 列表。
	RenewDeviceLeases(ctx context.Context, gatewayID string, items []SessionLeaseItem, newLeaseUntilMs int64) (revoked []uint64, err error)
	// SetUserBanned 设置或解除用户封禁状态；封禁时同时吊销并返回该用户所有在线设备路由。
	SetUserBanned(ctx context.Context, appID string, userID uint64, banned bool) ([]DeviceRoute, error)
	// RevokeUserRoutes 吊销指定用户全部设备（deviceID 为空）或单个设备的在线路由并返回被吊销路由列表。
	RevokeUserRoutes(ctx context.Context, appID string, userID uint64, deviceID string) ([]DeviceRoute, error)
	// SubscribeRouteChanges 订阅路由变更通知，返回用于取消订阅的清理函数。
	SubscribeRouteChanges(fn func(appID string, userID uint64, deviceID string)) (unsubscribe func())
	// RouteGeneration 返回路由存储当前的全局变更版本号，供本地缓存做版本失效判断。
	RouteGeneration() uint64
}

// IdempotencyStore 基于 (appID, senderID, convID, clientMsgID) 实现粘性身份四态幂等保护。
type IdempotencyStore interface {
	// Reserve 尝试为上行消息抢占幂等锁并绑定粘性 serverMsgID，若已存在记录则返回当前状态及历史回执。
	Reserve(ctx context.Context, appID string, senderID uint64, convID, clientMsgID, token string, proposedServerMsgID int64, lockTTL, recordTTL time.Duration) (IdempReserveResult, error)
	// Release 凭抢占 token 释放处理中锁（如入队失败时回滚为可重试状态，但保留粘性 serverMsgID）。
	Release(ctx context.Context, appID string, senderID uint64, convID, clientMsgID, token string, recordTTL time.Duration) error
	// SaveAccepted 将幂等记录推进为已受理状态并缓存受理回执。
	SaveAccepted(ctx context.Context, appID string, senderID uint64, convID, clientMsgID string, ack UplinkAck, ttl time.Duration) error
	// Complete 将幂等记录推进为已完成状态并缓存最终落库回执。
	Complete(ctx context.Context, appID string, senderID uint64, convID, clientMsgID string, ack UplinkAck, ttl time.Duration) error
}

// SeqAllocator 保留供历史空洞迁移与兼容测试使用（正常消息链路已升级为 TimelineStore.CommitBatchTx 统一事务发号）。
type SeqAllocator interface {
	// Malloc 为指定会话批量申请 count 个连续递增序列号，返回闭区间 [startSeq, endSeq]。
	Malloc(ctx context.Context, convKey string, count int64) (startSeq, endSeq int64, err error)
	// CurrentMax 返回指定会话当前已分配的最大序列号。
	CurrentMax(ctx context.Context, convKey string) (int64, error)
}

// TimelineStore 采用 MongoDB 副本集事务 + 100 条分桶模式统一管理发号、逻辑绑定、槽位 Write-Once、写围栏代数与三水位。
type TimelineStore interface {
	// CommitBatchTx 在单事务中原子完成：校验并修改会话头（形成真实写冲突）-> 查重 -> 分配连续 Seq -> 写绑定表 -> Write-Once 落桶 -> 推进连续水位。
	CommitBatchTx(ctx context.Context, req CommitBatchReq) (CommitBatchResult, error)
	// ClaimWriterEpoch 为新接管分区的消费者原子递增会话写代数并封口低于 sealBeforeSeq 的历史孤儿空洞。
	ClaimWriterEpoch(ctx context.Context, convKey string, sealBeforeSeq int64) (uint64, error)
	// RecordSeqSkipWithEpoch 在核验 writerEpoch 合法且目标区间未被有效消息绑定/占用的前提下幂等封口空洞并推进 readable_seq。
	RecordSeqSkipWithEpoch(ctx context.Context, convKey string, writerEpoch uint64, fromSeq, toSeq int64) error
	// RecordSeqSkip 不带写代数校验的空洞封口接口（用于兼容路径或单测）。
	RecordSeqSkip(ctx context.Context, convKey string, fromSeq, toSeq int64) error
	// LookupMsgBindings 批量查询去重键对应的既有消息绑定关系（dedupKey -> MsgBinding）。
	LookupMsgBindings(ctx context.Context, convKey string, dedupKeys []string) (map[string]MsgBinding, error)
	// BindMsgBindings 在校验 writerEpoch 合法后批量持久化去重键与 Seq/ServerMsgID 的绑定关系。
	BindMsgBindings(ctx context.Context, convKey string, writerEpoch uint64, proposed map[string]MsgBinding) (map[string]MsgBinding, error)
	// BatchAppendWithEpoch 在校验 writerEpoch 合法后按 Write-Once 语义批量将消息追加至时间线分桶。
	BatchAppendWithEpoch(ctx context.Context, convKey string, writerEpoch uint64, msgs []Message) error
	// BatchAppend 不带写代数校验的批量追加消息接口（用于兼容路径或单测）。
	BatchAppend(ctx context.Context, convKey string, msgs []Message) error
	// ReadRange 按序列号区间 (afterSeq, untilSeq] 顺序读取最多 limit 条消息。
	ReadRange(ctx context.Context, convKey string, afterSeq, untilSeq int64, limit int) ([]Message, error)
	// MarkRecalled 将指定会话中目标 (seq, serverMsgID) 的消息标记为已撤回。
	MarkRecalled(ctx context.Context, convKey string, seq int64, serverMsgID int64) error
	// PersistRecall 原子持久化消息撤回标记与撤回补偿事件记录，返回补偿记录 ID。
	PersistRecall(ctx context.Context, convKey string, targetSeq, targetMsgID int64, event Message) (string, error)
	// ListPendingRecalls 查询待异步广播/落盘补偿的撤回事件列表。
	ListPendingRecalls(ctx context.Context, limit int) ([]PendingRecall, error)
	// CompleteRecall 在撤回补偿投递完成后将对应待处理记录标记为已完成。
	CompleteRecall(ctx context.Context, id string) error
	// GetConvHead 查询单个会话当前对外可读的最大连续序列号（readable_seq）。
	GetConvHead(ctx context.Context, convKey string) (int64, error)
	// GetConvHeadMeta 查询单个会话的完整头部元数据（三水位、写代数、投影重试时间等）。
	GetConvHeadMeta(ctx context.Context, convKey string) (ConvHeadMeta, error)
	// BatchGetConvHeads 批量查询多个会话的 readable_seq。
	BatchGetConvHeads(ctx context.Context, convKeys []string) (map[string]int64, error)
	// BatchGetConvHeadMetas 批量查询多个会话的完整头部元数据。
	BatchGetConvHeadMetas(ctx context.Context, convKeys []string) (map[string]ConvHeadMeta, error)
	// AdvanceConvHead 将会话可读水位单调推进至指定 seq。
	AdvanceConvHead(ctx context.Context, convKey string, seq int64) error
	// AdvanceProjectedSeq 仅推进已投影水位（与 writer_epoch 完全隔离，后台补偿器绝不抢占 Kafka 消费者写代数）。
	AdvanceProjectedSeq(ctx context.Context, convKey string, projectedSeq int64) error
	// PostponeProjection 在投影失败时记录当前已投影水位并设置下次退避重试时间。
	PostponeProjection(ctx context.Context, convKey string, projectedSeq int64, retryAt time.Time) error
	// ListUnprojectedConvs 查询满足 projected_seq < readable_seq 的待恢复投影会话。
	ListUnprojectedConvs(ctx context.Context, limit int) ([]ConvHeadMeta, error)
}

// PartitionLifecycleHooks 定义 Kafka 消费组分区再均衡生命周期回调（严格区分正常 Revoked 与异常 Lost）。
type PartitionLifecycleHooks struct {
	OnAssigned func(partitions []int32)                      // 分区新分配到当前消费者实例时触发
	OnRevoked  func(ctx context.Context, partitions []int32) // 正常再均衡撤销分区前触发（允许优雅刷盘提交）
	OnLost     func(partitions []int32)                      // 会话超时等异常丢失分区所有权时触发（禁止继续提交）
}

// EventBus 解耦 MsgCore 上行受理与 MsgTransfer 异步批落库。
type EventBus interface {
	// Publish 按 partitionKey（通常为 convKey）将消息有序发布至事件总线。
	Publish(ctx context.Context, partitionKey string, msg Message) error
	// Subscribe 订阅事件总线并按分区键批量消费消息。
	Subscribe(ctx context.Context, handler func(ctx context.Context, partitionKey string, batch []Message) error) error
}

// PartitionConvBatch 表示单个 Kafka 分区批次内按会话键聚合的一组有序消息，供跨会话组提交使用。
type PartitionConvBatch struct {
	PartitionKey string
	Msgs         []Message
}

// RebalanceAwareEventBus 扩展分区所有权感知能力，将 Kafka 分区分配/撤销/丢失直接绑定至下游写代数管理。
type RebalanceAwareEventBus interface {
	EventBus
	// SubscribeWithLifecycle 带分区生命周期钩子的订阅方法，回调中透传具体分区号、分区键与消息批次。
	SubscribeWithLifecycle(
		ctx context.Context,
		hooks PartitionLifecycleHooks,
		handler func(ctx context.Context, partition int32, partitionKey string, batch []Message) error,
	) error
}

// GroupBatchEventBus 在 RebalanceAwareEventBus 基础上支持将同分区内多个互不相交的会话合并为一组批量提交，
// 失败时自动回退到单会话回调以保持精确隔离与写代数围栏。
type GroupBatchEventBus interface {
	RebalanceAwareEventBus
	SubscribeWithGroupBatch(
		ctx context.Context,
		hooks PartitionLifecycleHooks,
		groupHandler func(ctx context.Context, partition int32, groups []PartitionConvBatch) error,
		singleHandler func(ctx context.Context, partition int32, partitionKey string, batch []Message) error,
	) error
}

// ConvStore 管理租户隔离的会话元数据、单向扩散模式、成员代数权限边界、成员级幂等摘要投影与大群稀疏 @ 索引。
type ConvStore interface {
	// EnsurePrivateConv 确保双人单聊会话存在并返回规范化会话 ID。
	EnsurePrivateConv(ctx context.Context, appID string, u1, u2 uint64) (string, error)
	// CreateOrUpdateGroup 创建或更新群聊元信息与成员列表，新成员可见起点对齐 currentConvMaxSeq。
	CreateOrUpdateGroup(ctx context.Context, appID, groupID string, memberIDs []uint64, currentConvMaxSeq int64) (GroupMeta, error)
	// AddGroupMember 将用户加入群聊并设置入群可见起始序号 joinSeq，返回递增后的成员代数。
	AddGroupMember(ctx context.Context, appID, groupID string, uid uint64, joinSeq int64) (uint64, error)
	// UpgradeGroupDiffusionMode 将群聊单向升级为读扩散模式并记录切换水位 switchSeq。
	UpgradeGroupDiffusionMode(ctx context.Context, appID, convID string, switchSeq int64) (DiffusionMode, error)
	// GetGroupSendAccess 用同一快照读取群是否存在、禁言状态及指定发送者的成员资格。
	GetGroupSendAccess(ctx context.Context, appID, convID string, userID uint64) (GroupSendAccess, bool, error)
	// GetGroupHeader 读取版本和扩散模式。threshold > 0 时同时检查写扩散群是否超过阈值。
	GetGroupHeader(ctx context.Context, appID, convID string, threshold int) (GroupHeader, bool, error)
	// GetGroupMember 查询单个群成员的在群状态、可见边界与成员代数。
	GetGroupMember(ctx context.Context, appID, convID string, userID uint64) (GroupMemberInfo, bool, error)
	// GetGroupMeta 查询群聊完整元数据及成员集合。
	GetGroupMeta(ctx context.Context, appID, convID string) (GroupMeta, bool, error)
	// GetUserConvState 查询指定用户的单会话视图状态（已读水位、最新摘要、权限边界等）。
	GetUserConvState(ctx context.Context, appID string, userID uint64, convID string) (UserConvState, bool, error)
	// ApplyConvSummary 执行成员级幂等条件摘要投影（严格校验成员代数与退群边界，绝不修改 MinSeq/MaxSeq/MemberStatus/MembershipVersion）。
	ApplyConvSummary(ctx context.Context, mut ConvSummaryMutation) (applied bool, err error)
	// ListUserConvsPage 按 afterConvID 游标分页拉取用户的会话列表。
	ListUserConvsPage(ctx context.Context, appID string, userID uint64, afterConvID string, limit int) ([]UserConvState, error)
	// UpdateHasReadSeq 在校验成员代数匹配的前提下将用户会话已读水位单调推进至 readSeq。
	UpdateHasReadSeq(ctx context.Context, appID string, userID uint64, convID string, membershipVersion uint64, readSeq int64) (UserConvState, error)
	// RecordMentions 为大群消息批量写入稀疏 @ 提及索引，便于按区间统计未读 @ 数。
	RecordMentions(ctx context.Context, appID, convID string, seq int64, userIDs []uint64) error
	// CountUnreadMentions 统计指定用户在会话 (afterSeq, untilSeq] 区间内的未读 @ 提及次数。
	CountUnreadMentions(ctx context.Context, appID string, userID uint64, convID string, afterSeq, untilSeq int64) (int32, error)
}

// GatewayPusher 是中台 Dispatcher/State 到接入层 Gateway 的内部推送抽象接口。
// 由 State 与 Conv Dispatcher 调用，具体由 Gateway 侧实现。
type GatewayPusher interface {
	// GatewayID 返回该推送句柄对应的目标网关节点唯一标识。
	GatewayID() string
	// PushDirect 向指定网关上的一组连接直推不可变协议帧，返回尝试推送数与因背压丢弃数。
	PushDirect(ctx context.Context, connIDs []uint64, frame protocol.ImmutableFrame) (attempted, dropped int)
	// InstallBlock 在目标网关安装或更新大群推送路由块（供后续按 Block 零拷贝多播）。
	InstallBlock(ctx context.Context, block roomwire.Block) error
	// PushByBlock 按已安装的 Block 键在网关本地扇出推送消息帧；若块缺失则 missing 返回 true 触发补装。
	PushByBlock(ctx context.Context, key roomwire.Key, convID string, seq int64, frame protocol.ImmutableFrame) (attempted, dropped int, missing bool)
	// BroadcastLocalRoom 向目标网关本机加入指定直播间的所有连接广播协议帧。
	BroadcastLocalRoom(ctx context.Context, roomID string, frame protocol.ImmutableFrame) (attempted, dropped int)
}

// GatewayControl 扩展 GatewayPusher，供独立 State 进程通过 gRPC 对 Gateway 执行连接绑定与按代数幂等精准踢断。
type GatewayControl interface {
	GatewayPusher
	// BindUser 将网关本地连接 connID 与已鉴权用户 uid 绑定，连接已关闭时返回 false。
	BindUser(connID uint64, uid uint64) bool
	// KickConn 立即断开指定连接（不附带业务踢线通知帧）。
	KickConn(connID uint64)
	// KickConnWithNotice 仅当连接当前代数匹配 expectedGen 时发送踢线通知帧并断开连接，避免误踢新会话。
	KickConnWithNotice(ctx context.Context, connID uint64, expectedGen uint64, notice KickNotice) bool
}
