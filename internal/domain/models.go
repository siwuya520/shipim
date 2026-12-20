// Package domain 定义 IM 系统的纯领域模型：长连接协议消息体、会话/消息/路由/群组实体，
// 以及租户与会话复合主键、扩散模式等核心数据结构。本包不依赖任何基础设施实现，
// 是全系统的「词汇表」，供 Gateway、State、Worker、Conv Dispatcher、Transfer 等所有上层包共享引用。
package domain

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// DefaultAppID 是未显式指定租户时的默认规范租户标识。
	DefaultAppID = "default"
)

var (
	// ErrSessionRevoked 表示当前连接的会话代数已被同设备新登录顶替或已被注销。
	ErrSessionRevoked = errors.New("session revoked or superseded")
	// ErrUserBanned 表示该账号已被封禁，禁止鉴权建连及收发业务帧。
	ErrUserBanned = errors.New("user is banned")
	// ErrStaleWriterEpoch 表示旧消费实例持有的写代数已落后于新分区拥有者，拒绝迟到写入以保护连续水位。
	ErrStaleWriterEpoch = errors.New("stale timeline writer epoch")
	// ErrPartitionOwnershipLost 表示当前消费者已失去 Kafka 分区所有权（Revoked/Lost），必须立即终止当前消费周期。
	ErrPartitionOwnershipLost = errors.New("partition ownership lost")
	// ErrTransactionsUnsupported 表示底层 MongoDB 未启用副本集/分片事务（严禁静默降级到非事务单节点模式）。
	ErrTransactionsUnsupported = errors.New("mongodb replica set transactions required; standalone fallback is disabled")
)

// NormalizeAppID 规范化业务租户标识（去除空白，空值归一为 DefaultAppID）。
func NormalizeAppID(appID string) string {
	trimmed := strings.TrimSpace(appID)
	if trimmed == "" {
		return DefaultAppID
	}
	return trimmed
}

// UserKey 是全链路统一的租户级用户复合主键（杜绝跨租户同数值 UID 串路由、串状态）。
type UserKey struct {
	AppID  string `json:"app_id"`
	UserID uint64 `json:"user_id"`
}

// NewUserKey 构造租户级用户主键，并对 appID 做规范化（去空白、空值归一为默认租户）。
func NewUserKey(appID string, userID uint64) UserKey {
	return UserKey{AppID: NormalizeAppID(appID), UserID: userID}
}

// HashTag 生成满足 Redis Cluster 同槽位（CRC16 Hash Tag）要求的主键片段 "<app_id>:<user_id>"。
func (k UserKey) HashTag() string {
	return fmt.Sprintf("%s:%d", NormalizeAppID(k.AppID), k.UserID)
}

func (k UserKey) String() string {
	return k.HashTag()
}

// ConvKey 是全链路统一的租户级会话复合主键（杜绝跨租户同会话名串消息、串水位）。
type ConvKey struct {
	AppID  string `json:"app_id"`
	ConvID string `json:"conv_id"`
}

// NewConvKey 构造租户级会话主键，兼容 convID 内嵌 "<app_id>|" 前缀的历史格式。
// 剥离内嵌前缀后，显式 appID 非空时以其为准，否则回退到内嵌租户。
func NewConvKey(appID, convID string) ConvKey {
	if idx := strings.IndexByte(convID, '|'); idx > 0 { // convID 内嵌了租户前缀，需拆分
		embeddedApp := convID[:idx]
		rawConv := convID[idx+1:]
		if strings.TrimSpace(appID) == "" { // 未显式指定租户时采用内嵌的 app_id
			return ConvKey{AppID: NormalizeAppID(embeddedApp), ConvID: rawConv}
		}
		return ConvKey{AppID: NormalizeAppID(appID), ConvID: rawConv} // 显式租户优先，但始终剥离内嵌前缀
	}
	return ConvKey{AppID: NormalizeAppID(appID), ConvID: convID}
}

func (k ConvKey) String() string {
	return NormalizeAppID(k.AppID) + "|" + k.ConvID
}

// ScopedConvID 生成带租户命名空间的规范存储/分区键 "<app_id>|<conv_id>"。
func ScopedConvID(appID, convID string) string {
	return NewConvKey(appID, convID).String()
}

// ParseConvKey 将可能带 "<app_id>|" 前缀的会话键还原为结构化 ConvKey。
func ParseConvKey(scopedOrRaw string) ConvKey {
	if idx := strings.IndexByte(scopedOrRaw, '|'); idx > 0 {
		return ConvKey{
			AppID:  NormalizeAppID(scopedOrRaw[:idx]),
			ConvID: scopedOrRaw[idx+1:],
		}
	}
	return ConvKey{AppID: DefaultAppID, ConvID: scopedOrRaw}
}

// ConvType 定义会话类型（决定读写扩散策略、会话 ID 规范与分发路径）。
type ConvType int32

const (
	ConvTypeUnspecified ConvType = 0 // 未指定（默认无效值）
	ConvTypePrivate     ConvType = 1 // 1v1 私聊会话（ID 格式：p:<小UID>:<大UID>）
	ConvTypeGroup       ConvType = 2 // 群聊/游戏联盟群会话（ID 格式：g:<groupID>）
	ConvTypeChannel     ConvType = 3 // 直播间/世界弹幕广播频道（ID 格式：c:<channelID>）
	ConvTypeSystem      ConvType = 4 // 系统通知会话（如运营公告、官方助手）
)

// MsgStatus 定义消息生命周期状态。
type MsgStatus int32

const (
	MsgStatusNormal   MsgStatus = 0 // 正常可见消息
	MsgStatusRecalled MsgStatus = 1 // 已被发送方撤回（消息内容被清空，保留占位序号）
	MsgStatusDeleted  MsgStatus = 2 // 已被逻辑删除
)

// DiffusionMode 定义会话持久化的摘要扩散模型（支持普通小群达到阈值后单向升级为纯读扩散，禁止反复横跳）。
type DiffusionMode uint8

const (
	DiffusionWrite DiffusionMode = 1 // 写扩散：按成员级 summary_seq 投递持久摘要与 @ 计数（私聊与普通小群默认）
	DiffusionRead  DiffusionMode = 2 // 读扩散：不逐成员写摘要，在 Timeline 事务内维护会话头摘要 + 稀疏 @ 索引（万人大群/广播频道）
)

// MemberStatus 定义用户在群/会话中的显式成员身份状态（消除 max_seq=0 在“无上限”与“第 0 条即退群”之间的语义歧义）。
type MemberStatus uint8

const (
	MemberStatusActive MemberStatus = 1 // 正常在会话/在群（无退群上限）
	MemberStatusLeft   MemberStatus = 2 // 已退群/被踢（受 MaxSeq 截断，且冻结退群时刻摘要快照）
)

// FanoutMode 定义按 app_id 配置的多租户大群/频道在线推送扇出策略：
//   - FanoutModeRouteBlock（可靠大群模式，默认）：采用按 UserID 哈希分桶的 SHA-256 内容寻址路由块；
//   - FanoutModeLocalRoom（高流动直播间模式）：采用网关本地 JoinLocalRoom 订阅表 + 纯 room_id 广播。
type FanoutMode int32

const (
	FanoutModeRouteBlock FanoutMode = 0 // 默认：可靠大群模式
	FanoutModeLocalRoom  FanoutMode = 1 // 直播间模式
)

// AppPolicy 描述单个业务租户（app_id）在消息中台中的专属分发策略。
type AppPolicy struct {
	AppID               string     `json:"app_id"`                 // 业务租户标识
	FanoutMode          FanoutMode `json:"fanout_mode"`            // 大群/频道在线推送扇出模式（路由块或本地房间）
	LargeGroupThreshold int        `json:"large_group_threshold"`  // 触发大群纯读扩散的人数阈值（默认 200）
	AllowDropOnOverload bool       `json:"allow_drop_on_overload"` // 队列过载时是否允许丢弃瞬态在线推送（持久历史仍可补拉）
}

// PrivateConvID 生成确定性的 1v1 私聊规范会话 ID（自动按小 UID 在前排序，确保双方得到同一 ID）。
func PrivateConvID(u1, u2 uint64) string {
	if u1 > u2 {
		u1, u2 = u2, u1
	}
	return fmt.Sprintf("p:%d:%d", u1, u2)
}

// GroupConvID 生成群聊/联盟群规范会话 ID（前缀 g:）。
func GroupConvID(groupID string) string {
	return "g:" + groupID
}

// ChannelConvID 生成广播/世界/弹幕频道规范会话 ID（前缀 c:）。
func ChannelConvID(channelID string) string {
	return "c:" + channelID
}

// ============================================================
// 长连接协议消息体（经 JSON 序列化后封装在 LTV 二进制帧 Payload 内）
// ============================================================

// VerifyReq 是客户端建连后必须发送的首帧鉴权请求（CmdVerifyReq）。
type VerifyReq struct {
	AppID       string `json:"app_id"`                  // 客户端声明的租户标识（仅作参考，服务端以 Token 签名内 app_id 为准）
	UserID      uint64 `json:"user_id"`                 // 用户唯一数字 ID
	DeviceID    string `json:"device_id"`               // 设备唯一标识（用于多端共存与同端顶号）
	Token       string `json:"token"`                   // Login 签发的访问令牌（含签名、过期时间与权威 app_id）
	WorkerSvcID string `json:"worker_svc_id,omitempty"` // 可选：Login/Agent 分配的亲和 Worker 实例标识
}

// VerifyAck 是鉴权或租约重连成功/失败后的服务端响应（CmdVerifyAck）。
type VerifyAck struct {
	Code       int32  `json:"code"`       // 状态码：0=成功，401=鉴权失败/被踢，403=封禁，503=服务暂不可用
	Message    string `json:"message"`    // 结果说明或原因（如 "ok" / "reused_lease" / 错误详情）
	ConnID     uint64 `json:"conn_id"`    // 服务端为本次 TCP 长连接分配的 64 位 Snowflake 唯一连接 ID
	Generation uint64 `json:"generation"` // 同设备单调递增会话代数（重登顶号递增，用于废弃旧连接）
}

// ReconnectReq 是客户端在断线重连宽限租约内发起的无损重连请求（CmdReconnectReq，支持跨网关热切）。
type ReconnectReq struct {
	AppID       string `json:"app_id"`                  // 租户标识（服务端仍以 Token 内权威 app_id 为准）
	UserID      uint64 `json:"user_id"`                 // 用户 ID
	DeviceID    string `json:"device_id"`               // 设备 ID
	Token       string `json:"token"`                   // 访问令牌
	PrevConnID  uint64 `json:"prev_conn_id"`            // 断线前持有的旧连接 ID（用于核验并接管宽限期租约）
	WorkerSvcID string `json:"worker_svc_id,omitempty"` // 可选：亲和 Worker 实例标识
}

// UplinkMsg 是客户端发送的一条上行聊天消息请求（CmdUplinkMsg）。
type UplinkMsg struct {
	ClientMsgID string   `json:"client_msg_id"`         // 客户端生成的业务幂等 ID（超时重试必须保持不变）
	ConvID      string   `json:"conv_id"`               // 目标规范会话 ID（如 p:1:2 / g:100 / c:world）
	ConvType    ConvType `json:"conv_type"`             // 会话类型（私聊/群聊/频道/系统）
	ContentType int32    `json:"content_type"`          // 消息内容类型（文本/图片URL/系统事件等业务自定义枚举）
	Payload     []byte   `json:"payload"`               // 消息正文载荷（富媒体仅存 URL 元数据，严禁直接塞大文件）
	AtUserIDs   []uint64 `json:"at_user_ids,omitempty"` // 群聊中定向 @ 提醒的用户 ID 列表
}

// UplinkAck 是服务端对客户端上行消息的确认回执（CmdUplinkAck）。
type UplinkAck struct {
	Code         int32  `json:"code"`                     // 状态码：0=已受理/已落库，403=无权限/禁言，409=并发处理中，413=超帧，503=Kafka 暂不可用
	Message      string `json:"message"`                  // 结果说明（如 "accepted" / "committed" / 错误原因）
	ClientMsgID  string `json:"client_msg_id"`            // 回传原客户端幂等 ID
	ServerMsgID  int64  `json:"server_msg_id"`            // 服务端 Snowflake 分配的全局唯一消息 ID
	Seq          int64  `json:"seq"`                      // 会话内连续递增序列号（异步受理阶段可能为 0，落库后重试可查到规范 Seq）
	ServerTimeMs int64  `json:"server_time_ms"`           // 服务端受理时间戳（毫秒）
	Deduplicated bool   `json:"deduplicated"`             // 是否命中服务端幂等去重返回已有结果
	RetryAfterMs int64  `json:"retry_after_ms,omitempty"` // 在途占位剩余毫秒数，仅用于提示同 ID 重试
}

// Message 是落库持久化与下行推送的完整标准消息实体。
type Message struct {
	GuildCommand *GuildCommand `json:"guild_command,omitempty"` // internal Kafka control record
	GuildVersion uint64        `json:"guild_version,omitempty"`
	HotPush      bool          `json:"hot_push,omitempty"`
	ServerMsgID  int64         `json:"server_msg_id"`         // 服务端全局唯一消息 ID（Snowflake）
	ClientMsgID  string        `json:"client_msg_id"`         // 发送方客户端幂等 ID
	AppID        string        `json:"app_id"`                // 所属业务租户标识
	ConvID       string        `json:"conv_id"`               // 所属规范会话 ID
	ConvType     ConvType      `json:"conv_type"`             // 会话类型
	Seq          int64         `json:"seq"`                   // 会话内严格递增的持久化序号（Timeline 排序与补拉依据）
	SenderID     uint64        `json:"sender_id"`             // 发送者用户 ID
	ContentType  int32         `json:"content_type"`          // 消息内容类型
	Payload      []byte        `json:"payload"`               // 消息正文载荷（撤回后会被清空）
	Status       MsgStatus     `json:"status"`                // 消息状态（正常/已撤回/已删除）
	CreatedAtMs  int64         `json:"created_at_ms"`         // 消息创建时间戳（毫秒）
	AtUserIDs    []uint64      `json:"at_user_ids,omitempty"` // 定向 @ 提醒的目标用户 ID 列表
}

// DownlinkBatch 是服务端推向客户端的下行消息批次（CmdDownlinkPush）。
type DownlinkBatch struct {
	ConvID string    `json:"conv_id"` // 会话 ID
	Items  []Message `json:"items"`   // 本次微批聚合推送的消息列表（按 Seq 升序）
}

// DownlinkAck 是客户端对下行推送的应用层确认（CmdDownlinkAck）。
type DownlinkAck struct {
	ConvID string `json:"conv_id"` // 会话 ID
	Seq    int64  `json:"seq"`     // 客户端已收到的消息序号
}

// SyncReq 是客户端离线重连或检测到 Seq 断层时发起的增量补拉请求（CmdSyncReq）。
type SyncReq struct {
	ConvID   string `json:"conv_id"`   // 要补拉的会话 ID
	AfterSeq int64  `json:"after_seq"` // 本地已连续同步到的最大游标（拉取严格大于此值的消息）
	UntilSeq int64  `json:"until_seq"` // 固定高水位上界（首页传 0 由服务端冻结当前 readable_seq，后续翻页沿用防漂移）
	Limit    int    `json:"limit"`     // 本页最大期望条数（同时受服务端 <60KiB 单帧字节预算约束）
}

// SyncAck 是增量补拉响应（CmdSyncAck）。
type SyncAck struct {
	Code     int32     `json:"code"`      // 状态码：0=成功
	Message  string    `json:"message"`   // 错误信息
	ConvID   string    `json:"conv_id"`   // 会话 ID
	Items    []Message `json:"items"`     // 本页返回的消息列表
	NextSeq  int64     `json:"next_seq"`  // 客户端下一次翻页应传入的 AfterSeq（可安全跨过已封口空洞）
	UntilSeq int64     `json:"until_seq"` // 本轮补拉冻结的高水位上界
	More     bool      `json:"more"`      // 是否还有后续页待拉取
	Limited  bool      `json:"limited"`   // 是否被用户退群/被踢权限上界（MaxSeq）截断
}

// ReadReportReq 是客户端上报会话已读位点的请求（CmdReadReportReq）。
type ReadReportReq struct {
	ConvID     string `json:"conv_id"`      // 会话 ID
	HasReadSeq int64  `json:"has_read_seq"` // 客户端上报的已读最大序号（服务端按可读水位与权限边界收窄后单调推进）
}

// ReadReportAck 是已读上报回执（CmdReadReportAck；跨端已读通知复用同命令但不携带 request_id）。
type ReadReportAck struct {
	Code       int32  `json:"code"`         // 状态码：0=成功
	ConvID     string `json:"conv_id"`      // 会话 ID
	HasReadSeq int64  `json:"has_read_seq"` // 服务端落库后的最新已读序号
	Unread     int64  `json:"unread"`       // 更新后的剩余未读数
}

// RecallReq 是发送方撤回已发消息的请求（CmdRecallReq）。
type RecallReq struct {
	ConvID      string `json:"conv_id"`       // 会话 ID
	ServerMsgID int64  `json:"server_msg_id"` // 要撤回的服务端消息 ID
	Seq         int64  `json:"seq"`           // 要撤回的消息序号
}

// RecallAck 是撤回操作响应（CmdRecallAck）。
type RecallAck struct {
	Code        int32  `json:"code"`          // 状态码：0=成功，403=非发送者或超过 2 分钟撤回窗口
	Message     string `json:"message"`       // 结果说明
	ConvID      string `json:"conv_id"`       // 会话 ID
	ServerMsgID int64  `json:"server_msg_id"` // 被撤回的消息 ID
	CtrlSeq     int64  `json:"ctrl_seq"`      // 撤回控制事件在会话 Timeline 中的序号
}

// JoinRoomReq 是直播间模式下客户端沿 TCP 长连接上报的进房请求（CmdJoinRoom）。
type JoinRoomReq struct {
	RoomID     string `json:"room_id"`               // 目标直播间/广播频道 ID
	RoomToken  string `json:"room_token"`            // 业务方签发的租户级 HMAC 房间票据（绑定 app_id/user_id/room_id/过期时间）
	ReplaceOld bool   `json:"replace_old,omitempty"` // 达到单连接最大房间配额时是否自动替换最早加入的房间
}

// JoinRoomAck 是 Gateway 本机验签与配额检查后的进房响应（CmdJoinRoomAck）。
type JoinRoomAck struct {
	Code    int32  `json:"code"`    // 状态码：0=成功，401/403=票据无效或跨租户，429=超出房间数上限
	Message string `json:"message"` // 结果说明
	RoomID  string `json:"room_id"` // 房间 ID
}

// LeaveRoomReq 是客户端主动退直播间请求（CmdLeaveRoom）。
type LeaveRoomReq struct {
	RoomID string `json:"room_id"` // 要退出的房间 ID
}

// LeaveRoomAck 是退直播间响应（CmdLeaveRoomAck）。
type LeaveRoomAck struct {
	Code   int32  `json:"code"`    // 状态码：0=成功
	RoomID string `json:"room_id"` // 房间 ID
}

// KickNotice 是服务端主动踢断连接时下发的控制通知（CmdKickNotice）。
type KickNotice struct {
	Code   int32  `json:"code"`   // 踢线状态码（如 401）
	Reason string `json:"reason"` // 踢线原因（如 "lease_expired" / "session_revoked" / "kicked_by_relogin" / "banned"）
}

// SyncConvsReq 是客户端发起的会话水位批量对账请求（CmdSyncConvsReq）。
type SyncConvsReq struct {
	KnownCursors map[string]int64 `json:"known_cursors,omitempty"` // 兼容旧客户端：可选上传本地已知游标表
	DeltaOnly    bool             `json:"delta_only,omitempty"`    // 是否仅返回存在增量未同步消息的会话
	AfterConvID  string           `json:"after_conv_id,omitempty"` // 键集分页游标：拉取字典序严格大于该 ConvID 的下一页会话
	Limit        int              `json:"limit,omitempty"`         // 本页最多返回的会话数
}

// ConvWatermark 描述单个会话在服务端的当前连续可读水位、用户权限边界与可见预览摘要。
type ConvWatermark struct {
	ConvID            string       `json:"conv_id"`                      // 会话 ID
	ConvType          ConvType     `json:"conv_type"`                    // 会话类型
	MemberStatus      MemberStatus `json:"member_status,omitempty"`      // 当前用户在该会话中的成员状态（在群/已离群）
	EffectiveHeadSeq  int64        `json:"effective_head_seq"`           // 对当前用户实际可见的最高可读水位（已叠加 MaxSeq 裁剪）
	MinSeq            int64        `json:"min_seq"`                      // 可见历史下界（入群前的历史不可见）
	MaxSeq            int64        `json:"max_seq"`                      // 可见历史上界（0=无上限，>0=退群/被踢截断位点）
	HasReadSeq        int64        `json:"has_read_seq"`                 // 用户当前已读最大序号
	ApproximateUnread int64        `json:"approximate_unread,omitempty"` // 估算未读数（EffectiveHeadSeq - HasReadSeq）
	UnreadAtCount     int32        `json:"unread_at_count,omitempty"`    // 未读定向 @ 提醒次数
	LastMsgSeq        int64        `json:"last_msg_seq,omitempty"`       // 最后一条可见消息序号（离群后为冻结快照）
	LastMsgBrief      string       `json:"last_msg_brief,omitempty"`     // 最后一条可见消息预览摘要
	LastMsgTimeMs     int64        `json:"last_msg_time_ms,omitempty"`   // 最后一条可见消息时间戳（毫秒）
}

// SyncConvsAck 是会话水位批量对账响应（CmdSyncConvsAck）。
type SyncConvsAck struct {
	Code       int32           `json:"code"`                   // 状态码：0=成功
	Message    string          `json:"message,omitempty"`      // 错误信息
	Items      []ConvWatermark `json:"items,omitempty"`        // 本页会话水位与摘要列表
	NextConvID string          `json:"next_conv_id,omitempty"` // 下一页键集分页游标（即使本页全部过滤也会推进）
	More       bool            `json:"more,omitempty"`         // 是否还有下一页会话
}

// Session 保存单条长连接已鉴权的权威会话凭据与单调代数（AppID 由验签后的 Token 权威决定）。
type Session struct {
	AppID        string `json:"app_id"`                   // 验签 Token 解出的权威租户标识
	UserID       uint64 `json:"user_id"`                  // 已鉴权用户 ID
	DeviceID     string `json:"device_id"`                // 设备标识
	GatewayID    string `json:"gateway_id"`               // 当前长连接所在的 Gateway 实例 ID
	ConnID       uint64 `json:"conn_id"`                  // 64 位唯一连接 ID
	Generation   uint64 `json:"generation"`               // 单调会话代数（顶号/封禁递增，用于拦截旧连接业务帧）
	LeaseUntilMs int64  `json:"lease_until_ms,omitempty"` // Gateway 本地活跃租约截止时间戳（毫秒，到期触发 lease_expired 止损）
	WorkerSvcID  string `json:"worker_svc_id,omitempty"`  // 亲和路由的目标 Worker 实例 ID
	InGrace      bool   `json:"in_grace,omitempty"`       // 是否处于断线重连 10s 宽限期
	Internal     bool   `json:"internal,omitempty"`       // 是否内部受信任调用（对外 Worker RPC 入口强制清零防伪造）
}

// SessionLeaseItem 是 Gateway 周期分批向 State 续租时上报的单条本地活跃会话摘要。
type SessionLeaseItem struct {
	AppID      string `json:"app_id"`     // 租户标识
	ConnID     uint64 `json:"conn_id"`    // 连接 ID
	UserID     uint64 `json:"user_id"`    // 用户 ID
	DeviceID   string `json:"device_id"`  // 设备 ID
	Generation uint64 `json:"generation"` // 本地持有的会话代数
}

// RenewSessionsResult 是 State 批量续租响应。
type RenewSessionsResult struct {
	LeaseUntilMs   int64    `json:"lease_until_ms"`             // 续租成功后的新活跃租约截止时间（毫秒）
	RevokedConnIDs []uint64 `json:"revoked_conn_ids,omitempty"` // 已被顶号/封禁/注销的失效连接 ID 列表（Gateway 立即踢断）
}

// BindSessionResult 是原子路由绑定/重连返回结果：支持幂等重绑、宽限租约判定与未完成旧连接补偿踢线。
type BindSessionResult struct {
	Generation     uint64       `json:"generation"`             // 本次绑定获得的权威会话代数
	ReusedLease    bool         `json:"reused_lease"`           // 是否在 10s 宽限期内成功接管了 prev_conn_id 租约
	ReusedSameConn bool         `json:"reused_same_conn"`       // 是否同一连接的幂等重绑（网络重试防自踢）
	PendingKick    *DeviceRoute `json:"pending_kick,omitempty"` // 需要被顶下线的旧连接路由（持久化至 Redis pending_kick 兜底）
}

// IdempReserveResult 表示上行幂等抢占结果。
type IdempReserveResult struct {
	Existing     *UplinkAck // 若之前已完成受理/提交，直接返回缓存的权威 ACK
	InFlight     bool       // 同一 client_msg_id 正在并发处理中（返回 409 request_in_flight）
	ServerMsgID  int64      // 本次抢占或复用到的服务端消息 ID
	RetryAfterMs int64      // 在途占位剩余毫秒数
}

// MsgBinding 记录一条逻辑消息在持久层的唯一绑定信息（im_msg_index）。
type MsgBinding struct {
	AppID       string `json:"app_id,omitempty" bson:"app_id,omitempty"`   // 租户标识
	ConvID      string `json:"conv_id,omitempty" bson:"conv_id,omitempty"` // 会话 ID
	DedupKey    string `json:"dedup_key" bson:"dedup_key"`                 // 逻辑去重键（c:<sender>:<client_msg_id> 或 s:<server_msg_id>）
	ServerMsgID int64  `json:"server_msg_id" bson:"server_msg_id"`         // 绑定的服务端消息 ID
	Seq         int64  `json:"seq" bson:"seq"`                             // 绑定的会话内唯一序号（重放永远复用此 Seq）
	Written     bool   `json:"written" bson:"written"`                     // 是否已完成分桶正文写入
}

// SeqRange 表示会话内合法无消息的跳过序号闭区间 [From, To]（用于兼容路径孤儿号段条件封口或历史迁移修复）。
type SeqRange struct {
	From int64 `json:"from" bson:"from"` // 跳过区间起始序号（含）
	To   int64 `json:"to" bson:"to"`     // 跳过区间结束序号（含）
}

// ConvHeadMeta 描述单个会话在 Timeline 中的三水位与会话级摘要元数据（im_conv_heads）：
// 严格满足 ProjectedSeq <= ReadableSeq <= AllocatedSeq。
type ConvHeadMeta struct {
	GuildRevision int64         `json:"guild_revision,omitempty" bson:"-"`
	AppID         string        `json:"app_id" bson:"app_id"`                                         // 租户标识
	ConvID        string        `json:"conv_id" bson:"conv_id"`                                       // 会话 ID
	AllocatedSeq  int64         `json:"allocated_seq" bson:"allocated_seq"`                           // 已分配的最大序号（单调递增）
	ReadableSeq   int64         `json:"readable_seq" bson:"committed_seq"`                            // 连续可读水位（客户端 Sync 补拉与未读计算的权威上界）
	ProjectedSeq  int64         `json:"projected_seq" bson:"projected_seq"`                           // 已完成摘要/@ 投影的进度水位（后台独立追平，不触碰 writer_epoch）
	WrittenMaxSeq int64         `json:"written_max_seq" bson:"written_max_seq"`                       // 分桶中已落槽的最大序号
	WriterEpoch   uint64        `json:"writer_epoch" bson:"writer_epoch"`                             // 当前分区持有者的单调写代数（重平衡切主递增，拦截旧消费者）
	WriteVersion  uint64        `json:"write_version" bson:"write_version"`                           // 每次事务实写递增的版本号（触发 WiredTiger 真实写冲突围栏）
	LastMsgSeq    int64         `json:"last_msg_seq,omitempty" bson:"last_msg_seq,omitempty"`         // 会话级最后一条消息序号（大群读扩散直接复用）
	LastMsgBrief  string        `json:"last_msg_brief,omitempty" bson:"last_msg_brief,omitempty"`     // 会话级最后一条消息摘要
	LastMsgTimeMs int64         `json:"last_msg_time_ms,omitempty" bson:"last_msg_time_ms,omitempty"` // 会话级最后一条消息时间戳（毫秒）
	DiffusionMode DiffusionMode `json:"diffusion_mode,omitempty" bson:"diffusion_mode,omitempty"`     // 会话持久化的扩散模式（写扩散/读扩散）
}

// PendingRecall 表示持久化撤回 Outbox 中的一条待发布控制事件记录。
type PendingRecall struct {
	ID    string  // Outbox 唯一记录 ID
	Event Message // 待发布到 Kafka 的撤回控制消息体
}

// ErrMembershipChanged 表示投影期间目标成员的群身份/成员代数已发生变化（例如被踢或重入群）。
var ErrMembershipChanged = errors.New("conversation membership changed")

// CommitBatchReq 是统一事务定序落库请求（单事务内完成写代数核验、查重、发号、绑定、Write-Once 分桶与水位推进）。
type CommitBatchReq struct {
	AppID             string        // 租户标识
	ConvID            string        // 会话 ID
	WriterEpoch       uint64        // 当前消费者持有的写代数围栏
	Msgs              []Message     // 本批次待提交的同会话消息列表
	UpdateHeadSummary bool          // 是否在事务内同步更新 MongoDB 会话头共享摘要（外部 MySQL 投影仍独立推进）
	DiffusionMode     DiffusionMode // 本会话当前扩散模式
}

// CommitBatchResult 是统一事务定序落库响应（事务回调零外部副作用，仅返回纯数据供外层执行缓存回填、投影与异步推送）。
type CommitBatchResult struct {
	Committed     []Message // 本次事务提交后带规范 Seq 的消息列表
	PrevReadable  int64     // 事务前的连续可读水位
	NewReadable   int64     // 事务后的连续可读水位
	PrevProjected int64     // 事务前的已投影水位
	NewProjected  int64     // 事务后的已投影水位
}

// MessageDedupKey 提取消息的稳定业务逻辑幂等键。
func MessageDedupKey(m Message) string {
	if m.ClientMsgID != "" { // 优先用 (发送方, 客户端幂等 ID)，同发送方重投可稳定命中
		return fmt.Sprintf("c:%d:%s", m.SenderID, m.ClientMsgID)
	}
	if m.ServerMsgID > 0 { // 无客户端 ID 时（如系统/控制消息）退回服务端消息 ID
		return fmt.Sprintf("s:%d", m.ServerMsgID)
	}
	return ""
}

// MakeMsgBrief 提取消息的短文本预览摘要（撤回消息返回标准提示）。
func MakeMsgBrief(m Message) string {
	if m.Status == MsgStatusRecalled {
		return "[消息已撤回]"
	}
	const maxLen = 64
	s := string(m.Payload)
	if len(s) > maxLen {
		return s[:maxLen]
	}
	return s
}

// ============================================================
// 基础设施与核心领域实体
// ============================================================

// GatewayNode 表示单个 Gateway 实例通过 etcd 周期上报的负载状态快照。
type GatewayNode struct {
	SvcID            string    `json:"svc_id"`             // 网关唯一实例 ID
	AppID            string    `json:"app_id"`             // 所属租户（空表示共享网关池）
	Addr             string    `json:"addr"`               // 对外公网 TCP 接入地址
	RPCAddr          string    `json:"rpc_addr,omitempty"` // 对内回推/踢线 gRPC 地址
	Protocol         string    `json:"protocol"`           // 接入协议（如 "tcp"）
	Zone             string    `json:"zone"`               // 所在可用区/故障域（用于跨 Zone 主备调度）
	Backup           bool      `json:"backup"`             // 是否为备用池节点
	Draining         bool      `json:"draining"`           // 是否正在优雅摘流（调度器自动过滤）
	ConnNum          int64     `json:"conn_num"`           // 当前活跃连接数
	MaxConn          int64     `json:"max_conn"`           // 单机最大连接数上限
	EgressBps        int64     `json:"egress_bps"`         // 实时统计的下行出口带宽（字节/秒）
	SafeEgressBudget int64     `json:"safe_egress_budget"` // 下行安全带宽预算（字节/秒，用于平滑带宽调权）
	ReportedAt       time.Time `json:"reported_at"`        // 最近一次心跳上报时间
}

// ServiceEndpoint 表示后端 State 或 Worker 实例在 etcd 注册的在线服务寻址信息。
type ServiceEndpoint struct {
	Role       string    `json:"role"`           // 服务角色："state" | "worker"
	SvcID      string    `json:"svc_id"`         // 实例唯一 ID
	RPCAddr    string    `json:"rpc_addr"`       // 内部 gRPC 监听/通告地址
	Zone       string    `json:"zone,omitempty"` // 所在可用区
	ReportedAt time.Time `json:"reported_at"`    // 注册/续约时间
}

// DeviceRoute 记录某用户单个在线设备到「网关实例 + 连接 ID + 会话代数」的精确路由映射。
type DeviceRoute struct {
	AppID          string `json:"app_id"`                     // 租户标识
	UserID         uint64 `json:"user_id"`                    // 用户 ID
	DeviceID       string `json:"device_id"`                  // 设备 ID
	GatewayID      string `json:"gateway_id"`                 // 连接所在 Gateway 实例 ID
	GatewayRPCAddr string `json:"gateway_rpc_addr,omitempty"` // 目标 Gateway 的内部 gRPC 地址（支撑无状态 State 直接回调踢线）
	ConnID         uint64 `json:"conn_id"`                    // 64 位唯一连接 ID
	ConnIDStr      string `json:"conn_id_str,omitempty"`      // 连接 ID 的字符串表示（防 Redis Lua 浮点精度截断）
	Generation     uint64 `json:"generation"`                 // 单调会话代数
	LeaseUntilMs   int64  `json:"lease_until_ms,omitempty"`   // 活跃租约或断线宽限截止时间戳（毫秒）
	UpdatedAt      int64  `json:"updated_at"`                 // 最近更新时间戳（毫秒）
}

// UserConvState 记录单用户在单会话中的权限边界、成员代数、摘要进度与已读状态：
//   - 成员权限模块独占：MinSeq / MaxSeq / MemberStatus / MembershipVersion；
//   - 摘要投影模块维护：SummarySeq / LastMsgSeq / LastMsgBrief / LastMsgTimeMs；
//   - 已读与提醒协调：HasReadSeq / UnreadAtCount。
type UserConvState struct {
	AppID             string       `json:"app_id"`             // 租户标识
	UserID            uint64       `json:"user_id"`            // 用户 ID
	ConvID            string       `json:"conv_id"`            // 会话 ID
	ConvType          ConvType     `json:"conv_type"`          // 会话类型
	MemberStatus      MemberStatus `json:"member_status"`      // 显式成员状态（在群/已离群）
	MembershipVersion uint64       `json:"membership_version"` // 单调成员关系代数（每次入群/重入群递增，防旧投影覆盖新权限）
	MinSeq            int64        `json:"min_seq"`            // 入群可见下界（不回溯入群前历史）
	MaxSeq            int64        `json:"max_seq"`            // 离群可见上界（0=在群无上限，>0=退群/被踢截断点）
	HasReadSeq        int64        `json:"has_read_seq"`       // 用户已读最大序号
	SummarySeq        int64        `json:"summary_seq"`        // 成员级摘要投影进度（CAS 防中断重放重复累加 @ 计数）
	Pinned            bool         `json:"pinned"`             // 是否置顶会话
	Muted             bool         `json:"muted"`              // 是否免打扰
	LastMsgSeq        int64        `json:"last_msg_seq"`       // 最后可见消息序号
	LastMsgBrief      string       `json:"last_msg_brief"`     // 最后可见消息预览文本
	LastMsgTimeMs     int64        `json:"last_msg_time_ms"`   // 最后可见消息时间戳（毫秒）
	UnreadAtCount     int32        `json:"unread_at_count"`    // 未读定向 @ 提醒次数
}

// ConvBriefSnapshot 是在成员退群/被踢时刻冻结到用户会话行的最后可见消息快照（防退群后越权看到最新群预览）。
type ConvBriefSnapshot struct {
	LastMsgSeq    int64  // 离群前最后可见消息序号
	LastMsgBrief  string // 离群前最后可见消息摘要
	LastMsgTimeMs int64  // 离群前最后可见消息时间戳（毫秒）
}

// ConvSummaryMutation 是摘要投影模块专用的成员级幂等条件更新参数（严禁覆写 MinSeq/MaxSeq/MemberStatus/MembershipVersion）。
type ConvSummaryMutation struct {
	AppID             string   // 租户标识
	UserID            uint64   // 目标成员用户 ID
	ConvID            string   // 会话 ID
	ConvType          ConvType // 会话类型
	MembershipVersion uint64   // >0 时要求与目标行当前成员代数相等（拦截退群再入群前的迟到旧任务）
	FromSummarySeq    int64    // CAS 前置 summary_seq（确保部分成员写完宕机重放时绝不重复累加 @ 计数）
	TargetSummarySeq  int64    // 推进后的新 summary_seq
	LastMsgSeq        int64    // 本批最新消息序号
	LastMsgBrief      string   // 本批最新消息摘要
	LastMsgTimeMs     int64    // 本批最新消息时间戳（毫秒）
	MentionDelta      int32    // 本区间新增定向 @ 次数
	AdvanceSenderRead int64    // 发送者自身自动推进的已读序号
}

// GroupMemberInfo 描述群内单个成员的入群可见水位与单调成员代数。
type GroupMemberInfo struct {
	UserID            uint64 `json:"user_id"`            // 成员用户 ID
	JoinMinSeq        int64  `json:"join_min_seq"`       // 入群时刻冻结的可见历史下界
	MembershipVersion uint64 `json:"membership_version"` // 该成员本次入群的单调代数
}

// GroupSendAccess 是单次发送鉴权所需的群与成员快照。
type GroupSendAccess struct {
	AppID    string
	MutedAll bool
	IsMember bool
}

// GroupHeader 描述不含全量成员明细的群轻量头信息。
type GroupHeader struct {
	AppID            string        `json:"app_id"`                    // 租户标识
	GroupID          string        `json:"group_id"`                  // 原始群 ID
	ConvID           string        `json:"conv_id"`                   // 规范群会话 ID（g:<groupID>）
	MemberVersion    uint64        `json:"member_version"`            // 群成员列表单调版本号（用于校验路由/成员快照缓存是否失效）
	NeedsReadUpgrade bool          `json:"-"`                         // 写扩散群超过此次调用给定的人数阈值
	MutedAll         bool          `json:"muted_all"`                 // 是否开启全员禁言
	DiffusionMode    DiffusionMode `json:"diffusion_mode"`            // 当前持久化的扩散模式（写扩散 -> 读扩散只升不降）
	ModeSwitchSeq    int64         `json:"mode_switch_seq,omitempty"` // 升级为读扩散时刻的切换水位
}

// GroupMeta 描述群组/游戏联盟的成员元数据、单调版本号与扩散模式。
type GroupMeta struct {
	AppID         string            `json:"app_id"`                    // 租户标识
	GroupID       string            `json:"group_id"`                  // 原始群 ID
	ConvID        string            `json:"conv_id"`                   // 规范群会话 ID
	MemberVersion uint64            `json:"member_version"`            // 群成员单调版本号
	Members       map[uint64]int64  `json:"members"`                   // 有效成员映射：UserID -> JoinMinSeq
	MemberEpochs  map[uint64]uint64 `json:"member_epochs,omitempty"`   // 有效成员代数映射：UserID -> MembershipVersion
	MutedAll      bool              `json:"muted_all"`                 // 是否全员禁言
	DiffusionMode DiffusionMode     `json:"diffusion_mode"`            // 当前扩散模式
	ModeSwitchSeq int64             `json:"mode_switch_seq,omitempty"` // 升级为读扩散的切换水位
}
