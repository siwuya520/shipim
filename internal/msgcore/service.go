// Package msgcore 是消息核心接入层：负责上行消息鉴权与粘性幂等、按会话 seq 水位做增量同步、
// 已读位点上报以及带时间窗的撤回。每条消息同时持有全局唯一的 ServerMsgID（雪花）与会话内
// 单调递增的 Seq（即 conv_seq）：前者用于跨系统去重，后者用于客户端增量补拉与会话内排序。
// 受理后的消息以 ScopedConvID 为分区键投递事件总线，由 Transfer 完成落库、水位推进与摘要投影。
package msgcore

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/pkg/protocol"
	"github.com/shipim/shipim/pkg/snowflake"
)

const (
	defaultPendingIdempTTL = 10 * time.Second                              // 幂等占位（在途态）默认 TTL，防止请求卡死永久阻塞重试
	defaultIdempTTL        = 10 * time.Minute                              // 幂等已受理回执默认 TTL
	uplinkStoreTimeout     = 50 * time.Millisecond                         // 回执缓存、回查和失败释放的单次短预算
	defaultSyncLimit       = 50                                            // 单页增量同步默认拉取条数
	maxSyncLimit           = 100                                           // 单页增量同步最大拉取条数上限
	defaultSyncConvsLimit  = 200                                           // 会话水位批量对账默认分页大小
	maxSyncConvsLimit      = 500                                           // 会话水位批量对账最大分页大小
	maxSyncResponseBytes   = 60 * 1024                                     // 单次同步响应体与单条消息 JSON 预算上限（60KiB）
	MaxUplinkPayloadBytes  = 42 * 1024                                     // 单条上行消息载荷最大字节数（42KiB，预留协议封装与元数据开销）
	maxFrameJSONBytes      = protocol.MaxFrameSize - protocol.CmdFieldSize // 单帧 LTV 协议中 JSON 载荷区最大允许字节数
	defaultRecallWindowMs  = 2 * 60 * 1000                                 // 消息默认允许撤回的时间窗口（2 分钟，单位毫秒）
)

// DownlinkHook 供 MsgCore 下发已读多端同步与撤回控制信令。
type DownlinkHook interface {
	// PushRecallControl 下发撤回控制消息，驱动在线端刷新已撤回状态。
	PushRecallControl(ctx context.Context, msg domain.Message)
	// PushReadSync 向指定用户的其他在线终端推送已读游标同步事件。
	PushReadSync(ctx context.Context, appID string, userID uint64, convID string, hasReadSeq int64)
}

// Service 实现多租户隔离的消息核心接入服务（MsgCore）：
//  1. 强制从已验签 Session 取权威 AppID，所有幂等、会话、Timeline、Kafka 分区键统一收敛为结构化租户主键；
//  2. 粘性逻辑身份幂等：跨重试固定同一 ServerMsgID；
//  3. 严格成员状态与退群边界过滤：HandleSync 与 HandleSyncConvs 绝不向已退群用户泄露退群后的消息正文或最新会话头摘要预览。
type Service struct {
	idGen         *snowflake.Generator    // 雪花算法 ID 生成器，用于生成 ServerMsgID 与幂等占位令牌
	canUseID      func() bool             // 独立部署时校验发号节点租约
	idemp         domain.IdempotencyStore // L2 幂等存储，保障消息上行跨重试返回一致的 ServerMsgID 与回执
	bus           domain.EventBus         // 消息事件总线（如 Kafka），用于将受理消息按会话分区投递给 Transfer
	timeline      domain.TimelineStore    // 消息时间线存储，用于读取水位/消息范围、查询绑定与持久化撤回 Outbox
	convs         domain.ConvStore        // 会话与群成员元数据存储，用于权限校验、已读推进及会话列表对账
	sessValidator domain.SessionValidator // 可选会话状态校验器，用于实时拦截已封禁用户或被踢/失效连接
	hook          DownlinkHook            // 可选下行钩子，用于触发多端已读同步等实时通知
	banned        []string                // 内置敏感词词表，上行受理前执行脱敏替换
}

// New 创建并初始化 MsgCore 核心消息接入服务实例。
// 调用方：服务启动装配阶段构造全局唯一的 MsgCore 实例。
func New(nodeID int64, idemp domain.IdempotencyStore, bus domain.EventBus, timeline domain.TimelineStore, convs domain.ConvStore) *Service {
	return &Service{
		idGen:    snowflake.New(nodeID),
		idemp:    idemp,
		bus:      bus,
		timeline: timeline,
		convs:    convs,
		banned:   []string{"cheat_hack", "illegal_ad"},
	}
}

// SetDownlinkHook 注入下行通知钩子，供已读同步等逻辑实时推送到在线终端。
func (s *Service) SetDownlinkHook(h DownlinkHook) { s.hook = h }

// SetSessionValidator 注入会话实时校验器，在每次客户端请求进入时核验封禁与连接有效性。
func (s *Service) SetSessionValidator(v domain.SessionValidator) { s.sessValidator = v }

// SetMessageIDGuard 在开始服务前注入节点号租约检查。
func (s *Service) SetMessageIDGuard(valid func() bool) { s.canUseID = valid }

// validateClientSession 校验客户端会话的认证状态、连接有效性及封禁状态；内部系统调用直接放行。
func (s *Service) validateClientSession(ctx context.Context, sess domain.Session) (int32, string) {
	// 内部服务调用（如游戏服/系统广播）跳过客户端鉴权与连接校验
	if sess.Internal {
		return 0, ""
	}
	if sess.UserID == 0 {
		return 401, "unauthenticated session"
	}
	// 若配置了实时会话校验器，核验连接归属并区分封禁（403）、踢线失效（401）与后端不可用（503）
	if s.sessValidator != nil {
		if sess.ConnID == 0 {
			return 401, "missing authenticated connection"
		}
		if err := s.sessValidator.ValidateSession(ctx, sess); err != nil {
			if errors.Is(err, domain.ErrUserBanned) {
				return 403, "user is banned"
			}
			if errors.Is(err, domain.ErrSessionRevoked) {
				return 401, "session revoked or superseded"
			}
			return 503, "session validation unavailable: " + err.Error()
		}
	}
	return 0, ""
}

// HandleUplink 处理客户端上行消息（全程绑定权威 sess.AppID），完成鉴权、会话权限核验、粘性幂等预占、敏感词脱敏与事件总线投递。
// 调用方：Gateway 收到客户端 CmdUplink 帧后经 RPC 调用，返回的 ack 由原连接回给客户端。
func (s *Service) HandleUplink(ctx context.Context, sess domain.Session, req domain.UplinkMsg) domain.UplinkAck {
	// 步骤 1：校验会话合法性、必填参数与单条消息载荷大小上限（42KiB）
	if code, msg := s.validateClientSession(ctx, sess); code != 0 {
		return domain.UplinkAck{Code: code, Message: msg, ClientMsgID: req.ClientMsgID}
	}
	appID := domain.NormalizeAppID(sess.AppID)
	if req.ConvID == "" || req.ClientMsgID == "" {
		return domain.UplinkAck{Code: 400, Message: "conv_id and client_msg_id are required", ClientMsgID: req.ClientMsgID}
	}
	if len(req.Payload) > MaxUplinkPayloadBytes {
		return domain.UplinkAck{
			Code:        413,
			Message:     "payload exceeds maximum allowed size (42KiB)",
			ClientMsgID: req.ClientMsgID,
		}
	}

	// 步骤 2：按会话类型校验 ConvID 格式、租户归属与发送者发言权限
	var privU1, privU2 uint64
	switch req.ConvType {
	case domain.ConvTypePrivate:
		// 私聊要求规范化格式 p:<min>:<max>，且非内部调用方必须是会话双方之一
		u1, u2, ok := parsePrivateConvID(req.ConvID)
		if !ok || u1 == 0 || u2 == 0 || req.ConvID != domain.PrivateConvID(u1, u2) {
			return domain.UplinkAck{Code: 400, Message: "invalid private conv_id", ClientMsgID: req.ClientMsgID}
		}
		if !sess.Internal && sess.UserID != u1 && sess.UserID != u2 {
			return domain.UplinkAck{Code: 403, Message: "sender is not a participant of private conversation", ClientMsgID: req.ClientMsgID}
		}
		privU1, privU2 = u1, u2

	case domain.ConvTypeGroup:
		// 群聊校验 g: 前缀、群存在性、租户隔离、群成员身份及全员禁言状态
		if !strings.HasPrefix(req.ConvID, "g:") {
			return domain.UplinkAck{Code: 400, Message: "invalid group conv_id", ClientMsgID: req.ClientMsgID}
		}
		access, ok, err := s.convs.GetGroupSendAccess(ctx, appID, req.ConvID, sess.UserID)
		if err != nil {
			return domain.UplinkAck{Code: 500, Message: err.Error(), ClientMsgID: req.ClientMsgID}
		}
		if !ok {
			return domain.UplinkAck{Code: 404, Message: "group not found", ClientMsgID: req.ClientMsgID}
		}
		if domain.NormalizeAppID(access.AppID) != appID {
			return domain.UplinkAck{Code: 403, Message: "cross-tenant group access denied", ClientMsgID: req.ClientMsgID}
		}
		if !sess.Internal {
			if !access.IsMember {
				return domain.UplinkAck{Code: 403, Message: "not a group member", ClientMsgID: req.ClientMsgID}
			}
			if access.MutedAll {
				return domain.UplinkAck{Code: 403, Message: "group is muted", ClientMsgID: req.ClientMsgID}
			}
		}

	case domain.ConvTypeChannel:
		if !strings.HasPrefix(req.ConvID, "c:") {
			return domain.UplinkAck{Code: 400, Message: "invalid channel conv_id", ClientMsgID: req.ClientMsgID}
		}

	case domain.ConvTypeSystem:
		if !sess.Internal {
			return domain.UplinkAck{Code: 403, Message: "system messages restricted to internal callers", ClientMsgID: req.ClientMsgID}
		}

	default:
		return domain.UplinkAck{Code: 400, Message: "unsupported conv_type", ClientMsgID: req.ClientMsgID}
	}

	// 步骤 3：粘性幂等预占（Reserve），确保同一 (appID, sender, convID, clientMsgID) 跨重试固定同一 ServerMsgID
	proposedMsgID := s.idGen.Next()
	attemptToken := strconv.FormatInt(s.idGen.Next(), 10)
	// 在生成后确认租约时效，防止进程暂停或雪花序号等待期间租约过期。
	if s.canUseID != nil && !s.canUseID() {
		return domain.UplinkAck{Code: 503, Message: "message ID lease unavailable", ClientMsgID: req.ClientMsgID}
	}
	res, err := s.idemp.Reserve(ctx, appID, sess.UserID, req.ConvID, req.ClientMsgID, attemptToken, proposedMsgID, defaultPendingIdempTTL, defaultIdempTTL)
	if err != nil {
		return domain.UplinkAck{Code: 500, Message: err.Error(), ClientMsgID: req.ClientMsgID}
	}
	if res.Existing != nil {
		// 命中历史已受理/已提交回执：直接返回去重结果
		cp := *res.Existing
		cp.Deduplicated = true
		if cp.Seq == 0 {
			cp = s.resolveCommittedUplink(ctx, appID, sess.UserID, req, cp)
		}
		return cp
	}
	if res.InFlight {
		// 旧 Worker 可能已发布消息，直到落库也未保存受理回执。先查持久化结果再决定是否等待。
		return s.resolveCommittedUplink(ctx, appID, sess.UserID, req, domain.UplinkAck{
			Code: 409, Message: "request_in_flight", ClientMsgID: req.ClientMsgID,
			ServerMsgID: res.ServerMsgID, RetryAfterMs: res.RetryAfterMs,
		})
	}

	// 步骤 4：敏感词过滤并组装待投递的领域消息（采用 Reserve 确认的粘性 ServerMsgID）
	payload := s.filterSensitive(req.Payload)
	nowMs := time.Now().UnixMilli()
	msg := domain.Message{
		ServerMsgID: res.ServerMsgID,
		ClientMsgID: req.ClientMsgID,
		AppID:       appID,
		ConvID:      req.ConvID,
		ConvType:    req.ConvType,
		SenderID:    sess.UserID,
		ContentType: req.ContentType,
		Payload:     payload,
		Status:      domain.MsgStatusNormal,
		CreatedAtMs: nowMs,
		AtUserIDs:   req.AtUserIDs,
	}

	// 二次校验完整 JSON 编码后的字节大小不超过 60KiB 帧预算，避免写入后导致 Sync/Push 单帧超限
	if encodedMsg, err := json.Marshal(msg); err != nil || len(encodedMsg) > maxSyncResponseBytes {
		s.releaseIdempSafe(appID, sess.UserID, req.ConvID, req.ClientMsgID, attemptToken)
		return domain.UplinkAck{
			Code:        413,
			Message:     "encoded message exceeds 60KiB frame budget",
			ClientMsgID: req.ClientMsgID,
		}
	}

	// 私聊首次发消息前幂等确保双方会话状态记录存在，失败则释放幂等在途锁
	if req.ConvType == domain.ConvTypePrivate {
		if _, err := s.convs.EnsurePrivateConv(ctx, appID, privU1, privU2); err != nil {
			s.releaseIdempSafe(appID, sess.UserID, req.ConvID, req.ClientMsgID, attemptToken)
			return domain.UplinkAck{Code: 500, Message: err.Error(), ClientMsgID: req.ClientMsgID}
		}
	}

	// 步骤 5：以租户隔离后的 scopedConv 为分区键发布到事件总线，确保同会话消息进入同一分区保序
	scopedConv := domain.ScopedConvID(appID, req.ConvID)
	if err := ctx.Err(); err != nil {
		s.releaseIdempSafe(appID, sess.UserID, req.ConvID, req.ClientMsgID, attemptToken)
		return domain.UplinkAck{Code: 503, Message: "uplink deadline exceeded before kafka publish", ClientMsgID: req.ClientMsgID, ServerMsgID: msg.ServerMsgID}
	}
	if err := s.bus.Publish(ctx, scopedConv, msg); err != nil {
		// 超时或取消时发布结果可能未知，保留占位让后续请求查询已提交结果。
		if ctx.Err() == nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			s.releaseIdempSafe(appID, sess.UserID, req.ConvID, req.ClientMsgID, attemptToken)
		}
		return domain.UplinkAck{Code: 503, Message: "broker unavailable: " + err.Error(), ClientMsgID: req.ClientMsgID, ServerMsgID: msg.ServerMsgID}
	}

	// 步骤 6：投递成功后尽力写入已受理回执，缓存等待受当前 RPC 剩余预算约束。
	ack := domain.UplinkAck{
		Code:         0,
		Message:      "accepted",
		ClientMsgID:  req.ClientMsgID,
		ServerMsgID:  msg.ServerMsgID,
		ServerTimeMs: nowMs,
	}
	saveCtx, cancel := context.WithTimeout(ctx, uplinkStoreTimeout)
	_ = s.idemp.SaveAccepted(saveCtx, appID, sess.UserID, req.ConvID, req.ClientMsgID, ack, defaultIdempTTL)
	cancel()
	return ack
}

func (s *Service) resolveCommittedUplink(ctx context.Context, appID string, senderID uint64, req domain.UplinkMsg, ack domain.UplinkAck) domain.UplinkAck {
	lookupCtx, cancel := context.WithTimeout(ctx, uplinkStoreTimeout)
	defer cancel()
	key := domain.ScopedConvID(appID, req.ConvID)
	dedup := domain.MessageDedupKey(domain.Message{SenderID: senderID, ClientMsgID: req.ClientMsgID})
	bindings, err := s.timeline.LookupMsgBindings(lookupCtx, key, []string{dedup})
	if binding, ok := bindings[dedup]; err == nil && ok && binding.Written && binding.Seq > 0 {
		ack.Code = 0
		ack.Message = "committed"
		ack.Seq = binding.Seq
		ack.ServerMsgID = binding.ServerMsgID
		ack.Deduplicated = true
		ack.RetryAfterMs = 0
	}
	return ack
}

// releaseIdempSafe 使用独立超时上下文安全释放幂等在途占位（保留粘性 ServerMsgID 映射），防止上行中途失败阻塞后续重试。
func (s *Service) releaseIdempSafe(appID string, senderID uint64, convID, clientMsgID, token string) {
	relCtx, cancel := context.WithTimeout(context.Background(), uplinkStoreTimeout)
	defer cancel()
	_ = s.idemp.Release(relCtx, appID, senderID, convID, clientMsgID, token, defaultIdempTTL)
}

// IngestBizChannelMsg 供内部游戏服调用，标记 Internal=true 复用流水线。
func (s *Service) IngestBizChannelMsg(ctx context.Context, appID, channelID string, senderID uint64, clientMsgID string, contentType int32, payload []byte) domain.UplinkAck {
	sess := domain.Session{AppID: domain.NormalizeAppID(appID), UserID: senderID, Internal: true}
	return s.HandleUplink(ctx, sess, domain.UplinkMsg{
		ClientMsgID: clientMsgID,
		ConvID:      domain.ChannelConvID(channelID),
		ConvType:    domain.ConvTypeChannel,
		ContentType: contentType,
		Payload:     payload,
	})
}

// computeEffectiveCeiling 结合显式 MemberStatus 与 MaxSeq 精确计算用户在目标会话中的最高可见水位（彻底消除 max_seq=0 歧义）。
func computeEffectiveCeiling(readableSeq int64, st domain.UserConvState, hasState bool) (effectiveUntil int64, capped bool) {
	effectiveUntil = readableSeq
	if !hasState {
		return effectiveUntil, false
	}
	// MaxSeq < 0 表示显式禁止可见任何新消息（例如在零消息时退群或被清空可见范围），直接封顶到 MinSeq
	if st.MaxSeq < 0 {
		return st.MinSeq, true
	}
	// 已退群成员：即使 MaxSeq == 0 也严格以 MaxSeq 截断，且不低于 MinSeq，确保绝不泄露退群后消息
	if st.MemberStatus == domain.MemberStatusLeft {
		if effectiveUntil > st.MaxSeq {
			effectiveUntil = st.MaxSeq
		}
		if effectiveUntil < st.MinSeq {
			effectiveUntil = st.MinSeq
		}
		return effectiveUntil, true
	}
	// 在群但设置了正数可见上限（MaxSeq > 0）时，同样按 MaxSeq 截断并标记 capped
	if st.MaxSeq > 0 && effectiveUntil > st.MaxSeq {
		effectiveUntil = st.MaxSeq
		capped = true
	}
	if effectiveUntil < st.MinSeq {
		effectiveUntil = st.MinSeq
	}
	return effectiveUntil, capped
}

// HandleSync 实现基于固定高水位（readable_seq / UntilSeq）与多租户权限边界的分页增量补拉协议。
// 调用方：Gateway 收到客户端 CmdSync 增量同步请求时调用。
func (s *Service) HandleSync(ctx context.Context, sess domain.Session, req domain.SyncReq) domain.SyncAck {
	// 步骤 1：会话鉴权与参数归一化（裁剪单页拉取条数至 [defaultSyncLimit, maxSyncLimit]）
	if code, msg := s.validateClientSession(ctx, sess); code != 0 {
		return domain.SyncAck{Code: code, Message: msg, ConvID: req.ConvID}
	}
	if req.ConvID == "" {
		return domain.SyncAck{Code: 400, Message: "conv_id required"}
	}
	appID := domain.NormalizeAppID(sess.AppID)
	scopedConv := domain.ScopedConvID(appID, req.ConvID)

	limit := req.Limit
	if limit <= 0 {
		limit = defaultSyncLimit
	}
	if limit > maxSyncLimit {
		limit = maxSyncLimit
	}

	// 步骤 2：校验用户对该会话的读取权限并加载其 UserConvState（含 MinSeq/MaxSeq/MemberStatus）
	st, hasState, authCode, authMsg := s.authorizeAndLoadConvState(ctx, sess, req.ConvID)
	if authCode != 0 {
		return domain.SyncAck{Code: authCode, Message: authMsg, ConvID: req.ConvID}
	}

	// 步骤 3：读取当前连续可读水位 headSeq，并锁定本轮分页的固定高水位 untilSeq
	// （若客户端未指定或超过当前可读水位，则收敛到 headSeq，避免翻页过程中高水位漂移导致无限翻页）
	headSeq, err := s.timeline.GetConvHead(ctx, scopedConv)
	if err != nil {
		return domain.SyncAck{Code: 500, Message: err.Error(), ConvID: req.ConvID}
	}

	untilSeq := req.UntilSeq
	if untilSeq <= 0 || untilSeq > headSeq {
		untilSeq = headSeq
	}

	// 步骤 4：叠加用户入群下界（MinSeq）与退群/受限上界（computeEffectiveCeiling），收窄实际读取区间
	effectiveAfter := req.AfterSeq
	limited := false
	if hasState {
		if st.MinSeq > effectiveAfter {
			effectiveAfter = st.MinSeq
			limited = true
		}
		effCeil, capped := computeEffectiveCeiling(untilSeq, st, true)
		if capped {
			untilSeq = effCeil
			limited = true
		}
	}

	// 无可拉取区间时直接返回空页，并将 NextSeq 对齐到 effectiveAfter 推进客户端游标
	if untilSeq <= effectiveAfter {
		return domain.SyncAck{
			Code:     0,
			ConvID:   req.ConvID,
			NextSeq:  effectiveAfter,
			UntilSeq: untilSeq,
			More:     false,
			Limited:  limited,
		}
	}

	// 步骤 5：多读 1 条（limit+1）以精准探测是否仍有下一页（hasMore）
	rawItems, err := s.timeline.ReadRange(ctx, scopedConv, effectiveAfter, untilSeq, limit+1)
	if err != nil {
		return domain.SyncAck{Code: 500, Message: err.Error(), ConvID: req.ConvID}
	}

	hasMore := len(rawItems) > limit
	if hasMore {
		rawItems = rawItems[:limit]
	}

	// 步骤 6：按 60KiB 响应字节预算逐条装填消息，防止单页回包超过 LTV 最大帧长
	items := make([]domain.Message, 0, len(rawItems))
	budget := 0
	for idx, m := range rawItems {
		mRaw, mErr := json.Marshal(m)
		if mErr != nil || len(mRaw)+256 > maxFrameJSONBytes {
			// 单条消息本身已超帧上限：若尚未装入任何消息则报错，否则截断留待后续排查
			if len(items) == 0 {
				return domain.SyncAck{
					Code:    500,
					Message: "corrupted oversized message in timeline exceeds LTV frame limit",
					ConvID:  req.ConvID,
				}
			}
			hasMore = true
			break
		}
		if len(items) > 0 && budget+len(mRaw)+2 > maxSyncResponseBytes {
			hasMore = true
			break
		}
		items = append(items, m)
		budget += len(mRaw) + 2
		if budget >= maxSyncResponseBytes && idx+1 < len(rawItems) {
			hasMore = true
			break
		}
	}

	// 步骤 7：计算本页推进后的 NextSeq；若已是最后一页（!hasMore）则直接推进到 untilSeq 以跨过空洞/跳过槽位
	nextSeq := effectiveAfter
	if len(items) > 0 {
		nextSeq = items[len(items)-1].Seq
	}
	if !hasMore && untilSeq > nextSeq {
		nextSeq = untilSeq
	}

	resp := domain.SyncAck{
		Code:     0,
		Message:  "ok",
		ConvID:   req.ConvID,
		Items:    items,
		NextSeq:  nextSeq,
		UntilSeq: untilSeq,
		More:     hasMore,
		Limited:  limited,
	}
	// 步骤 8：最终整包 JSON 长度兜底检查，若仍超过单帧上限则退回最后 1 条并置 More=true
	if fullRaw, err := json.Marshal(resp); err != nil || len(fullRaw) > maxFrameJSONBytes {
		if len(resp.Items) > 1 {
			resp.Items = resp.Items[:len(resp.Items)-1]
			resp.NextSeq = resp.Items[len(resp.Items)-1].Seq
			resp.More = true
		} else {
			return domain.SyncAck{
				Code:    500,
				Message: "sync response exceeds max LTV frame size",
				ConvID:  req.ConvID,
			}
		}
	}
	return resp
}

// HandleSyncConvs 实现会话水位批量对账与新会话发现：
//   - 单次批量查询 BatchGetConvHeadMetas，杜绝逐会话 RPC；
//   - 严格过滤退群用户摘要预览（绝不向已退群用户暴露退群后的 ConvHead 最新消息预览！）；
//   - 对纯读扩散大群自动结合稀疏 @ 索引计算权限边界内的 UnreadAtCount 与近似未读数。
//
// 调用方：Gateway 在客户端登录或会话列表游标翻页时调用。
func (s *Service) HandleSyncConvs(ctx context.Context, sess domain.Session, req domain.SyncConvsReq) domain.SyncConvsAck {
	if code, msg := s.validateClientSession(ctx, sess); code != 0 {
		return domain.SyncConvsAck{Code: code, Message: msg}
	}
	appID := domain.NormalizeAppID(sess.AppID)

	limit := req.Limit
	if limit <= 0 {
		limit = defaultSyncConvsLimit
	}
	if limit > maxSyncConvsLimit {
		limit = maxSyncConvsLimit
	}

	// 按 ConvID 游标分页读取用户会话列表（多取 1 条探测是否有下一页）
	filtered, err := s.convs.ListUserConvsPage(ctx, appID, sess.UserID, req.AfterConvID, limit+1)
	if err != nil {
		return domain.SyncConvsAck{Code: 500, Message: err.Error()}
	}
	if len(filtered) == 0 {
		return domain.SyncConvsAck{Code: 0, Message: "ok"}
	}
	hasMore := len(filtered) > limit
	if hasMore {
		filtered = filtered[:limit]
	}
	// 组装租户隔离键并一次性批量查询各会话头水位与摘要元数据
	scopedKeys := make([]string, len(filtered))
	for i, st := range filtered {
		scopedKeys[i] = domain.ScopedConvID(appID, st.ConvID)
	}

	headMetas, err := s.timeline.BatchGetConvHeadMetas(ctx, scopedKeys)
	if err != nil {
		return domain.SyncConvsAck{Code: 500, Message: err.Error()}
	}

	items := make([]domain.ConvWatermark, 0, len(filtered))
	budget := 256
	nextConvID := req.AfterConvID

	for idx, st := range filtered {
		sk := scopedKeys[idx]
		meta := headMetas[sk]
		// 结合成员退群/上限状态计算该用户当前会话的有效可见高水位
		effectiveHead, isLeftOrCapped := computeEffectiveCeiling(meta.ReadableSeq, st, true)

		// 增量对账模式：仅返回客户端未知的新会话或服务端有效水位领先于客户端已知游标的会话
		if req.DeltaOnly {
			known, hasKnown := req.KnownCursors[st.ConvID]
			if !hasKnown {
				// 客户端尚未知晓该会话（如刚被拉入新群或新私聊）：若存在可见消息则必须返回以发现新会话
				if effectiveHead <= st.MinSeq {
					nextConvID = st.ConvID
					continue
				}
			} else {
				if known < st.MinSeq {
					known = st.MinSeq
				}
				if effectiveHead <= known {
					nextConvID = st.ConvID
					continue
				}
			}
		}

		// 计算严格受权限约束的可见摘要预览（严禁已退群成员读取最新 ConvHead 摘要！）
		lastSeq := st.LastMsgSeq
		lastBrief := st.LastMsgBrief
		lastTime := st.LastMsgTimeMs

		if !isLeftOrCapped && st.MemberStatus != domain.MemberStatusLeft && st.MaxSeq == 0 {
			// 在群活跃成员：允许合并读扩散大群在 ConvHead 上维护的最新会话摘要
			if meta.LastMsgSeq > lastSeq && meta.LastMsgSeq <= effectiveHead && meta.LastMsgSeq > st.MinSeq {
				lastSeq = meta.LastMsgSeq
				lastBrief = meta.LastMsgBrief
				lastTime = meta.LastMsgTimeMs
			}
		} else {
			// 已退群/受限成员：仅允许展示 <= effectiveHead 且 > st.MinSeq 的摘要快照
			if lastSeq > effectiveHead || lastSeq <= st.MinSeq {
				lastSeq = 0
				lastBrief = ""
				lastTime = 0
			}
			if lastBrief == "" && effectiveHead > st.MinSeq {
				if tailMsgs, rErr := s.timeline.ReadRange(ctx, sk, st.MinSeq, effectiveHead, 1); rErr == nil && len(tailMsgs) > 0 {
					// 若区间多于 1 条则精确点读最后一条可见槽位
					lastVis := tailMsgs[len(tailMsgs)-1]
					if effectiveHead-st.MinSeq > 1 {
						if exact, eErr := s.timeline.ReadRange(ctx, sk, effectiveHead-1, effectiveHead, 1); eErr == nil && len(exact) > 0 {
							lastVis = exact[0]
						}
					}
					lastSeq = lastVis.Seq
					lastBrief = domain.MakeMsgBrief(lastVis)
					lastTime = lastVis.CreatedAtMs
				}
			}
		}

		// 计算未读基线（取已读游标与入群下界的较大值）及近似未读数
		readFloor := st.HasReadSeq
		if st.MinSeq > readFloor {
			readFloor = st.MinSeq
		}
		var approxUnread int64
		if effectiveHead > readFloor {
			approxUnread = effectiveHead - readFloor
		}

		// 计算权限边界内的未读 @ 计数；大群/读扩散会话结合稀疏 @ 索引修正
		unreadAt := st.UnreadAtCount
		if isLeftOrCapped && effectiveHead <= readFloor {
			unreadAt = 0
		} else if meta.DiffusionMode == domain.DiffusionRead || st.ConvType == domain.ConvTypeGroup {
			if sparseAt, cErr := s.convs.CountUnreadMentions(ctx, appID, sess.UserID, st.ConvID, readFloor, effectiveHead); cErr == nil && sparseAt > unreadAt {
				unreadAt = sparseAt
			}
		}

		mStatus := st.MemberStatus
		if mStatus == 0 {
			mStatus = domain.MemberStatusActive
		}

		wm := domain.ConvWatermark{
			ConvID:            st.ConvID,
			ConvType:          st.ConvType,
			MemberStatus:      mStatus,
			EffectiveHeadSeq:  effectiveHead,
			MinSeq:            st.MinSeq,
			MaxSeq:            st.MaxSeq,
			HasReadSeq:        st.HasReadSeq,
			ApproximateUnread: approxUnread,
			UnreadAtCount:     unreadAt,
			LastMsgSeq:        lastSeq,
			LastMsgBrief:      lastBrief,
			LastMsgTimeMs:     lastTime,
		}
		// 按 60KiB 帧预算截断，防止单次返回会话数过多导致回包超限
		enc, _ := json.Marshal(wm)
		if len(items) > 0 && budget+len(enc)+2 > maxSyncResponseBytes {
			hasMore = true
			break
		}
		items = append(items, wm)
		nextConvID = wm.ConvID
		budget += len(enc) + 2

		if budget >= maxSyncResponseBytes && idx+1 < len(filtered) {
			hasMore = true
			break
		}
	}

	return domain.SyncConvsAck{
		Code:       0,
		Message:    "ok",
		Items:      items,
		NextConvID: nextConvID,
		More:       hasMore,
	}
}

// authorizeAndLoadConvState 按会话类型（私聊 p:/群聊 g:/频道 c:）校验访问权限并加载用户会话状态。
func (s *Service) authorizeAndLoadConvState(ctx context.Context, sess domain.Session, convID string) (domain.UserConvState, bool, int32, string) {
	appID := domain.NormalizeAppID(sess.AppID)
	switch {
	case strings.HasPrefix(convID, "p:"):
		// 私聊：校验规范化 ConvID 及调用者是否为会话双方
		u1, u2, ok := parsePrivateConvID(convID)
		if !ok || u1 == 0 || u2 == 0 || convID != domain.PrivateConvID(u1, u2) {
			return domain.UserConvState{}, false, 400, "invalid private conv_id"
		}
		if !sess.Internal && sess.UserID != u1 && sess.UserID != u2 {
			return domain.UserConvState{}, false, 403, "forbidden private conversation"
		}
		st, exists, err := s.convs.GetUserConvState(ctx, appID, sess.UserID, convID)
		if err != nil {
			return domain.UserConvState{}, false, 500, err.Error()
		}
		return st, exists, 0, ""

	case strings.HasPrefix(convID, "g:"):
		// 群聊：优先查 UserConvState；若显示活跃在群则交叉核验群成员表，防止退群后残留脏行导致越权读取
		st, exists, err := s.convs.GetUserConvState(ctx, appID, sess.UserID, convID)
		if err != nil {
			return domain.UserConvState{}, false, 500, err.Error()
		}
		if exists {
			// 若会话状态显示在群活跃，额外交叉核验群成员表防脏行越权
			if st.MemberStatus != domain.MemberStatusLeft && st.MaxSeq == 0 && !sess.Internal {
				info, isMem, mErr := s.convs.GetGroupMember(ctx, appID, convID, sess.UserID)
				if mErr != nil {
					return domain.UserConvState{}, false, 500, mErr.Error()
				}
				if !isMem {
					return domain.UserConvState{}, false, 403, "not a group member"
				}
				if info.JoinMinSeq > st.MinSeq {
					st.MinSeq = info.JoinMinSeq
				}
			}
			return st, true, 0, ""
		}
		if sess.Internal {
			return domain.UserConvState{}, false, 0, ""
		}
		// 尚未生成 UserConvState 行时回查群成员表，合法成员按入群下界动态构造默认视图
		info, isMember, mErr := s.convs.GetGroupMember(ctx, appID, convID, sess.UserID)
		if mErr != nil {
			return domain.UserConvState{}, false, 500, mErr.Error()
		}
		if !isMember {
			return domain.UserConvState{}, false, 403, "not a group member"
		}
		return domain.UserConvState{
			AppID:             appID,
			UserID:            sess.UserID,
			ConvID:            convID,
			ConvType:          domain.ConvTypeGroup,
			MemberStatus:      domain.MemberStatusActive,
			MembershipVersion: info.MembershipVersion,
			MinSeq:            info.JoinMinSeq,
		}, true, 0, ""

	case strings.HasPrefix(convID, "c:"):
		st, exists, err := s.convs.GetUserConvState(ctx, appID, sess.UserID, convID)
		if err != nil {
			return domain.UserConvState{}, false, 500, err.Error()
		}
		return st, exists, 0, ""

	default:
		return domain.UserConvState{}, false, 400, "invalid conv_id prefix"
	}
}

// HandleReadReport 处理客户端已读回执上报，按权限上限裁剪并携带 MembershipVersion 乐观锁推进已读游标，随后计算剩余未读并触发多端同步。
// 调用方：Gateway 转发客户端 CmdReadReport 已读回执时调用。
func (s *Service) HandleReadReport(ctx context.Context, sess domain.Session, req domain.ReadReportReq) domain.ReadReportAck {
	if code, _ := s.validateClientSession(ctx, sess); code != 0 {
		return domain.ReadReportAck{Code: code, ConvID: req.ConvID}
	}
	appID := domain.NormalizeAppID(sess.AppID)
	scopedConv := domain.ScopedConvID(appID, req.ConvID)

	if req.HasReadSeq < 0 {
		return domain.ReadReportAck{Code: 400, ConvID: req.ConvID}
	}
	st, hasState, authCode, _ := s.authorizeAndLoadConvState(ctx, sess, req.ConvID)
	if authCode != 0 {
		return domain.ReadReportAck{Code: authCode, ConvID: req.ConvID}
	}
	// 读取当前会话高水位并结合用户可见上限裁剪，防止客户端上报虚高已读位点
	headSeq, err := s.timeline.GetConvHead(ctx, scopedConv)
	if err != nil {
		return domain.ReadReportAck{Code: 500, ConvID: req.ConvID}
	}
	ceiling, _ := computeEffectiveCeiling(headSeq, st, hasState)
	// 携带 MembershipVersion 执行 CAS 更新；若并发发生退群/重新入群则返回 409 冲突
	version := st.MembershipVersion
	st, err = s.convs.UpdateHasReadSeq(ctx, appID, sess.UserID, req.ConvID, version, min(req.HasReadSeq, ceiling))
	if errors.Is(err, domain.ErrMembershipChanged) {
		return domain.ReadReportAck{Code: 409, ConvID: req.ConvID}
	}
	if err != nil {
		return domain.ReadReportAck{Code: 500, ConvID: req.ConvID}
	}
	// 计算剩余未读数：区间不超过 maxSyncLimit 时精确统计实际消息条数（过滤空洞），否则使用水位差近似
	effectiveMax, _ := computeEffectiveCeiling(headSeq, st, true)
	base := st.HasReadSeq
	if st.MinSeq > base {
		base = st.MinSeq
	}
	unread := int64(0)
	if effectiveMax > base {
		if effectiveMax-base <= maxSyncLimit {
			if items, rErr := s.timeline.ReadRange(ctx, scopedConv, base, effectiveMax, int(effectiveMax-base)); rErr == nil {
				unread = int64(len(items))
			} else {
				unread = effectiveMax - base
			}
		} else {
			unread = effectiveMax - base
		}
	}
	// 通知同一用户的其他在线设备同步最新已读游标
	if s.hook != nil {
		s.hook.PushReadSync(ctx, appID, sess.UserID, req.ConvID, st.HasReadSeq)
	}
	return domain.ReadReportAck{
		Code:       0,
		ConvID:     req.ConvID,
		HasReadSeq: st.HasReadSeq,
		Unread:     unread,
	}
}

// HandleRecall 处理消息撤回请求：校验可见范围、发送者身份与 2 分钟时间窗后，通过原子 Outbox 持久化撤回状态并异步投递撤回控制消息。
// 调用方：Gateway 转发客户端 CmdRecall 撤回请求时调用。
func (s *Service) HandleRecall(ctx context.Context, sess domain.Session, req domain.RecallReq) domain.RecallAck {
	if code, msg := s.validateClientSession(ctx, sess); code != 0 {
		return domain.RecallAck{Code: code, Message: msg, ConvID: req.ConvID}
	}
	appID := domain.NormalizeAppID(sess.AppID)
	scopedConv := domain.ScopedConvID(appID, req.ConvID)

	st, hasState, authCode, authMsg := s.authorizeAndLoadConvState(ctx, sess, req.ConvID)
	if authCode != 0 {
		return domain.RecallAck{Code: authCode, Message: authMsg, ConvID: req.ConvID}
	}
	// 校验目标 Seq 是否落在当前用户的合法可见区间 (MinSeq, ceiling] 内
	head, err := s.timeline.GetConvHead(ctx, scopedConv)
	if err != nil {
		return domain.RecallAck{Code: 500, Message: err.Error(), ConvID: req.ConvID}
	}
	ceiling, _ := computeEffectiveCeiling(head, st, hasState)
	if req.Seq <= st.MinSeq || req.Seq > ceiling {
		return domain.RecallAck{Code: 404, Message: "message not found", ConvID: req.ConvID}
	}
	// 点读目标消息并核验 Seq、ServerMsgID、发送者身份及撤回时间窗口
	msgs, err := s.timeline.ReadRange(ctx, scopedConv, req.Seq-1, req.Seq, 1)
	if err != nil {
		return domain.RecallAck{Code: 500, Message: err.Error(), ConvID: req.ConvID}
	}
	if len(msgs) == 0 || msgs[0].Seq != req.Seq ||
		(req.ServerMsgID != 0 && msgs[0].ServerMsgID != req.ServerMsgID) {
		return domain.RecallAck{Code: 404, Message: "message not found", ConvID: req.ConvID}
	}
	target := msgs[0]
	if target.SenderID != sess.UserID {
		return domain.RecallAck{Code: 403, Message: "only sender can recall", ConvID: req.ConvID}
	}
	if time.Now().UnixMilli()-target.CreatedAtMs > defaultRecallWindowMs {
		return domain.RecallAck{Code: 403, Message: "recall window expired", ConvID: req.ConvID}
	}
	// 构造撤回控制消息（ContentType=4），使用由原消息 ServerMsgID 派生的确定性控制消息 ID 做事件去重，避免占用客户端 ClientMsgID 命名空间
	ctrlPayload, _ := json.Marshal(map[string]any{
		"action":        "recall",
		"target_seq":    target.Seq,
		"target_msg_id": target.ServerMsgID,
	})
	ctrlMsg := domain.Message{
		ServerMsgID: deterministicRecallMsgID(target.ServerMsgID),
		AppID:       appID,
		ConvID:      req.ConvID,
		ConvType:    target.ConvType,
		SenderID:    sess.UserID,
		ContentType: 4,
		Payload:     ctrlPayload,
		Status:      domain.MsgStatusNormal,
		CreatedAtMs: time.Now().UnixMilli(),
	}
	// 在同一持久化操作中将原消息标记为已撤回并写入待发布 Outbox 记录
	id, err := s.timeline.PersistRecall(ctx, scopedConv, target.Seq, target.ServerMsgID, ctrlMsg)
	if err != nil {
		return domain.RecallAck{Code: 500, Message: err.Error(), ConvID: req.ConvID}
	}
	// 立即尽力发布一次控制消息到事件总线；即便本次发布超时或进程重启，已提交的 Outbox 记录仍会由 RunRecallOutbox 兜底补发
	publishCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	_ = s.publishPendingRecall(publishCtx, domain.PendingRecall{ID: id, Event: ctrlMsg})
	cancel()
	return domain.RecallAck{
		Code:        0,
		Message:     "ok",
		ConvID:      req.ConvID,
		ServerMsgID: target.ServerMsgID,
	}
}

// publishPendingRecall 将单条待发布撤回 Outbox 记录投递到事件总线，成功后清理该 Outbox 项。
func (s *Service) publishPendingRecall(ctx context.Context, pending domain.PendingRecall) error {
	m := pending.Event
	if err := s.bus.Publish(ctx, domain.ScopedConvID(m.AppID, m.ConvID), m); err != nil {
		return err
	}
	return s.timeline.CompleteRecall(ctx, pending.ID)
}

// RunRecallOutbox 启动后台定时轮询循环，每秒扫描并补发尚未投递完成的撤回控制消息直至 ctx 取消。
// 调用方：服务启动入口以独立 goroutine 常驻运行，直至 ctx 取消。
func (s *Service) RunRecallOutbox(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := s.PublishPendingRecalls(attempt)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Printf("msgcore: publish recall outbox: %v", err)
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

// PublishPendingRecalls 批量扫描最多 100 条待发布撤回 Outbox 记录并依次发布到事件总线。
func (s *Service) PublishPendingRecalls(ctx context.Context) error {
	pending, err := s.timeline.ListPendingRecalls(ctx, 100)
	if err != nil {
		return err
	}
	for _, entry := range pending {
		if err := s.publishPendingRecall(ctx, entry); err != nil {
			return err
		}
	}
	return nil
}

// deterministicRecallMsgID 将目标消息的 ServerMsgID 置位第 62 位，派生出全局唯一且跨重试稳定的撤回控制消息 ID。
func deterministicRecallMsgID(targetServerMsgID int64) int64 {
	if targetServerMsgID > 0 {
		return (targetServerMsgID & 0x3fffffffffffffff) | (1 << 62)
	}
	return 1
}

// filterSensitive 对上行消息正文执行内置敏感词脱敏替换；未命中时零拷贝返回原切片。
func (s *Service) filterSensitive(in []byte) []byte {
	str := string(in)
	changed := false
	for _, w := range s.banned {
		if strings.Contains(str, w) {
			str = strings.ReplaceAll(str, w, "***")
			changed = true
		}
	}
	if !changed {
		return in
	}
	return []byte(str)
}

// parsePrivateConvID 解析私聊会话标识（格式 p:<u1>:<u2>），返回两位参与者的用户 ID。
func parsePrivateConvID(convID string) (uint64, uint64, bool) {
	parts := strings.Split(convID, ":")
	if len(parts) != 3 || parts[0] != "p" {
		return 0, 0, false
	}
	u1, err1 := strconv.ParseUint(parts[1], 10, 64)
	u2, err2 := strconv.ParseUint(parts[2], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return u1, u2, true
}
