// Package state 是无状态控制面（State Control Plane），位于 Gateway 与业务层之间，
// 承担连接鉴权绑定、会话路由、多端互踢、断线宽限与租约续期的会话仲裁职责。
//
// 职责边界：
//   - 不持有 TCP 长连接，会话权威状态存于共享 RouteStore，任意 State 实例均可接管任意 Gateway 的鉴权、踢线与断连；
//   - 用 Generation（代数）围栏隔离迟到旧请求：每次登录/换设备代数 +1，踢线与续租均严格比对代数；
//   - 用本地 LeaseUntilMs（Unix 毫秒时间戳）给权限失效设硬上界：Gateway 定期批量续租，封号/踢人最迟一个租约周期生效；
//   - 另兼容直接帧模式，并支持同进程嵌入时直接注册 Gateway 句柄。
package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/pkg/protocol"
	"github.com/shipim/shipim/pkg/timingwheel"
)

const (
	DefaultSessionLeaseTTL = 30 * time.Second // 会话在 RouteStore 中的默认在线租约时长
)

// Session 为 domain.Session 的类型别名，便于控制面与调用方直接引用。
type Session = domain.Session

// BizRouter 为 domain.BizRouter 的类型别名，表示已鉴权业务帧路由处理器。
type BizRouter = domain.BizRouter

// GatewayResolver 允许无状态 State 实例根据路由中记录的 GatewayRPCAddr 动态建立控制连接以补发踢线通知。
type GatewayResolver func(gwID, rpcAddr string) (domain.GatewayControl, bool)

// Config 定义 State 控制面服务的超时、租约与时间轮参数配置。
type Config struct {
	HeartbeatTimeout  time.Duration // 直接帧模式下的连接心跳超时时间（超时主动踢断）
	ReconnectLease    time.Duration // 断线宽限保留时长（宽限期内重连可复用会话租约，超时执行条件解绑）
	SessionLeaseTTL   time.Duration // 写入 RouteStore 的设备路由租约有效期
	WheelTickInterval time.Duration // 内部时间轮单格滴答周期
	WheelSlots        int           // 内部时间轮槽位数量
}

// sessionKey 以 (gwID, connID) 唯一索引本机内存中的活跃或宽限期会话。
type sessionKey struct {
	gwID   string // 连接所属网关节点唯一标识
	connID uint64 // 网关内连接唯一标识
}

// Service 实现基于共享 RouteStore 的无状态高可用控制面服务（State Control Plane）：
//  1. 鉴权时强制从签名 Token 提取权威 AppID，绝不盲信请求体租户字段；
//  2. 通过 RouteStore.BindOrReuseSession 原子完成幂等重绑、宽限租约复用判定、单调代数分配与待踢旧连接持久化；
//     即便 State A 刚写完 Redis 尚未踢掉旧连接即宕机，切换至 State B 重试时仍能从 PendingKick 精准幂等补踢旧连接！
//  3. 所有续约与延迟解绑均严格核对 (AppID, UserID, DeviceID, GatewayID, ConnID, Generation)，杜绝延迟解绑误删新连接。
type Service struct {
	cfg        Config                    // 控制面超时、租约及时间轮配置
	auth       domain.TokenAuthenticator // 访问令牌鉴权器（优先提取签名内权威 AppID）
	routes     domain.RouteStore         // 共享多端路由与设备代数存储（Redis/内存）
	biz        BizRouter                 // 兼容直接帧模式下的下游业务路由器
	wheel      *timingwheel.Wheel        // 统一管理心跳超时与断线宽限倒计时的时间轮
	gwResolver GatewayResolver           // 按 (gwID, rpcAddr) 动态解析远程网关控制句柄的函数

	mu       sync.RWMutex                    // 保护 biz、gwResolver、sessions 与 gateways 的并发读写
	sessions map[sessionKey]*Session         // 本机缓存的活跃/宽限期会话表（key = {gwID, connID}）
	gateways map[string]domain.GatewayPusher // 已注册到本地的网关推送/控制句柄表（key = gwID）
}

// New 创建并启动 State 控制面服务，自动补齐默认超时与时间轮参数。
func New(cfg Config, auth domain.TokenAuthenticator, routes domain.RouteStore, biz BizRouter) *Service {
	if cfg.HeartbeatTimeout <= 0 {
		cfg.HeartbeatTimeout = 45 * time.Second
	}
	if cfg.ReconnectLease <= 0 {
		cfg.ReconnectLease = 10 * time.Second
	}
	if cfg.SessionLeaseTTL <= 0 {
		cfg.SessionLeaseTTL = DefaultSessionLeaseTTL
	}
	if cfg.WheelTickInterval <= 0 {
		cfg.WheelTickInterval = 100 * time.Millisecond
	}
	if cfg.WheelSlots <= 0 {
		cfg.WheelSlots = 512
	}
	w := timingwheel.New(cfg.WheelTickInterval, cfg.WheelSlots)
	w.Start()
	return &Service{
		cfg:      cfg,
		auth:     auth,
		routes:   routes,
		biz:      biz,
		wheel:    w,
		sessions: make(map[sessionKey]*Session),
		gateways: make(map[string]domain.GatewayPusher),
	}
}

// Stop 停止内部时间轮后台协程，释放定时器资源。
func (s *Service) Stop() {
	s.wheel.Stop()
}

// SetGatewayResolver 注入按网关 ID/RPCAddr 动态发现与拨号解析器（支撑多 State 实例任意节点回调踢线）。
func (s *Service) SetGatewayResolver(fn GatewayResolver) {
	s.mu.Lock()
	s.gwResolver = fn
	s.mu.Unlock()
}

// RegisterGateway 将网关推送/控制句柄注册到本机索引表，供后续踢线或推送查找。
func (s *Service) RegisterGateway(gw domain.GatewayPusher) {
	if gw == nil {
		return
	}
	s.mu.Lock()
	s.gateways[gw.GatewayID()] = gw
	s.mu.Unlock()
}

// UnregisterGateway 从本机索引表移除已下线的网关句柄。
func (s *Service) UnregisterGateway(gwID string) {
	s.mu.Lock()
	delete(s.gateways, gwID)
	s.mu.Unlock()
}

// GetGatewayControl 仅按 gwID 解析对应的 GatewayControl 控制接口。
func (s *Service) GetGatewayControl(gwID string) (domain.GatewayControl, bool) {
	return s.resolveGatewayControl(gwID, "")
}

// resolveGatewayControl 优先从本机注册表查找实现 GatewayControl 的网关，未命中时回退至动态 gwResolver 拨号解析。
func (s *Service) resolveGatewayControl(gwID, rpcAddr string) (domain.GatewayControl, bool) {
	// 读锁内获取本地网关句柄与解析器引用，避免持锁执行远程拨号
	s.mu.RLock()
	gw, ok := s.gateways[gwID]
	resolver := s.gwResolver
	s.mu.RUnlock()
	if ok {
		if ctrl, isCtrl := gw.(domain.GatewayControl); isCtrl {
			return ctrl, true
		}
	}
	if resolver != nil {
		return resolver(gwID, rpcAddr)
	}
	return nil, false
}

// GetGateway 按 gwID 查询已注册的网关推送句柄。
func (s *Service) GetGateway(gwID string) (domain.GatewayPusher, bool) {
	s.mu.RLock()
	gw, ok := s.gateways[gwID]
	s.mu.RUnlock()
	return gw, ok
}

// AllGateways 返回当前已注册的全部网关推送句柄快照切片。
func (s *Service) AllGateways() []domain.GatewayPusher {
	s.mu.RLock()
	out := make([]domain.GatewayPusher, 0, len(s.gateways))
	for _, gw := range s.gateways {
		out = append(out, gw)
	}
	s.mu.RUnlock()
	return out
}

// SetBizRouter 运行时注入或替换兼容直接帧模式使用的下游业务路由器。
func (s *Service) SetBizRouter(biz BizRouter) {
	s.mu.Lock()
	s.biz = biz
	s.mu.Unlock()
}

// HandleUplink 将上行发消息请求转发至已配置的 BizRouter。
func (s *Service) HandleUplink(ctx context.Context, sess Session, req domain.UplinkMsg) domain.UplinkAck {
	s.mu.RLock()
	biz := s.biz
	s.mu.RUnlock()
	if biz == nil {
		return domain.UplinkAck{Code: 503, Message: "biz router not configured", ClientMsgID: req.ClientMsgID}
	}
	return biz.HandleUplink(ctx, sess, req)
}

// HandleSync 将单会话增量同步请求转发至已配置的 BizRouter。
func (s *Service) HandleSync(ctx context.Context, sess Session, req domain.SyncReq) domain.SyncAck {
	s.mu.RLock()
	biz := s.biz
	s.mu.RUnlock()
	if biz == nil {
		return domain.SyncAck{Code: 503, Message: "biz router not configured", ConvID: req.ConvID}
	}
	return biz.HandleSync(ctx, sess, req)
}

// HandleSyncConvs 将会话列表分页同步请求转发至已配置的 BizRouter。
func (s *Service) HandleSyncConvs(ctx context.Context, sess Session, req domain.SyncConvsReq) domain.SyncConvsAck {
	s.mu.RLock()
	biz := s.biz
	s.mu.RUnlock()
	if biz == nil {
		return domain.SyncConvsAck{Code: 503, Message: "biz router not configured"}
	}
	return biz.HandleSyncConvs(ctx, sess, req)
}

// HandleReadReport 将已读水位上报请求转发至已配置的 BizRouter。
func (s *Service) HandleReadReport(ctx context.Context, sess Session, req domain.ReadReportReq) domain.ReadReportAck {
	s.mu.RLock()
	biz := s.biz
	s.mu.RUnlock()
	if biz == nil {
		return domain.ReadReportAck{Code: 503, ConvID: req.ConvID}
	}
	return biz.HandleReadReport(ctx, sess, req)
}

// HandleRecall 将消息撤回请求转发至已配置的 BizRouter。
func (s *Service) HandleRecall(ctx context.Context, sess Session, req domain.RecallReq) domain.RecallAck {
	s.mu.RLock()
	biz := s.biz
	s.mu.RUnlock()
	if biz == nil {
		return domain.RecallAck{Code: 503, Message: "biz router not configured", ConvID: req.ConvID}
	}
	return biz.HandleRecall(ctx, sess, req)
}

// ============================================================
// 1. Gateway.StateControl 控制面核心接口
// ============================================================

// VerifySession 供同进程嵌入模式的 Gateway 调用：自动注册网关并提取其 RPC 地址后执行连接鉴权。
func (s *Service) VerifySession(ctx context.Context, gw *gateway.Gateway, connID uint64, req domain.VerifyReq) (domain.VerifyAck, Session, error) {
	gwID, gwRPC := "", ""
	if gw != nil {
		s.RegisterGateway(gw)
		gwID = gw.GatewayID()
		gwRPC = gw.SnapshotNode().RPCAddr
	}
	return s.HandleVerifyWithAddr(ctx, gwID, gwRPC, connID, req)
}

// ReconnectSession 供同进程嵌入模式的 Gateway 调用：自动注册网关并提取其 RPC 地址后执行断线重连鉴权。
func (s *Service) ReconnectSession(ctx context.Context, gw *gateway.Gateway, connID uint64, req domain.ReconnectReq) (domain.VerifyAck, Session, error) {
	gwID, gwRPC := "", ""
	if gw != nil {
		s.RegisterGateway(gw)
		gwID = gw.GatewayID()
		gwRPC = gw.SnapshotNode().RPCAddr
	}
	return s.HandleReconnectWithAddr(ctx, gwID, gwRPC, connID, req)
}

// RenewSessions 供同进程嵌入模式的 Gateway 调用：批量续约本网关下的在线会话租约。
func (s *Service) RenewSessions(ctx context.Context, gw *gateway.Gateway, items []domain.SessionLeaseItem) (domain.RenewSessionsResult, error) {
	gwID := ""
	if gw != nil {
		s.RegisterGateway(gw)
		gwID = gw.GatewayID()
	}
	return s.HandleRenewSessions(ctx, gwID, items)
}

// HandleVerify 执行不带网关 RPC 地址的连接鉴权（用于本地测试或已预注册网关场景）。
func (s *Service) HandleVerify(ctx context.Context, gwID string, connID uint64, req domain.VerifyReq) (domain.VerifyAck, Session, error) {
	return s.HandleVerifyWithAddr(ctx, gwID, "", connID, req)
}

// HandleVerifyWithAddr 执行完整的新连接鉴权流程：验签提取权威 AppID -> 原子绑定路由与分配代数 -> 补踢同设备旧连接 -> 写入本地会话缓存。
func (s *Service) HandleVerifyWithAddr(ctx context.Context, gwID, gwRPCAddr string, connID uint64, req domain.VerifyReq) (domain.VerifyAck, Session, error) {
	// 1. 校验必填参数并执行令牌验签，强制提取受签名保护的权威 AppID
	if req.UserID == 0 || req.DeviceID == "" || req.Token == "" {
		return domain.VerifyAck{Code: 401, Message: "missing user_id, device_id, or token"}, Session{}, nil
	}
	verifiedAppID, err := domain.AuthenticateAndResolveAppID(ctx, s.auth, req.AppID, req.UserID, req.Token)
	if err != nil {
		return domain.VerifyAck{Code: 401, Message: err.Error()}, Session{}, nil
	}

	// 2. 在共享 RouteStore 中原子绑定设备路由、分配单调新代数并持久化可能存在的待踢旧连接（prevConnID=0 表示非宽限复用）
	nowMs := time.Now().UnixMilli()
	leaseUntil := nowMs + s.cfg.SessionLeaseTTL.Milliseconds() // 本地租约截止的 Unix 毫秒时间戳
	bindRes, err := s.routes.BindOrReuseSession(ctx, domain.DeviceRoute{
		AppID:          verifiedAppID,
		UserID:         req.UserID,
		DeviceID:       req.DeviceID,
		GatewayID:      gwID,
		GatewayRPCAddr: gwRPCAddr,
		ConnID:         connID,
		LeaseUntilMs:   leaseUntil,
		UpdatedAt:      nowMs,
	}, 0)
	if err != nil {
		if errors.Is(err, domain.ErrUserBanned) {
			return domain.VerifyAck{Code: 403, Message: "user is banned"}, Session{}, nil
		}
		return domain.VerifyAck{Code: 500, Message: err.Error()}, Session{}, nil
	}

	// 3. 若同设备存在被顶替的旧连接（含宕机恢复补踢场景），清理本地状态并按精确 (ConnID, Generation) 下发互踢通知；送达后清理 PendingKick
	if bindRes.PendingKick != nil && (bindRes.PendingKick.GatewayID != gwID || bindRes.PendingKick.ConnID != connID) {
		s.evictLocalSession(bindRes.PendingKick.GatewayID, bindRes.PendingKick.ConnID)
		if s.pushKickToRoute(ctx, *bindRes.PendingKick, domain.KickNotice{Code: 409, Reason: "replaced_by_new_login"}) {
			_ = s.routes.AckPendingKick(ctx, verifiedAppID, req.UserID, req.DeviceID, bindRes.PendingKick.ConnID, bindRes.PendingKick.Generation)
		}
	}

	// 4. 构造权威 Session 并登记到本机 sessions 表
	sess := Session{
		AppID:        verifiedAppID,
		UserID:       req.UserID,
		DeviceID:     req.DeviceID,
		GatewayID:    gwID,
		ConnID:       connID,
		Generation:   bindRes.Generation,
		LeaseUntilMs: leaseUntil,
		WorkerSvcID:  req.WorkerSvcID,
	}
	s.mu.Lock()
	s.sessions[sessionKey{gwID: gwID, connID: connID}] = &sess
	s.mu.Unlock()

	return domain.VerifyAck{
		Code:       0,
		Message:    "ok",
		ConnID:     connID,
		Generation: bindRes.Generation,
	}, sess, nil
}

// HandleReconnect 执行不带网关 RPC 地址的断线重连鉴权。
func (s *Service) HandleReconnect(ctx context.Context, gwID string, newConnID uint64, req domain.ReconnectReq) (domain.VerifyAck, Session, error) {
	return s.HandleReconnectWithAddr(ctx, gwID, "", newConnID, req)
}

// HandleReconnectWithAddr 执行断线重连流程：验签 -> 取消本机旧连接宽限倒计时 -> 原子判定租约复用或顶替旧连接 -> 清理旧连接 -> 返回新会话。
func (s *Service) HandleReconnectWithAddr(ctx context.Context, gwID, gwRPCAddr string, newConnID uint64, req domain.ReconnectReq) (domain.VerifyAck, Session, error) {
	// 1. 校验入参并提取签名内的权威 AppID
	if req.UserID == 0 || req.DeviceID == "" || req.Token == "" {
		return domain.VerifyAck{Code: 401, Message: "invalid reconnect request"}, Session{}, nil
	}
	verifiedAppID, err := domain.AuthenticateAndResolveAppID(ctx, s.auth, req.AppID, req.UserID, req.Token)
	if err != nil {
		return domain.VerifyAck{Code: 401, Message: err.Error()}, Session{}, nil
	}

	// 2. 若携带了 PrevConnID，优先在本机查找同 (AppID, UserID, DeviceID) 的旧连接，取消其断线宽限定时器并摘除旧缓存
	localReused := false
	if req.PrevConnID > 0 {
		s.mu.Lock()
		for k, old := range s.sessions {
			if k.connID == req.PrevConnID && domain.NormalizeAppID(old.AppID) == verifiedAppID && old.UserID == req.UserID && old.DeviceID == req.DeviceID {
				s.wheel.Cancel(leaseKey(k))
				delete(s.sessions, k)
				localReused = true
				break
			}
		}
		s.mu.Unlock()
	}

	// 3. 在共享 RouteStore 中原子执行重连绑定（传入 PrevConnID 以支持跨 State 实例的宽限租约复用判定）
	nowMs := time.Now().UnixMilli()
	leaseUntil := nowMs + s.cfg.SessionLeaseTTL.Milliseconds() // 本地租约截止的 Unix 毫秒时间戳
	bindRes, err := s.routes.BindOrReuseSession(ctx, domain.DeviceRoute{
		AppID:          verifiedAppID,
		UserID:         req.UserID,
		DeviceID:       req.DeviceID,
		GatewayID:      gwID,
		GatewayRPCAddr: gwRPCAddr,
		ConnID:         newConnID,
		LeaseUntilMs:   leaseUntil,
		UpdatedAt:      nowMs,
	}, req.PrevConnID)
	if err != nil {
		if errors.Is(err, domain.ErrUserBanned) {
			return domain.VerifyAck{Code: 403, Message: "user is banned"}, Session{}, nil
		}
		return domain.VerifyAck{Code: 500, Message: err.Error()}, Session{}, nil
	}

	// 4. 处理待踢旧连接：
	//    - 若待踢连接不是客户端声明的 PrevConnID（真正被顶替的另一条同设备连接），下发 409 互踢通知；
	//    - 若就是 PrevConnID（客户端自重连的残留半开旧连接），直接静默踢断即可，避免给客户端误报互踢弹窗。
	if bindRes.PendingKick != nil && (bindRes.PendingKick.GatewayID != gwID || bindRes.PendingKick.ConnID != newConnID) {
		s.evictLocalSession(bindRes.PendingKick.GatewayID, bindRes.PendingKick.ConnID)
		kicked := false
		if bindRes.PendingKick.ConnID != req.PrevConnID {
			kicked = s.pushKickToRoute(ctx, *bindRes.PendingKick, domain.KickNotice{Code: 409, Reason: "replaced_by_new_login"})
		} else if ctrl, ok := s.resolveGatewayControl(bindRes.PendingKick.GatewayID, bindRes.PendingKick.GatewayRPCAddr); ok {
			ctrl.KickConn(bindRes.PendingKick.ConnID)
			kicked = true
		}
		if kicked {
			_ = s.routes.AckPendingKick(ctx, verifiedAppID, req.UserID, req.DeviceID, bindRes.PendingKick.ConnID, bindRes.PendingKick.Generation)
		}
	}

	// 5. 登记新连接会话到本地缓存
	sess := Session{
		AppID:        verifiedAppID,
		UserID:       req.UserID,
		DeviceID:     req.DeviceID,
		GatewayID:    gwID,
		ConnID:       newConnID,
		Generation:   bindRes.Generation,
		LeaseUntilMs: leaseUntil,
		WorkerSvcID:  req.WorkerSvcID,
	}
	s.mu.Lock()
	s.sessions[sessionKey{gwID: gwID, connID: newConnID}] = &sess
	s.mu.Unlock()

	// 6. 标记本次重连是否命中宽限租约复用（供客户端与单测观测）
	msg := "ok"
	if (localReused || bindRes.ReusedLease) && !bindRes.ReusedSameConn {
		msg = "reused_lease"
	} else if bindRes.ReusedSameConn && req.PrevConnID > 0 {
		msg = "reused_lease"
	}
	return domain.VerifyAck{
		Code:       0,
		Message:    msg,
		ConnID:     newConnID,
		Generation: bindRes.Generation,
	}, sess, nil
}

// HandleRenewSessions 批量续约指定网关的活跃会话租约，并将已被吊销/过期的连接从本机缓存清除后返回给网关执行踢断。
func (s *Service) HandleRenewSessions(ctx context.Context, gwID string, items []domain.SessionLeaseItem) (domain.RenewSessionsResult, error) {
	// 计算新的统一租约截止时间，并提交 RouteStore 逐条核验代数与封禁状态
	newLease := time.Now().Add(s.cfg.SessionLeaseTTL).UnixMilli() // 续租后的新租约截止 Unix 毫秒时间戳
	revoked, err := s.routes.RenewDeviceLeases(ctx, gwID, items, newLease)
	if err != nil {
		return domain.RenewSessionsResult{}, err
	}
	// 同步清理本机缓存中已失效的会话条目
	if len(revoked) > 0 {
		s.mu.Lock()
		for _, cid := range revoked {
			delete(s.sessions, sessionKey{gwID: gwID, connID: cid})
		}
		s.mu.Unlock()
	}
	return domain.RenewSessionsResult{
		LeaseUntilMs:   newLease,
		RevokedConnIDs: revoked,
	}, nil
}

// KickUser 强制踢出指定租户下用户的全部设备（deviceID 为空）或指定设备，返回被踢连接数。
func (s *Service) KickUser(ctx context.Context, appID string, userID uint64, deviceID, reason string) (int, error) {
	if reason == "" {
		reason = "kicked_by_server"
	}
	// 先在 RouteStore 中吊销目标路由，确保后续业务请求立刻被代数围栏拦截
	removed, err := s.routes.RevokeUserRoutes(ctx, domain.NormalizeAppID(appID), userID, deviceID)
	if err != nil {
		return 0, err
	}
	// 逐条清理本地会话缓存并向所在网关下发精确踢断通知
	for _, r := range removed {
		s.evictLocalSession(r.GatewayID, r.ConnID)
		s.pushKickToRoute(ctx, r, domain.KickNotice{Code: 403, Reason: reason})
	}
	return len(removed), nil
}

// BanUser 设置或解除用户封禁状态；封禁时吊销全部在线路由并立即踢断所有已建立连接。
func (s *Service) BanUser(ctx context.Context, appID string, userID uint64, banned bool, reason string) (int, error) {
	if reason == "" {
		reason = "user_banned"
	}
	// 持久化封禁标记并在封禁时原子回收所有在线设备路由
	removed, err := s.routes.SetUserBanned(ctx, domain.NormalizeAppID(appID), userID, banned)
	if err != nil {
		return 0, err
	}
	// 逐条清理本地缓存并下发 403 封禁踢线通知
	for _, r := range removed {
		s.evictLocalSession(r.GatewayID, r.ConnID)
		s.pushKickToRoute(ctx, r, domain.KickNotice{Code: 403, Reason: reason})
	}
	return len(removed), nil
}

// evictLocalSession 取消指定连接的心跳与宽限期时间轮任务，并从本机 sessions 缓存中移除。
func (s *Service) evictLocalSession(gwID string, connID uint64) {
	k := sessionKey{gwID: gwID, connID: connID}
	s.wheel.Cancel(hbKey(k))
	s.wheel.Cancel(leaseKey(k))
	s.mu.Lock()
	delete(s.sessions, k)
	s.mu.Unlock()
}

// pushKickToRoute 按精确 (ConnID, Generation) 向旧网关下发幂等踢断通知，返回 RPC 是否成功抵达该网关。
func (s *Service) pushKickToRoute(ctx context.Context, r domain.DeviceRoute, notice domain.KickNotice) bool {
	ctrl, ok := s.resolveGatewayControl(r.GatewayID, r.GatewayRPCAddr)
	if !ok || ctrl == nil {
		return false
	}
	_ = ctrl.KickConnWithNotice(ctx, r.ConnID, r.Generation, notice)
	return true
}

// OnDisconnect 供同进程 Gateway 调用的基础断连回调（仅携带 connID）。
func (s *Service) OnDisconnect(ctx context.Context, gw *gateway.Gateway, connID uint64) {
	gwID := ""
	if gw != nil {
		gwID = gw.GatewayID()
	}
	s.HandleDisconnect(ctx, gwID, connID)
}

// OnDisconnectSession 实现 gateway.SessionDisconnectControl：支持任意无状态 State 实例接管断连宽限倒计时与条件解绑。
func (s *Service) OnDisconnectSession(ctx context.Context, gw *gateway.Gateway, sess Session) {
	if gw != nil {
		sess.GatewayID = gw.GatewayID()
	}
	s.HandleDisconnectSession(ctx, sess)
}

// HandleDisconnect 按 (gwID, connID) 触发断连宽限流程（依赖本机已有会话缓存）。
func (s *Service) HandleDisconnect(ctx context.Context, gwID string, connID uint64) {
	s.HandleDisconnectSession(ctx, Session{GatewayID: gwID, ConnID: connID})
}

// HandleDisconnectSession 处理连接断开事件：取消心跳检测、将本地会话置入宽限态（跨实例切换时凭 hint 补建），并注册宽限期到期解绑任务。
func (s *Service) HandleDisconnectSession(_ context.Context, hint Session) {
	k := sessionKey{gwID: hint.GatewayID, connID: hint.ConnID}
	// 连接已断开，立刻取消心跳超时检测
	s.wheel.Cancel(hbKey(k))

	s.mu.Lock()
	sess, ok := s.sessions[k]
	// 兼容未传 GatewayID 的历史调用：按 connID 兜底扫描本机会话表
	if !ok && hint.GatewayID == "" {
		for candKey, candSess := range s.sessions {
			if candKey.connID == hint.ConnID {
				k = candKey
				sess = candSess
				ok = true
				break
			}
		}
	}
	if !ok {
		// 本机无缓存时（如由另一台 State 实例接管断连回调），若 hint 含完整身份信息则补建宽限态占位记录
		if hint.UserID == 0 || hint.DeviceID == "" {
			s.mu.Unlock()
			return
		}
		cp := hint
		cp.InGrace = true
		s.sessions[k] = &cp
	} else {
		// 标记会话进入断线宽限期（期间不接受业务帧，等待客户端重连复用）
		sess.InGrace = true
	}
	s.mu.Unlock()

	// 在时间轮注册 ReconnectLease 宽限倒计时，到期未重连则触发 expireLease 条件解绑
	s.wheel.Set(leaseKey(k), s.cfg.ReconnectLease, func() {
		s.expireLease(k)
	})
}

// expireLease 是断线宽限期到期的时间轮回调：从本地摘除宽限态会话，并在 RouteStore 中执行按代数条件解绑。
func (s *Service) expireLease(k sessionKey) {
	// 加锁二次确认会话仍在宽限态（防止重连刚取消/覆盖后被误删）
	s.mu.Lock()
	sess, ok := s.sessions[k]
	if !ok || !sess.InGrace {
		s.mu.Unlock()
		return
	}
	snap := *sess
	delete(s.sessions, k)
	s.mu.Unlock()

	// 严格携带 (AppID, UserID, DeviceID, GatewayID, ConnID, Generation) 条件解绑，绝不误删新代数连接！
	_ = s.routes.UnbindDevice(context.Background(), snap.AppID, snap.UserID, snap.DeviceID, k.gwID, k.connID, snap.Generation)
}

// ============================================================
// 2. 兼容直接帧调用接口
// ============================================================

// OnFrame 供同进程嵌入模式的 Gateway 直接投递原始协议帧。
func (s *Service) OnFrame(ctx context.Context, gw *gateway.Gateway, connID uint64, frame protocol.Frame) {
	s.HandleFrame(ctx, gw, connID, frame)
}

// HandleFrame 兼容直接帧处理入口：统一分发心跳、首包鉴权、断线重连以及已鉴权业务帧。
func (s *Service) HandleFrame(ctx context.Context, gw domain.GatewayControl, connID uint64, frame protocol.Frame) {
	gwID := gw.GatewayID()
	k := sessionKey{gwID: gwID, connID: connID}
	switch frame.Cmd {
	case protocol.CmdPing:
		// 活跃连接收到心跳时刷新时间轮超时，并回复 Pong 帧
		if _, ok := s.getActiveSession(k); ok {
			s.resetHeartbeat(gw, k)
		}
		if f, err := protocol.Encode(protocol.CmdPong, nil); err == nil {
			gw.PushDirect(context.Background(), []uint64{connID}, f)
		}
	case protocol.CmdVerifyReq:
		// 解析首包鉴权请求并执行鉴权绑定
		var req domain.VerifyReq
		if err := json.Unmarshal(frame.Payload, &req); err != nil {
			s.sendJSONSafe(gw, connID, protocol.CmdVerifyAck, domain.VerifyAck{Code: 400, Message: "invalid verify payload"}, nil)
			return
		}
		ack, sess, err := s.HandleVerify(ctx, gwID, connID, req)
		if err != nil {
			s.sendJSONSafe(gw, connID, protocol.CmdVerifyAck, domain.VerifyAck{Code: 500, Message: err.Error()}, nil)
			return
		}
		if ack.Code == 0 {
			// 若在鉴权期间底层连接已断开导致 BindUser 失败，立即回滚本地缓存与共享路由，防止幽灵在线路由残留
			if !gw.BindUser(connID, sess.UserID) {
				s.evictLocalSession(gwID, connID)
				_ = s.routes.UnbindDevice(ctx, sess.AppID, sess.UserID, sess.DeviceID, gwID, connID, sess.Generation)
				return
			}
			s.resetHeartbeat(gw, k)
		}
		s.sendJSONSafe(gw, connID, protocol.CmdVerifyAck, ack, nil)

	case protocol.CmdReconnectReq:
		// 解析断线重连请求，成功后在网关绑定用户并刷新心跳
		var req domain.ReconnectReq
		if err := json.Unmarshal(frame.Payload, &req); err != nil {
			s.sendJSONSafe(gw, connID, protocol.CmdReconnectAck, domain.VerifyAck{Code: 400, Message: "invalid reconnect payload"}, nil)
			return
		}
		ack, sess, err := s.HandleReconnect(ctx, gwID, connID, req)
		if err != nil {
			s.sendJSONSafe(gw, connID, protocol.CmdReconnectAck, domain.VerifyAck{Code: 500, Message: err.Error()}, nil)
			return
		}
		if ack.Code == 0 {
			gw.BindUser(connID, sess.UserID)
			s.resetHeartbeat(gw, k)
		}
		s.sendJSONSafe(gw, connID, protocol.CmdReconnectAck, ack, nil)

	default:
		// 非鉴权/心跳帧必须先通过活跃会话校验，未鉴权连接直接返回 401 并踢断
		sess, ok := s.getActiveSession(k)
		if !ok {
			s.sendJSONSafe(gw, connID, protocol.CmdVerifyAck, domain.VerifyAck{Code: 401, Message: "unauthenticated connection"}, nil)
			gw.KickConn(connID)
			return
		}
		s.resetHeartbeat(gw, k)
		s.dispatchBiz(ctx, gw, sess, frame)
	}
}

// dispatchBiz 将已鉴权的业务协议帧反序列化后路由至 BizRouter，并将回执安全编码下发给客户端。
func (s *Service) dispatchBiz(ctx context.Context, gw domain.GatewayControl, sess Session, frame protocol.Frame) {
	s.mu.RLock()
	biz := s.biz
	s.mu.RUnlock()
	if biz == nil {
		return
	}
	switch frame.Cmd {
	case protocol.CmdUplinkMsg:
		var req domain.UplinkMsg
		if err := json.Unmarshal(frame.Payload, &req); err != nil {
			s.sendJSONSafe(gw, sess.ConnID, protocol.CmdUplinkAck, domain.UplinkAck{Code: 400, Message: "bad uplink payload"}, nil)
			return
		}
		ack := biz.HandleUplink(ctx, sess, req)
		s.sendJSONSafe(gw, sess.ConnID, protocol.CmdUplinkAck, ack, domain.UplinkAck{Code: 500, Message: "ack encode failed", ClientMsgID: req.ClientMsgID})
	case protocol.CmdSyncReq:
		var req domain.SyncReq
		if err := json.Unmarshal(frame.Payload, &req); err != nil {
			s.sendJSONSafe(gw, sess.ConnID, protocol.CmdSyncAck, domain.SyncAck{Code: 400, Message: "bad sync payload"}, nil)
			return
		}
		ack := biz.HandleSync(ctx, sess, req)
		s.sendJSONSafe(gw, sess.ConnID, protocol.CmdSyncAck, ack, domain.SyncAck{Code: 500, Message: "sync response exceeds max LTV frame size", ConvID: req.ConvID})
	case protocol.CmdSyncConvsReq:
		var req domain.SyncConvsReq
		if err := json.Unmarshal(frame.Payload, &req); err != nil {
			s.sendJSONSafe(gw, sess.ConnID, protocol.CmdSyncConvsAck, domain.SyncConvsAck{Code: 400, Message: "bad sync_convs payload"}, nil)
			return
		}
		ack := biz.HandleSyncConvs(ctx, sess, req)
		s.sendJSONSafe(gw, sess.ConnID, protocol.CmdSyncConvsAck, ack, domain.SyncConvsAck{Code: 500, Message: "sync_convs response exceeds max LTV frame size"})
	case protocol.CmdReadReport:
		var req domain.ReadReportReq
		if err := json.Unmarshal(frame.Payload, &req); err != nil {
			return
		}
		ack := biz.HandleReadReport(ctx, sess, req)
		s.sendJSONSafe(gw, sess.ConnID, protocol.CmdReadAck, ack, domain.ReadReportAck{Code: 500, ConvID: req.ConvID})
	case protocol.CmdRecallReq:
		var req domain.RecallReq
		if err := json.Unmarshal(frame.Payload, &req); err != nil {
			return
		}
		ack := biz.HandleRecall(ctx, sess, req)
		s.sendJSONSafe(gw, sess.ConnID, protocol.CmdRecallAck, ack, domain.RecallAck{Code: 500, Message: "recall ack encode failed", ConvID: req.ConvID})
	}
}

// getActiveSession 查询本机处于活跃态（存在且未进入断线宽限期）的会话值拷贝。
func (s *Service) getActiveSession(k sessionKey) (Session, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sess, ok := s.sessions[k]
	if !ok || sess.InGrace {
		return Session{}, false
	}
	return *sess, true
}

// resetHeartbeat 刷新指定连接在时间轮中的心跳超时定时器，超时未收包则主动踢断连接。
func (s *Service) resetHeartbeat(gw domain.GatewayControl, k sessionKey) {
	s.wheel.Set(hbKey(k), s.cfg.HeartbeatTimeout, func() {
		gw.KickConn(k.connID)
	})
}

// sendJSONSafe 将响应对象序列化为 JSON 并编码为协议帧推送给客户端；若因超长等原因编码失败，则降级下发 fallback 错误回执。
func (s *Service) sendJSONSafe(gw domain.GatewayControl, connID uint64, cmd uint16, v any, fallback any) {
	if data, err := json.Marshal(v); err == nil {
		if f, fErr := protocol.Encode(cmd, data); fErr == nil {
			gw.PushDirect(context.Background(), []uint64{connID}, f)
			return
		}
	}
	if fallback != nil {
		if data, err := json.Marshal(fallback); err == nil {
			if f, fErr := protocol.Encode(cmd, data); fErr == nil {
				gw.PushDirect(context.Background(), []uint64{connID}, f)
			}
		}
	}
}

// hbKey 生成时间轮中心跳超时任务的唯一键。
func hbKey(k sessionKey) string { return fmt.Sprintf("hb:%s:%d", k.gwID, k.connID) }

// leaseKey 生成时间轮中断线宽限期到期解绑任务的唯一键。
func leaseKey(k sessionKey) string { return fmt.Sprintf("lease:%s:%d", k.gwID, k.connID) }
