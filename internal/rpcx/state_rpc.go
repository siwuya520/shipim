// rpcx 包的 state_rpc.go 实现 State 会话控制面的 gRPC 双向桥接：
// 服务端把 Gateway 上报的鉴权、续租、断连与帧透传请求转交本地 state.Service；
// 客户端提供面向多无状态 State 实例的高可用故障切换，由 Gateway 在装配时注入，
// 配合 Redis 幂等重绑保证实例切换期间不漏踢旧连接。
package rpcx

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/internal/state"
	"github.com/shipim/shipim/pkg/protocol"
	"google.golang.org/grpc"
)

const stateServiceName = "shipim.StateService" // State 控制面 gRPC 服务全限定名

// VerifySessionRPCReq 表示网关转发给 State 的首次建连鉴权请求。
type VerifySessionRPCReq struct {
	GatewayID      string           `json:"gateway_id"`                 // 发起请求的网关节点 ID
	GatewayRPCAddr string           `json:"gateway_rpc_addr,omitempty"` // 网关自身的 gRPC 回调地址（供 State 动态建连踢人）
	ConnID         uint64           `json:"conn_id"`                    // 网关分配的连接 ID
	Req            domain.VerifyReq `json:"req"`                        // 客户端原始鉴权载荷
}

// ReconnectSessionRPCReq 表示网关转发给 State 的断线快速重连请求。
type ReconnectSessionRPCReq struct {
	GatewayID      string              `json:"gateway_id"`                 // 发起请求的网关节点 ID
	GatewayRPCAddr string              `json:"gateway_rpc_addr,omitempty"` // 网关自身的 gRPC 回调地址
	ConnID         uint64              `json:"conn_id"`                    // 重连后的新连接 ID
	Req            domain.ReconnectReq `json:"req"`                        // 客户端原始重连载荷
}

// AuthSessionRPCResp 表示鉴权或重连成功后的统一 RPC 响应。
type AuthSessionRPCResp struct {
	Ack     domain.VerifyAck `json:"ack"`     // 下发给客户端的鉴权/重连确认载荷
	Session domain.Session   `json:"session"` // State 生成并持久化的会话快照
}

// RenewSessionsRPCReq 表示网关批量续期在线会话租约的请求。
type RenewSessionsRPCReq struct {
	GatewayID      string                    `json:"gateway_id"`                 // 发起续期的网关节点 ID
	GatewayRPCAddr string                    `json:"gateway_rpc_addr,omitempty"` // 网关自身的 gRPC 回调地址
	Items          []domain.SessionLeaseItem `json:"items"`                      // 待续期的会话租约列表
}

// KickUserRPCReq 表示运维/业务方主动踢出指定用户或设备的请求。
type KickUserRPCReq struct {
	AppID    string `json:"app_id,omitempty"`    // 多租户应用 ID
	UserID   uint64 `json:"user_id"`             // 目标用户 ID
	DeviceID string `json:"device_id,omitempty"` // 指定设备 ID（为空表示踢出该用户全部设备）
	Reason   string `json:"reason,omitempty"`    // 踢下线原因说明
}

// BanUserRPCReq 表示封禁或解封指定用户的请求。
type BanUserRPCReq struct {
	AppID  string `json:"app_id,omitempty"` // 多租户应用 ID
	UserID uint64 `json:"user_id"`          // 目标用户 ID
	Banned bool   `json:"banned"`           // true 表示封禁，false 表示解封
	Reason string `json:"reason,omitempty"` // 封禁或解封原因说明
}

// RevokeCountRPCResp 表示踢人或封禁操作实际吊销的在线会话数响应。
type RevokeCountRPCResp struct {
	RevokedCount int `json:"revoked_count"` // 本次被强制吊销/踢断的会话数量
}

// OnFrameReq 表示网关将客户端业务帧透传给 State 处理的请求。
type OnFrameReq struct {
	GatewayID      string `json:"gateway_id"`                 // 来源网关节点 ID
	GatewayRPCAddr string `json:"gateway_rpc_addr,omitempty"` // 来源网关 gRPC 回调地址
	ConnID         uint64 `json:"conn_id"`                    // 来源连接 ID
	Cmd            uint16 `json:"cmd"`                        // 协议命令字
	Payload        []byte `json:"payload"`                    // 帧业务载荷字节
}

// OnFrameResp 表示帧处理完成的空响应。
type OnFrameResp struct{}

// OnDisconnectReq 表示网关上报连接断开事件的请求。
type OnDisconnectReq struct {
	GatewayID string         `json:"gateway_id"`        // 来源网关节点 ID
	ConnID    uint64         `json:"conn_id"`           // 断开的连接 ID
	Session   domain.Session `json:"session,omitempty"` // 断开连接已绑定的会话快照（未鉴权连接为空）
}

// OnDisconnectResp 表示断连事件处理完成的空响应。
type OnDisconnectResp struct{}

// stateServer 定义 State 控制面对外暴露的 gRPC 方法契约。
type stateServer interface {
	OpenGuildGateway(context.Context, *GuildBoot) (*GuildEpoch, error)
	UpdateGuildRoute(context.Context, *domain.GuildRouteUpdate) (*GuildEmpty, error)

	// VerifySession 处理客户端首次建连鉴权与设备绑定。
	VerifySession(ctx context.Context, req *VerifySessionRPCReq) (*AuthSessionRPCResp, error)
	// ReconnectSession 处理断线宽限期内的快速重连。
	ReconnectSession(ctx context.Context, req *ReconnectSessionRPCReq) (*AuthSessionRPCResp, error)
	// RenewSessions 批量续期网关上报的活跃会话租约。
	RenewSessions(ctx context.Context, req *RenewSessionsRPCReq) (*domain.RenewSessionsResult, error)
	// KickUser 强制踢出指定用户（或单设备）的在线会话。
	KickUser(ctx context.Context, req *KickUserRPCReq) (*RevokeCountRPCResp, error)
	// BanUser 封禁或解封指定用户，并在封禁时吊销其在线会话。
	BanUser(ctx context.Context, req *BanUserRPCReq) (*RevokeCountRPCResp, error)
	// OnFrame 处理网关透传上来的单条业务协议帧。
	OnFrame(ctx context.Context, req *OnFrameReq) (*OnFrameResp, error)
	DisconnectSessions(context.Context, *DisconnectSessionsReq) (*OnDisconnectResp, error)
	// OnDisconnect 处理网关上报的连接断开通知。
	OnDisconnect(ctx context.Context, req *OnDisconnectReq) (*OnDisconnectResp, error)
}

// stateServerImpl 将 gRPC 请求转发到本地 state.Service，并借助 GatewayPool 动态维护网关回调通道。
type stateServerImpl struct {
	st     *state.Service // 本地状态控制面核心服务
	gwPool *GatewayPool   // 用于动态拨号远程 Gateway 的连接池
}

// ensureGatewayRegistered 确保目标网关已在本地 state.Service 中注册；若未注册则尝试从连接池查找或按地址动态建连。
func (s *stateServerImpl) ensureGatewayRegistered(gwID, gwRPCAddr string) (domain.GatewayControl, bool) {
	// 优先命中 state.Service 内部已注册的网关控制句柄
	if gw, ok := s.st.GetGateway(gwID); ok {
		if gwCtrl, isCtrl := gw.(domain.GatewayControl); isCtrl {
			return gwCtrl, true
		}
	}
	if s.gwPool != nil {
		// 其次检查 GatewayPool 中是否已有现成连接，命中后顺带回填到 state.Service
		if gwCtrl, ok := s.gwPool.GetGatewayControl(gwID); ok {
			if pusher, isPusher := gwCtrl.(domain.GatewayPusher); isPusher {
				s.st.RegisterGateway(pusher)
			}
			return gwCtrl, true
		}
		// 若请求携带了网关回调地址，则动态建立 gRPC 客户端并注册
		if gwRPCAddr != "" {
			if cli, err := s.gwPool.Upsert(gwID, gwRPCAddr); err == nil && cli != nil {
				s.st.RegisterGateway(cli)
				return cli, true
			}
		}
	}
	return nil, false
}

// VerifySession 先确保来源网关回调通道可用，再交由 state.Service 执行首次鉴权。
func (s *stateServerImpl) VerifySession(ctx context.Context, req *VerifySessionRPCReq) (*AuthSessionRPCResp, error) {
	s.ensureGatewayRegistered(req.GatewayID, req.GatewayRPCAddr)
	ack, sess, err := s.st.HandleVerifyWithAddr(ctx, req.GatewayID, req.GatewayRPCAddr, req.ConnID, req.Req)
	if err != nil {
		return nil, err
	}
	return &AuthSessionRPCResp{Ack: ack, Session: sess}, nil
}

// ReconnectSession 先确保来源网关回调通道可用，再交由 state.Service 执行快速重连。
func (s *stateServerImpl) ReconnectSession(ctx context.Context, req *ReconnectSessionRPCReq) (*AuthSessionRPCResp, error) {
	s.ensureGatewayRegistered(req.GatewayID, req.GatewayRPCAddr)
	ack, sess, err := s.st.HandleReconnectWithAddr(ctx, req.GatewayID, req.GatewayRPCAddr, req.ConnID, req.Req)
	if err != nil {
		return nil, err
	}
	return &AuthSessionRPCResp{Ack: ack, Session: sess}, nil
}

// RenewSessions 先确保来源网关回调通道可用，再批量续期在线会话租约。
func (s *stateServerImpl) RenewSessions(ctx context.Context, req *RenewSessionsRPCReq) (*domain.RenewSessionsResult, error) {
	s.ensureGatewayRegistered(req.GatewayID, req.GatewayRPCAddr)
	res, err := s.st.HandleRenewSessions(ctx, req.GatewayID, req.Items)
	if err != nil {
		return nil, err
	}
	return &res, nil
}

// KickUser 调用 state.Service 强制踢出指定用户或设备的在线会话。
func (s *stateServerImpl) KickUser(ctx context.Context, req *KickUserRPCReq) (*RevokeCountRPCResp, error) {
	n, err := s.st.KickUser(ctx, req.AppID, req.UserID, req.DeviceID, req.Reason)
	if err != nil {
		return nil, err
	}
	return &RevokeCountRPCResp{RevokedCount: n}, nil
}

// BanUser 调用 state.Service 封禁或解封指定用户，返回受影响的会话数。
func (s *stateServerImpl) BanUser(ctx context.Context, req *BanUserRPCReq) (*RevokeCountRPCResp, error) {
	n, err := s.st.BanUser(ctx, req.AppID, req.UserID, req.Banned, req.Reason)
	if err != nil {
		return nil, err
	}
	return &RevokeCountRPCResp{RevokedCount: n}, nil
}

// OnFrame 解析来源网关控制句柄并将协议帧交由 state.Service 分发处理。
func (s *stateServerImpl) OnFrame(ctx context.Context, req *OnFrameReq) (*OnFrameResp, error) {
	gwCtrl, ok := s.ensureGatewayRegistered(req.GatewayID, req.GatewayRPCAddr)
	if !ok {
		return nil, fmt.Errorf("rpcx: unknown gateway %s (rpc_addr=%s)", req.GatewayID, req.GatewayRPCAddr)
	}
	s.st.HandleFrame(ctx, gwCtrl, req.ConnID, protocol.Frame{
		Cmd:     req.Cmd,
		Payload: req.Payload,
	})
	return &OnFrameResp{}, nil
}

// OnDisconnect 根据是否携带完整会话信息，分流调用 state.Service 的断连清理逻辑。
func (s *stateServerImpl) OnDisconnect(ctx context.Context, req *OnDisconnectReq) (*OnDisconnectResp, error) {
	if req.Session.UserID > 0 {
		// 补齐权威网关 ID 与连接 ID，防止调用方未填充
		req.Session.GatewayID = req.GatewayID
		req.Session.ConnID = req.ConnID
		s.st.HandleDisconnectSession(ctx, req.Session)
	} else {
		s.st.HandleDisconnect(ctx, req.GatewayID, req.ConnID)
	}
	return &OnDisconnectResp{}, nil
}

// RegisterStateServer 注册 State 控制面 gRPC 服务，并自动为无状态 State 实例注入 GatewayPool 动态拨号解析器。
func RegisterStateServer(srv *grpc.Server, st *state.Service, gwPool *GatewayPool) {
	impl := &stateServerImpl{st: st, gwPool: gwPool}
	if gwPool != nil {
		// 注入动态解析器，使 State 在踢旧连接时可按需拨号未预热的远程 Gateway
		st.SetGatewayResolver(func(gwID, rpcAddr string) (domain.GatewayControl, bool) {
			return impl.ensureGatewayRegistered(gwID, rpcAddr)
		})
	}
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: stateServiceName,
		HandlerType: (*stateServer)(nil),
		Methods: []grpc.MethodDesc{
			unaryMethod(stateServiceName, "OpenGuildGateway", stateServer.OpenGuildGateway),
			unaryMethod(stateServiceName, "UpdateGuildRoute", stateServer.UpdateGuildRoute),

			unaryMethod(stateServiceName, "VerifySession", stateServer.VerifySession),
			unaryMethod(stateServiceName, "ReconnectSession", stateServer.ReconnectSession),
			unaryMethod(stateServiceName, "RenewSessions", stateServer.RenewSessions),
			unaryMethod(stateServiceName, "KickUser", stateServer.KickUser),
			unaryMethod(stateServiceName, "BanUser", stateServer.BanUser),
			unaryMethod(stateServiceName, "OnFrame", stateServer.OnFrame),
			unaryMethod(stateServiceName, "OnDisconnect", stateServer.OnDisconnect),
			unaryMethod(stateServiceName, "DisconnectSessions", stateServer.DisconnectSessions),
		},
	}, impl)
}

// ============================================================
// 2. StateCallbackClient & 多实例高可用 FailoverStateClient
// ============================================================

// StateCallbackClient 封装面向单个 State 实例的 gRPC 客户端，供 Gateway 与运维端调用。
type StateCallbackClient struct {
	cc             *grpc.ClientConn // 底层 gRPC 客户端连接
	gatewayRPCAddr string           // 本机 Gateway 暴露给 State 回调的 gRPC 地址
}

// NewStateCallbackClient 建立到单个 State 控制面实例的 gRPC 客户端连接。
func NewStateCallbackClient(stateGRPCAddr, gatewayRPCAddr string, transports ...Transport) (*StateCallbackClient, error) {
	cc, err := firstTransport(transports).dial(stateGRPCAddr, "state")
	if err != nil {
		return nil, err
	}
	return &StateCallbackClient{cc: cc, gatewayRPCAddr: gatewayRPCAddr}, nil
}

// Close 关闭底层 gRPC 客户端连接。
func (c *StateCallbackClient) Close() error { return c.cc.Close() }

// resolveGWAddr 提取当前调用关联的网关 ID 与回调 RPC 地址（未显式配置时从网关节点快照兜底读取）。
func (c *StateCallbackClient) resolveGWAddr(gw *gateway.Gateway) (string, string) {
	gwID := ""
	rpcAddr := c.gatewayRPCAddr
	if gw != nil {
		gwID = gw.GatewayID()
		if rpcAddr == "" {
			rpcAddr = gw.SnapshotNode().RPCAddr
		}
	}
	return gwID, rpcAddr
}

// VerifySession 通过 gRPC 向 State 发起首次建连鉴权请求。
func (c *StateCallbackClient) VerifySession(ctx context.Context, gw *gateway.Gateway, connID uint64, req domain.VerifyReq) (domain.VerifyAck, domain.Session, error) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	gwID, rpcAddr := c.resolveGWAddr(gw)
	resp := new(AuthSessionRPCResp)
	if err := c.cc.Invoke(callCtx, "/"+stateServiceName+"/VerifySession", &VerifySessionRPCReq{
		GatewayID:      gwID,
		GatewayRPCAddr: rpcAddr,
		ConnID:         connID,
		Req:            req,
	}, resp); err != nil {
		return domain.VerifyAck{}, domain.Session{}, err
	}
	return resp.Ack, resp.Session, nil
}

// ReconnectSession 通过 gRPC 向 State 发起断线快速重连请求。
func (c *StateCallbackClient) ReconnectSession(ctx context.Context, gw *gateway.Gateway, connID uint64, req domain.ReconnectReq) (domain.VerifyAck, domain.Session, error) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	gwID, rpcAddr := c.resolveGWAddr(gw)
	resp := new(AuthSessionRPCResp)
	if err := c.cc.Invoke(callCtx, "/"+stateServiceName+"/ReconnectSession", &ReconnectSessionRPCReq{
		GatewayID:      gwID,
		GatewayRPCAddr: rpcAddr,
		ConnID:         connID,
		Req:            req,
	}, resp); err != nil {
		return domain.VerifyAck{}, domain.Session{}, err
	}
	return resp.Ack, resp.Session, nil
}

// RenewSessions 通过 gRPC 向 State 批量续期活跃会话租约。
func (c *StateCallbackClient) RenewSessions(ctx context.Context, gw *gateway.Gateway, items []domain.SessionLeaseItem) (domain.RenewSessionsResult, error) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	gwID, rpcAddr := c.resolveGWAddr(gw)
	resp := new(domain.RenewSessionsResult)
	if err := c.cc.Invoke(callCtx, "/"+stateServiceName+"/RenewSessions", &RenewSessionsRPCReq{
		GatewayID:      gwID,
		GatewayRPCAddr: rpcAddr,
		Items:          items,
	}, resp); err != nil {
		return domain.RenewSessionsResult{}, err
	}
	return *resp, nil
}

// KickUser 通过 gRPC 请求 State 强制踢出指定用户或设备的在线会话。
func (c *StateCallbackClient) KickUser(ctx context.Context, appID string, userID uint64, deviceID, reason string) (int, error) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(RevokeCountRPCResp)
	if err := c.cc.Invoke(callCtx, "/"+stateServiceName+"/KickUser", &KickUserRPCReq{
		AppID:    appID,
		UserID:   userID,
		DeviceID: deviceID,
		Reason:   reason,
	}, resp); err != nil {
		return 0, err
	}
	return resp.RevokedCount, nil
}

// BanUser 通过 gRPC 请求 State 封禁或解封指定用户。
func (c *StateCallbackClient) BanUser(ctx context.Context, appID string, userID uint64, banned bool, reason string) (int, error) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(RevokeCountRPCResp)
	if err := c.cc.Invoke(callCtx, "/"+stateServiceName+"/BanUser", &BanUserRPCReq{
		AppID:  appID,
		UserID: userID,
		Banned: banned,
		Reason: reason,
	}, resp); err != nil {
		return 0, err
	}
	return resp.RevokedCount, nil
}

// OnDisconnect 上报仅含连接 ID 的断连事件（内部委托给 OnDisconnectSession）。
func (c *StateCallbackClient) OnDisconnect(ctx context.Context, gw *gateway.Gateway, connID uint64) {
	c.OnDisconnectSession(ctx, gw, domain.Session{ConnID: connID})
}

// OnDisconnectSession 通过 gRPC 向 State 上报已绑定会话的连接断开事件。
func (c *StateCallbackClient) OnDisconnectSession(ctx context.Context, gw *gateway.Gateway, sess domain.Session) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	gwID, _ := c.resolveGWAddr(gw)
	resp := new(OnDisconnectResp)
	_ = c.cc.Invoke(callCtx, "/"+stateServiceName+"/OnDisconnect", &OnDisconnectReq{
		GatewayID: gwID,
		ConnID:    sess.ConnID,
		Session:   sess,
	}, resp)
}

// namedStateNode 表示故障切换池中的单个具名 State 控制面节点。
type namedStateNode struct {
	svcID string               // 服务实例唯一 ID（静态配置名或 etcd 租约键）
	addr  string               // State 实例 gRPC 地址
	cli   *StateCallbackClient // 对应的 gRPC 客户端实例
}

// FailoverStateClient 管理多个无状态 State 控制面实例（支持 etcd 动态上下线与传输错误自动故障切换）：
// 配合 Redis BindOrReuseSession 幂等重绑与 pending_kick 补偿机制，实例宕机切换期间零状态丢失、零漏踢旧连接。
type FailoverStateClient struct {
	transport      Transport         // 拨号远程 State 使用的 mTLS 传输配置
	gatewayRPCAddr string            // 本机 Gateway 暴露给 State 回调的 gRPC 地址
	rr             atomic.Uint64     // 轮询负载均衡原子计数器
	mu             sync.RWMutex      // 保护 nodes 切片的读写锁
	nodes          []*namedStateNode // 当前可用的 State 节点列表
}

// NewFailoverStateClient 解析静态逗号分隔地址列表（支持 "id=addr" 或纯 "addr"）并初始化高可用 State 客户端。
func NewFailoverStateClient(gatewayRPCAddr string, staticAddrsCSV string, transports ...Transport) (*FailoverStateClient, error) {
	f := &FailoverStateClient{transport: firstTransport(transports), gatewayRPCAddr: gatewayRPCAddr}
	for i, part := range strings.Split(staticAddrsCSV, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		svcID := fmt.Sprintf("state-static-%d", i+1)
		addr := part
		if kv := strings.SplitN(part, "=", 2); len(kv) == 2 {
			svcID = strings.TrimSpace(kv[0])
			addr = strings.TrimSpace(kv[1])
		}
		if err := f.Upsert(svcID, addr); err != nil {
			return nil, err
		}
	}
	return f, nil
}

// Upsert 新增或替换指定 svcID 对应的 State 节点连接（先在锁外建连再持写锁替换）。
func (f *FailoverStateClient) Upsert(svcID, addr string) error {
	if svcID == "" || addr == "" {
		return nil
	}
	cli, err := NewStateCallbackClient(addr, f.gatewayRPCAddr, f.transport)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, n := range f.nodes {
		if n.svcID == svcID {
			_ = n.cli.Close()
			f.nodes[i] = &namedStateNode{svcID: svcID, addr: addr, cli: cli}
			return nil
		}
	}
	f.nodes = append(f.nodes, &namedStateNode{svcID: svcID, addr: addr, cli: cli})
	return nil
}

// Remove 从节点列表中摘除指定 svcID 并关闭其 gRPC 客户端连接。
func (f *FailoverStateClient) Remove(svcID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, n := range f.nodes {
		if n.svcID == svcID {
			_ = n.cli.Close()
			f.nodes = append(f.nodes[:i], f.nodes[i+1:]...)
			return
		}
	}
}

// Close 关闭并清空全部 State 节点的客户端连接。
func (f *FailoverStateClient) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, n := range f.nodes {
		_ = n.cli.Close()
	}
	f.nodes = nil
	return nil
}

// snapshotClients 按原子轮询起始下标返回当前所有 State 客户端的有序候选快照，供本次调用依次故障切换。
func (f *FailoverStateClient) snapshotClients() []*StateCallbackClient {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if len(f.nodes) == 0 {
		return nil
	}
	n := len(f.nodes)
	// 通过原子自增轮询决定首选节点，均摊各 State 实例负载
	start := int(f.rr.Add(1)-1) % n
	out := make([]*StateCallbackClient, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, f.nodes[(start+i)%n].cli)
	}
	return out
}

// VerifySession 轮询选择 State 实例发起首次鉴权，遇到 RPC 传输失败时自动切换到备用实例重试。
func (f *FailoverStateClient) VerifySession(ctx context.Context, gw *gateway.Gateway, connID uint64, req domain.VerifyReq) (domain.VerifyAck, domain.Session, error) {
	cands := f.snapshotClients()
	if len(cands) == 0 {
		return domain.VerifyAck{}, domain.Session{}, errors.New("no state instance available")
	}
	var lastErr error
	for _, cli := range cands {
		ack, sess, err := cli.VerifySession(ctx, gw, connID, req)
		if err == nil {
			return ack, sess, nil
		}
		lastErr = err
	}
	return domain.VerifyAck{}, domain.Session{}, lastErr
}

// ReconnectSession 轮询选择 State 实例发起快速重连，遇到 RPC 传输失败时自动故障切换。
func (f *FailoverStateClient) ReconnectSession(ctx context.Context, gw *gateway.Gateway, connID uint64, req domain.ReconnectReq) (domain.VerifyAck, domain.Session, error) {
	cands := f.snapshotClients()
	if len(cands) == 0 {
		return domain.VerifyAck{}, domain.Session{}, errors.New("no state instance available")
	}
	var lastErr error
	for _, cli := range cands {
		ack, sess, err := cli.ReconnectSession(ctx, gw, connID, req)
		if err == nil {
			return ack, sess, nil
		}
		lastErr = err
	}
	return domain.VerifyAck{}, domain.Session{}, lastErr
}

// RenewSessions 轮询选择 State 实例批量续期会话租约，失败时自动切换到下一个可用实例。
func (f *FailoverStateClient) RenewSessions(ctx context.Context, gw *gateway.Gateway, items []domain.SessionLeaseItem) (domain.RenewSessionsResult, error) {
	cands := f.snapshotClients()
	if len(cands) == 0 {
		return domain.RenewSessionsResult{}, errors.New("no state instance available")
	}
	var lastErr error
	for _, cli := range cands {
		res, err := cli.RenewSessions(ctx, gw, items)
		if err == nil {
			return res, nil
		}
		lastErr = err
	}
	return domain.RenewSessionsResult{}, lastErr
}

// OnDisconnect 上报仅含连接 ID 的断连事件（内部委托给 OnDisconnectSession）。
func (f *FailoverStateClient) OnDisconnect(ctx context.Context, gw *gateway.Gateway, connID uint64) {
	f.OnDisconnectSession(ctx, gw, domain.Session{ConnID: connID})
}

// OnDisconnectSession 依次向候选 State 实例上报断连事件，直到任一实例成功受理为止。
func (f *FailoverStateClient) OnDisconnectSession(ctx context.Context, gw *gateway.Gateway, sess domain.Session) {
	cands := f.snapshotClients()
	for _, cli := range cands {
		callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		gwID, _ := cli.resolveGWAddr(gw)
		err := cli.cc.Invoke(callCtx, "/"+stateServiceName+"/OnDisconnect", &OnDisconnectReq{
			GatewayID: gwID,
			ConnID:    sess.ConnID,
			Session:   sess,
		}, new(OnDisconnectResp))
		cancel()
		if err == nil {
			return
		}
	}
}
