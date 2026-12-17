// rpcx 包的 gateway_rpc.go 实现 Gateway 接入层的 gRPC 双向桥接：
// 服务端把 State/Worker 下发的绑定、踢连接、直推、路由块广播请求转交本地 gateway.Gateway；
// 客户端以 GatewayClient/GatewayPool 实现 domain.GatewayControl 与 domain.GatewayPusher，
// 供 State 与 Conv Dispatcher 跨进程反向推送和踢人。
package rpcx

import (
	"context"
	"strings"
	"sync"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/pkg/protocol"
	"github.com/shipim/shipim/pkg/roomwire"
	"google.golang.org/grpc"
)

const gatewayServiceName = "shipim.GatewayService" // Gateway gRPC 服务全限定名

// ============================================================
// GatewayService gRPC 请求 / 响应载荷
// ============================================================

// BindUserReq 表示将网关连接与用户 ID 绑定的请求。
type BindUserReq struct {
	ConnID uint64 `json:"conn_id"` // 目标网关连接 ID
	UserID uint64 `json:"user_id"` // 绑定的用户 ID
}

// BindUserResp 表示绑定用户到连接的响应。
type BindUserResp struct {
	OK bool `json:"ok"` // 是否绑定成功（连接已关闭时返回 false）
}

// KickConnReq 表示强制断开指定连接的请求。
type KickConnReq struct {
	ConnID uint64 `json:"conn_id"` // 待踢断的连接 ID
}

// KickConnResp 表示强制断开连接的空响应。
type KickConnResp struct{}

// KickConnNoticeReq 表示先下发踢下线通知再关闭指定连接的请求。
type KickConnNoticeReq struct {
	ConnID      uint64            `json:"conn_id"`      // 待踢断的连接 ID
	ExpectedGen uint64            `json:"expected_gen"` // 期望的会话代数，用于防止误踢重连后的新会话
	Notice      domain.KickNotice `json:"notice"`       // 下发给客户端的踢下线原因与提示载荷
}

// KickConnNoticeResp 表示带通知踢断连接的响应。
type KickConnNoticeResp struct {
	Kicked bool `json:"kicked"` // 是否命中目标连接并成功执行踢断
}

// PushDirectReq 表示按连接 ID 列表直推预编码帧的请求。
type PushDirectReq struct {
	ConnIDs  []uint64 `json:"conn_ids"`  // 目标连接 ID 列表
	FrameRaw []byte   `json:"frame_raw"` // 已预编码的完整 LTV 二进制帧字节
}

// PushStatsResp 表示网关推送统计结果响应。
type PushStatsResp struct {
	Attempted int  `json:"attempted"`         // 尝试投递的连接数
	Dropped   int  `json:"dropped"`           // 因连接不在或发送队列满而被丢弃的数量
	Missing   bool `json:"missing,omitempty"` // PushByBlock 场景下本地缓存未命中该路由块时为 true
}

// InstallBlockReq 表示向网关安装内容寻址路由块的请求。
type InstallBlockReq struct {
	Block roomwire.Block `json:"block"` // 待安装的只读路由块（含 SHA-256 指纹与目标列表）
}

// InstallBlockResp 表示安装路由块的响应。
type InstallBlockResp struct {
	Err string `json:"err,omitempty"` // 业务校验失败时的错误信息（空串表示成功）
}

// PushByBlockReq 表示按 32B 路由块指纹在网关本机扇出推送的请求。
type PushByBlockReq struct {
	Key      roomwire.Key `json:"key"`       // 路由块 32 字节 SHA-256 内容指纹
	ConvID   string       `json:"conv_id"`   // 所属会话 ID
	Seq      int64        `json:"seq"`       // 本次推送消息的会话序号（用于过滤 target.MinSeq）
	FrameRaw []byte       `json:"frame_raw"` // 已预编码的完整 LTV 二进制帧字节
}

// BroadcastLocalRoomReq 表示向指定直播间本机所有成员广播帧的请求。
type BroadcastLocalRoomReq struct {
	RoomID   string `json:"room_id"`   // 目标直播间 ID
	FrameRaw []byte `json:"frame_raw"` // 已预编码的完整 LTV 二进制帧字节
}

// ============================================================
// 1. Gateway gRPC 服务端（暴露给独立 State 与 IM Worker 进程调用）
// ============================================================

// gatewayServer 定义 Gateway 对内部服务暴露的 gRPC 方法契约。
type gatewayServer interface {
	PushGuild(context.Context, *domain.GuildBatch) (*GuildEmpty, error)

	// BindUser 将指定连接与用户 ID 绑定。
	BindUser(ctx context.Context, req *BindUserReq) (*BindUserResp, error)
	// KickConn 立即断开指定连接。
	KickConn(ctx context.Context, req *KickConnReq) (*KickConnResp, error)
	// KickConnWithNotice 校验代数后向指定连接发送踢下线通知并关闭连接。
	KickConnWithNotice(ctx context.Context, req *KickConnNoticeReq) (*KickConnNoticeResp, error)
	// PushDirect 向指定连接 ID 集合直推预编码帧。
	PushDirect(ctx context.Context, req *PushDirectReq) (*PushStatsResp, error)
	// InstallBlock 在网关本地 LRU 缓存中安装内容寻址路由块。
	InstallBlock(ctx context.Context, req *InstallBlockReq) (*InstallBlockResp, error)
	// PushByBlock 根据路由块指纹在网关本机执行大群扇出推送。
	PushByBlock(ctx context.Context, req *PushByBlockReq) (*PushStatsResp, error)
	// BroadcastLocalRoom 向本机登记在指定直播间的所有在线连接广播帧。
	BroadcastLocalRoom(ctx context.Context, req *BroadcastLocalRoomReq) (*PushStatsResp, error)
}

// gatewayServerImpl 将 gRPC 请求桥接到本地 gateway.Gateway 实例。
type gatewayServerImpl struct {
	gw *gateway.Gateway // 本地网关核心实例
}

// BindUser 将连接与用户 ID 的绑定请求转发给本地 Gateway。
func (s *gatewayServerImpl) BindUser(_ context.Context, req *BindUserReq) (*BindUserResp, error) {
	return &BindUserResp{OK: s.gw.BindUser(req.ConnID, req.UserID)}, nil
}

// KickConn 将无通知踢断连接请求转发给本地 Gateway。
func (s *gatewayServerImpl) KickConn(_ context.Context, req *KickConnReq) (*KickConnResp, error) {
	s.gw.KickConn(req.ConnID)
	return &KickConnResp{}, nil
}

// KickConnWithNotice 将带代数校验与通知的踢断请求转发给本地 Gateway。
func (s *gatewayServerImpl) KickConnWithNotice(ctx context.Context, req *KickConnNoticeReq) (*KickConnNoticeResp, error) {
	ok := s.gw.KickConnWithNotice(ctx, req.ConnID, req.ExpectedGen, req.Notice)
	return &KickConnNoticeResp{Kicked: ok}, nil
}

// PushDirect 将预编码字节包装为只读帧后交由本地 Gateway 直推目标连接。
func (s *gatewayServerImpl) PushDirect(ctx context.Context, req *PushDirectReq) (*PushStatsResp, error) {
	a, d := s.gw.PushDirect(ctx, req.ConnIDs, protocol.FromRaw(req.FrameRaw))
	return &PushStatsResp{Attempted: a, Dropped: d}, nil
}

// InstallBlock 在本地 Gateway 缓存中安装路由块，并将校验错误序列化到响应字段返回。
func (s *gatewayServerImpl) InstallBlock(ctx context.Context, req *InstallBlockReq) (*InstallBlockResp, error) {
	if err := s.gw.InstallBlock(ctx, req.Block); err != nil {
		return &InstallBlockResp{Err: err.Error()}, nil
	}
	return &InstallBlockResp{}, nil
}

// PushByBlock 按路由块指纹执行本机大群扇出推送，并返回投递统计与是否缓存未命中标记。
func (s *gatewayServerImpl) PushByBlock(ctx context.Context, req *PushByBlockReq) (*PushStatsResp, error) {
	a, d, missing := s.gw.PushByBlock(ctx, req.Key, req.ConvID, req.Seq, protocol.FromRaw(req.FrameRaw))
	return &PushStatsResp{Attempted: a, Dropped: d, Missing: missing}, nil
}

// BroadcastLocalRoom 将预编码帧广播给本地 Gateway 上归属指定直播间的全部在线连接。
func (s *gatewayServerImpl) BroadcastLocalRoom(ctx context.Context, req *BroadcastLocalRoomReq) (*PushStatsResp, error) {
	a, d := s.gw.BroadcastLocalRoom(ctx, req.RoomID, protocol.FromRaw(req.FrameRaw))
	return &PushStatsResp{Attempted: a, Dropped: d}, nil
}

// RegisterGatewayServer 将本地 Gateway 实例注册为真实 gRPC 服务。
func RegisterGatewayServer(srv *grpc.Server, gw *gateway.Gateway) {
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: gatewayServiceName,
		HandlerType: (*gatewayServer)(nil),
		Methods: []grpc.MethodDesc{
			unaryMethod(gatewayServiceName, "PushGuild", gatewayServer.PushGuild),

			unaryMethod(gatewayServiceName, "BindUser", gatewayServer.BindUser),
			unaryMethod(gatewayServiceName, "KickConn", gatewayServer.KickConn),
			unaryMethod(gatewayServiceName, "KickConnWithNotice", gatewayServer.KickConnWithNotice),
			unaryMethod(gatewayServiceName, "PushDirect", gatewayServer.PushDirect),
			unaryMethod(gatewayServiceName, "InstallBlock", gatewayServer.InstallBlock),
			unaryMethod(gatewayServiceName, "PushByBlock", gatewayServer.PushByBlock),
			unaryMethod(gatewayServiceName, "BroadcastLocalRoom", gatewayServer.BroadcastLocalRoom),
		},
	}, &gatewayServerImpl{gw: gw})
}

// ============================================================
// 2. Gateway gRPC 客户端（实现 domain.GatewayControl & domain.GatewayPusher）
// ============================================================

// GatewayClient 封装面向单台远程 Gateway 的 gRPC 客户端连接，实现控制面与推送面接口。
type GatewayClient struct {
	gwID string           // 远程网关节点 ID
	addr string           // 远程网关 gRPC 地址
	cc   *grpc.ClientConn // 底层复用的 HTTP/2 gRPC 客户端连接
}

// NewGatewayClient 建立到指定远程 Gateway 的 gRPC 客户端连接。
func NewGatewayClient(gwID, rpcAddr string, transports ...Transport) (*GatewayClient, error) {
	cc, err := firstTransport(transports).dial(rpcAddr, "gateway")
	if err != nil {
		return nil, err
	}
	return &GatewayClient{gwID: gwID, addr: rpcAddr, cc: cc}, nil
}

// Close 关闭底层 gRPC 客户端连接。
func (c *GatewayClient) Close() error { return c.cc.Close() }

// GatewayID 返回该客户端对应的远程网关 ID。
func (c *GatewayClient) GatewayID() string { return c.gwID }

// RPCAddr 返回该客户端连接的远程网关 gRPC 地址。
func (c *GatewayClient) RPCAddr() string { return c.addr }

// BindUser 通过 gRPC 通知远程 Gateway 将指定连接绑定到用户 ID。
func (c *GatewayClient) BindUser(connID uint64, uid uint64) bool {
	ctx, cancel := context.WithTimeout(context.Background(), defaultRPCTimeout)
	defer cancel()
	resp := new(BindUserResp)
	if err := c.cc.Invoke(ctx, "/"+gatewayServiceName+"/BindUser", &BindUserReq{ConnID: connID, UserID: uid}, resp); err != nil {
		return false
	}
	return resp.OK
}

// KickConn 通过 gRPC 通知远程 Gateway 立即断开指定连接。
func (c *GatewayClient) KickConn(connID uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultRPCTimeout)
	defer cancel()
	resp := new(KickConnResp)
	_ = c.cc.Invoke(ctx, "/"+gatewayServiceName+"/KickConn", &KickConnReq{ConnID: connID}, resp)
}

// KickConnWithNotice 通过 gRPC 通知远程 Gateway 在代数匹配时发送踢下线通知并断开连接。
func (c *GatewayClient) KickConnWithNotice(ctx context.Context, connID uint64, expectedGen uint64, notice domain.KickNotice) bool {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(KickConnNoticeResp)
	if err := c.cc.Invoke(callCtx, "/"+gatewayServiceName+"/KickConnWithNotice", &KickConnNoticeReq{
		ConnID:      connID,
		ExpectedGen: expectedGen,
		Notice:      notice,
	}, resp); err != nil {
		return false
	}
	return resp.Kicked
}

// PushDirect 通过 gRPC 向远程 Gateway 的指定连接集合直推预编码帧；RPC 失败时计为全部丢弃。
func (c *GatewayClient) PushDirect(ctx context.Context, connIDs []uint64, frame protocol.ImmutableFrame) (int, int) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(PushStatsResp)
	if err := c.cc.Invoke(callCtx, "/"+gatewayServiceName+"/PushDirect", &PushDirectReq{
		ConnIDs:  connIDs,
		FrameRaw: frame.Bytes(),
	}, resp); err != nil {
		return 0, len(connIDs)
	}
	return resp.Attempted, resp.Dropped
}

// InstallBlock 通过 gRPC 向远程 Gateway 安装内容寻址路由块，并将服务端返回的业务错误还原为 error。
func (c *GatewayClient) InstallBlock(ctx context.Context, block roomwire.Block) error {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(InstallBlockResp)
	if err := c.cc.Invoke(callCtx, "/"+gatewayServiceName+"/InstallBlock", &InstallBlockReq{Block: block}, resp); err != nil {
		return err
	}
	if resp.Err != "" {
		return &rpcStringErr{msg: resp.Err}
	}
	return nil
}

// PushByBlock 通过 gRPC 触发远程 Gateway 按路由块指纹扇出推送，返回尝试数、丢弃数及是否缺块。
func (c *GatewayClient) PushByBlock(ctx context.Context, key roomwire.Key, convID string, seq int64, frame protocol.ImmutableFrame) (int, int, bool) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(PushStatsResp)
	if err := c.cc.Invoke(callCtx, "/"+gatewayServiceName+"/PushByBlock", &PushByBlockReq{
		Key:      key,
		ConvID:   convID,
		Seq:      seq,
		FrameRaw: frame.Bytes(),
	}, resp); err != nil {
		return 0, 0, false
	}
	return resp.Attempted, resp.Dropped, resp.Missing
}

// BroadcastLocalRoom 通过 gRPC 触发远程 Gateway 向指定直播间本机在线连接广播预编码帧。
func (c *GatewayClient) BroadcastLocalRoom(ctx context.Context, roomID string, frame protocol.ImmutableFrame) (int, int) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(PushStatsResp)
	if err := c.cc.Invoke(callCtx, "/"+gatewayServiceName+"/BroadcastLocalRoom", &BroadcastLocalRoomReq{
		RoomID:   roomID,
		FrameRaw: frame.Bytes(),
	}, resp); err != nil {
		return 0, 0
	}
	return resp.Attempted, resp.Dropped
}

// rpcStringErr 将服务端通过响应字段回传的错误文本包装为标准 error。
type rpcStringErr struct {
	msg string // 错误描述信息
}

// Error 返回服务端透传的错误文本。
func (e *rpcStringErr) Error() string { return e.msg }

// ============================================================
// 3. GatewayPool：管理多台远程 Gateway 的 gRPC 连接池（实现 conv.GatewayLookup）
// ============================================================

// GatewayPool 维护到集群内所有活跃远程 Gateway 的并发安全 gRPC 客户端连接池。
type GatewayPool struct {
	transport Transport                 // 拨号远程 Gateway 使用的 mTLS 传输配置
	mu        sync.RWMutex              // 保护 clients 映射表的读写锁
	clients   map[string]*GatewayClient // gatewayID -> GatewayClient 连接映射
}

// NewGatewayPool 创建空的远程 Gateway 连接池。
func NewGatewayPool(transports ...Transport) *GatewayPool {
	return &GatewayPool{transport: firstTransport(transports), clients: make(map[string]*GatewayClient)}
}

// Upsert 新增或更新指定 Gateway 的 gRPC 客户端连接；若地址未变化则直接复用现有连接。
func (p *GatewayPool) Upsert(gwID, rpcAddr string) (*GatewayClient, error) {
	if gwID == "" || rpcAddr == "" {
		return nil, nil
	}
	// 快路径：读锁检查是否已存在且地址未变更，避免无锁拨号浪费连接
	p.mu.RLock()
	if cur, ok := p.clients[gwID]; ok && cur.addr == rpcAddr {
		p.mu.RUnlock()
		return cur, nil
	}
	p.mu.RUnlock()

	// 在锁外建立新 gRPC 连接，避免拨号耗时阻塞其他读写协程
	cli, err := NewGatewayClient(gwID, rpcAddr, p.transport)
	if err != nil {
		return nil, err
	}
	// 写锁替换旧连接并关闭失效客户端
	p.mu.Lock()
	if old, ok := p.clients[gwID]; ok {
		_ = old.Close()
	}
	p.clients[gwID] = cli
	p.mu.Unlock()
	return cli, nil
}

// UpsertMany 解析形如 "gw1=127.0.0.1:9001,gw2=127.0.0.1:9002" 的静态配置并批量登记网关连接。
func (p *GatewayPool) UpsertMany(spec string) error {
	for _, item := range strings.Split(spec, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		kv := strings.SplitN(item, "=", 2)
		if len(kv) != 2 {
			continue
		}
		if _, err := p.Upsert(strings.TrimSpace(kv[0]), strings.TrimSpace(kv[1])); err != nil {
			return err
		}
	}
	return nil
}

// Remove 从连接池摘除指定 Gateway 并关闭其底层 gRPC 连接。
func (p *GatewayPool) Remove(gwID string) {
	p.mu.Lock()
	if old, ok := p.clients[gwID]; ok {
		_ = old.Close()
		delete(p.clients, gwID)
	}
	p.mu.Unlock()
}

// GetGateway 按网关 ID 查找对应的消息推送接口实现。
func (p *GatewayPool) GetGateway(gwID string) (domain.GatewayPusher, bool) {
	p.mu.RLock()
	cli, ok := p.clients[gwID]
	p.mu.RUnlock()
	return cli, ok
}

// GetGatewayControl 按网关 ID 查找对应的连接控制接口实现。
func (p *GatewayPool) GetGatewayControl(gwID string) (domain.GatewayControl, bool) {
	p.mu.RLock()
	cli, ok := p.clients[gwID]
	p.mu.RUnlock()
	return cli, ok
}

// AllGateways 返回当前连接池中所有远程 Gateway 的推送接口快照切片。
func (p *GatewayPool) AllGateways() []domain.GatewayPusher {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]domain.GatewayPusher, 0, len(p.clients))
	for _, cli := range p.clients {
		out = append(out, cli)
	}
	return out
}

// Close 关闭并清空连接池中的全部远程 Gateway 客户端连接。
func (p *GatewayPool) Close() {
	p.mu.Lock()
	for id, cli := range p.clients {
		_ = cli.Close()
		delete(p.clients, id)
	}
	p.mu.Unlock()
}
