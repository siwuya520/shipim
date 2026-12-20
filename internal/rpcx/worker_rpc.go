// rpcx 包的 worker_rpc.go 实现 IM Worker 消息核心的 gRPC 桥接层：
// 服务端把 Gateway 经 gRPC 转发的上行、同步、已读与撤回请求交给本地 msgcore.Service；
// 客户端把 domain.BizRouter 调用编码成跨进程 gRPC，并提供多实例分流与带幂等键保护的故障切换。
package rpcx

import (
	"context"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shipim/shipim/internal/conv"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/msgcore"
	"google.golang.org/grpc"
)

const workerServiceName = "shipim.WorkerService" // Worker 消息核心 gRPC 服务全限定名

const (
	uplinkAttemptTimeout = 800 * time.Millisecond
	maxUplinkAttempts    = 2
)

// UplinkRPCReq 承载网关透传的客户端上行消息请求（会话快照 + 原始上行载荷）。
type UplinkRPCReq struct {
	Session domain.Session   `json:"session"` // 已鉴权会话快照，随请求跨进程传递
	Req     domain.UplinkMsg `json:"req"`     // 客户端上行消息载荷
}

// SyncRPCReq 承载单会话消息增量同步请求。
type SyncRPCReq struct {
	Session domain.Session `json:"session"` // 已鉴权会话快照
	Req     domain.SyncReq `json:"req"`     // 增量同步的游标与分页参数
}

// SyncConvsRPCReq 承载用户会话列表分页同步请求。
type SyncConvsRPCReq struct {
	Session domain.Session      `json:"session"` // 已鉴权会话快照
	Req     domain.SyncConvsReq `json:"req"`     // 会话列表分页游标与上限
}

// ReadReportRPCReq 承载客户端已读回执上报请求。
type ReadReportRPCReq struct {
	Session domain.Session       `json:"session"` // 已鉴权会话快照
	Req     domain.ReadReportReq `json:"req"`     // 已读水位与所属会话
}

// RecallRPCReq 承载客户端消息撤回请求。
type RecallRPCReq struct {
	Session domain.Session   `json:"session"` // 已鉴权会话快照
	Req     domain.RecallReq `json:"req"`     // 待撤回消息的 Seq 与服务端 ID
}

// BizGroupPushRPCReq 承载业务方（game 角色）向指定用户群直推内容的请求。
type BizGroupPushRPCReq struct {
	AppID       string   `json:"app_id"`       // 目标租户应用 ID
	UserIDs     []uint64 `json:"user_ids"`     // 目标用户 ID 列表
	ContentType int32    `json:"content_type"` // 推送内容类型
	Payload     []byte   `json:"payload"`      // 预编码的业务负载字节
}

// BizGroupPushRPCResp 返回业务群推实际命中的用户数。
type BizGroupPushRPCResp struct {
	Targeted int `json:"targeted"` // 实际命中并投递的目标用户数
}

// workerServer 定义 Worker 消息核心对内部暴露的 gRPC 方法契约，供 unaryMethod 做类型约束。
type workerServer interface {
	GuildChanges(context.Context, *GuildChangesRequest) (*domain.GuildChanges, error)
	SubmitGuild(context.Context, *domain.GuildCommand) (*GuildReceipt, error)
	GuildEvent(context.Context, *GuildEventRequest) (*GuildReceipt, error)
	GuildCatalog(context.Context, *GuildEmpty) (*GuildCatalogReply, error)
	GuildRoster(context.Context, *GuildRosterRequest) (*domain.GuildRoster, error)

	// HandleUplink 处理客户端上行发消息请求。
	HandleUplink(ctx context.Context, req *UplinkRPCReq) (*domain.UplinkAck, error)
	// HandleSync 处理单会话消息增量同步请求。
	HandleSync(ctx context.Context, req *SyncRPCReq) (*domain.SyncAck, error)
	// HandleSyncConvs 处理用户会话列表分页同步请求。
	HandleSyncConvs(ctx context.Context, req *SyncConvsRPCReq) (*domain.SyncConvsAck, error)
	// HandleReadReport 处理已读回执上报请求。
	HandleReadReport(ctx context.Context, req *ReadReportRPCReq) (*domain.ReadReportAck, error)
	// HandleRecall 处理消息撤回请求。
	HandleRecall(ctx context.Context, req *RecallRPCReq) (*domain.RecallAck, error)
	// BizGroupPush 处理业务方群直推请求。
	BizGroupPush(ctx context.Context, req *BizGroupPushRPCReq) (*BizGroupPushRPCResp, error)
}

// workerServerImpl 把 gRPC 请求桥接到本地消息核心服务与会话分发器。
type workerServerImpl struct {
	msgSvc *msgcore.Service // 消息核心服务，承接上行/同步/已读/撤回
	disp   *conv.Dispatcher // 会话分发器，承接业务群推；未装配时可为 nil
}

// HandleUplink 由 Gateway 经 gRPC 调用，清除内部标记后转调 msgcore.Service 受理上行消息。
func (s *workerServerImpl) HandleUplink(ctx context.Context, req *UplinkRPCReq) (*domain.UplinkAck, error) {
	req.Session.Internal = false // 网关转发的都是外部客户端请求，强制清除内部标记以走完整校验
	ack := s.msgSvc.HandleUplink(ctx, req.Session, req.Req)
	return &ack, nil
}

// HandleSync 由 Gateway 经 gRPC 调用，转调 msgcore.Service 完成单会话消息增量同步。
func (s *workerServerImpl) HandleSync(ctx context.Context, req *SyncRPCReq) (*domain.SyncAck, error) {
	req.Session.Internal = false // 网关转发的都是外部客户端请求，强制清除内部标记以走完整校验
	ack := s.msgSvc.HandleSync(ctx, req.Session, req.Req)
	return &ack, nil
}

// HandleSyncConvs 由 Gateway 经 gRPC 调用，转调 msgcore.Service 完成会话列表分页同步。
func (s *workerServerImpl) HandleSyncConvs(ctx context.Context, req *SyncConvsRPCReq) (*domain.SyncConvsAck, error) {
	req.Session.Internal = false // 网关转发的都是外部客户端请求，强制清除内部标记以走完整校验
	ack := s.msgSvc.HandleSyncConvs(ctx, req.Session, req.Req)
	return &ack, nil
}

// HandleReadReport 由 Gateway 经 gRPC 调用，转调 msgcore.Service 上报并计算已读水位。
func (s *workerServerImpl) HandleReadReport(ctx context.Context, req *ReadReportRPCReq) (*domain.ReadReportAck, error) {
	req.Session.Internal = false // 网关转发的都是外部客户端请求，强制清除内部标记以走完整校验
	ack := s.msgSvc.HandleReadReport(ctx, req.Session, req.Req)
	return &ack, nil
}

// HandleRecall 由 Gateway 经 gRPC 调用，转调 msgcore.Service 撤回指定消息。
func (s *workerServerImpl) HandleRecall(ctx context.Context, req *RecallRPCReq) (*domain.RecallAck, error) {
	req.Session.Internal = false // 网关转发的都是外部客户端请求，强制清除内部标记以走完整校验
	ack := s.msgSvc.HandleRecall(ctx, req.Session, req.Req)
	return &ack, nil
}

// BizGroupPush 由业务方（game 角色进程）经 gRPC 调用，转调 conv.Dispatcher 向目标用户群直推；
// 分发器未装配时直接返回零命中，避免影响调用方主流程。
func (s *workerServerImpl) BizGroupPush(ctx context.Context, req *BizGroupPushRPCReq) (*BizGroupPushRPCResp, error) {
	if s.disp == nil { // 未启用大群分发能力的部署无需处理业务群推
		return &BizGroupPushRPCResp{}, nil
	}
	n := s.disp.BizGroupPush(ctx, req.AppID, req.UserIDs, req.ContentType, req.Payload)
	return &BizGroupPushRPCResp{Targeted: n}, nil
}

// RegisterWorkerServer 由 Worker 进程入口调用，把 msgcore.Service 与 conv.Dispatcher 注册为
// 真实 gRPC 服务，使 Gateway/State 能反向调用上行、同步、已读、撤回与业务群推方法。
func RegisterWorkerServer(srv *grpc.Server, msgSvc *msgcore.Service, disp *conv.Dispatcher) {
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: workerServiceName,
		HandlerType: (*workerServer)(nil),
		Methods: []grpc.MethodDesc{
			unaryMethod(workerServiceName, "GuildChanges", workerServer.GuildChanges),
			unaryMethod(workerServiceName, "SubmitGuild", workerServer.SubmitGuild),
			unaryMethod(workerServiceName, "GuildEvent", workerServer.GuildEvent),
			unaryMethod(workerServiceName, "GuildCatalog", workerServer.GuildCatalog),
			unaryMethod(workerServiceName, "GuildRoster", workerServer.GuildRoster),

			unaryMethod(workerServiceName, "HandleUplink", workerServer.HandleUplink),
			unaryMethod(workerServiceName, "HandleSync", workerServer.HandleSync),
			unaryMethod(workerServiceName, "HandleSyncConvs", workerServer.HandleSyncConvs),
			unaryMethod(workerServiceName, "HandleReadReport", workerServer.HandleReadReport),
			unaryMethod(workerServiceName, "HandleRecall", workerServer.HandleRecall),
			unaryMethod(workerServiceName, "BizGroupPush", workerServer.BizGroupPush),
		},
	}, &workerServerImpl{msgSvc: msgSvc, disp: disp})
}

// ============================================================
// 2. WorkerClient & 支持 WorkerSvcID 亲和与幂等安全切换的 WorkerRouterClient
// ============================================================

// WorkerClient 面向单个 Worker 实例的 gRPC 客户端，实现 domain.BizRouter，
// 由 Gateway/State 注入装配，把业务路由调用转成对 Worker 服务端的远程调用。
type WorkerClient struct {
	cc *grpc.ClientConn // 到该 Worker 实例的复用 gRPC 连接
}

// NewWorkerClient 按目标 Worker 的 gRPC 地址建立单实例客户端连接。
func NewWorkerClient(workerGRPCAddr string, transports ...Transport) (*WorkerClient, error) {
	cc, err := firstTransport(transports).dial(workerGRPCAddr, "worker")
	if err != nil {
		return nil, err
	}
	return &WorkerClient{cc: cc}, nil
}

// Close 关闭该 Worker 客户端的底层 gRPC 连接（进程退出或实例摘除时调用）。
func (c *WorkerClient) Close() error { return c.cc.Close() }

// invokeUplink 发起带默认超时的 HandleUplink 远程调用，保留传输错误交由上层转换为回执。
func (c *WorkerClient) invokeUplink(ctx context.Context, sess domain.Session, req domain.UplinkMsg) (domain.UplinkAck, error) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(domain.UplinkAck)
	if err := c.cc.Invoke(callCtx, "/"+workerServiceName+"/HandleUplink", &UplinkRPCReq{Session: sess, Req: req}, resp); err != nil {
		return domain.UplinkAck{}, err
	}
	return *resp, nil
}

// invokeSync 发起带默认超时的 HandleSync 远程调用。
func (c *WorkerClient) invokeSync(ctx context.Context, sess domain.Session, req domain.SyncReq) (domain.SyncAck, error) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(domain.SyncAck)
	if err := c.cc.Invoke(callCtx, "/"+workerServiceName+"/HandleSync", &SyncRPCReq{Session: sess, Req: req}, resp); err != nil {
		return domain.SyncAck{}, err
	}
	return *resp, nil
}

// invokeSyncConvs 发起带默认超时的 HandleSyncConvs 远程调用。
func (c *WorkerClient) invokeSyncConvs(ctx context.Context, sess domain.Session, req domain.SyncConvsReq) (domain.SyncConvsAck, error) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(domain.SyncConvsAck)
	if err := c.cc.Invoke(callCtx, "/"+workerServiceName+"/HandleSyncConvs", &SyncConvsRPCReq{Session: sess, Req: req}, resp); err != nil {
		return domain.SyncConvsAck{}, err
	}
	return *resp, nil
}

// invokeReadReport 发起带默认超时的 HandleReadReport 远程调用。
func (c *WorkerClient) invokeReadReport(ctx context.Context, sess domain.Session, req domain.ReadReportReq) (domain.ReadReportAck, error) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(domain.ReadReportAck)
	if err := c.cc.Invoke(callCtx, "/"+workerServiceName+"/HandleReadReport", &ReadReportRPCReq{Session: sess, Req: req}, resp); err != nil {
		return domain.ReadReportAck{}, err
	}
	return *resp, nil
}

// invokeRecall 发起带默认超时的 HandleRecall 远程调用。
func (c *WorkerClient) invokeRecall(ctx context.Context, sess domain.Session, req domain.RecallReq) (domain.RecallAck, error) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(domain.RecallAck)
	if err := c.cc.Invoke(callCtx, "/"+workerServiceName+"/HandleRecall", &RecallRPCReq{Session: sess, Req: req}, resp); err != nil {
		return domain.RecallAck{}, err
	}
	return *resp, nil
}

// HandleUplink 实现 domain.BizRouter：向本实例投递上行消息，RPC 失败时折算为 503 回执。
func (c *WorkerClient) HandleUplink(ctx context.Context, sess domain.Session, req domain.UplinkMsg) domain.UplinkAck {
	ack, err := c.invokeUplink(ctx, sess, req)
	if err != nil {
		return domain.UplinkAck{Code: 503, Message: "worker rpc failed: " + err.Error(), ClientMsgID: req.ClientMsgID}
	}
	return ack
}

// HandleSync 实现 domain.BizRouter：向本实例请求增量同步，RPC 失败时折算为 503 回执。
func (c *WorkerClient) HandleSync(ctx context.Context, sess domain.Session, req domain.SyncReq) domain.SyncAck {
	ack, err := c.invokeSync(ctx, sess, req)
	if err != nil {
		return domain.SyncAck{Code: 503, Message: "worker rpc failed: " + err.Error(), ConvID: req.ConvID}
	}
	return ack
}

// HandleSyncConvs 实现 domain.BizRouter：向本实例请求会话列表同步，RPC 失败时折算为 503 回执。
func (c *WorkerClient) HandleSyncConvs(ctx context.Context, sess domain.Session, req domain.SyncConvsReq) domain.SyncConvsAck {
	ack, err := c.invokeSyncConvs(ctx, sess, req)
	if err != nil {
		return domain.SyncConvsAck{Code: 503, Message: "worker rpc failed: " + err.Error()}
	}
	return ack
}

// HandleReadReport 实现 domain.BizRouter：向本实例上报已读，RPC 失败时折算为 503 回执。
func (c *WorkerClient) HandleReadReport(ctx context.Context, sess domain.Session, req domain.ReadReportReq) domain.ReadReportAck {
	ack, err := c.invokeReadReport(ctx, sess, req)
	if err != nil {
		return domain.ReadReportAck{Code: 503, ConvID: req.ConvID}
	}
	return ack
}

// HandleRecall 实现 domain.BizRouter：向本实例请求撤回消息，RPC 失败时折算为 503 回执。
func (c *WorkerClient) HandleRecall(ctx context.Context, sess domain.Session, req domain.RecallReq) domain.RecallAck {
	ack, err := c.invokeRecall(ctx, sess, req)
	if err != nil {
		return domain.RecallAck{Code: 503, Message: "worker rpc failed: " + err.Error(), ConvID: req.ConvID}
	}
	return ack
}

// BizGroupPush 由业务进程调用，向本 Worker 实例的会话分发器发起群直推并返回命中数。
func (c *WorkerClient) BizGroupPush(ctx context.Context, appID string, userIDs []uint64, contentType int32, payload []byte) (int, error) {
	callCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	resp := new(BizGroupPushRPCResp)
	err := c.cc.Invoke(callCtx, "/"+workerServiceName+"/BizGroupPush", &BizGroupPushRPCReq{
		AppID:       appID,
		UserIDs:     userIDs,
		ContentType: contentType,
		Payload:     payload,
	}, resp)
	if err != nil {
		return 0, err
	}
	return resp.Targeted, nil
}

// namedWorkerNode 表示路由池中的一个具名 Worker 实例节点。
type namedWorkerNode struct {
	svcID string        // Worker 实例唯一标识（亲和键）
	addr  string        // 该实例的 gRPC 地址
	cli   *WorkerClient // 到该实例的客户端连接
}

// WorkerRouterClient 支持轮询或亲和路由。上行消息只有携带 ClientMsgID 才能跨实例重试。
type WorkerRouterClient struct {
	transport Transport          // 拨号 Worker 实例时使用的传输配置（生产为 mTLS）
	mu        sync.RWMutex       // 保护 nodes 切片的读写锁
	nodes     []*namedWorkerNode // 当前可用的 Worker 节点列表
	balanced  bool
	next      atomic.Uint64
}

// NewWorkerRouterClient 解析逗号分隔的静态 Worker 地址列表（支持 "svcID=addr" 或纯 "addr"）
// 并初始化亲和路由客户端；入口装配时调用，etcd 上线事件再经 Upsert 动态补充节点。
func NewWorkerRouterClient(staticSpec string, transports ...Transport) (*WorkerRouterClient, error) {
	return newWorkerRouterClient(staticSpec, firstTransport(transports), false)
}

// NewBalancedWorkerRouterClient 让 Gateway 按请求轮询当前实例，亲和节点优先用作重试目标。
// etcd 动态更新路由池后，存量连接的下一次请求即可使用新实例。
func NewBalancedWorkerRouterClient(staticSpec string, transports ...Transport) (*WorkerRouterClient, error) {
	return newWorkerRouterClient(staticSpec, firstTransport(transports), true)
}

func newWorkerRouterClient(staticSpec string, transport Transport, balanced bool) (*WorkerRouterClient, error) {
	r := &WorkerRouterClient{transport: transport, balanced: balanced}
	for i, part := range strings.Split(staticSpec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		svcID := fmt.Sprintf("worker-%d", i+1)
		addr := part
		if kv := strings.SplitN(part, "=", 2); len(kv) == 2 {
			svcID = strings.TrimSpace(kv[0])
			addr = strings.TrimSpace(kv[1])
		}
		if err := r.Upsert(svcID, addr); err != nil {
			_ = r.Close()
			return nil, err
		}
	}
	return r, nil
}

// Upsert 新增或替换指定 svcID 的 Worker 节点：先在锁外建连，再持写锁替换并关闭旧连接，
// 由 etcd 动态发现回调或静态配置解析调用。
func (r *WorkerRouterClient) Upsert(svcID, addr string) error {
	if svcID == "" || addr == "" {
		return nil
	}
	cli, err := NewWorkerClient(addr, r.transport)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, n := range r.nodes {
		if n.svcID == svcID {
			_ = n.cli.Close()
			r.nodes[i] = &namedWorkerNode{svcID: svcID, addr: addr, cli: cli}
			return nil
		}
	}
	r.nodes = append(r.nodes, &namedWorkerNode{svcID: svcID, addr: addr, cli: cli})
	return nil
}

// Remove 从路由池摘除指定 svcID 的 Worker 并关闭其连接，由 etcd 下线回调触发。
func (r *WorkerRouterClient) Remove(svcID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, n := range r.nodes {
		if n.svcID == svcID {
			_ = n.cli.Close()
			r.nodes = append(r.nodes[:i], r.nodes[i+1:]...)
			return
		}
	}
}

// Close 关闭路由池中所有 Worker 节点连接，进程退出时调用。
func (r *WorkerRouterClient) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, n := range r.nodes {
		_ = n.cli.Close()
	}
	r.nodes = nil
	return nil
}

// orderedCandidates 返回本次调用的首选实例与故障切换顺序。轮询模式把亲和实例放在备用位，
// 亲和模式优先使用该实例，缺失时按 affinityKey 取模选起点。
func (r *WorkerRouterClient) orderedCandidates(preferSvcID, affinityKey string) []*WorkerClient {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := len(r.nodes)
	if n == 0 {
		return nil
	}
	preferred := -1
	if preferSvcID != "" {
		for i, nd := range r.nodes {
			if nd.svcID == preferSvcID {
				preferred = i
				break
			}
		}
	}
	startIdx := 0
	switch {
	case r.balanced:
		startIdx = int((r.next.Add(1) - 1) % uint64(n))
	case preferred >= 0:
		startIdx = preferred
	case affinityKey != "":
		h := fnv.New32a()
		_, _ = h.Write([]byte(affinityKey))
		startIdx = int(h.Sum32() % uint32(n))
	}
	out := make([]*WorkerClient, 0, n)
	out = append(out, r.nodes[startIdx].cli)
	if r.balanced && preferred >= 0 && preferred != startIdx {
		out = append(out, r.nodes[preferred].cli)
	}
	for i := 1; i < n; i++ {
		idx := (startIdx + i) % n
		if !r.balanced || idx != preferred {
			out = append(out, r.nodes[idx].cli)
		}
	}
	return out
}

// HandleUplink 仅在携带非空 ClientMsgID 时允许跨实例重试，避免无幂等键的写操作重复入库。
func (r *WorkerRouterClient) HandleUplink(ctx context.Context, sess domain.Session, req domain.UplinkMsg) domain.UplinkAck {
	cands := r.orderedCandidates(sess.WorkerSvcID, domain.ScopedConvID(sess.AppID, req.ConvID))
	if len(cands) == 0 {
		return domain.UplinkAck{Code: 503, Message: "no worker instance available", ClientMsgID: req.ClientMsgID}
	}
	// 写操作仅在携带稳定 ClientMsgID 幂等键时才允许跨实例故障切换重试，防止无幂等键重复入库
	maxTry := min(maxUplinkAttempts, len(cands))
	if strings.TrimSpace(req.ClientMsgID) == "" { // 写操作缺少幂等键，禁止跨实例重试，只允许尝试首选实例一次
		maxTry = 1
	}
	var lastErr error
	for i := 0; i < maxTry; i++ {
		if err := ctx.Err(); err != nil {
			lastErr = err
			break
		}
		attemptCtx, cancel := context.WithTimeout(ctx, uplinkAttemptTimeout)
		ack, err := cands[i].invokeUplink(attemptCtx, sess, req)
		cancel()
		if err == nil {
			return ack
		}
		lastErr = err
	}
	return domain.UplinkAck{Code: 503, Message: "worker rpc failed: " + lastErr.Error(), ClientMsgID: req.ClientMsgID}
}

// HandleSync 实现 domain.BizRouter，由 Gateway 调用：读操作幂等，可在候选实例间逐一故障切换。
func (r *WorkerRouterClient) HandleSync(ctx context.Context, sess domain.Session, req domain.SyncReq) domain.SyncAck {
	cands := r.orderedCandidates(sess.WorkerSvcID, domain.ScopedConvID(sess.AppID, req.ConvID))
	if len(cands) == 0 {
		return domain.SyncAck{Code: 503, Message: "no worker instance available", ConvID: req.ConvID}
	}
	var lastErr error
	for _, cli := range cands {
		ack, err := cli.invokeSync(ctx, sess, req)
		if err == nil {
			return ack
		}
		lastErr = err
	}
	return domain.SyncAck{Code: 503, Message: "worker rpc failed: " + lastErr.Error(), ConvID: req.ConvID}
}

// HandleSyncConvs 拉取用户会话列表，支持读操作故障切换。
func (r *WorkerRouterClient) HandleSyncConvs(ctx context.Context, sess domain.Session, req domain.SyncConvsReq) domain.SyncConvsAck {
	cands := r.orderedCandidates(sess.WorkerSvcID, domain.NewUserKey(sess.AppID, sess.UserID).String())
	if len(cands) == 0 {
		return domain.SyncConvsAck{Code: 503, Message: "no worker instance available"}
	}
	var lastErr error
	for _, cli := range cands {
		ack, err := cli.invokeSyncConvs(ctx, sess, req)
		if err == nil {
			return ack
		}
		lastErr = err
	}
	return domain.SyncConvsAck{Code: 503, Message: "worker rpc failed: " + lastErr.Error()}
}

// HandleReadReport 上报已读位点，支持故障切换。
func (r *WorkerRouterClient) HandleReadReport(ctx context.Context, sess domain.Session, req domain.ReadReportReq) domain.ReadReportAck {
	cands := r.orderedCandidates(sess.WorkerSvcID, domain.ScopedConvID(sess.AppID, req.ConvID))
	if len(cands) == 0 {
		return domain.ReadReportAck{Code: 503, ConvID: req.ConvID}
	}
	for _, cli := range cands {
		if ack, err := cli.invokeReadReport(ctx, sess, req); err == nil {
			return ack
		}
	}
	return domain.ReadReportAck{Code: 503, ConvID: req.ConvID}
}

// HandleRecall 撤回消息，支持故障切换。
func (r *WorkerRouterClient) HandleRecall(ctx context.Context, sess domain.Session, req domain.RecallReq) domain.RecallAck {
	cands := r.orderedCandidates(sess.WorkerSvcID, domain.ScopedConvID(sess.AppID, req.ConvID))
	if len(cands) == 0 {
		return domain.RecallAck{Code: 503, Message: "no worker instance available", ConvID: req.ConvID}
	}
	var lastErr error
	for _, cli := range cands {
		ack, err := cli.invokeRecall(ctx, sess, req)
		if err == nil {
			return ack
		}
		lastErr = err
	}
	return domain.RecallAck{Code: 503, Message: "worker rpc failed: " + lastErr.Error(), ConvID: req.ConvID}
}
