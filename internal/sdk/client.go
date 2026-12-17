// sdk 包提供 ShipIM 的 Go 客户端 SDK，模拟真实 App 的建连、鉴权、心跳、收发消息与断线重连行为，
// 既是 e2e 测试驱动的客户端，也是协议用法的最佳示例。client.go 是其中的核心实现：
// 通过 Navigator/Login 寻址后建立 TCP 长连接，严格分离实时推送去重与历史补拉游标，
// 并通过本地回显房间令牌与会话租约重连屏蔽跨网关切换。
package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/login"
	"github.com/shipim/shipim/internal/navigator"
	"github.com/shipim/shipim/pkg/protocol"
)

// Client 是 ShipIM Go 客户端 SDK（同时用于业务集成、CLI 调试与自动化压测）：
//  1. 寻址与跨实例故障切换：访问 Navigator 获取有序候选列表，建连失败自动切换独立备选网关；
//  2. 建连与租约重连：支持首次 Verify 与宽限租约内携 prev_conn_id 无缝 Reconnect；
//  3. 严格游标分离：实时推送仅写入 seenSeq 做展示去重、绝不推进补拉游标 syncCursor；
//     syncCursor 严格仅由 SyncAll 返回的 NextSeq 推进，彻底杜绝“先收到实时推送 Seq=2 导致漏拉离线 Seq=1”；
//  4. 踢线感知：接收服务端 CmdKickNotice 并记录原因，供上层感知顶号或封禁。
type Client struct {
	appID    string // 租户应用 ID，参与握手与消息作用域隔离
	userID   uint64 // 登录用户 ID
	deviceID string // 设备 ID，用于多端会话区分
	token    string // 访问令牌，随 Verify/Reconnect 上报鉴权

	// mu 保护下列连接与会话状态：握手切换、踢线通知与回调读取均需持锁，避免并发读写连接与会话快照。
	mu            sync.Mutex
	conn          net.Conn
	connID        uint64
	generation    uint64
	activeSvcID   string
	workerSvcID   string
	candidates    []navigator.Candidate
	closed        bool
	lastKick      *domain.KickNotice
	connectMu     sync.Mutex // 建连握手串行化，防止并发重连相互覆盖连接
	roomMu        sync.Mutex // 串行化进退房请求，避免跨网关重订时令牌错乱
	writeMu       sync.Mutex // 串行化帧写入，防止多协程写交错破坏帧边界
	nextRequestID uint64
	pending       map[uint64]pendingReply
	joinedRooms   map[string]string // 已进本地直播间 roomID -> roomToken（跨网关重连成功后自动重订）

	// msgMu 保护下列消息游标、收件箱与回调：实时推送和历史补拉可能并发写入，必须与游标推进保持互斥。
	msgMu      sync.Mutex
	seenSeq    map[string]map[int64]struct{} // 会话级已展示 Seq 集合（实时推送与历史补拉共享幂等去重）
	syncCursor map[string]int64              // 会话级历史补拉游标（严格只由 SyncAck.NextSeq 推进！）
	maxSeenSeq map[string]int64              // 会话级客户端见过的最大 Seq（仅用于空洞检测与可观测性）
	inbox      []domain.Message
	onMsg      func(domain.Message)
	onRead     func(domain.ReadReportAck)
	onKick     func(domain.KickNotice)
	readDone   chan struct{}
}

// NewClient 创建客户端 SDK 实例。
func NewClient(appID string, userID uint64, deviceID, token string) *Client {
	return &Client{
		appID:       appID,
		userID:      userID,
		deviceID:    deviceID,
		token:       token,
		pending:     make(map[uint64]pendingReply),
		joinedRooms: make(map[string]string),
		seenSeq:     make(map[string]map[int64]struct{}),
		syncCursor:  make(map[string]int64),
		maxSeenSeq:  make(map[string]int64),
	}
}

// OnMessage 注册消息到达回调，由业务层在收消息前设置；回调在 msgMu 解锁后执行，避免阻塞内部状态更新。
func (c *Client) OnMessage(fn func(domain.Message)) {
	c.msgMu.Lock()
	c.onMsg = fn
	c.msgMu.Unlock()
}

// OnReadSync 注册多端已读同步回调，用于接收其他设备上报的已读水位变化。
func (c *Client) OnReadSync(fn func(domain.ReadReportAck)) {
	c.msgMu.Lock()
	c.onRead = fn
	c.msgMu.Unlock()
}

// OnKick 注册被踢下线回调，由上层感知顶号或封禁事件；回调在 mu 解锁后执行。
func (c *Client) OnKick(fn func(domain.KickNotice)) {
	c.mu.Lock()
	c.onKick = fn
	c.mu.Unlock()
}

// LastKickNotice 返回最近一次踢下线通知的副本（拷贝避免调用方修改内部状态），未发生踢线时返回 nil。
func (c *Client) LastKickNotice() *domain.KickNotice {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lastKick == nil {
		return nil
	}
	cp := *c.lastKick
	return &cp
}

// ConnID 返回当前生效的网关连接 ID，供上层日志与断线重连时携带 prev_conn_id。
func (c *Client) ConnID() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connID
}

// SessionGeneration 返回服务端分配的会话代数，用于上层观察顶号引起的代数递增。
func (c *Client) SessionGeneration() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.generation
}

// ActiveGateway 返回当前连接的网关服务实例 ID，作为下次寻址的 prefer_svc_id 以保持会话亲和。
func (c *Client) ActiveGateway() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.activeSvcID
}

// SetWorkerSvcID 指定由 Login/Agent 分配的亲和 IM Worker 实例标识（握手时随 Verify/Reconnect 上报至会话）。
func (c *Client) SetWorkerSvcID(workerSvcID string) {
	c.mu.Lock()
	c.workerSvcID = workerSvcID
	c.mu.Unlock()
}

// FetchAgentFromLogin 调用中台 Login 服务的 POST /v1/im/agent。
func (c *Client) FetchAgentFromLogin(ctx context.Context, loginURL string, serverID int32) (login.AgentResp, error) {
	body, _ := json.Marshal(login.AgentReq{
		AppID:       c.appID,
		UserID:      c.userID,
		AccessToken: c.token,
		CommType:    "tcp",
		ServerID:    serverID,
		PreferSvcID: c.ActiveGateway(),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, loginURL+"/v1/im/agent", bytes.NewReader(body))
	if err != nil {
		return login.AgentResp{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return login.AgentResp{}, err
	}
	defer resp.Body.Close()
	var out login.AgentResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return login.AgentResp{}, err
	}
	if out.Code != 0 || len(out.Candidates) == 0 {
		return out, fmt.Errorf("login agent dispatch failed: code=%d msg=%s", out.Code, out.Message)
	}
	c.mu.Lock()
	c.candidates = out.Candidates
	if out.WorkerSvcID != "" {
		c.workerSvcID = out.WorkerSvcID
	}
	c.mu.Unlock()
	return out, nil
}

// FetchCandidates 调用 Navigator HTTP /v1/im/dispatch 获取按权重排序的跨实例网关候选。
func (c *Client) FetchCandidates(ctx context.Context, navigatorURL string) ([]navigator.Candidate, error) {
	body, _ := json.Marshal(navigator.DispatchReq{
		AppID:       c.appID,
		UserID:      c.userID,
		Protocol:    "tcp",
		PreferSvcID: c.ActiveGateway(),
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, navigatorURL+"/v1/im/dispatch", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out navigator.DispatchResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	if out.Code != 0 || len(out.Candidates) == 0 {
		return nil, fmt.Errorf("dispatch failed: code=%d msg=%s", out.Code, out.Message)
	}
	c.mu.Lock()
	c.candidates = out.Candidates
	c.mu.Unlock()
	return out.Candidates, nil
}

// ConnectWithFailover 依序尝试候选网关建立 TCP 连接并完成 Verify/Reconnect 握手；
// 遇 401/403 身份或封禁错误立即中止，不掩盖鉴权拒绝。
func (c *Client) ConnectWithFailover(ctx context.Context, candidates []navigator.Candidate, tryReconnect bool) (domain.VerifyAck, error) {
	c.connectMu.Lock()
	defer c.connectMu.Unlock()
	if len(candidates) == 0 {
		c.mu.Lock()
		candidates = append([]navigator.Candidate(nil), c.candidates...)
		c.mu.Unlock()
	}
	var lastErr error
	for _, cand := range candidates {
		ack, err := c.dialAndHandshake(ctx, cand, tryReconnect)
		if err == nil && ack.Code == 0 {
			c.resubscribeRooms(ctx)
			return ack, nil
		}
		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("handshake rejected by %s: code=%d msg=%s", cand.SvcID, ack.Code, ack.Message)
			if ack.Code == 401 || ack.Code == 403 {
				return ack, lastErr
			}
		}
	}
	return domain.VerifyAck{}, lastErr
}

// dialAndHandshake 对单个候选网关建立 TCP 连接并完成握手：按 tryReconnect 选择 Reconnect 或 Verify，
// 成功后记录 connID 与代数并启动读协程；由 ConnectWithFailover 逐个候选调用。
func (c *Client) dialAndHandshake(ctx context.Context, cand navigator.Candidate, tryReconnect bool) (domain.VerifyAck, error) {
	d := net.Dialer{Timeout: 2 * time.Second}
	raw, err := d.DialContext(ctx, "tcp", cand.Addr)
	if err != nil {
		return domain.VerifyAck{}, err
	}

	c.mu.Lock()
	prevConnID := c.connID
	workerSvcID := c.workerSvcID
	if c.conn != nil {
		_ = c.conn.Close()
	}
	c.conn = raw
	c.activeSvcID = cand.SvcID
	c.lastKick = nil
	done := make(chan struct{})
	c.readDone = done
	c.mu.Unlock()

	go c.readLoop(raw, done)
	var ack domain.VerifyAck
	if tryReconnect && prevConnID > 0 { // 仅当存在旧连接 ID 时才走租约内快速重连，否则按首次鉴权处理
		ack, err = request[domain.VerifyAck](ctx, c, protocol.CmdReconnectReq, protocol.CmdReconnectAck, domain.ReconnectReq{
			AppID: c.appID, UserID: c.userID, DeviceID: c.deviceID, Token: c.token,
			PrevConnID: prevConnID, WorkerSvcID: workerSvcID,
		})
	} else {
		ack, err = request[domain.VerifyAck](ctx, c, protocol.CmdVerifyReq, protocol.CmdVerifyAck, domain.VerifyReq{
			AppID: c.appID, UserID: c.userID, DeviceID: c.deviceID, Token: c.token, WorkerSvcID: workerSvcID,
		})
	}
	if err != nil || ack.Code != 0 {
		_ = raw.Close()
		return ack, err
	}
	c.mu.Lock()
	c.connID = ack.ConnID
	c.generation = ack.Generation
	c.mu.Unlock()
	return ack, nil
}

// Ping 发送心跳请求并等待 Pong，用于保活与探测连接可用性。
func (c *Client) Ping(ctx context.Context) error {
	_, err := request[struct{}](ctx, c, protocol.CmdPing, protocol.CmdPong, struct{}{})
	return err
}

// Send 发送上行消息并等待本次请求的应答；ClientMsgID 作为服务端幂等去重键保持不变。
// Send waits for the reply to this attempt. ClientMsgID remains the server-side deduplication key.
func (c *Client) Send(ctx context.Context, req domain.UplinkMsg) (domain.UplinkAck, error) {
	return request[domain.UplinkAck](ctx, c, protocol.CmdUplinkMsg, protocol.CmdUplinkAck, req)
}

// SyncAll 执行完整的分页补拉：
//   - 起点严格采用本地已确认补齐游标 SyncCursor（绝不使用实时推送见过的最大 Seq，防止漏拉离线消息）；
//   - 第一页锁定截止序号 UntilSeq，逐页翻完并通过 seenSeq 去重合并入收件箱，仅由 NextSeq 推进 SyncCursor。
func (c *Client) SyncAll(ctx context.Context, convID string, pageLimit int) (fetched []domain.Message, limited bool, err error) {
	afterSeq := c.SyncCursor(convID)
	untilSeq := int64(0)

	for {
		ack, err := request[domain.SyncAck](ctx, c, protocol.CmdSyncReq, protocol.CmdSyncAck, domain.SyncReq{
			ConvID: convID, AfterSeq: afterSeq, UntilSeq: untilSeq, Limit: pageLimit,
		})
		if err != nil {
			return fetched, limited, err
		}
		if ack.Code != 0 {
			return fetched, limited, fmt.Errorf("sync error: code=%d msg=%s", ack.Code, ack.Message)
		}
		if ack.ConvID != convID || (ack.More && ack.NextSeq <= afterSeq) {
			return fetched, limited, errors.New("invalid sync response")
		}
		if untilSeq == 0 {
			untilSeq = ack.UntilSeq
		}
		if ack.Limited {
			limited = true
		}
		for _, m := range ack.Items {
			if c.recordMessage(m) {
				fetched = append(fetched, m)
			}
		}
		if ack.NextSeq > afterSeq {
			afterSeq = ack.NextSeq
			c.advanceSyncCursor(convID, ack.NextSeq)
		}
		if !ack.More {
			break
		}
	}
	return fetched, limited, nil
}

// SyncConversations 执行会话水位批量对账（CmdSyncConvsReq）：
//   - deltaOnly=true 时在本地比较可读水位与 syncCursor，避免把全部游标塞进单个请求；
//   - 自动处理多页翻页直至 More=false。
func (c *Client) SyncConversations(ctx context.Context, deltaOnly bool) ([]domain.ConvWatermark, error) {
	var out []domain.ConvWatermark
	afterConvID := ""
	for {
		ack, err := request[domain.SyncConvsAck](ctx, c, protocol.CmdSyncConvsReq, protocol.CmdSyncConvsAck,
			domain.SyncConvsReq{AfterConvID: afterConvID, Limit: 200})
		if err != nil {
			return out, err
		}
		if ack.Code != 0 {
			return out, fmt.Errorf("sync_convs error: code=%d msg=%s", ack.Code, ack.Message)
		}
		c.msgMu.Lock()
		for _, item := range ack.Items {
			if !deltaOnly || item.EffectiveHeadSeq > max(item.MinSeq, c.syncCursor[item.ConvID]) {
				out = append(out, item)
			}
		}
		c.msgMu.Unlock()
		if !ack.More {
			break
		}
		if ack.NextConvID == "" || ack.NextConvID == afterConvID {
			return out, errors.New("invalid conversation page cursor")
		}
		afterConvID = ack.NextConvID
	}
	return out, nil
}

// SyncAllPending 执行“零先验会话发现 + 全量缺口补拉”闭环：
//   - 调用方无需事先知道哪个 convID 漏了在线推送；
//   - 先通过 SyncConversations(ctx, true) 批量找出所有服务端可读水位领先于本地 syncCursor 的会话，再逐一调用 SyncAll 补齐。
func (c *Client) SyncAllPending(ctx context.Context, pageLimit int) ([]domain.Message, error) {
	lagging, err := c.SyncConversations(ctx, true)
	if err != nil {
		return nil, err
	}
	var totalFetched []domain.Message
	for _, wm := range lagging {
		if wm.EffectiveHeadSeq <= c.SyncCursor(wm.ConvID) {
			continue
		}
		msgs, _, err := c.SyncAll(ctx, wm.ConvID, pageLimit)
		if err != nil {
			return totalFetched, err
		}
		totalFetched = append(totalFetched, msgs...)
	}
	return totalFetched, nil
}

// ReportRead 上报该会话已读游标并返回服务端计算的剩余未读数。
func (c *Client) ReportRead(ctx context.Context, convID string, hasReadSeq int64) (domain.ReadReportAck, error) {
	return request[domain.ReadReportAck](ctx, c, protocol.CmdReadReport, protocol.CmdReadAck,
		domain.ReadReportReq{ConvID: convID, HasReadSeq: hasReadSeq})
}

// Recall 请求删除指定消息；服务端依据 Seq 与 ServerMsgID 定位并校验归属。
// Recall requests deletion of the specified message.
func (c *Client) Recall(ctx context.Context, convID string, seq, serverMsgID int64) (domain.RecallAck, error) {
	return request[domain.RecallAck](ctx, c, protocol.CmdRecallReq, protocol.CmdRecallAck,
		domain.RecallReq{ConvID: convID, Seq: seq, ServerMsgID: serverMsgID})
}

// SyncCursor 返回该会话已通过历史同步确认连续补齐的游标位点。
func (c *Client) SyncCursor(convID string) int64 {
	c.msgMu.Lock()
	defer c.msgMu.Unlock()
	return c.syncCursor[convID]
}

// LocalMaxSeq 返回会话当前补拉同步游标（保留兼容方法名）。
func (c *Client) LocalMaxSeq(convID string) int64 {
	return c.SyncCursor(convID)
}

// MaxSeenSeq 返回客户端通过实时推送或补拉见过的最高消息 Seq（仅作观测与空洞感知，不作补拉起点）。
func (c *Client) MaxSeenSeq(convID string) int64 {
	c.msgMu.Lock()
	defer c.msgMu.Unlock()
	return c.maxSeenSeq[convID]
}

// HasGap 检测当前会话是否存在“已收到更高实时推送但尚未通过 Sync 补齐”的潜在空洞。
func (c *Client) HasGap(convID string) bool {
	c.msgMu.Lock()
	defer c.msgMu.Unlock()
	return c.maxSeenSeq[convID] > c.syncCursor[convID]
}

// ReceivedMessages 返回收件箱消息的浅拷贝，供测试与上层读取而不暴露内部切片。
func (c *Client) ReceivedMessages() []domain.Message {
	c.msgMu.Lock()
	cp := make([]domain.Message, len(c.inbox))
	copy(cp, c.inbox)
	c.msgMu.Unlock()
	return cp
}

// ReceivedMessagesOrdered 返回指定会话按 Seq 升序排列的已收消息（用于离线补拉与实时推送乱序到达后展示有序会话流）。
func (c *Client) ReceivedMessagesOrdered(convID string) []domain.Message {
	c.msgMu.Lock()
	var out []domain.Message
	for _, m := range c.inbox {
		if m.ConvID == convID {
			out = append(out, m)
		}
	}
	c.msgMu.Unlock()
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Seq != out[j].Seq {
			return out[i].Seq < out[j].Seq
		}
		return out[i].CreatedAtMs < out[j].CreatedAtMs
	})
	return out
}

// Close 标记客户端关闭并断开底层连接，读协程随之退出；由调用方在生命周期结束时调用。
func (c *Client) Close() {
	c.mu.Lock()
	c.closed = true
	if c.conn != nil {
		_ = c.conn.Close()
	}
	c.mu.Unlock()
}

// pendingReply 描述一个正在等待应答的请求：cmd 为期望的应答命令字，done 用于感知连接关闭，
// payload 由读协程投递解码前的应答载荷。
type pendingReply struct {
	cmd     uint16          // 期望收到的应答命令字
	done    <-chan struct{} // 连接关闭信号，用于提前结束等待
	payload chan []byte     // 读协程回填的应答载荷（缓冲 1，避免阻塞）
}

// request 是同步请求的核心实现：分配请求 ID、登记等待项、编码并写出帧，然后等待读协程投递应答，
// 由 Send/SyncAll/Ping 等所有需要应答的方法泛型复用。
func request[T any](ctx context.Context, c *Client, cmd, replyCmd uint16, body any) (T, error) {
	var result T
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	c.mu.Lock()
	conn, done := c.conn, c.readDone
	if conn == nil || c.closed {
		c.mu.Unlock()
		return result, errors.New("not connected")
	}
	c.nextRequestID++
	id := c.nextRequestID
	if id == 0 { // 0 保留为“无请求 ID”，防止与协议中无关联帧的哨兵值冲突
		c.nextRequestID++
		id = c.nextRequestID
	}
	waiter := pendingReply{cmd: replyCmd, done: done, payload: make(chan []byte, 1)}
	c.pending[id] = waiter
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}()

	data, err := protocol.MarshalReply(body, id)
	if err != nil {
		return result, err
	}
	frame, err := protocol.Encode(cmd, data)
	if err != nil {
		return result, err
	}
	c.writeMu.Lock()
	if err = ctx.Err(); err == nil {
		deadline, _ := ctx.Deadline()
		if err = conn.SetWriteDeadline(deadline); err == nil {
			var n int
			n, err = conn.Write(frame.Bytes())
			if err == nil && n != frame.Len() { // 短写必须视为失败，否则对端会收到被截断的半帧
				err = io.ErrShortWrite
			}
		}
		if err != nil {
			_ = conn.Close()
		}
	}
	c.writeMu.Unlock()
	if err != nil {
		return result, err
	}

	var payload []byte
	select {
	case payload = <-waiter.payload:
	case <-done:
		// 连接关闭与应答可能同时到达，先非阻塞再取一次载荷，避免误报“关闭前无应答”
		select {
		case payload = <-waiter.payload:
		default:
			return result, errors.New("connection closed before reply")
		}
	case <-ctx.Done():
		return result, ctx.Err()
	}
	err = json.Unmarshal(payload, &result)
	return result, err
}

// readLoop 持续读取 TCP 字节流并用流式解码器切帧，逐帧交给 handleFrame；
// 连接出错或解码失败时退出并关闭 done，唤醒所有等待中的请求。
func (c *Client) readLoop(conn net.Conn, done chan struct{}) {
	defer close(done)
	dec := protocol.NewStreamDecoder(protocol.MaxFrameSize)
	buf := make([]byte, 8192)
	for {
		n, err := conn.Read(buf)
		if n > 0 {
			frames, decErr := dec.Feed(buf[:n])
			if decErr != nil {
				return
			}
			for _, f := range frames {
				c.handleFrame(done, f)
			}
		}
		if err != nil {
			return
		}
	}
}

// handleFrame 分发单帧：先尝试按请求 ID 唤醒对应的等待者（应答帧），
// 否则按命令字处理实时推送、批量推送、多端已读与踢线通知；旧连接的迟到帧直接丢弃。
func (c *Client) handleFrame(done <-chan struct{}, f protocol.Frame) {
	c.mu.Lock()
	if c.readDone != done { // 帧来自已废弃的旧连接，丢弃以免错误唤醒新连接的等待者
		c.mu.Unlock()
		return
	}
	switch f.Cmd {
	case protocol.CmdPong, protocol.CmdVerifyAck, protocol.CmdReconnectAck, protocol.CmdUplinkAck,
		protocol.CmdSyncAck, protocol.CmdSyncConvsAck, protocol.CmdReadAck, protocol.CmdRecallAck,
		protocol.CmdJoinRoomAck, protocol.CmdLeaveRoomAck:
		if id := protocol.RequestID(f.Payload); id != 0 {
			if waiter, ok := c.pending[id]; ok && waiter.cmd == f.Cmd && waiter.done == done {
				select {
				case waiter.payload <- f.Payload:
				default:
				}
			}
			c.mu.Unlock()
			return
		}
	}
	c.mu.Unlock()

	switch f.Cmd {
	case protocol.CmdDownlinkPush:
		var m domain.Message
		if json.Unmarshal(f.Payload, &m) == nil {
			c.recordMessage(m)
		}
	case protocol.CmdDownlinkBatch:
		var b domain.DownlinkBatch
		if json.Unmarshal(f.Payload, &b) == nil {
			for _, m := range b.Items {
				c.recordMessage(m)
			}
		}
	case protocol.CmdReadAck:
		// 未能关联到请求 ID 的此类帧是多端已读通知，转交 onRead 回调。
		// Uncorrelated frames of this type are multi-device read notifications.
		var ack domain.ReadReportAck
		if json.Unmarshal(f.Payload, &ack) == nil {
			c.msgMu.Lock()
			fn := c.onRead
			c.msgMu.Unlock()
			if fn != nil {
				fn(ack)
			}
		}
	case protocol.CmdKickNotice:
		var notice domain.KickNotice
		if json.Unmarshal(f.Payload, &notice) == nil {
			c.mu.Lock()
			c.lastKick = &notice
			fn := c.onKick
			c.mu.Unlock()
			if fn != nil {
				fn(notice)
			}
		}
	}
}

// JoinRoom 申请加入直播间并缓存房间令牌：成功后按 replaceOld 决定是否清空旧房间，
// 使跨网关重连后能通过 resubscribeRooms 自动重订。
func (c *Client) JoinRoom(ctx context.Context, roomID, roomToken string, replaceOld bool) (domain.JoinRoomAck, error) {
	c.roomMu.Lock()
	defer c.roomMu.Unlock()
	ack, err := request[domain.JoinRoomAck](ctx, c, protocol.CmdJoinRoom, protocol.CmdJoinRoomAck,
		domain.JoinRoomReq{RoomID: roomID, RoomToken: roomToken, ReplaceOld: replaceOld})
	if err == nil && ack.Code == 0 {
		c.mu.Lock()
		if replaceOld {
			clear(c.joinedRooms)
		}
		c.joinedRooms[roomID] = roomToken
		c.mu.Unlock()
	}
	return ack, err
}

// LeaveRoom 退出指定直播间；roomID 为空表示清空全部本地订阅（等价格外触发全量退订）。
func (c *Client) LeaveRoom(ctx context.Context, roomID string) (domain.LeaveRoomAck, error) {
	c.roomMu.Lock()
	defer c.roomMu.Unlock()
	ack, err := request[domain.LeaveRoomAck](ctx, c, protocol.CmdLeaveRoom, protocol.CmdLeaveRoomAck,
		domain.LeaveRoomReq{RoomID: roomID})
	if err == nil && ack.Code == 0 {
		c.mu.Lock()
		if roomID == "" {
			clear(c.joinedRooms)
		} else {
			delete(c.joinedRooms, roomID)
		}
		c.mu.Unlock()
	}
	return ack, err
}

// resubscribeRooms 在跨网关重连成功后按快照重订全部直播间，令牌失效（403）的房间从本地移除。
func (c *Client) resubscribeRooms(ctx context.Context) {
	c.mu.Lock()
	if len(c.joinedRooms) == 0 {
		c.mu.Unlock()
		return
	}
	snap := make(map[string]string, len(c.joinedRooms))
	for k, v := range c.joinedRooms {
		snap[k] = v
	}
	c.mu.Unlock()

	for roomID, tok := range snap {
		ack, err := c.JoinRoom(ctx, roomID, tok, false)
		if err == nil && ack.Code == 403 {
			c.mu.Lock()
			delete(c.joinedRooms, roomID)
			c.mu.Unlock()
		}
	}
}

// recordMessage 按 (convID, seq) 执行端侧幂等去重，仅更新见过的最大序号 maxSeenSeq，
// 绝对不推进历史补拉游标 syncCursor！
func (c *Client) recordMessage(m domain.Message) bool {
	c.msgMu.Lock()
	if m.Seq > 0 {
		seen, ok := c.seenSeq[m.ConvID]
		if !ok {
			seen = make(map[int64]struct{})
			c.seenSeq[m.ConvID] = seen
		}
		if _, dup := seen[m.Seq]; dup {
			c.msgMu.Unlock()
			return false
		}
		seen[m.Seq] = struct{}{}
		if m.Seq > c.maxSeenSeq[m.ConvID] {
			c.maxSeenSeq[m.ConvID] = m.Seq
		}
	}
	c.inbox = append(c.inbox, m)
	fn := c.onMsg
	c.msgMu.Unlock()

	if fn != nil {
		fn(m)
	}
	return true
}

// advanceSyncCursor 仅在历史补拉确认后推进 syncCursor（单调不回退），并同步更新 maxSeenSeq；
// 实时推送路径绝不能调用它，否则会掩盖未补齐的离线空洞。
func (c *Client) advanceSyncCursor(convID string, seq int64) {
	c.msgMu.Lock()
	if seq > c.syncCursor[convID] {
		c.syncCursor[convID] = seq
	}
	if seq > c.maxSeenSeq[convID] {
		c.maxSeenSeq[convID] = seq
	}
	c.msgMu.Unlock()
}
