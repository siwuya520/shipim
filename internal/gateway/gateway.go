// Package gateway 实现 IM 系统的有状态公网 TCP 接入层：以 64 位唯一 connID 寻址长连接，
// 维护会话租约、房间订阅与有序下行分发，并屏蔽底层 FD 的并发串流风险。
package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"hash/fnv"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shipim/shipim/internal/disconnect"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/pkg/protocol"
	"github.com/shipim/shipim/pkg/roomwire"
	"github.com/shipim/shipim/pkg/snowflake"
)

const (
	MaxWriteQueueBytes          = 256 * 1024       // 单连接写队列最大缓冲字节数（超过则触发慢客户端背压断开）
	MaxWriteQueueItems          = 256              // 单连接写队列最大排队帧数
	DefaultWriteTimeout         = 20 * time.Second // 单次 TCP 写入超时时间
	DefaultFrameProgressTimeout = 45 * time.Second // 连接无完整帧进度的默认空闲超时时间
	DefaultAuthTimeout          = 5 * time.Second  // 未鉴权连接必须完成首帧认证的默认超时时间

	DefaultMaxUnauthFrameSize      = 4 * 1024              // 未鉴权阶段单帧硬上限（4KB，仅允许 Verify/Reconnect 等短首帧）
	DefaultMaxAuthedFrameSize      = protocol.MaxFrameSize // 鉴权后单帧默认上限（沿用协议上限）
	DefaultMaxUnauthConns          = 5000                  // 单机允许同时存在的未鉴权匿名连接上限
	DefaultMaxTotalReadBufBytes    = 256 * 1024 * 1024     // 全网关解码缓冲容量预算（256 MiB）
	DefaultMaxRoomsPerConn         = 8                     // 单连接默认允许同时加入的最大本地房间数
	DefaultMaxPendingFramesPerConn = 64                    // 单连接上行待处理帧队列的最大积压上限
	DefaultMaxConcurrentBiz        = 512                   // 整个 Gateway 节点并发调用下游业务路由的信号量上限
	DefaultUplinkBudget            = 2 * time.Second       // 聊天发送从入队到 Worker 返回的总预算
	DefaultLeaseRenewInterval      = 10 * time.Second      // Gateway 批量向 State 续租本地会话的默认周期
	DefaultLeaseRenewBatchSize     = 512                   // 单次批量续租 RPC 携带的最大会话条目数

)

var (
	ErrGatewayOverloaded = errors.New("gateway: 已达到单机最大连接数保护上限")    // 连接数触顶或节点正在排空时返回
	ErrSlowClientDropped = errors.New("gateway: 慢客户端写队列溢出，已触发背压断开") // 下行写队列溢出触发背压断连错误
	ErrRoomLimitExceeded = errors.New("gateway: 单连接订阅房间数已达上限")      // 单连接加入房间数超限时返回
	ErrConnClosed        = errors.New("gateway: 连接已关闭")             // 操作已关闭连接或失效 FD 时返回
)

// StateControl 定义 Gateway 与独立 State 控制面的解耦契约。
type StateControl interface {
	// VerifySession 向 State 校验首包登录令牌并建立会话路由。
	VerifySession(ctx context.Context, gw *Gateway, connID uint64, req domain.VerifyReq) (domain.VerifyAck, domain.Session, error)
	// ReconnectSession 向 State 校验断线重连请求并恢复会话路由。
	ReconnectSession(ctx context.Context, gw *Gateway, connID uint64, req domain.ReconnectReq) (domain.VerifyAck, domain.Session, error)
	// RenewSessions 向 State 批量续约活跃连接的本地会话租约并获取被吊销的连接列表。
	RenewSessions(ctx context.Context, gw *Gateway, items []domain.SessionLeaseItem) (domain.RenewSessionsResult, error)
	// OnDisconnect 通知 State 指定连接已断开（旧版仅携带 connID 的回退接口）。
	OnDisconnect(ctx context.Context, gw *Gateway, connID uint64)
}

// SessionDisconnectControl 允许 Gateway 在连接断开时携带完整会话身份（AppID/UserID/DeviceID/ConnID/Generation），
// 使任意无状态 State 实例均能执行带代数校验的延迟解绑，无需依赖单实例进程内存。
type SessionDisconnectControl interface {
	// OnDisconnectSession 携带完整会话快照通知无状态 State 执行带代数校验的断连解绑。
	OnDisconnectSession(ctx context.Context, gw *Gateway, sess domain.Session)
}

// StateCallback 为 StateControl 的兼容类型别名。
type StateCallback = StateControl

// Config 定义 Gateway 实例启动与保护参数。
type Config struct {
	HotGuilds            bool          // 是否启用热点公会网关本地订阅推送能力
	SvcID                string        // Gateway 服务唯一标识（用于注册发现与路由定位）
	AppID                string        // 绑定的租户 AppID（为空表示多租户共享接入节点）
	ListenAddr           string        // 公网 TCP 监听地址
	RPCAddr              string        // 对内通告的 gRPC 监听地址（供 State/Worker 反向推送）
	Zone                 string        // 所属可用区/故障域标识
	Backup               bool          // 是否作为降级备选节点
	MaxConn              int64         // 单机允许承载的最大并发连接数上限
	SafeEgressBudget     int64         // 安全出口带宽预算（字节/秒），用于调度评估
	UseEpoll             bool          // 是否启用 Linux 原生 EPOLLONESHOT Reactor 模型
	FrameProgressTimeout time.Duration // 连接长时间无完整协议帧到达时的超时断开阈值
	AuthTimeout          time.Duration // 未鉴权连接完成首帧认证的超时阈值（默认 5s）

	MaxUnauthFrameSize      int              // 未鉴权连接允许的最大单帧长度（默认 4KB）
	MaxAuthedFrameSize      int              // 已鉴权连接允许的最大单帧长度（默认 protocol.MaxFrameSize）
	MaxUnauthConns          int64            // 单机并发未鉴权匿名连接上限（默认 5000）
	MaxTotalReadBufBytes    int64            // 全网关读缓冲总内存配额上限（默认 256MB）
	LeaseRenewInterval      time.Duration    // 周期性批量向 State 续租会话的时间间隔
	LeaseRenewBatchSize     int              // 单次续租批次包含的最大会话数量
	BlockCacheCapacity      int              // 房间分块推送（RoomWire Block）本地缓存容量
	NodeID                  int64            // 雪花算法节点 ID（<=0 时根据 SvcID 与 ListenAddr 自动派生）
	RoomTokenSecret         string           // 校验直播间/大房间加入令牌的 HMAC 密钥
	RequireTenantRoomAccess bool             // 是否强制要求租户级房间令牌校验与先入房后发言检查
	MaxRoomsPerConn         int              // 单条连接允许同时订阅的本地房间数上限
	MaxPendingFramesPerConn int              // 单条连接上行有序处理队列的最大待处理帧数
	MaxConcurrentBiz        int              // Gateway 节点级并发调用业务层的最大协程信号量
	Biz                     domain.BizRouter // 下游业务路由接口（通常指向 IM Worker gRPC 客户端）
}

// Conn 持有单条公网 TCP 连接在 Gateway 内的运行时状态：
//  1. 底层 FD 受 FDGuard（fdMu）保护：非阻塞 Read 与 EPOLL_CTL 互斥于关闭解绑，TCPConn.Write 交由标准库内部 fdMutex 避免慢写阻塞关闭；
//  2. epoll 事件直接携带 64 位唯一 connID，彻底移除易串流的 fdToConn 映射表；
//  3. 业务帧进入单连接有界 procLoop 直发 Worker，配合本地租约与代数围栏保障权限实时失效。
type Conn struct {
	id        uint64                  // 全局唯一不复用的 64 位连接 ID（由雪花算法生成）
	raw       net.Conn                // 底层原始 TCP 连接句柄
	fdGuard   *FDGuard                // 保护裸 FD 并发读/修改与关闭解绑的守卫
	gw        *Gateway                // 所属 Gateway 实例指针
	decoder   *protocol.StreamDecoder // LTV 协议流式解码器（懒分配 + 全局配额受控）
	createdAt int64                   // 连接建立纳秒时间戳（用于未鉴权超时检测）
	boundUID  atomic.Uint64           // 已认证绑定的用户 ID（原子读写，用于快速鉴权与断连判定）

	lastFrame atomic.Int64 // 最近一次解出完整协议帧的纳秒时间戳（用于空闲超时检测）

	unauthReleased atomic.Bool // 标记该连接的未鉴权配额槽位是否已释放（鉴权或断连严格仅释放一次）
	closed         atomic.Bool // 连接关闭状态标志（通过 CAS 保证 Close 幂等）

	sessMu  sync.RWMutex   // 保护 session 字段的读写锁
	session domain.Session // 当前连接绑定的完整会话信息（含租户、设备、代数与租约截止时间）

	procMu     sync.Mutex    // 保护上行有序处理队列与运行态标志的互斥锁
	procQueue  []queuedFrame // 单连接上行待处理协议帧 FIFO 队列（保证单连接内保序）
	processing bool          // 标记当前是否已有 procLoop 协程正在消费 procQueue

	writeMu    sync.Mutex                // 保护下行写队列、字节计数与刷写态标志的互斥锁
	writeQueue []protocol.ImmutableFrame // 单连接待发送的不可变协议帧队列
	writeBytes int                       // 当前 writeQueue 累计待发送字节数（用于慢客户端背压）
	flushing   bool                      // 标记当前是否已有 flushLoop 协程正在排空 writeQueue
}

type queuedFrame struct {
	frame    protocol.Frame
	deadline time.Time
}

// newConn 初始化一条新的 Gateway 连接运行时对象：未鉴权阶段强制套用小帧上限并接入全局读缓冲配额。
func newConn(id uint64, raw net.Conn, fd int, gw *Gateway) *Conn {
	unauthMax := DefaultMaxUnauthFrameSize // 默认未鉴权单帧上限 4KB，防止匿名连接发 64KB 半包占内存
	var budget *protocol.ReadBufferBudget  // 全网关共享的半包读缓冲总内存预算器
	if gw != nil {
		if gw.cfg.MaxUnauthFrameSize > 0 {
			unauthMax = gw.cfg.MaxUnauthFrameSize // 使用配置覆盖默认未鉴权帧上限
		}
		budget = gw.readBudget // 绑定网关级读缓冲配额器
	}
	dec := protocol.NewStreamDecoder(unauthMax) // 创建懒分配流式解码器（空闲连接 0 字节缓冲）
	dec.SetBudget(budget)                       // 挂载全局读缓冲内存配额保护
	now := time.Now().UnixNano()                // 记录当前纳秒时间作为建连与初始活跃时刻
	c := &Conn{
		id:        id,             // 64 位雪花唯一连接 ID
		raw:       raw,            // 底层 TCP 连接句柄
		fdGuard:   NewFDGuard(fd), // 绑定裸 FD 并发读/关保护器
		gw:        gw,             // 回指所属 Gateway 实例
		decoder:   dec,            // 绑定单连接 LTV 解码器
		createdAt: now,            // 记录建连时间戳（供 5s 未鉴权超时判定）
	}
	c.lastFrame.Store(now) // 初始活跃时间置为建连时刻
	return c
}

// releaseUnauthSlot 幂等归还未鉴权匿名连接配额（鉴权通过或连接关闭时调用，严格仅递减一次）。
func (c *Conn) releaseUnauthSlot() {
	// 通过原子 CAS 保证同一连接无论先鉴权还是先断连，都严格只递减一次 unauthCount
	if c.gw != nil && c.unauthReleased.CompareAndSwap(false, true) {
		c.gw.unauthCount.Add(-1)
	}
}

// ID 返回连接的全局唯一 64 位标识。
func (c *Conn) ID() uint64 { return c.id }

// FDGuard 返回连接对应的文件描述符并发保护器。
func (c *Conn) FDGuard() *FDGuard { return c.fdGuard }

// BoundUID 原子读取当前连接已绑定的用户 ID（未认证时为 0）。
func (c *Conn) BoundUID() uint64 { return c.boundUID.Load() }

// SetSession 将已认证的完整会话写入连接，同步更新原子 boundUID，并放宽解码器至已鉴权帧上限。
func (c *Conn) SetSession(sess domain.Session) {
	c.sessMu.Lock()               // 持写锁原子替换完整会话对象
	c.session = sess              // 写入权威会话（含 Token 解出的 AppID、Generation、LeaseUntilMs）
	c.sessMu.Unlock()             // 尽早释放写锁
	c.boundUID.Store(sess.UserID) // 同步更新无锁原子 UID 供热路径快速核验

	if sess.UserID > 0 { // 认证成功转为正式用户连接
		c.releaseUnauthSlot() // 归还匿名未鉴权连接配额槽位
		if c.gw != nil {
			c.decoder.SetMaxSize(c.gw.cfg.MaxAuthedFrameSize) // 放宽单帧上限到已鉴权业务阈值
		}
	}
	if c.gw != nil && c.gw.guilds != nil { // 若启用了热点公会订阅，通知本地在线索引更新
		c.gw.guilds.changed(c.id, domain.NewUserKey(sess.AppID, sess.UserID), c)
	}
}

// SetBoundUID 仅更新连接绑定的用户 ID 与 ConnID（兼容轻量绑定路径）。
func (c *Conn) SetBoundUID(uid uint64) {
	c.sessMu.Lock()         // 持写锁更新会话 UID 与 ConnID
	c.session.UserID = uid  // 写入绑定用户 ID
	c.session.ConnID = c.id // 对齐连接 ID
	c.sessMu.Unlock()       // 释放写锁
	c.boundUID.Store(uid)   // 同步原子 UID
	if uid > 0 {
		c.releaseUnauthSlot() // 归还未鉴权名额
		if c.gw != nil {
			c.decoder.SetMaxSize(c.gw.cfg.MaxAuthedFrameSize) // 放宽解码器上限
		}
	}
}

// SessionGeneration 返回当前连接会话的代数（Generation），用于踢人时的代数围栏比对。
func (c *Conn) SessionGeneration() uint64 {
	c.sessMu.RLock()            // 持读锁安全读取会话代数
	gen := c.session.Generation // 拷贝代数值
	c.sessMu.RUnlock()          // 释放读锁
	return gen
}

// SessionSnapshot 并发安全地返回当前连接会话的值拷贝快照。
func (c *Conn) SessionSnapshot() domain.Session {
	c.sessMu.RLock()   // 持读锁拷贝整个 Session 结构体
	sess := c.session  // 值拷贝，锁外可安全只读使用
	c.sessMu.RUnlock() // 释放读锁
	return sess
}

// ActiveSession 校验连接未关闭、已完成认证且本地会话租约尚未过期，有效时返回会话快照。
func (c *Conn) ActiveSession(nowMs int64) (domain.Session, bool) {
	if c.closed.Load() { // 原子快判：连接已关闭直接拒绝
		return domain.Session{}, false
	}
	c.sessMu.RLock()      // 持读锁获取会话快照
	sess := c.session     // 拷贝当前会话
	c.sessMu.RUnlock()    // 释放读锁
	if sess.UserID == 0 { // 尚未通过鉴权绑定用户，拒绝放行
		return domain.Session{}, false
	}
	// 本地租约截止时间已过，说明连续未能从 State 续上租约，拒绝继续放行任何业务帧
	if sess.LeaseUntilMs > 0 && nowMs > sess.LeaseUntilMs {
		return domain.Session{}, false
	}
	return sess, true // 会话有效，返回权威快照
}

// extendLeaseIfMatch 在会话代数匹配且新租约更晚时，单调推进本地会话的 LeaseUntilMs。
func (c *Conn) extendLeaseIfMatch(gen uint64, newLeaseUntilMs int64) {
	c.sessMu.Lock() // 持写锁校验并单调推进租约
	// 仅当已认证、代数一致（防旧续租回包覆盖新重登会话）且新截止时间更晚时才更新
	if c.session.UserID > 0 && (gen == 0 || c.session.Generation == gen) && newLeaseUntilMs > c.session.LeaseUntilMs {
		c.session.LeaseUntilMs = newLeaseUntilMs
	}
	c.sessMu.Unlock() // 释放写锁
}

// Enqueue 将不可变下行帧追加到单连接写队列；若触发慢客户端队列上限则直接背压断连，否则按需拉起 flushLoop。
func (c *Conn) Enqueue(frame protocol.ImmutableFrame) bool {
	return c.enqueueFor(frame, domain.UserKey{}, 0) // 不指定用户代数校验，直接走统一入队逻辑
}

// enqueueFor 在可选的“目标用户 + 会话代数 + 租约有效期”核验下将下行帧压入写队列：
// 核验与入队在 sessMu.RLock 内原子衔接，避免验证通过到入队之间发生顶号重绑；
// 若触发慢连接背压断开，则务必在释放 sessMu 之后调用 Close，防止与 Close 内取快照或改锁死锁。
func (c *Conn) enqueueFor(frame protocol.ImmutableFrame, user domain.UserKey, generation uint64) bool {
	if c.closed.Load() { // 锁外快判：连接已关直接丢弃，省一次抢锁
		return false
	}
	if user.UserID != 0 { // 热点公会等需要强防串户的路径，入队前必须锁住会话身份核验
		c.sessMu.RLock()
		s := c.session
		// 核验 UID、规范化租户 AppID、会话代数 Generation 与本地租约均有效，否则拒绝入队
		if s.UserID != user.UserID || domain.NormalizeAppID(s.AppID) != user.AppID || s.Generation != generation || (s.LeaseUntilMs > 0 && time.Now().UnixMilli() > s.LeaseUntilMs) {
			c.sessMu.RUnlock()
			return false
		}
	}
	accepted, slow, flush := c.queueFrame(frame) // 在 writeMu 内检查背压上限并压入单连接写队列
	if user.UserID != 0 {
		c.sessMu.RUnlock() // 释放会话读锁后再执行后续慢连接关闭，严防死锁
	}
	if slow { // 触发 256KiB / 256 帧慢客户端背压上限：计入指标并主动踢断保整机
		c.gw.droppedSlowConns.Add(1)
		c.Close()
	}
	if flush { // 队列从空变非空：按需懒启动 1 个短生命周期 flushLoop 刷写网卡
		go c.flushLoop()
	}
	return accepted
}

// queueFrame 在 writeMu 锁内执行二次关闭检查、双维背压判断、入队及懒启动 flushLoop 标志切换。
func (c *Conn) queueFrame(frame protocol.ImmutableFrame) (accepted, slow, flush bool) {
	c.writeMu.Lock()         // 加写队列互斥锁
	defer c.writeMu.Unlock() // 返回前释放锁
	if c.closed.Load() {     // 双重检查：防止等锁期间连接被 Close 塞入孤儿帧
		return false, false, false
	}
	// 双维背压校验：超过 256 帧（防小包撑爆切片）或超过 256KiB（防大包撑爆内存）即判定为慢客户端
	if len(c.writeQueue) >= MaxWriteQueueItems || c.writeBytes+frame.Len() > MaxWriteQueueBytes {
		return false, true, false // 返回 slow=true，由外层解锁后执行 Close
	}
	c.writeQueue = append(c.writeQueue, frame) // 追加不可变帧引用（零拷贝）
	c.writeBytes += frame.Len()                // 累加待写队列总字节数
	flush = !c.flushing                        // 仅当当前没有 flushLoop 运行时才需要拉起新协程
	c.flushing = true                          // 置位运行中标志，保证单连接最多 1 个写协程严格保序
	return true, false, flush
}

// flushLoop 批量摘取单连接写队列并依次刷写到底层 TCP 连接，兼顾低锁竞争与单连接写保序。
func (c *Conn) flushLoop() {
	for {
		c.writeMu.Lock() // 加锁摘取当前待写批次
		// 连接已关闭或队列已排空：复位 flushing 标志并退出协程释放协程栈（空闲连接 0 写协程）
		if c.closed.Load() || len(c.writeQueue) == 0 {
			c.flushing = false
			c.writeMu.Unlock()
			return
		}
		// 换批无锁写出：一次性把切片指针摘走并清零原队列，立刻解锁避免网络 I/O 阻塞上游 Enqueue
		batch := c.writeQueue
		c.writeQueue = nil
		c.writeBytes = 0
		c.writeMu.Unlock()

		for _, frame := range batch { // 逐帧按序写出本批不可变帧
			if c.closed.Load() { // 写批途中若连接已关闭直接退出
				return
			}
			// 为单帧设置 20s 写超时防死链，随后循环写完整个帧字节
			_ = c.raw.SetWriteDeadline(time.Now().Add(DefaultWriteTimeout))
			n, err := writeFull(c.raw, frame.Bytes())
			if n > 0 {
				c.gw.egressBytes.Add(int64(n)) // 累加网关出口字节数，供 Navigator 带宽权重折扣使用
			}
			// 写入出错（超时/对端复位/断链）时主动关闭连接并结束刷写循环
			if err != nil {
				c.Close()
				return
			}
		}
	}
}

// writeFull 循环写入直到 data 全部发送完毕或遇到底层 I/O 错误，防止短写（short write）破坏帧边界。
func writeFull(w net.Conn, data []byte) (int, error) {
	total := 0              // 已成功写入的累计字节数
	for total < len(data) { // 只要还有未写完的剩余字节就继续循环
		n, err := w.Write(data[total:]) // 尝试写出剩余切片
		total += n                      // 累加本次写入字节数
		if err != nil {                 // 遇到 I/O 错误立即返回已写字节与错误
			return total, err
		}
	}
	return total, nil // 完整写出全部字节
}

// Close 是连接的唯一合法关闭入口：严禁任何业务或 Reactor 代码绕过 Close 直接调用 raw.Close()。
func (c *Conn) Close() {
	c.closeWithFinalFrame(protocol.ImmutableFrame{}) // 不附带终结通知帧，直接走统一幂等关闭流程
}

// closeWithFinalFrame 幂等关闭连接：先解绑 epoll 与失效 FD，再尽力冲刷待发帧与终结通知帧，最后关闭底层句柄并注销路由。
func (c *Conn) closeWithFinalFrame(finalFrame protocol.ImmutableFrame) {
	// 通过原子 CAS 保证整套关闭清理逻辑最多只执行一次（高并发下多次 Close 安全幂等）
	if !c.closed.CompareAndSwap(false, true) {
		return
	}
	// 第一步：持 fdMu 执行 EPOLL_CTL_DEL 并将 fd 置为 -1，确保后续 raw.Close() 归还内核句柄前已无任何协程能读/改旧 fd
	c.fdGuard.DetachAndInvalidate()

	// 原子清零 boundUID 并记录关闭前是否已认证及会话快照（供后续异步通知 State 执行 10s 重连宽限解绑）
	atMs := time.Now().UnixMilli()
	hadAuth := c.boundUID.Swap(0) > 0
	sessSnap := c.SessionSnapshot()

	// 摘取尚未发出的写队列并清空计数，释放原队列内存引用
	c.writeMu.Lock()
	pendingWrites := c.writeQueue
	c.writeQueue = nil
	c.writeBytes = 0
	c.writeMu.Unlock()

	// 清空尚未处理的上行帧队列，阻止 procLoop 继续向 Worker 派发新业务
	c.procMu.Lock()
	c.procQueue = nil
	c.procMu.Unlock()

	// 释放解码器残留半包缓冲，立即归还全局读缓冲配额
	c.decoder.Release()

	// 在 200ms 短超时内尽力把残留回包帧与踢人通知帧（CmdKickNotice）刷给客户端，随后关闭底层 TCP 连接
	if c.raw != nil {
		if len(pendingWrites) > 0 || finalFrame.Len() > 0 {
			_ = c.raw.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
			for _, pf := range pendingWrites {
				if _, err := writeFull(c.raw, pf.Bytes()); err != nil {
					break // 写失败说明连接已彻底不可达，放弃后续冲刷
				}
			}
			if finalFrame.Len() > 0 {
				_, _ = writeFull(c.raw, finalFrame.Bytes()) // 尽力写出踢线通知帧
			}
		}
		_ = c.raw.Close() // 关闭底层 TCP 连接并唤醒可能阻塞的 Write/Read
	}
	// 从 Gateway 连接表/房间表摘除连接，并按需异步通知 State 控制面
	c.gw.unregisterConn(c.id, hadAuth, sessSnap, atMs)
}

// Gateway 承载长连接和本地房间索引，并为解码缓冲提供网关级配额。
type Gateway struct {
	disconnects *disconnect.Queue
	registered  sync.WaitGroup // Stop 等待并发 Close 完成最后一次断线入队

	guilds     *guildSubscriptions        // 可选热点公会本地订阅管理器（cfg.HotGuilds 为 true 时启用）
	cfg        Config                     // Gateway 启动配置与各类保护上限
	idGen      *snowflake.Generator       // 64 位雪花连接 ID 生成器（全局唯一不复用）
	cb         StateControl               // 指向 State 控制面的 RPC 客户端或内存实现
	bizMu      sync.RWMutex               // 保护 biz 业务路由指针热替换的读写锁
	biz        domain.BizRouter           // 指向下游 IM Worker 的业务路由接口
	bizSem     chan struct{}              // 节点级并发调用业务层的有界信号量通道
	blocks     *roomwire.BlockCache       // 大群内容寻址路由块（Roomwire）本地 O(1) LRU 缓存
	readBudget *protocol.ReadBufferBudget // 全网关半包读缓冲总内存配额器

	unauthCount atomic.Int64 // 当前未鉴权匿名连接的原子计数（防匿名连接打爆内存）

	mu       sync.RWMutex                   // 保护连接表与本地房间双向索引的读写锁
	conns    map[uint64]*Conn               // 64 位 connID -> 连接对象映射表
	rooms    map[string]map[uint64]*Conn    // 直播间房间键 -> 本机已入房连接集合的正排索引
	connRoom map[uint64]map[string]struct{} // connID -> 已加入房间集合的反向索引（断连 O(房间数) 清理）

	ln               net.Listener // 公网 TCP 监听器句柄
	addr             atomic.Value // 实际绑定后的监听地址字符串（端口为 :0 时保存系统分配端口）
	draining         atomic.Bool  // 优雅停机排空标志（置位后拒绝新连接注册）
	egressBytes      atomic.Int64 // 累计已写出到 TCP 网卡的下行总字节数
	lastEgressSample atomic.Int64 // 上一次 SnapshotNode 采样时的下行总字节数
	lastSampleTime   atomic.Int64 // 上一次 SnapshotNode 采样时的纳秒时间戳
	droppedSlowConns atomic.Int64 // 因写队列触发背压而被主动断开的慢连接累计总数

	ctx    context.Context    // 网关全局生命周期上下文
	cancel context.CancelFunc // 停机取消函数，用于广播通知所有后台协程退出
	wg     sync.WaitGroup     // 追踪所有后台常驻协程（epoll/accept/巡检/续租/公会）的等待组
}

// deriveGatewayNodeID 在配置未指定 NodeID 时，由 SvcID 与 ListenAddr 的 FNV 哈希派生稳定雪花节点号。
// 派生值固定落在 [1,1023]，避免多实例各自随机取号造成雪花 ID 碰撞；仅由 New 调用。
func deriveGatewayNodeID(svcID, listenAddr string) int64 {
	h := fnv.New32a()                  // 创建 FNV-1a 32 位哈希器
	_, _ = h.Write([]byte(svcID))      // 混入网关服务 ID
	_, _ = h.Write([]byte("|"))        // 混入分隔符防拼接歧义
	_, _ = h.Write([]byte(listenAddr)) // 混入监听地址
	return int64(h.Sum32()%1023) + 1   // 映射到雪花算法合法节点号区间 [1, 1023]
}

// New 构造 Gateway：为缺省配置填入保护参数，解析雪花节点 ID，
// 并在未显式提供 BizRouter 时尝试从 StateControl 复用（兼容控制面与业务面二合一部署）。
// 由服务启动引导代码调用；返回的实例尚未监听，需再调用 Start。
func New(cfg Config, cb StateControl) *Gateway {
	if cfg.MaxConn <= 0 {
		cfg.MaxConn = 100000 // 默认单机最大并发连接数 10 万
	}
	if cfg.SafeEgressBudget <= 0 {
		cfg.SafeEgressBudget = 500 * 1024 * 1024 // 默认安全下行出口预算 500MB/s
	}
	if cfg.FrameProgressTimeout <= 0 {
		cfg.FrameProgressTimeout = DefaultFrameProgressTimeout // 默认完整帧空闲超时 45s
	}
	if cfg.AuthTimeout <= 0 {
		cfg.AuthTimeout = DefaultAuthTimeout // 默认未鉴权超时 5s
	}
	if cfg.MaxUnauthFrameSize <= 0 {
		cfg.MaxUnauthFrameSize = DefaultMaxUnauthFrameSize // 默认未鉴权首帧上限 4KB
	}
	if cfg.MaxAuthedFrameSize <= 0 {
		cfg.MaxAuthedFrameSize = DefaultMaxAuthedFrameSize // 默认已鉴权单帧上限 64KiB-1
	}
	if cfg.MaxUnauthConns <= 0 {
		cfg.MaxUnauthConns = DefaultMaxUnauthConns // 默认最大匿名连接数 5000
	}
	if cfg.MaxTotalReadBufBytes <= 0 {
		cfg.MaxTotalReadBufBytes = DefaultMaxTotalReadBufBytes // 默认全局读缓冲预算 256MiB
	}
	if cfg.LeaseRenewInterval <= 0 {
		cfg.LeaseRenewInterval = DefaultLeaseRenewInterval // 默认续租周期 10s
	}
	if cfg.LeaseRenewBatchSize <= 0 {
		cfg.LeaseRenewBatchSize = DefaultLeaseRenewBatchSize // 默认每批续租 512 条
	}
	if cfg.RoomTokenSecret == "" {
		cfg.RoomTokenSecret = domain.DefaultRoomTokenSecret // 未配置时回退默认开发密钥（生产由 main 拦截）
	}
	if cfg.MaxRoomsPerConn <= 0 {
		cfg.MaxRoomsPerConn = DefaultMaxRoomsPerConn // 默认单连接最多同时加入 8 个直播间
	}
	if cfg.MaxPendingFramesPerConn <= 0 {
		cfg.MaxPendingFramesPerConn = DefaultMaxPendingFramesPerConn // 默认单连接上行排队上限 64 帧
	}
	if cfg.MaxConcurrentBiz <= 0 {
		cfg.MaxConcurrentBiz = DefaultMaxConcurrentBiz // 默认节点级并发下游 RPC 上限 512
	}
	nodeID := cfg.NodeID
	if nodeID <= 0 {
		nodeID = deriveGatewayNodeID(cfg.SvcID, cfg.ListenAddr) // 未显式传节点号时确定性派生
	}

	biz := cfg.Biz
	if biz == nil && cb != nil { // 未单独注入 BizRouter 时，尝试复用实现了 BizRouter 的 StateControl
		if b, ok := cb.(domain.BizRouter); ok {
			biz = b
		}
	}

	ctx, cancel := context.WithCancel(context.Background()) // 初始化网关停机控制上下文
	g := &Gateway{
		cfg:        cfg,                                                    // 保存补齐默认值后的配置
		idGen:      snowflake.New(nodeID),                                  // 初始化雪花连接 ID 生成器
		cb:         cb,                                                     // 保存 State 控制面接口
		biz:        biz,                                                    // 保存下游业务路由接口
		bizSem:     make(chan struct{}, cfg.MaxConcurrentBiz),              // 创建有界业务并发信号量
		blocks:     roomwire.NewBlockCache(cfg.BlockCacheCapacity),         // 创建 Roomwire 路由块 LRU 缓存
		readBudget: protocol.NewReadBufferBudget(cfg.MaxTotalReadBufBytes), // 创建全网关读缓冲总预算器
		conns:      make(map[uint64]*Conn),                                 // 初始化连接表
		rooms:      make(map[string]map[uint64]*Conn),                      // 初始化房间正排表
		connRoom:   make(map[uint64]map[string]struct{}),                   // 初始化连接-房间反排表
		ctx:        ctx,                                                    // 绑定生命周期上下文
		cancel:     cancel,                                                 // 绑定取消函数
	}
	if cb != nil {
		g.disconnects = disconnect.New("gateway disconnect", 4, g.reportDisconnects)
	}
	g.lastSampleTime.Store(time.Now().UnixNano()) // 初始化带宽采样基准时刻
	if cfg.HotGuilds {
		g.guilds = newGuildSubscriptions() // 按配置开启热点公会订阅管理器
	}
	return g
}

// SetBizRouter 在写锁内热替换下游业务路由，供运行期重配置或降级切换使用。
func (g *Gateway) SetBizRouter(biz domain.BizRouter) {
	g.bizMu.Lock()   // 加写锁保护路由指针替换
	g.biz = biz      // 写入新业务路由
	g.bizMu.Unlock() // 释放写锁
}

// getBizRouter 在读锁内取出业务路由快照，由 handleBizFrame 在派发业务帧前调用。
func (g *Gateway) getBizRouter() domain.BizRouter {
	g.bizMu.RLock()   // 加读锁读取路由指针
	b := g.biz        // 拷贝接口值
	g.bizMu.RUnlock() // 释放读锁
	return b
}

// GatewayID 返回本接入节点的服务标识 SvcID。
func (g *Gateway) GatewayID() string { return g.cfg.SvcID }

// Addr 返回实际监听地址：优先取启动时写入的原子快照，未启动时回退到配置的 ListenAddr。
func (g *Gateway) Addr() string {
	v := g.addr.Load() // 原子读取实际监听地址
	if v == nil {      // 尚未调用 Start，返回配置中的地址
		return g.cfg.ListenAddr
	}
	return v.(string) // 返回真实绑定后的地址（含自动分配端口）
}

// Start 绑定监听端口、拉起帧进度扫描器与租约续租协程，并启动 accept/reactor 事件循环。
// 由服务启动引导代码调用；各循环均以 goroutine 运行，Start 立即返回。
func (g *Gateway) Start() error {
	ln, err := net.Listen("tcp", g.cfg.ListenAddr) // 绑定并开始监听公网 TCP 端口
	if err != nil {
		return err // 端口占用或权限不足直接报错返回
	}
	g.ln = ln                        // 保存监听器句柄供 Stop 关闭
	g.addr.Store(ln.Addr().String()) // 原子发布实际监听地址

	g.wg.Add(1)
	go g.scanFrameProgress() // 拉起 1 秒巡检协程（负责完整帧超时、未鉴权超时与本地租约过期止损）

	if g.cb != nil {
		g.wg.Add(1)
		go g.renewLeasesLoop() // 拉起分批平滑续租循环协程（默认每 10s 向 State 刷新 30s 租约）
	}

	if g.guilds != nil {
		g.wg.Add(1)
		go g.runGuildSubscriptions() // 拉起热点公会目录同步与本地订阅刷新协程
	}
	return g.serveListener(ln) // 启动 Linux EPOLLONESHOT Reactor（或降级标准 TCP 监听）
}

// Stop 置位排空标志并取消上下文，关闭监听器与全部在线连接，最后等待后台协程退出。
// 由服务关停流程调用；先置 draining 可阻止停机过程中新连接趁机注册。
func (g *Gateway) Stop() {
	g.draining.Store(true) // 置位排空标志，令注册发现摘流并拒绝新连接进入 registerConn
	g.cancel()             // 取消全局上下文，通知所有后台循环优雅退出
	if g.ln != nil {
		_ = g.ln.Close() // 关闭监听器打断阻塞的 Accept()
	}
	g.mu.RLock() // 持读锁快照全部在线连接指针（严禁在锁内调 Close 防死锁）
	all := make([]*Conn, 0, len(g.conns))
	for _, c := range g.conns {
		all = append(all, c)
	}
	g.mu.RUnlock() // 释放读锁后再逐条关闭
	for _, c := range all {
		c.Close() // 幂等关闭连接、释放 FD 与读缓冲并通知 State
	}
	g.wg.Wait() // 阻塞等待所有后台协程彻底退出
	g.registered.Wait()
	g.disconnects.Stop()
}

// registerConn 通过排空、总连接数与未鉴权连接数检查后登记连接。
func (g *Gateway) registerConn(raw net.Conn, fd int) (*Conn, error) {
	g.mu.Lock()                                                    // 加写锁保护连接表注册
	defer g.mu.Unlock()                                            // 返回时解锁
	if g.draining.Load() || int64(len(g.conns)) >= g.cfg.MaxConn { // 正在停机排空或达到总连接上限直接拒绝
		return nil, ErrGatewayOverloaded
	}
	if g.unauthCount.Add(1) > g.cfg.MaxUnauthConns { // 匿名未鉴权连接数触顶则回滚计数并拒绝（防 DoS）
		g.unauthCount.Add(-1)
		return nil, ErrGatewayOverloaded
	}
	id := uint64(g.idGen.Next()) // 分配 64 位全局唯一雪花 connID
	c := newConn(id, raw, fd, g) // 构造连接运行时对象（默认套用 4KB 未鉴权帧上限）
	g.registered.Add(1)
	g.conns[id] = c              // 写入连接表
	return c, nil
}

// unregisterConn 在同一把锁下摘除连接和房间索引，锁外通知 State。
func (g *Gateway) unregisterConn(connID uint64, hadAuth bool, sess domain.Session, atMs int64) {
	g.mu.Lock() // 加写锁原子摘除连接与所有房间订阅关系
	c, ok := g.conns[connID]
	if ok {
		delete(g.conns, connID)                  // 从连接表移除
		for roomID := range g.connRoom[connID] { // 遍历该连接加入过的所有本地房间
			delete(g.rooms[roomID], connID) // 从房间正排表移除该连接
			if len(g.rooms[roomID]) == 0 {  // 房间已空时连房间键一并清理防空壳泄漏
				delete(g.rooms, roomID)
			}
		}
		delete(g.connRoom, connID) // 删除连接的反向房间索引
	}
	g.mu.Unlock() // 释放锁后再做通知和 RPC，绝不持锁阻塞

	if ok {
		defer g.registered.Done()
		c.releaseUnauthSlot()           // 若连接未完成鉴权即断开，归还匿名连接配额槽位
		if g.guilds != nil && hadAuth { // 若此前已认证且启用了热点公会，通知更新在线索引
			g.guilds.changed(connID, domain.UserKey{}, nil)
		}
	}

	if ok && hadAuth && g.cb != nil { // 已认证连接断开时，异步通知 State 开启 10s 重连宽限期
		sess.GatewayID = g.cfg.SvcID // 补全网关实例 ID
		sess.ConnID = connID         // 补全连接 ID
		g.disconnects.Push(disconnect.Event{Session: sess, AtMs: atMs})
	}
}

// dispatchFrame 做首轮分流：Ping 在本地直接回 Pong，其余帧进入单连接有序处理队列。
// 由 handleEpollRead 与 readLoop 在解帧后逐帧调用。
func (g *Gateway) dispatchFrame(c *Conn, f protocol.Frame) {
	switch f.Cmd {
	case protocol.CmdPing: // 心跳帧完全在 Gateway 本地消化，0 RPC 不打扰 State/Worker
		// 携带 requestID 时原样回传，便于新版 SDK 把 Pong 关联到对应 Ping 请求
		if id := protocol.RequestID(f.Payload); id != 0 {
			g.replyJSON(c, protocol.CmdPong, struct{}{}, nil, id)
		} else if pong, err := protocol.Encode(protocol.CmdPong, nil); err == nil { // 兼容旧客户端空载荷 Pong
			_ = c.Enqueue(pong)
		}
	default: // 鉴权、重连、发消息、补拉、进退房等全部进入单连接 FIFO 队列有序处理
		g.enqueueProcFrame(c, f)
	}
}

// enqueueProcFrame 把业务帧压入单连接 FIFO 队列，借 processing 标志实现单飞：已有循环在跑则不重复拉起。
// 由 dispatchFrame 调用；待处理帧超 MaxPendingFramesPerConn 时判定连接失控并关闭。
func (g *Gateway) enqueueProcFrame(c *Conn, f protocol.Frame) {
	pending := queuedFrame{frame: f}
	if f.Cmd == protocol.CmdUplinkMsg {
		pending.deadline = time.Now().Add(DefaultUplinkBudget)
	}
	if c.closed.Load() { // 锁外快判：已关连接不再受理新上行帧
		return
	}
	c.procMu.Lock()      // 加单连接上行队列锁
	if c.closed.Load() { // 锁内复查防并发关闭塞入孤儿帧
		c.procMu.Unlock()
		return
	}
	if len(c.procQueue) >= g.cfg.MaxPendingFramesPerConn { // 上行积压超 64 帧判定为恶意泛洪或失控连接
		c.procMu.Unlock() // 先解锁再 Close 防重入死锁
		c.Close()
		return
	}
	c.procQueue = append(c.procQueue, pending) // 压入单连接上行 FIFO 队列尾部
	needStart := !c.processing                 // 仅当当前没有消费协程在跑时才拉起一个（单飞保序）
	if needStart {
		c.processing = true
	}
	c.procMu.Unlock() // 释放锁

	if needStart { // 按需懒启动单连接上行消费协程
		go g.runConnProcLoop(c)
	}
}

// runConnProcLoop 逐帧出队并在 bizSem 信号量内调用业务层，队列空时复位 processing 并退出协程。
// 由 enqueueProcFrame 按需拉起；bizSem 限制整个节点的并发业务调用，避免压垮下游 Worker。
func (g *Gateway) runConnProcLoop(c *Conn) {
	for {
		c.procMu.Lock()                               // 持锁从队头取一帧
		if c.closed.Load() || len(c.procQueue) == 0 { // 连接已关或队列已空：复位单飞标志并退出协程
			c.processing = false
			c.procMu.Unlock()
			return
		}
		pending := c.procQueue[0]      // 取出队头待处理帧
		c.procQueue[0] = queuedFrame{} // 置空槽位释放 Payload 字节切片引用
		c.procQueue = c.procQueue[1:]  // 推进队头指针
		if len(c.procQueue) == 0 {     // 队列已空时释放底层数组
			c.procQueue = nil
		}
		c.procMu.Unlock() // 释放队列锁，锁外等待信号量与执行 RPC

		if !g.processQueuedFrame(c, pending) {
			return
		}
	}
}

// processQueuedFrame 让排队、等待并发许可和 Worker 调用共用同一个发送截止时间。
func (g *Gateway) processQueuedFrame(c *Conn, pending queuedFrame) bool {
	ctx := g.ctx
	if !pending.deadline.IsZero() {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, pending.deadline)
		defer cancel()
	}

	select {
	case g.bizSem <- struct{}{}:
		// 如果许可和截止时间同时就绪，select 仍可能选中许可。
		if ctx.Err() == nil {
			g.processOrderedFrame(ctx, c, pending.frame)
			<-g.bizSem
			return true
		}
		<-g.bizSem
	case <-ctx.Done():
	}
	if g.ctx.Err() != nil {
		return false
	}
	var req domain.UplinkMsg
	_ = json.Unmarshal(pending.frame.Payload, &req)
	g.correlatedReply(c, pending.frame.Payload)(protocol.CmdUplinkAck, domain.UplinkAck{
		Code: 503, Message: "uplink deadline exceeded before worker dispatch", ClientMsgID: req.ClientMsgID,
	}, nil)
	return true
}

// processOrderedFrame 按序处理一帧：登录/重连/房间帧在本地处理，其余业务帧先过 ActiveSession 校验。
// 由 processQueuedFrame 在信号量内调用；租约过期或未认证直接回 401 并关闭连接。
func (g *Gateway) processOrderedFrame(ctx context.Context, c *Conn, f protocol.Frame) {
	if c.closed.Load() { // 连接已关直接跳过
		return
	}
	switch f.Cmd {
	case protocol.CmdVerifyReq: // 首包登录鉴权帧 -> 调 State 验签并绑定路由
		g.handleVerifyFrame(c, f.Payload)
	case protocol.CmdReconnectReq: // 宽限期重连帧 -> 调 State 核验 prev_conn_id 接管租约
		g.handleReconnectFrame(c, f.Payload)
	case protocol.CmdJoinRoom: // 进直播间帧 -> Gateway 本机验票登记
		g.handleJoinRoomFrame(c, f.Payload)
	case protocol.CmdLeaveRoom: // 退直播间帧 -> Gateway 本机摘除
		g.handleLeaveRoomFrame(c, f.Payload)
	default: // 其余均为业务帧（发消息/补拉/对账/已读/撤回）：必须先核验本地有效会话与租约
		sess, ok := c.ActiveSession(time.Now().UnixMilli())
		if !ok { // 未鉴权或本地 30s 租约已过期：回 401 踢断连接
			g.replyJSONSafe(c, protocol.CmdVerifyAck, domain.VerifyAck{
				Code:    401,
				Message: "unauthenticated or session lease expired",
			}, nil)
			c.Close()
			return
		}
		g.handleBizFrame(ctx, c, sess, f) // 携带权威会话快照直连下游 Worker 处理
	}
}

// handleVerifyFrame 解析首包登录请求，委托 StateControl.VerifySession 校验令牌并在成功时写入会话。
// 由 processOrderedFrame 调用；reply 闭包会带回客户端 requestID。
func (g *Gateway) handleVerifyFrame(c *Conn, payload []byte) {
	reply := g.correlatedReply(c, payload) // 提取客户端 requestID 构造带关联编号的回包闭包
	if g.cb == nil {                       // 未配置 State 控制面时无法鉴权，直接关闭连接
		c.Close()
		return
	}
	var req domain.VerifyReq // 解析首包鉴权请求 JSON
	if err := json.Unmarshal(payload, &req); err != nil {
		reply(protocol.CmdVerifyAck, domain.VerifyAck{Code: 400, Message: "invalid verify payload"}, nil)
		return
	}
	ack, sess, err := g.cb.VerifySession(g.ctx, g, c.id, req) // 调 State 验签 Token 并在 Redis 原子绑定设备路由
	if err != nil {
		reply(protocol.CmdVerifyAck, domain.VerifyAck{Code: 503, Message: "state unavailable: " + err.Error()}, nil)
		return
	}
	if ack.Code == 0 { // 鉴权成功：先在 Gateway 本地保存权威 Session（并放宽解码器上限），再给客户端回 ACK
		if sess.WorkerSvcID == "" && req.WorkerSvcID != "" {
			sess.WorkerSvcID = req.WorkerSvcID // 保留客户端携带的亲和 Worker 实例标识
		}
		c.SetSession(sess) // 写入本地会话、归还未鉴权名额并触发热点公会索引更新
	}
	reply(protocol.CmdVerifyAck, ack, nil) // 向客户端回写鉴权结果（含分配的 ConnID 与 Generation）
}

// handleReconnectFrame 委托 StateControl.ReconnectSession 恢复断线会话，成功后覆盖本地会话快照。
// 由 processOrderedFrame 调用；与登录帧一样按 requestID 回包。
func (g *Gateway) handleReconnectFrame(c *Conn, payload []byte) {
	reply := g.correlatedReply(c, payload) // 构造关联原 requestID 的回包闭包
	if g.cb == nil {
		c.Close()
		return
	}
	var req domain.ReconnectReq // 解析重连请求（含 prev_conn_id）
	if err := json.Unmarshal(payload, &req); err != nil {
		reply(protocol.CmdReconnectAck, domain.VerifyAck{Code: 400, Message: "invalid reconnect payload"}, nil)
		return
	}
	ack, sess, err := g.cb.ReconnectSession(g.ctx, g, c.id, req) // 调 State 核验宽限租约并尝试接管路由
	if err != nil {
		reply(protocol.CmdReconnectAck, domain.VerifyAck{Code: 503, Message: "state unavailable: " + err.Error()}, nil)
		return
	}
	if ack.Code == 0 { // 重连接管成功：保存新权威 Session（含新 ConnID、Generation 与租约截止时间）
		if sess.WorkerSvcID == "" && req.WorkerSvcID != "" {
			sess.WorkerSvcID = req.WorkerSvcID
		}
		c.SetSession(sess)
	}
	reply(protocol.CmdReconnectAck, ack, nil) // 回写重连响应（成功复用宽限期时 Message 为 reused_lease）
}

// handleBizFrame 把已认证的业务帧解包后转交 BizRouter，并把 ack 回写客户端。
// 由 processOrderedFrame 调用；业务层判定会话失效或用户被封时立即带踢人通知关闭连接。
func (g *Gateway) handleBizFrame(ctx context.Context, c *Conn, sess domain.Session, f protocol.Frame) {
	reply := g.correlatedReply(c, f.Payload) // 提取请求中的 requestID 用于回包配对
	biz := g.getBizRouter()                  // 获取下游 Worker 业务路由接口快照
	if biz == nil {
		return
	}
	switch f.Cmd {
	case protocol.CmdUplinkMsg: // 上行聊天消息
		var req domain.UplinkMsg
		if err := json.Unmarshal(f.Payload, &req); err != nil {
			reply(protocol.CmdUplinkAck, domain.UplinkAck{Code: 400, Message: "bad uplink payload"}, nil)
			return
		}
		// 生产租户隔离模式下，频道（直播间）发言必须先验票入房，防止未订阅用户越权广播
		if g.cfg.RequireTenantRoomAccess && req.ConvType == domain.ConvTypeChannel {
			g.mu.RLock()
			_, joined := g.connRoom[c.id][domain.ScopedConvID(sess.AppID, req.ConvID)]
			g.mu.RUnlock()
			if !joined {
				reply(protocol.CmdUplinkAck, domain.UplinkAck{Code: 403, Message: "join the room before publishing", ClientMsgID: req.ClientMsgID}, nil)
				return
			}
		}
		ack := biz.HandleUplink(ctx, sess, req) // 直连 Worker 受理消息（幂等占位 + 写 Kafka）
		reply(protocol.CmdUplinkAck, ack, domain.UplinkAck{
			Code: 500, Message: "ack frame encode failed", ClientMsgID: req.ClientMsgID,
		})
		if ack.Code == 401 || (ack.Code == 403 && ack.Message == "user is banned") { // 会话失效或账号被封：立即发踢线帧并断开
			g.kickRevokedAfterBiz(c, ack.Code, ack.Message)
		}

	case protocol.CmdSyncReq: // 单会话固定高水位分页增量补拉
		var req domain.SyncReq
		if err := json.Unmarshal(f.Payload, &req); err != nil {
			reply(protocol.CmdSyncAck, domain.SyncAck{Code: 400, Message: "bad sync payload"}, nil)
			return
		}
		ack := biz.HandleSync(g.ctx, sess, req) // 直连 Worker 从 MongoDB 分桶按权限边界拉取历史
		reply(protocol.CmdSyncAck, ack, domain.SyncAck{
			Code: 500, Message: "sync response exceeds max LTV frame size", ConvID: req.ConvID,
		})
		if ack.Code == 401 || (ack.Code == 403 && ack.Message == "user is banned") {
			g.kickRevokedAfterBiz(c, ack.Code, ack.Message)
		}

	case protocol.CmdSyncConvsReq: // 全会话目录与水位分页对账
		var req domain.SyncConvsReq
		if err := json.Unmarshal(f.Payload, &req); err != nil {
			reply(protocol.CmdSyncConvsAck, domain.SyncConvsAck{Code: 400, Message: "bad sync_convs payload"}, nil)
			return
		}
		ack := biz.HandleSyncConvs(g.ctx, sess, req) // 直连 Worker 按键集分页返回各会话水位与预览
		reply(protocol.CmdSyncConvsAck, ack, domain.SyncConvsAck{
			Code: 500, Message: "sync_convs response exceeds max LTV frame size",
		})
		if ack.Code == 401 || (ack.Code == 403 && ack.Message == "user is banned") {
			g.kickRevokedAfterBiz(c, ack.Code, ack.Message)
		}

	case protocol.CmdReadReport: // 客户端已读位点上报
		var req domain.ReadReportReq
		if err := json.Unmarshal(f.Payload, &req); err != nil {
			reply(protocol.CmdReadAck, domain.ReadReportAck{Code: 400}, nil)
			return
		}
		ack := biz.HandleReadReport(g.ctx, sess, req) // 直连 Worker 单调推进已读水位并触发多端已读同步
		reply(protocol.CmdReadAck, ack, domain.ReadReportAck{Code: 500, ConvID: req.ConvID})
		if ack.Code == 401 {
			g.kickRevokedAfterBiz(c, ack.Code, "session revoked")
		}

	case protocol.CmdRecallReq: // 客户端撤回消息（2 分钟窗口内）
		var req domain.RecallReq
		if err := json.Unmarshal(f.Payload, &req); err != nil {
			reply(protocol.CmdRecallAck, domain.RecallAck{Code: 400, Message: "bad recall payload"}, nil)
			return
		}
		ack := biz.HandleRecall(g.ctx, sess, req) // 直连 Worker 校验发送者/窗口并落撤回 Outbox
		reply(protocol.CmdRecallAck, ack, domain.RecallAck{
			Code: 500, Message: "recall ack encode failed", ConvID: req.ConvID,
		})
		if ack.Code == 401 || (ack.Code == 403 && ack.Message == "user is banned") {
			g.kickRevokedAfterBiz(c, ack.Code, ack.Message)
		}
	}
}

// kickRevokedAfterBiz 把踢人通知作为终结帧随关闭一并刷出，保证通知在断连前送达。
// 由 handleBizFrame 各业务分支在收到 401/封禁时调用。
func (g *Gateway) kickRevokedAfterBiz(c *Conn, code int32, reason string) {
	raw, _ := json.Marshal(domain.KickNotice{Code: code, Reason: reason}) // 序列化踢线原因
	kf, _ := protocol.Encode(protocol.CmdKickNotice, raw)                 // 编码为不可变踢线帧
	c.closeWithFinalFrame(kf)                                             // 附带踢线帧关闭连接
}

// handleJoinRoomFrame 校验会话与房间令牌，并在配额内完成本地房间订阅后回 ACK。
// 由 processOrderedFrame 调用；优先校验租户级令牌，非强制模式下回退旧令牌以兼容老客户端。
func (g *Gateway) handleJoinRoomFrame(c *Conn, payload []byte) {
	reply := g.correlatedReply(c, payload) // 提取 requestID 构造回包闭包
	var req domain.JoinRoomReq             // 解析进房请求
	if err := json.Unmarshal(payload, &req); err != nil || req.RoomID == "" {
		reply(protocol.CmdJoinRoomAck, domain.JoinRoomAck{
			Code: 400, Message: "invalid join_room request", RoomID: req.RoomID,
		}, nil)
		return
	}
	sess, ok := c.ActiveSession(time.Now().UnixMilli()) // 核验连接已鉴权且租约有效
	if !ok {
		reply(protocol.CmdJoinRoomAck, domain.JoinRoomAck{
			Code: 401, Message: "unauthenticated connection", RoomID: req.RoomID,
		}, nil)
		return
	}
	now := time.Now()
	// 优先校验绑定 (app_id, user_id, room_id) 的租户级 HMAC 房间票据
	err := domain.VerifyTenantRoomToken(g.cfg.RoomTokenSecret, req.RoomToken, sess.AppID, sess.UserID, req.RoomID, now)
	if err != nil && !g.cfg.RequireTenantRoomAccess { // 非生产严格模式允许回退校验旧版无租户票据
		err = domain.VerifyRoomToken(g.cfg.RoomTokenSecret, req.RoomToken, sess.UserID, req.RoomID, now)
	}
	if err != nil { // 验票失败拒绝入房
		reply(protocol.CmdJoinRoomAck, domain.JoinRoomAck{
			Code: 403, Message: err.Error(), RoomID: req.RoomID,
		}, nil)
		return
	}
	scopedRoom := domain.ScopedConvID(sess.AppID, req.RoomID) // 按租户隔离构造本机房间键 "<app_id>|<room_id>"
	if err := g.joinLocalRoomWithQuota(c.id, scopedRoom, req.ReplaceOld); err != nil {
		code := int32(429) // 超出单连接最大房间配额返回 429
		if !errors.Is(err, ErrRoomLimitExceeded) {
			code = 404 // 连接已不存在返回 404
		}
		reply(protocol.CmdJoinRoomAck, domain.JoinRoomAck{
			Code: code, Message: err.Error(), RoomID: req.RoomID,
		}, nil)
		return
	}
	reply(protocol.CmdJoinRoomAck, domain.JoinRoomAck{ // 入房成功回 0
		Code: 0, Message: "ok", RoomID: req.RoomID,
	}, nil)
}

// handleLeaveRoomFrame 处理退订：RoomID 为空表示退出全部房间，否则按租户作用域键与原键各退一次。
// 由 processOrderedFrame 调用。
func (g *Gateway) handleLeaveRoomFrame(c *Conn, payload []byte) {
	reply := g.correlatedReply(c, payload)
	sess, ok := c.ActiveSession(time.Now().UnixMilli()) // 核验有效会话
	if !ok {
		reply(protocol.CmdLeaveRoomAck, domain.LeaveRoomAck{Code: 401}, nil)
		return
	}
	var req domain.LeaveRoomReq
	if err := json.Unmarshal(payload, &req); err != nil {
		reply(protocol.CmdLeaveRoomAck, domain.LeaveRoomAck{Code: 400}, nil)
		return
	}
	if req.RoomID == "" { // RoomID 为空：一次性退出该连接订阅的全部本地房间
		g.leaveAllLocalRooms(c.id)
	} else { // 否则同时摘除带租户前缀的房间键和原始房间键
		g.LeaveLocalRoom(c.id, domain.ScopedConvID(sess.AppID, req.RoomID))
		g.LeaveLocalRoom(c.id, req.RoomID)
	}
	reply(protocol.CmdLeaveRoomAck, domain.LeaveRoomAck{
		Code: 0, RoomID: req.RoomID,
	}, nil)
}

// correlatedReply 从请求负载提取 requestID，返回自动带回该 ID 的应答闭包，供各 handle*Frame 复用。
func (g *Gateway) correlatedReply(c *Conn, payload []byte) func(uint16, any, any) {
	id := protocol.RequestID(payload) // 从上行 JSON 中提取 request_id（无则为 0）
	return func(cmd uint16, v, fallback any) {
		g.replyJSON(c, cmd, v, fallback, id) // 回包时自动注入相同的 request_id
	}
}

// replyJSONSafe 以 requestID=0 发送无需关联的应答，如鉴权失败通知。
func (g *Gateway) replyJSONSafe(c *Conn, cmd uint16, v any, fallback any) {
	g.replyJSON(c, cmd, v, fallback, 0)
}

// replyJSON 把 Go 值编码为带 requestID 的不可变帧并入写队列；主编码失败时尝试 fallback。
// 由 dispatchFrame、correlatedReply 与 replyJSONSafe 调用；fallback 用于响应体超 LTV 上限等场景。
func (g *Gateway) replyJSON(c *Conn, cmd uint16, v, fallback any, id uint64) {
	encode := func(value any) (protocol.ImmutableFrame, error) {
		raw, err := protocol.MarshalReply(value, id) // 序列化 JSON 并在 id>0 时注入 request_id 字段
		if err != nil {
			return protocol.ImmutableFrame{}, err
		}
		return protocol.Encode(cmd, raw) // 封装为不可变 LTV 二进制帧（校验 <= 64KiB-1）
	}
	frame, err := encode(v) // 尝试编码主响应体
	if err != nil && fallback != nil {
		frame, err = encode(fallback) // 主响应超帧或编码失败时降级编码兜底错误帧，避免客户端傻等超时
	}
	if err == nil {
		_ = c.Enqueue(frame) // 压入单连接下行写队列发送给客户端
	}
}

// JoinLocalRoom 以不替换旧房间的默认策略加入本地房间，供外部控制面直接订阅。
func (g *Gateway) JoinLocalRoom(connID uint64, roomID string) bool {
	return g.joinLocalRoomWithQuota(connID, roomID, false) == nil
}

// joinLocalRoomWithQuota 在 g.mu 内维护 rooms 与 connRoom 双向索引并施加单连接房间数配额。
// 由 JoinLocalRoom 与 handleJoinRoomFrame 调用；replaceOld 为真时先清空旧房间实现排他订阅。
func (g *Gateway) joinLocalRoomWithQuota(connID uint64, roomID string, replaceOld bool) error {
	g.mu.Lock()         // 加写锁原子更新房间正反排索引
	defer g.mu.Unlock() // 函数返回时解锁
	c, ok := g.conns[connID]
	if !ok || c.closed.Load() { // 连接不存在或已关闭拒绝入房
		return errors.New("connection not found")
	}
	joined := g.connRoom[connID] // 取出该连接当前已加入的房间集合
	// 排他订阅：先摘除旧房间，避免名额被旧房间占满导致新房间被拒
	if replaceOld && len(joined) > 0 {
		for oldRoom := range joined {
			if oldRoom == roomID { // 目标房间本身保留不动
				continue
			}
			if members, exists := g.rooms[oldRoom]; exists {
				delete(members, connID) // 从旧房间移除
				if len(members) == 0 {
					delete(g.rooms, oldRoom) // 旧房间空了连键一并删掉
				}
			}
			delete(joined, oldRoom) // 从反向索引移除
		}
	}
	// 已订阅房间不占新增名额，重复加入幂等通过；新房间超过单连接上限则拒绝
	if _, already := joined[roomID]; !already && len(joined) >= g.cfg.MaxRoomsPerConn {
		return ErrRoomLimitExceeded
	}
	members, exists := g.rooms[roomID] // 取出或初始化目标房间的成员 map
	if !exists {
		members = make(map[uint64]*Conn)
		g.rooms[roomID] = members
	}
	members[connID] = c // 写入正排索引：roomID -> conn
	if joined == nil {  // 首次入房时初始化该连接的反向房间 map
		joined = make(map[string]struct{})
		g.connRoom[connID] = joined
	}
	joined[roomID] = struct{}{} // 写入反排索引：connID -> roomID
	return nil
}

// leaveAllLocalRooms 一次性摘除连接的所有房间索引，由 handleLeaveRoomFrame 在 RoomID 为空时调用。
func (g *Gateway) leaveAllLocalRooms(connID uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if joined, ok := g.connRoom[connID]; ok {
		for roomID := range joined { // 遍历所有已加入房间逐一摘除
			if members, exists := g.rooms[roomID]; exists {
				delete(members, connID)
				if len(members) == 0 {
					delete(g.rooms, roomID) // 清理空房间
				}
			}
		}
		delete(g.connRoom, connID) // 清空反向索引
	}
}

// LeaveLocalRoom 摘除指定房间的成员关系并同步清理反向索引，房间空时连房间条目一并删除。
func (g *Gateway) LeaveLocalRoom(connID uint64, roomID string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if members, exists := g.rooms[roomID]; exists {
		delete(members, connID) // 从正排房间移除该连接
		if len(members) == 0 {
			delete(g.rooms, roomID) // 房间无剩余成员时回收 map
		}
	}
	if joined, ok := g.connRoom[connID]; ok {
		delete(joined, roomID) // 从反排表移除该房间
	}
}

// BroadcastLocalRoom 在 g.mu.RLock 内快照房间成员，锁外逐连接 Enqueue 下行帧。
// 由 Worker/Conv Dispatcher 通过 RPC 调用；按 connID 去重，因为同一连接可能命中原始键与租户作用域键。
func (g *Gateway) BroadcastLocalRoom(_ context.Context, roomID string, frame protocol.ImmutableFrame) (attempted, dropped int) {
	g.mu.RLock() // 持读锁快速拷贝目标连接指针快照，锁外再做 Enqueue 防死锁与长持锁
	var snapshot []*Conn
	if members := g.rooms[roomID]; len(members) > 0 { // 精确命中传入 roomID 的成员
		for _, c := range members {
			snapshot = append(snapshot, c)
		}
	}
	// 同时兼容租户作用域房间键与无前缀原始房间键
	if !hasPipe(roomID) {
		scoped := domain.ScopedConvID(g.cfg.AppID, roomID) // 补齐网关默认租户前缀再查一次
		if members := g.rooms[scoped]; len(members) > 0 {
			for _, c := range members {
				snapshot = append(snapshot, c)
			}
		}
	} else {
		ck := domain.ParseConvKey(roomID) // 解析 "<app_id>|<room_id>"
		scoped := ck.String()
		if scoped != roomID { // 规范化后的作用域键与入参不同时补查
			if members := g.rooms[scoped]; len(members) > 0 {
				for _, c := range members {
					snapshot = append(snapshot, c)
				}
			}
		}
		if members := g.rooms[ck.ConvID]; len(members) > 0 { // 兼容挂在无前缀键下的连接，但强校验 AppID 一致
			for _, c := range members {
				if domain.NormalizeAppID(c.SessionSnapshot().AppID) == ck.AppID {
					snapshot = append(snapshot, c)
				}
			}
		}
	}
	g.mu.RUnlock() // 释放读锁

	seen := make(map[uint64]struct{}, len(snapshot)) // 按 connID 去重，避免同一连接收到两份广播
	for _, c := range snapshot {
		if _, dup := seen[c.id]; dup {
			continue
		}
		seen[c.id] = struct{}{}
		attempted++            // 统计尝试投递连接数
		if !c.Enqueue(frame) { // 入队失败（已关或慢连接触发背压）计入 dropped
			dropped++
		}
	}
	return attempted, dropped
}

// hasPipe 判断房间键是否含 | 分隔符（即租户作用域键），供 BroadcastLocalRoom 与 PushByBlock 选择寻址策略。
func hasPipe(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == '|' { // 命中分隔符返回 true
			return true
		}
	}
	return false
}

// GetConn 按 64 位 connID 查连接表。
func (g *Gateway) GetConn(connID uint64) (*Conn, bool) {
	g.mu.RLock() // 持读锁点查连接表
	c, ok := g.conns[connID]
	g.mu.RUnlock() // 释放读锁
	return c, ok
}

// BindUser 走轻量绑定路径，只更新会话中的 UID/ConnID 与原子 boundUID，不经过完整认证流程。
func (g *Gateway) BindUser(connID uint64, uid uint64) bool {
	c, ok := g.GetConn(connID)
	if !ok {
		return false
	}
	c.SetBoundUID(uid) // 绑定 UID 并归还未鉴权槽位
	return true
}

// KickConn 按 connID 无通知关闭连接，供租约过期扫描与外部控制面调用；关闭统一走 Conn.Close 入口。
func (g *Gateway) KickConn(connID uint64) {
	if c, ok := g.GetConn(connID); ok {
		c.Close()
	}
}

// KickConnWithNotice 在关闭前附带踢人通知帧，由 State 反向踢人、租约续租与过期扫描调用。
func (g *Gateway) KickConnWithNotice(_ context.Context, connID uint64, expectedGen uint64, notice domain.KickNotice) bool {
	c, ok := g.GetConn(connID)
	if !ok {
		return false // 连接已不在本机，返回 false
	}
	// 代数围栏：仅当不指定代数（0）或当前代数与期望一致时才踢，防止迟到的旧踢线干掉重连后的新会话
	if expectedGen > 0 {
		if curGen := c.SessionGeneration(); curGen > 0 && curGen != expectedGen {
			return false
		}
	}
	var kf protocol.ImmutableFrame
	if raw, err := json.Marshal(notice); err == nil { // 编码踢线通知帧
		kf, _ = protocol.Encode(protocol.CmdKickNotice, raw)
	}
	c.closeWithFinalFrame(kf) // 200ms 短超时尽力刷出踢线帧后关闭连接
	return true
}

// PushDirect 按 connID 列表逐连接投递帧；连接不存在或触发写队列背压均计入 dropped。
func (g *Gateway) PushDirect(_ context.Context, connIDs []uint64, frame protocol.ImmutableFrame) (attempted, dropped int) {
	for _, cid := range connIDs {
		c, ok := g.GetConn(cid) // 按 64 位连接 ID 寻址
		if !ok {
			dropped++ // 连接已下线
			continue
		}
		attempted++
		if !c.Enqueue(frame) { // 零拷贝入队，失败计入 dropped
			dropped++
		}
	}
	return attempted, dropped
}

// InstallBlock 把 Conv Dispatcher 下发的内容寻址路由块写入本地 BlockCache。
func (g *Gateway) InstallBlock(_ context.Context, block roomwire.Block) error {
	return g.blocks.Install(block) // 存入本地 O(1) 双向链表 LRU 缓存
}

// PushByBlock 按路由块目标列表推送，并用 seq、UID 与租户 AppID 三重校验防止重放与跨会话误投。
func (g *Gateway) PushByBlock(_ context.Context, key roomwire.Key, convID string, seq int64, frame protocol.ImmutableFrame) (attempted, dropped int, missing bool) {
	block, err := g.blocks.Get(key) // 拿 32B SHA-256 指纹查本地 LRU 路由块缓存
	if err != nil {
		return 0, 0, true // 未命中：返回 missing=true 通知中台触发 InstallBlock 自愈
	}
	if block.ConvID != convID { // 防跨会话指纹碰撞校验
		return 0, 0, true
	}
	expectedApp := "" // 提取该路由块所属租户 AppID
	if hasPipe(block.ConvID) {
		expectedApp = domain.ParseConvKey(block.ConvID).AppID
	}
	for _, tgt := range block.Targets {
		// 校验 1：消息序号不高于该成员入群可见下界（MinSeq）时跳过，不推入群前历史
		if seq > 0 && seq <= tgt.MinSeq {
			continue
		}
		c, ok := g.GetConn(tgt.ConnID) // 按目标 connID 定位本地连接
		if !ok {
			dropped++
			continue
		}
		// 校验 2：核对连接当前绑定的 UID，防止连接已重绑导致串户
		if c.BoundUID() != tgt.UserID {
			dropped++
			continue
		}
		// 校验 3：核对租户 AppID，杜绝跨租户串群推送
		if expectedApp != "" {
			sessApp := c.SessionSnapshot().AppID
			if sessApp != "" && domain.NormalizeAppID(sessApp) != expectedApp {
				dropped++
				continue
			}
		}
		attempted++
		if !c.Enqueue(frame) { // 零拷贝压入单连接写队列
			dropped++
		}
	}
	return attempted, dropped, false
}

// BlockCacheStats 返回路由块缓存的命中/未命中次数与当前条目数，供监控采集。
func (g *Gateway) BlockCacheStats() (hits, misses uint64, size int) {
	return g.blocks.Stats()
}

// ConnCount 在读锁内返回当前在线连接数，供 SnapshotNode 上报与外部查询。
func (g *Gateway) ConnCount() int64 {
	g.mu.RLock()
	n := int64(len(g.conns))
	g.mu.RUnlock()
	return n
}

// UnauthConnCount 无锁原子返回当前未鉴权匿名连接数。
func (g *Gateway) UnauthConnCount() int64 {
	return g.unauthCount.Load()
}

// ReadBufferBytes 返回当前全网关所有连接半包读缓冲占用的总配额字节数。
func (g *Gateway) ReadBufferBytes() int64 {
	return g.readBudget.Used()
}

// DroppedSlowConns 返回因写队列溢出被背压断开的累计连接数。
func (g *Gateway) DroppedSlowConns() int64 {
	return g.droppedSlowConns.Load()
}

// SnapshotNode 用原子采样窗口计算出口带宽 bps，并汇总节点状态供服务发现上报。
func (g *Gateway) SnapshotNode() domain.GatewayNode {
	now := time.Now()                                             // 当前采样时刻
	prevTime := g.lastSampleTime.Swap(now.UnixNano())             // 原子交换并取出上次采样纳秒时间
	curBytes := g.egressBytes.Load()                              // 读取当前累计出口字节数
	prevBytes := g.lastEgressSample.Swap(curBytes)                // 原子交换并取出上次采样出口字节数
	dt := float64(now.UnixNano()-prevTime) / float64(time.Second) // 计算两次采样的时间间隔（秒）
	var bps int64
	if dt > 0.001 && curBytes >= prevBytes { // 间隔大于 1ms 时计算当前瞬时下行字节速率
		bps = int64(float64(curBytes-prevBytes) / dt)
	}
	return domain.GatewayNode{
		SvcID:            g.cfg.SvcID,            // 网关实例 ID
		AppID:            g.cfg.AppID,            // 所属租户
		Addr:             g.Addr(),               // 公网 TCP 接入地址
		RPCAddr:          g.cfg.RPCAddr,          // 内网 gRPC 回推地址
		Protocol:         "tcp",                  // 协议类型
		Zone:             g.cfg.Zone,             // 可用区/故障域
		Backup:           g.cfg.Backup,           // 是否备用节点
		Draining:         g.draining.Load(),      // 是否摘流排空中
		ConnNum:          g.ConnCount(),          // 当前连接数
		MaxConn:          g.cfg.MaxConn,          // 最大连接数上限
		EgressBps:        bps,                    // 本采样窗出口带宽（字节/秒）
		SafeEgressBudget: g.cfg.SafeEgressBudget, // 安全出口带宽预算
		ReportedAt:       now,                    // 上报时间
	}
}

// renewLeasesLoop 按 LeaseRenewInterval 周期性触发批量续租，由 Start 拉起，ctx 取消时退出。
func (g *Gateway) renewLeasesLoop() {
	defer g.wg.Done()
	ticker := time.NewTicker(g.cfg.LeaseRenewInterval) // 默认每 10 秒触发一轮续租
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C: // 到达续租周期，执行分批平滑续租
			g.renewOnce()
		case <-g.ctx.Done(): // 网关停机立即退出
			return
		}
	}
}

// renewOnce 收集会话快照，在连接表锁外分批向 State 续租。
func (g *Gateway) renewOnce() {
	nowMs := time.Now().UnixMilli()     // 当前毫秒时间，用于筛选本地已过期租约
	var items []domain.SessionLeaseItem // 待向 State 续租的活跃会话列表
	var expired []*Conn                 // 本地租约已过期、需立即踢断的连接列表
	g.mu.RLock()                        // 持读锁快速收集待处理列表
	for _, c := range g.conns {
		sess := c.SessionSnapshot()
		if sess.UserID == 0 { // 尚未鉴权的匿名连接无需续租
			continue
		}
		if sess.LeaseUntilMs > 0 && nowMs > sess.LeaseUntilMs { // 本地租约已过期，加入踢线列表
			expired = append(expired, c)
			continue
		}
		items = append(items, domain.SessionLeaseItem{ // 打包单条活跃会话摘要
			AppID:      sess.AppID,
			ConnID:     c.id,
			UserID:     sess.UserID,
			DeviceID:   sess.DeviceID,
			Generation: sess.Generation,
		})
	}
	g.mu.RUnlock() // 立刻释放读锁，锁外执行踢线与 RPC

	for _, c := range expired { // 对本地已过期租约的连接发送 401 lease_expired 并断开
		_ = g.KickConnWithNotice(g.ctx, c.id, 0, domain.KickNotice{Code: 401, Reason: "lease_expired"})
	}
	if len(items) == 0 || g.cb == nil { // 无待续租连接或无控制面则直接返回
		return
	}
	batchSize := g.cfg.LeaseRenewBatchSize                 // 单批最大条目数（默认 512）
	numBatches := (len(items) + batchSize - 1) / batchSize // 向上取整计算总批次数
	var pace time.Duration
	if numBatches > 1 { // 多批次时均匀打散在前 50% 续租周期内，削平尖刺且防与下轮续租追尾
		pace = g.cfg.LeaseRenewInterval / time.Duration(numBatches*2)
	}
	for start := 0; start < len(items); start += batchSize {
		if g.ctx.Err() != nil { // 停机时中止剩余批次
			return
		}
		if start > 0 && pace >= time.Millisecond { // 批次间平滑等待，支持被停机信号立即打断
			timer := time.NewTimer(pace)
			select {
			case <-timer.C:
			case <-g.ctx.Done():
				timer.Stop()
				return
			}
		}
		g.renewBatch(items[start:min(start+batchSize, len(items))]) // 单批独立调用 State 续租，故障互不干扰
	}
}

// renewBatch 调用 StateControl.RenewSessions，对被吊销连接踢下线，并对未吊销连接按代数单调推进本地租约。
// 由 renewOnce 调用；代数不匹配时跳过，防止旧会话延长新连接的有效期。
func (g *Gateway) renewBatch(batch []domain.SessionLeaseItem) {
	res, err := g.cb.RenewSessions(g.ctx, g, batch) // 调用 State 批量校验代数与封禁状态并刷新 Redis 租约
	if err != nil {
		return // 本批网络/控制面失败直接返回，等下轮周期重试，不影响其余批次
	}

	revokedSet := make(map[uint64]struct{}, len(res.RevokedConnIDs)) // 记录本批被 State 吊销的连接 ID
	for _, cid := range res.RevokedConnIDs {
		revokedSet[cid] = struct{}{}
		_ = g.KickConnWithNotice(g.ctx, cid, 0, domain.KickNotice{Code: 401, Reason: "session_revoked"}) // 立即踢断已失效连接
	}
	if res.LeaseUntilMs > 0 { // 续租成功：为未被吊销的连接推进本地租约截止时间
		for _, it := range batch {
			if _, isRevoked := revokedSet[it.ConnID]; isRevoked {
				continue
			}
			if c, ok := g.GetConn(it.ConnID); ok {
				c.extendLeaseIfMatch(it.Generation, res.LeaseUntilMs) // 严格比对 Generation 防旧回包覆盖新重登会话
			}
		}
	}
}

// scanFrameProgress 定期清理空闲、鉴权超时或租约过期的连接。
func (g *Gateway) scanFrameProgress() {
	defer g.wg.Done()
	// 巡检周期取 1s、空闲超时一半、鉴权超时一半三者的最小值，且不低于 20ms（兼顾低开销与短超时单测灵敏度）
	interval := max(20*time.Millisecond, min(time.Second, g.cfg.FrameProgressTimeout/2, g.cfg.AuthTimeout/2))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			now := time.Now()
			frameCutoff := now.Add(-g.cfg.FrameProgressTimeout).UnixNano() // 完整帧空闲超时截止线（默认 45s 前）
			authCutoff := now.Add(-g.cfg.AuthTimeout).UnixNano()           // 未鉴权连接超时截止线（默认 5s 前）
			nowMs := now.UnixMilli()                                       // 当前毫秒时间（用于比对 LeaseUntilMs）

			var stale, leaseExpired []*Conn // 锁内收集待关闭列表，锁外执行清理防 RWMutex 死锁
			g.mu.RLock()
			for _, c := range g.conns {
				if c.lastFrame.Load() < frameCutoff { // 1. 超过 45s 未收齐任何完整帧（防僵尸连接与慢速逐字节半包）
					stale = append(stale, c)
					continue
				}
				sess := c.SessionSnapshot()
				if sess.UserID == 0 { // 2. 未鉴权匿名连接：建连超过 5s 仍未完成认证直接踢断
					if c.createdAt < authCutoff {
						stale = append(stale, c)
					}
					continue
				}
				if sess.LeaseUntilMs > 0 && nowMs > sess.LeaseUntilMs { // 3. 本地租约已过期（State 失联止损）
					leaseExpired = append(leaseExpired, c)
				}
			}
			g.mu.RUnlock() // 释放读锁后再关连接（Close 内部需抢 g.mu 写锁摘除连接表）

			for _, c := range stale { // 关闭空闲超时与未鉴权超时连接
				c.Close()
			}
			for _, c := range leaseExpired { // 租约过期连接附带 401 lease_expired 通知帧关闭
				_ = g.KickConnWithNotice(g.ctx, c.id, 0, domain.KickNotice{Code: 401, Reason: "lease_expired"})
			}
		case <-g.ctx.Done(): // 网关停机立即退出巡检协程
			return
		}
	}
}
