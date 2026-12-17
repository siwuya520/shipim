//go:build linux

package gateway

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/pkg/protocol"
)

const (
	guildPoll           = 5 * time.Second        // 周期拉取热点公会目录的轮询间隔
	guildWait           = 200 * time.Millisecond // 推送遇到本地成员版本落后时等待同步的最大阻塞时长
	guildPendingBatches = 32                     // 单个公会允许同时排队等待版本刷新的最大批次数（防背压堆积）
	guildPendingBytes   = 4 << 20                // 全网关等待公会刷新队列的总内存上限（4 MiB，防内存打爆）
)

// errGuildVersionSuperseded 表示待投递消息所属的成员版本已落后于本地最新公会快照，拒绝按旧名单投递。
var errGuildVersionSuperseded = errors.New("guild version superseded")

// GuildStats 对外暴露热点公会订阅与推送路径的累计错误与跳过统计。
type GuildStats struct {
	CatalogErrors      uint64 // 拉取热点公会目录失败次数
	RosterErrors       uint64 // 拉取公会成员名册或增量变更失败次数
	RegistrationErrors uint64 // 向 State 上报本机公会订阅登记/撤销失败次数
	SupersededBatches  uint64 // 因版本已被更新版本覆盖而放弃在线推送的批次数
}

// guildCounters 为 GuildStats 对应的内部原子计数器集合。
type guildCounters struct {
	catalogErrors      atomic.Uint64 // 目录拉取失败原子计数
	rosterErrors       atomic.Uint64 // 成员名册/增量拉取失败原子计数
	registrationErrors atomic.Uint64 // State 订阅登记失败原子计数
	supersededBatches  atomic.Uint64 // 版本过期跳过推送的批次原子计数
}

// GuildStats 返回当前热点公会订阅子系统的统计快照（未启用 HotGuilds 时返回零值）。
func (g *Gateway) GuildStats() GuildStats {
	if g.guilds == nil { // 未开启热点公会功能直接返回空统计
		return GuildStats{}
	}
	c := &g.guilds.counters // 取出原子计数器指针
	return GuildStats{
		CatalogErrors:      c.catalogErrors.Load(),      // 读取目录错误计数
		RosterErrors:       c.rosterErrors.Load(),       // 读取名册错误计数
		RegistrationErrors: c.registrationErrors.Load(), // 读取登记错误计数
		SupersededBatches:  c.supersededBatches.Load(),  // 读取版本过期跳过计数
	}
}

// guildTarget 表示本机某个已授权接收该热点公会消息的在线连接目标。
type guildTarget struct {
	conn     *Conn  // 目标客户端 TCP 连接指针
	uid, gen uint64 // 目标用户 ID 与鉴权会话代数（入队时二次校验防顶号/重绑串户）
	minSeq   int64  // 该成员入群可见历史下界（仅推送 seq > minSeq 的消息）
}

// guildLocal 保存某个热点公会在本机的不可变订阅快照（发布后只读，替换时整体换指针）。
type guildLocal struct {
	version, sessions uint64        // version 为公会成员版本号；sessions 为构建快照时的连接变更游标
	targets           []guildTarget // 本机属于该公会的在线连接目标列表
}

// guildSubscriptions 维护 Gateway 侧全部热点公会的本地订阅索引、变更环与登记状态。
type guildSubscriptions struct {
	counters        guildCounters                          // 各类错误与跳过统计的原子计数器
	retireAfter     map[domain.ConvKey]time.Time           // 已退出热点目录的公会宽限摘除截止时间（受 gate 串行保护）
	online          map[domain.UserKey]map[uint64]struct{} // 本机在线用户 -> 持有连接 ID 集合的倒排索引
	bound           map[uint64]domain.UserKey              // 连接 ID -> 当前绑定用户键的正排索引
	changeMu        sync.Mutex                             // 保护 online/bound/changes/revision 的互斥锁
	changes         [4096]uint64                           // 最近发生上下线/重绑的连接 ID 环形日志（落后超 4096 时退化全量重建）
	revision        uint64                                 // 连接变更单调递增序号，供增量重建快照判断窗口
	wake            chan struct{}                          // 长度 1 的唤醒信号通道，通知后台协程微批刷新本地公会名单
	gate            chan struct{}                          // 长度 1 的互斥门闩通道，串行化快照安装与 0↔1 State 登记顺序
	boot            string                                 // 本进程随机启动标识（BootID），区分重启前后的网关实例
	epoch, sequence int64                                  // epoch 为 State 分配的实例代次；sequence 为本代次递增上报序号
	mu              sync.RWMutex                           // 保护 rooms、pending 与 bytes 的读写锁
	rooms           map[domain.ConvKey]*guildLocal         // 热点公会 -> 本地不可变成员快照映射
	pending         map[domain.ConvKey]int                 // 每个公会当前在途等待版本刷新的消息批次数
	bytes           int                                    // 全网关在途等待刷新消息的估算总字节数
}

// newGuildSubscriptions 初始化热点公会订阅状态容器，并生成当前进程唯一的随机 BootID。
func newGuildSubscriptions() *guildSubscriptions {
	return &guildSubscriptions{
		online: make(map[domain.UserKey]map[uint64]struct{}), bound: make(map[uint64]domain.UserKey), // 初始化在线用户与连接双向索引
		wake: make(chan struct{}, 1), gate: make(chan struct{}, 1), boot: rand.Text(), // 初始化 1 槽唤醒/串行门闩与随机 BootID
		rooms: make(map[domain.ConvKey]*guildLocal), pending: make(map[domain.ConvKey]int), // 初始化公会快照表与等待队列计数
		retireAfter: make(map[domain.ConvKey]time.Time), // 初始化退热宽限表
	}
}

// changed 在连接认证绑定或断开时被调用，更新本地在线索引、写入变更环并异步唤醒公会名单刷新。
func (h *guildSubscriptions) changed(id uint64, user domain.UserKey, conn *Conn) {
	h.changeMu.Lock()               // 加锁修改连接-用户双向索引与变更环
	if old, ok := h.bound[id]; ok { // 若该连接此前绑定过用户，先从旧用户的在线集合中摘除
		delete(h.online[old], id)
		if len(h.online[old]) == 0 { // 旧用户在本机已无在线连接，清理空 map 防内存泄漏
			delete(h.online, old)
		}
		delete(h.bound, id) // 清除正排绑定记录
	}
	if conn != nil && !conn.closed.Load() && user.UserID != 0 { // 若为有效已认证连接，则登记新用户在线集合
		if h.online[user] == nil {
			h.online[user] = make(map[uint64]struct{})
		}
		h.online[user][id] = struct{}{} // 记录该用户持有连接 id
		h.bound[id] = user              // 记录连接 id 归属用户
	}
	h.revision++                                      // 递增连接变更游标
	h.changes[h.revision%uint64(len(h.changes))] = id // 将本次变更的连接 ID 记入 4096 槽环形日志
	h.changeMu.Unlock()                               // 释放索引锁
	select {
	case h.wake <- struct{}{}: // 非阻塞发送唤醒信号触发后台增量刷新
	default: // 已有待处理的唤醒信号则合并跳过
	}
}

// guildSource 从当前下游 BizRouter 中断言提取公会名册查询接口。
func (g *Gateway) guildSource() (domain.GuildRosterSource, bool) {
	g.bizMu.RLock()                             // 持读锁安全读取可热替换的 biz 路由
	defer g.bizMu.RUnlock()                     // 返回时解锁
	src, ok := g.biz.(domain.GuildRosterSource) // 检查下游路由是否实现了热点公会目录与名册查询能力
	return src, ok
}

// runGuildSubscriptions 是热点公会后台守护协程：定时拉取热点目录、打印异常统计、并在连接变动后微批刷新本地名单。
func (g *Gateway) runGuildSubscriptions() {
	defer g.wg.Done()                   // 退出时通知网关优雅停机等待组
	ticker := time.NewTicker(guildPoll) // 创建 5 秒定时轮询器
	defer ticker.Stop()                 // 退出时停止定时器防泄漏
	g.refreshGuildCatalog(g.ctx)        // 启动时立即拉一次热点公会目录完成预热
	var last GuildStats                 // 记录上次已打印的错误统计，避免无新增错误时刷屏日志
	for {
		select {
		case <-g.ctx.Done(): // 收到网关停机信号立即退出
			return
		case <-ticker.C: // 每 5 秒刷新一次热点公会目录并续报订阅
			g.refreshGuildCatalog(g.ctx)
			if stats := g.GuildStats(); stats != last { // 仅在错误/跳过计数有变化时输出告警日志
				log.Printf("[gateway:%s] guild failures catalog=%d roster=%d registration=%d superseded_batches=%d", g.GatewayID(), stats.CatalogErrors, stats.RosterErrors, stats.RegistrationErrors, stats.SupersededBatches)
				last = stats
			}
		case <-g.guilds.wake: // 收到连接上下线变更唤醒信号
			select {
			case <-g.ctx.Done(): // 等待合并窗口期间若停机则直接退出
				return
			case <-time.After(25 * time.Millisecond): // 合并 25ms 内的抖动变更再统一刷新，降低 RPC 频次
			}
			g.refreshLocalGuilds(g.ctx) // 增量刷新当前已挂载的本地热点公会名单
		}
	}
}

// refreshLocalGuilds 对本机已缓存的所有热点公会逐个执行增量成员名单刷新（应对本机连接上下线）。
func (g *Gateway) refreshLocalGuilds(ctx context.Context) {
	h := g.guilds
	select {
	case h.gate <- struct{}{}: // 获取串行门闩，防止与目录刷新或按需版本刷新并发交错
	case <-ctx.Done(): // 上下文已取消则直接放弃
		return
	}
	defer func() { <-h.gate }() // 函数结束释放门闩
	src, ok := g.guildSource()  // 获取下游公会名册源
	if !ok {
		return
	}
	h.mu.RLock() // 持读锁快照当前本机已维护的热点公会列表及各自版本号
	snapshot := make([]domain.GuildCatalogEntry, 0, len(h.rooms))
	for k, room := range h.rooms {
		snapshot = append(snapshot, domain.GuildCatalogEntry{ConvKey: k, Version: room.version})
	}
	h.mu.RUnlock() // 释放读锁后再执行耗时的名册增量更新
	for _, item := range snapshot {
		_ = g.installGuild(ctx, src, item.ConvKey, item.Version, false) // 仅做本地连接增量同步，不强制续报
	}
}

// refreshGuildCatalog 拉取最新热点公会目录：为活跃公会安装/续报快照，对已退出热点的公会给 30s 宽限期后再摘除。
func (g *Gateway) refreshGuildCatalog(ctx context.Context) {
	src, ok := g.guildSource() // 确认下游名册源可用
	if !ok {
		return
	}
	h := g.guilds
	select {
	case h.gate <- struct{}{}: // 获取串行门闩，保证目录更新与 State 登记顺序严格一致
	case <-ctx.Done():
		return
	}
	defer func() { <-h.gate }()
	catalog, err := src.GuildCatalog(ctx) // 从 Worker 拉取当前启用了热点推送的公会目录及最新版本
	if err != nil {
		if ctx.Err() == nil { // 非停机取消导致的真实失败计入目录错误统计
			h.counters.catalogErrors.Add(1)
		}
		return
	}
	active := make(map[domain.ConvKey]bool, len(catalog)) // 记录本次目录中仍处于热点态的公会集合
	for _, item := range catalog {
		active[item.ConvKey] = true
		delete(h.retireAfter, item.ConvKey)                            // 若之前进入过退热宽限但重新变热，取消摘除倒计时
		_ = g.installGuild(ctx, src, item.ConvKey, item.Version, true) // 安装/更新本地快照并向 State 续报
	}
	// 对已退出热点目录的公会保留一个 30 秒租约宽限窗口，确保在途已提交的热点批次仍能顺利送达
	now := time.Now()
	var removed, draining []domain.ConvKey // removed 为到期彻底摘除的公会；draining 为宽限期内仍需保活的公会
	h.mu.Lock()
	for k, room := range h.rooms {
		if active[k] { // 仍在热点目录中跳过
			continue
		}
		deadline, started := h.retireAfter[k] // 查询是否已开始退热宽限倒计时
		if !started {
			deadline = now.Add(30 * time.Second) // 首次退出目录：设置 30 秒宽限截止时间
			h.retireAfter[k] = deadline
		}
		if now.Before(deadline) { // 仍在 30 秒宽限期内
			if len(room.targets) > 0 { // 本机仍有在线成员，继续向 State 保活登记（version=0 表示排空中）
				draining = append(draining, k)
			}
			continue
		}
		delete(h.rooms, k)       // 宽限期已过：从本机移除该公会订阅快照
		delete(h.retireAfter, k) // 清理宽限记录
		removed = append(removed, k)
	}
	h.mu.Unlock()
	for _, k := range draining { // 锁外对宽限期内的公会续报本机在线（不带就绪版本）
		_ = g.registerGuild(ctx, k, true, 0)
	}
	for _, k := range removed { // 锁外向 State 撤销已彻底摘除公会的本机路由登记
		_ = g.registerGuild(ctx, k, false, 0)
	}
}

// registerGuild 必须在持有 h.gate 门闩时调用，用于严格串行化实例代次（epoch）与递增序号（sequence）的分配并上报 State。
func (g *Gateway) registerGuild(ctx context.Context, k domain.ConvKey, present bool, version uint64) (err error) {
	h := g.guilds
	defer func() {
		if err != nil && g.ctx.Err() == nil { // 记录非停机引起的登记错误
			h.counters.registrationErrors.Add(1)
		}
	}()
	reg, ok := g.cb.(domain.GuildRegistrar) // 检查 StateControl 是否实现了热点公会路由登记接口
	if !ok {
		return errors.New("State guild registrar unavailable")
	}
	if h.epoch == 0 { // 首次登记或上次出错重置后，先向 State 申请本实例的唯一单调 epoch
		epoch, err := reg.OpenGuildGateway(ctx, g.GatewayID(), h.boot)
		if err != nil {
			return err
		}
		h.epoch = epoch // 缓存本轮有效实例代次
	}
	h.sequence++ // 递增本代次上报序号，防止乱序 RPC 用旧撤销覆盖新登记
	err = reg.UpdateGuildRoute(ctx, domain.GuildRouteUpdate{ConvKey: k, GatewayID: g.GatewayID(), BootID: h.boot, Epoch: h.epoch, Sequence: h.sequence, Present: present, MemberVersion: version})
	if err != nil {
		h.epoch = 0 // 上报失败（可能租约/代次失效），清零 epoch 迫使下次重新 OpenGuildGateway
	}
	return err
}

// refreshGuild 在 PushGuild 发现本机成员版本落后于消息携带的 version 时被按需调用，拉齐至指定版本。
func (g *Gateway) refreshGuild(ctx context.Context, k domain.ConvKey, version uint64) error {
	h := g.guilds
	if h == nil || !k.ValidGuild() { // 校验热点公会功能已开启且会话键合法
		return errors.New("guild subscriptions unavailable")
	}
	select {
	case h.gate <- struct{}{}: // 串行化刷新，防止多条并发推送重复向 Worker 拉同一版本名册
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-h.gate }()
	src, ok := g.guildSource() // 获取下游名册源
	if !ok {
		return errors.New("worker roster service unavailable")
	}
	h.mu.RLock()
	local := h.rooms[k] // 拿门闩后双重检查本地快照，可能已被前一个等待者刷新到位
	h.mu.RUnlock()
	if local != nil && local.version >= version {
		if local.version > version { // 本地版本已更新，说明当前消息属于已被取代的旧版本
			return errGuildVersionSuperseded
		}
		return nil // 刚好追平到目标 version，无需再查 Worker
	}
	header, err := src.GuildRoster(ctx, k, nil) // 仅拉公会头校验当前权威版本
	if err == nil && header.ConvKey == k && header.Version > version {
		return errGuildVersionSuperseded // 服务端权威版本已高于消息版本，拒绝按旧版本发正文
	}
	if err == nil && (header.ConvKey != k || header.Version != version) {
		err = errors.New("guild roster version mismatch") // 公会键不匹配或版本不符视为校验失败
	}
	if err != nil {
		if g.ctx.Err() == nil {
			h.counters.rosterErrors.Add(1)
		}
		return err
	}
	return g.installGuild(ctx, src, k, version, false) // 按目标 version 安装最新本地成员快照
}

// installGuild 构建并发布某个热点公会在本机的最新成员快照（优先走增量变更，窗口溢出时退化全量重建），
// 并在本地发布完成后按 0↔1 跃迁或版本变化向 State 上报路由登记。
func (g *Gateway) installGuild(ctx context.Context, src domain.GuildRosterSource, k domain.ConvKey, version uint64, renew bool) error {
	h := g.guilds
	h.mu.RLock()
	prev := h.rooms[k] // 读取当前已发布的旧快照
	h.mu.RUnlock()
	if prev != nil && prev.version > version { // 本地版本更高时拒绝回退覆盖
		return errGuildVersionSuperseded
	}
	var delta domain.GuildChanges // 保存从 prev.version 到 version 之间发生变动的成员 UID 列表
	if prev != nil && prev.version < version {
		if source, ok := src.(domain.GuildChangeSource); ok { // 若下游支持成员增量查询，优先拉增量避免全量扫描
			var err error
			delta, err = source.GuildChanges(ctx, k, prev.version, version)
			if err != nil {
				if g.ctx.Err() == nil {
					h.counters.rosterErrors.Add(1)
				}
				return err
			}
		}
	}
	h.changeMu.Lock()
	sessions := h.revision // 记录本次快照对应的最新连接变更游标
	// 满足以下三条件即可走增量修补：已有旧快照、版本未变或增量日志完整、且连接变更未超出 4096 环形日志容量
	incremental := prev != nil && (prev.version == version || delta.Complete) && sessions-prev.sessions <= uint64(len(h.changes))
	changed := make(map[uint64]bool) // 本次需要重新核验的连接 ID 集合
	if incremental {
		for i := prev.sessions + 1; i <= sessions; i++ { // 收集自上次快照以来所有发生上下线/重绑的连接 ID
			changed[h.changes[i%uint64(len(h.changes))]] = true
		}
	}
	changedUsers := make(map[uint64]bool, len(delta.UserIDs)) // 本次发生入群/退群/被踢的用户 ID 集合
	if incremental {
		for _, uid := range delta.UserIDs {
			changedUsers[uid] = true
			for id := range h.online[domain.NewUserKey(k.AppID, uid)] { // 将变动成员在本机的所有在线连接加入待重验集合
				changed[id] = true
			}
		}
	}
	h.changeMu.Unlock()
	readyVersion := version // 上报给 State 的就绪成员版本号
	if _, draining := h.retireAfter[k]; draining {
		readyVersion = 0 // 退热排空期不再通告就绪版本
	}
	if incremental && len(changed) == 0 && prev.version == version { // 既无连接变动也无成员版本变化
		if renew && len(prev.targets) > 0 { // 若本次是定时续报且本机有在线成员，仅刷新 State 租约
			return g.registerGuild(ctx, k, true, readyVersion)
		}
		return nil
	}
	next := &guildLocal{version: version, sessions: sessions} // 构造全新不可变快照对象
	if incremental {
		for _, t := range prev.targets { // 增量模式：把未受影响的旧目标直接沿用到新快照中
			if changedUsers[t.uid] { // 若该用户发生过成员变更，确保其连接也被标记为待重验
				changed[t.conn.id] = true
			}
			if !changed[t.conn.id] {
				next.targets = append(next.targets, t)
			}
		}
	}
	now := time.Now().UnixMilli()           // 当前毫秒时间戳，用于校验本地会话租约是否仍有效
	users := make(map[uint64][]guildTarget) // 按 UID 聚合待向 Worker 核验群资格的候选连接
	collect := func(c *Conn) {
		if c == nil {
			return
		}
		s, active := c.ActiveSession(now) // 仅收集未关闭、已鉴权且租约有效的连接
		if active && domain.NormalizeAppID(s.AppID) == k.AppID {
			users[s.UserID] = append(users[s.UserID], guildTarget{conn: c, uid: s.UserID, gen: s.Generation})
		}
	}
	g.mu.RLock()
	if incremental { // 增量模式仅点查受影响的连接 ID
		for id := range changed {
			collect(g.conns[id])
		}
	} else { // 全量模式遍历本机全部连接收集候选用户
		for _, c := range g.conns {
			collect(c)
		}
	}
	g.mu.RUnlock()
	uids := make([]uint64, 0, len(users)) // 提取去重后的候选 UID 列表
	for uid := range users {
		uids = append(uids, uid)
	}
	for page := range slices.Chunk(uids, 512) { // 按每页 512 个 UID 分批向 Worker 核验成员资格与入群 MinSeq
		r, err := src.GuildRoster(ctx, k, page)
		if err == nil && (r.ConvKey != k || r.Version != version) { // 分页途中若群版本发生变化，中止本次安装避免半新半旧名单
			err = errors.New("guild roster changed while paging")
		}
		if err != nil {
			if g.ctx.Err() == nil {
				h.counters.rosterErrors.Add(1)
			}
			return err
		}
		for _, uid := range page {
			seq, member := r.Members[uid] // 查询该用户是否仍在群及其入群可见下界 MinSeq
			if !member {
				continue // 非群成员（或已被踢）直接跳过
			}
			for _, t := range users[uid] { // 为该用户的每个本机在线设备填入 MinSeq 并加入新快照
				t.minSeq = seq
				next.targets = append(next.targets, t)
			}
		}
	}
	if err := ctx.Err(); err != nil { // 发布前再次确认上下文未取消
		return err
	}
	present := len(next.targets) > 0 // 本机在该公会是否至少有 1 条在线订阅连接
	// 先在本地原子发布新快照，再向 State 通告就绪，避免其他进程看到就绪后立刻推来消息但本机尚未装好
	h.mu.Lock()
	h.rooms[k] = next
	h.mu.Unlock()
	if present && (renew || prev == nil || len(prev.targets) == 0 || prev.version != version) {
		return g.registerGuild(ctx, k, true, readyVersion) // 0→1 首次出现、版本升级或定时续报：向 State 登记本机在线
	}
	if !present && prev != nil && len(prev.targets) > 0 {
		return g.registerGuild(ctx, k, false, 0) // 1→0 最后一名成员离开本机：向 State 撤销本机登记
	}
	return nil
}

// PushGuild 是热点公会定向房间推送入口：核验消息信封与成员版本围栏（版本落后时在有界预算内同步拉齐，
// 超限或遇到已被取代的旧版本则 Fail-Closed 拒绝投递，绝不按旧名单越权推送给被踢用户）。
func (g *Gateway) PushGuild(ctx context.Context, b domain.GuildBatch) (err error) {
	h := g.guilds
	// 校验热点公会已启用、公会键合法、版本号有效且单批消息数在 [1, 8] 范围内
	if h == nil || !b.ValidGuild() || b.Version == 0 || len(b.Messages) == 0 || len(b.Messages) > 8 {
		return errors.New("invalid guild batch")
	}
	defer func() {
		if errors.Is(err, errGuildVersionSuperseded) { // 统计因版本过旧而跳过的批次
			h.counters.supersededBatches.Add(1)
		}
	}()
	size := 0 // 估算本批次占用内存字节数，用于等待刷新队列的总字节背压控制
	for _, m := range b.Messages {
		// 严格校验批次内每条消息的 HotPush 标志、会话类型、租户、公会 ID、成员版本与正数 Seq 全部一致
		if !m.HotPush || m.ConvType != domain.ConvTypeGroup || m.ConvID != b.ConvID || m.AppID != b.AppID || m.GuildVersion != b.Version || m.Seq <= 0 {
			return errors.New("guild message envelope mismatch")
		}
		size += 256 + len(m.Payload) + len(m.ClientMsgID) + len(m.AtUserIDs)*8 + len(m.AppID) + len(m.ConvID)
	}
	h.mu.Lock()
	local := h.rooms[b.ConvKey]                    // 读取本机当前已发布的公会成员快照
	if local == nil || local.version < b.Version { // 本机无快照或版本落后于消息版本：需先同步成员变更再发正文
		// 背压检查：单公会等待批次数超过 32 或全局等待字节超过 4MiB 时直接拒收（Fail-Closed，合法成员走 Sync 补拉）
		if h.pending[b.ConvKey] >= guildPendingBatches || h.bytes+size > guildPendingBytes {
			h.mu.Unlock()
			return errors.New("guild refresh queue full")
		}
		h.pending[b.ConvKey]++                              // 占用一个单公会等待名额
		h.bytes += size                                     // 占用全局等待字节配额
		h.mu.Unlock()                                       // 释放读写锁后再执行跨进程版本刷新
		wait, cancel := context.WithTimeout(ctx, guildWait) // 最多等待 200ms 拉齐版本
		defer cancel()
		err := g.refreshGuild(wait, b.ConvKey, b.Version) // 阻塞等待本机快照追平到 b.Version
		h.mu.Lock()
		h.pending[b.ConvKey]-- // 归还等待名额
		if h.pending[b.ConvKey] == 0 {
			delete(h.pending, b.ConvKey) // 清空零值键防 map 增长
		}
		h.bytes -= size            // 归还字节配额
		local = h.rooms[b.ConvKey] // 重新读取刷新后的本地快照
		h.mu.Unlock()
		if err != nil { // 刷新失败（含版本已被更新版本覆盖）直接返回错误
			return err
		}
		if wait.Err() != nil { // 刷新超时直接放弃本次在线推送
			return wait.Err()
		}
	} else {
		h.mu.Unlock() // 本地快照版本已 >= 消息版本，直接释放锁进入版本匹配校验
	}
	if local == nil || local.version != b.Version { // 若本地版本高于消息版本（晚到的旧批次），无法确认历史收件资格，直接跳过
		return errGuildVersionSuperseded
	}
	for _, m := range b.Messages { // 遍历批次中每条消息，一次编码、本机目标零拷贝共享下发
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, err := json.Marshal(m) // 将消息结构体序列化为 JSON 字节
		if err != nil {
			return err
		}
		frame, err := protocol.Encode(protocol.CmdDownlinkPush, raw) // 封装为不可变只读 LTV 帧
		if err != nil {
			return err
		}
		for _, t := range local.targets { // 遍历本机在版本 b.Version 下的全部合法目标连接
			if m.Seq > t.minSeq { // 仅推送严格大于该成员入群可见下界的消息
				// 入队时二次核验连接归属的 (AppID, UserID) 与会话代数 Generation 未被顶号或重绑
				t.conn.enqueueFor(frame, domain.UserKey{AppID: b.AppID, UserID: t.uid}, t.gen)
			}
		}
	}
	return nil
}
