// Package conv 是群分发中枢，承担两项正交职责：
//  1. 持久摘要投影：可重试且成员级幂等，后台扫描 projected_seq < readable_seq 追平遗漏；
//     绝不触碰 Kafka 侧 writer_epoch，避免与落库写入代数耦合。
//  2. 瞬态在线推送：有界非阻塞，私聊/小群直推，万人大群改用 Roomwire 内容寻址路由块，
//     只下发「块 key + 消息体」；队列满即丢批，绝不反压落库主链路。
package conv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/pkg/actor"
	"github.com/shipim/shipim/pkg/protocol"
	"github.com/shipim/shipim/pkg/roomwire"
)

const (
	DefaultLargeGroupThreshold = 200                    // 超过该人数阈值即判定为大群，单向切换读扩散（人数回落不降回）
	defaultRouteCacheTTL       = 10 * time.Second       // 路由块缓存默认有效期，超时后全量重建
	defaultCommitQueueSize     = 1024                   // 每个分片提交队列的默认容量（批次）
	maxDownlinkFrameBudget     = 60 * 1024              // 单帧下行 JSON 预算上限（60KiB）
	maxIncrementalDirtyUIDs    = 64                     // 脏 UID 数超过该值即放弃增量补丁、改为全量重建路由
	defaultRecoveryInterval    = 200 * time.Millisecond // 后台摘要补偿的默认扫描间隔
	maxCachedGroups            = 128                    // 路由缓存最多容纳的会话数
	maxCachedGroupMembers      = 20000                  // 单个群元数据允许进入缓存的最大成员数
	maxRouteCacheWeight        = 150000                 // 路由缓存总权重上限（成员数 + 目标连接数）
	projLockShards             = 256                    // 分片投影锁数量，取 2 的幂以便用位与替代取模
)

// GatewayLookup 提供按网关 ID 点查与全量网关枚举能力。
type GatewayLookup interface {
	// 按网关 ID 点查目标网关；推送前须确认网关仍在线。
	GetGateway(gwID string) (domain.GatewayPusher, bool)
	// 枚举全部在线网关，供直播间本地广播等无视成员关系的场景使用。
	AllGateways() []domain.GatewayPusher
}

// cachedGroupRoute 是一个会话的路由块缓存条目：保存成员入群下界、各端所在网关/连接、
// 按网关聚合后的 Roomwire 块以及脏成员集合，供失效判定与增量补丁使用。
type cachedGroupRoute struct {
	mode          domain.FanoutMode               // 生成该缓存时采用的扩散模式，模式变化即整体失效
	memberVersion uint64                          // 生成缓存时的群成员代次，与当前 MemberVersion 比对判定是否过期
	expiresAt     time.Time                       // 缓存过期时刻，到点后需全量重建
	members       map[uint64]int64                // uid -> 入群最小 seq，用于按入群边界切分消息
	userRoutes    map[uint64][]domain.DeviceRoute // uid -> 该用户全部在线端路由（网关 ID / ConnID）
	dirtyUIDs     map[uint64]struct{}             // 路由已变更但尚未打补丁的 uid 集合
	byGateway     map[string][]roomwire.Block     // 网关 ID -> 内容寻址路由块列表，推送时只发块 key
	totalTargets  int                             // 已聚合的目标连接总数，参与缓存权重计数
}

// Config 配置群分发阈值、异步推送队列、Sharded Actor 批聚合窗口、路由缓存 TTL 与后台摘要投影补偿间隔。
type Config struct {
	LargeGroupThreshold        int           // 大群判定人数阈值，<=0 时取全局默认值
	ActorShards                int           // 大群聚合协程数
	CommitShards               int           // 在线推送分片数，未配置时沿用 ActorShards
	CommitQueueSize            int           // 每个分片提交队列容量（批次），满即丢批
	ChangeMergerBatch          int           // 双阈值刷批的条数阈值
	ChangeMergerWait           time.Duration // 双阈值刷批的等待时长上限
	RouteCacheTTL              time.Duration // 路由块缓存有效期
	ProjectionRecoveryInterval time.Duration // 后台摘要补偿扫描间隔
}

// Metrics 记录分发统计、路由块节省带宽、降级丢批计数及后台摘要恢复次数。
type Metrics struct {
	DirectPushes         atomic.Int64 // 私聊/小群直推次数
	RoomwireHotPushes    atomic.Int64 // 命中网关本地缓存的块推送次数
	RoomwireInstalls     atomic.Int64 // 向网关安装新块的次数
	LocalRoomBroadcast   atomic.Int64 // 直播间本地广播次数
	SavedMetadataBytes   atomic.Int64 // 使用块推送省下的路由元数据字节数
	TotalAttemptedConn   atomic.Int64 // 累计尝试推送的连接数
	TotalDroppedConn     atomic.Int64 // 累计因连接不可达而丢弃的连接数
	RouteFullRebuilds    atomic.Int64 // 路由缓存全量重建次数
	RoutePartialPatches  atomic.Int64 // 脏 UID 增量补丁次数
	DroppedPushBatches   atomic.Int64 // 因提交队列满而丢弃的推送批次数
	RecoveredProjections atomic.Int64 // 后台补偿已追平的会话数
}

// committedBatchTask 是投递到分片提交队列的单个批次任务。
type committedBatchTask struct {
	appID  string           // 租户隔离后的 AppID
	convID string           // 目标会话 ID
	msgs   []domain.Message // 已拷贝的消息切片，避免复用调用方底层数组
}

// Dispatcher 承担两项正交职责：
//  1. 可重试、成员级幂等的持久摘要投影（实现 transfer.SummaryProjector + 独立后台扫描 `projected_seq < readable_seq`，绝不触碰 Kafka `writer_epoch`）；
//  2. 有界非阻塞的瞬态在线推送（私聊/小群直推、万人大群局部失效 Roomwire 内容寻址路由块、直播间本地广播）。
type Dispatcher struct {
	cfg          Config                            // 已归一化的运行配置
	convs        domain.ConvStore                  // 会话与群成员元数据存储，供投影与权限判定使用
	routes       domain.RouteStore                 // 在线端路由存储，供直推与路由块构建使用
	gateways     GatewayLookup                     // 在线网关注册表，是所有推送的出口
	timeline     domain.TimelineStore              // 可选绑定：开启后台 `projected_seq < readable_seq` 独立补偿恢复
	actorPool    *actor.MergerPool[domain.Message] // 按 conv_id 哈希分片的 Change Merger，天然无锁保序
	commitShards []chan committedBatchTask         // 分片提交队列，每片由一个 goroutine 消费
	commitCtx    context.Context                   // 全局生命周期上下文，取消即停止所有后台协程
	commitCancel context.CancelFunc                // 触发上述上下文取消
	commitWG     sync.WaitGroup                    // 等待后台协程退出，保证 Stop 优雅关闭
	stopOnce     sync.Once                         // 保证 Stop 幂等
	unsubRoutes  func()                            // 路由变更订阅的取消函数
	metrics      Metrics                           // 各类原子计数指标

	timelineMu  sync.RWMutex               // 保护 timeline 绑定状态
	projLocks   [projLockShards]sync.Mutex // 按 ConvKey 分片的投影锁：同会话实时/补偿严格互斥，不同会话 256 路并行
	projQueue   chan domain.ConvKey        // 事件驱动摘要投影去重队列
	projMu      sync.Mutex                 // 保护 projQueued / projActive / projResched
	projQueued  map[domain.ConvKey]struct{}
	projActive  map[domain.ConvKey]struct{}
	projResched map[domain.ConvKey]struct{}

	policyMu sync.RWMutex                // 保护 policies
	policies map[string]domain.AppPolicy // appID -> 该租户的分发策略

	metaMu         sync.RWMutex                        // 保护 groupMetaCache
	groupMetaCache map[domain.ConvKey]domain.GroupMeta // 群元数据缓存，按 MemberVersion 判定有效性

	cacheMu          sync.RWMutex                                   // 保护 routeCache / uidGroups / routeCacheWeight
	routeCache       map[domain.ConvKey]*cachedGroupRoute           // 会话 -> 路由块缓存条目
	uidGroups        map[domain.UserKey]map[domain.ConvKey]struct{} // uid -> 所在会话集合，路由变更时反查脏会话
	routeCacheWeight int                                            // 缓存总权重（成员数 + 目标连接数），超上限触发淘汰
}

// NewDispatcher 归一化配置、建立分片提交队列与 Change Merger，并订阅路由变更。
// 由服务装配阶段调用；返回的实例需配合 StartProjectionRecovery 与 Stop 管理生命周期。
func NewDispatcher(cfg Config, convs domain.ConvStore, routes domain.RouteStore, gateways GatewayLookup) *Dispatcher {
	if cfg.LargeGroupThreshold <= 0 {
		cfg.LargeGroupThreshold = DefaultLargeGroupThreshold
	}
	if cfg.ActorShards <= 0 {
		cfg.ActorShards = 16
	}
	if cfg.CommitShards <= 0 {
		cfg.CommitShards = cfg.ActorShards
	}
	if cfg.CommitQueueSize <= 0 {
		cfg.CommitQueueSize = defaultCommitQueueSize
	}
	if cfg.ChangeMergerBatch <= 0 {
		cfg.ChangeMergerBatch = 50
	}
	if cfg.ChangeMergerWait <= 0 {
		cfg.ChangeMergerWait = 15 * time.Millisecond
	}
	if cfg.RouteCacheTTL <= 0 {
		cfg.RouteCacheTTL = defaultRouteCacheTTL
	}
	if cfg.ProjectionRecoveryInterval <= 0 {
		cfg.ProjectionRecoveryInterval = defaultRecoveryInterval
	}
	cCtx, cCancel := context.WithCancel(context.Background())
	d := &Dispatcher{
		cfg:            cfg,
		convs:          convs,
		routes:         routes,
		gateways:       gateways,
		commitShards:   make([]chan committedBatchTask, cfg.CommitShards),
		commitCtx:      cCtx,
		commitCancel:   cCancel,
		projQueue:      make(chan domain.ConvKey, 16384),
		projQueued:     make(map[domain.ConvKey]struct{}),
		projActive:     make(map[domain.ConvKey]struct{}),
		projResched:    make(map[domain.ConvKey]struct{}),
		policies:       make(map[string]domain.AppPolicy),
		groupMetaCache: make(map[domain.ConvKey]domain.GroupMeta),
		routeCache:     make(map[domain.ConvKey]*cachedGroupRoute),
		uidGroups:      make(map[domain.UserKey]map[domain.ConvKey]struct{}),
	}
	if routes != nil {
		d.unsubRoutes = routes.SubscribeRouteChanges(d.onUserRouteChanged)
	}
	d.actorPool = actor.NewMergerPool[domain.Message](
		cfg.ActorShards,
		2048,
		cfg.ChangeMergerBatch,
		cfg.ChangeMergerWait,
		d.handleLargeGroupMergedBatch,
	)
	for i := range d.commitShards {
		ch := make(chan committedBatchTask, cfg.CommitQueueSize)
		d.commitShards[i] = ch
		d.commitWG.Add(1)
		go d.runCommitShard(ch)
	}
	return d
}

// StartProjectionRecovery 绑定 TimelineStore 并启动独立后台投影对账协程：
// 定期扫描 `projected_seq < readable_seq` 的会话追平摘要，即使后续无新 Kafka 消息到达也能最终一致恢复，且绝不调用 ClaimWriterEpoch。
func (d *Dispatcher) StartProjectionRecovery(timeline domain.TimelineStore) {
	if timeline == nil {
		return
	}
	d.timelineMu.Lock()
	alreadyStarted := d.timeline != nil
	d.timeline = timeline
	d.timelineMu.Unlock()
	if alreadyStarted {
		return
	}
	const projWorkers = 32
	for range projWorkers {
		d.commitWG.Add(1)
		go d.runProjectionWorker(timeline)
	}
	d.commitWG.Add(1)
	go func() {
		defer d.commitWG.Done()
		ticker := time.NewTicker(d.cfg.ProjectionRecoveryInterval)
		defer ticker.Stop()
		var lastErrorLog time.Time
		for {
			select {
			case <-ticker.C:
				if _, err := d.RecoverPendingProjections(d.commitCtx, 256); err != nil &&
					d.commitCtx.Err() == nil && time.Since(lastErrorLog) >= 5*time.Second {
					log.Printf("conversation projection: %v", err)
					lastErrorLog = time.Now()
				}
			case <-d.commitCtx.Done():
				return
			}
		}
	}()
}

// NotifyProjectionPending 在消息提交成功后由 Transfer 主动唤醒摘要投影协程；
// 同一会话短时间内的多次提交会自动合并为一次投影，绝不阻塞落库主链路。
func (d *Dispatcher) NotifyProjectionPending(appID, convID string) {
	if d.commitCtx.Err() != nil {
		return
	}
	ck := domain.NewConvKey(appID, convID)
	d.projMu.Lock()
	if _, active := d.projActive[ck]; active {
		d.projResched[ck] = struct{}{}
		d.projMu.Unlock()
		return
	}
	if _, queued := d.projQueued[ck]; queued {
		d.projMu.Unlock()
		return
	}
	select {
	case d.projQueue <- ck:
		d.projQueued[ck] = struct{}{}
	default:
		// 队列满时交由后台扫描兜底，不反压落库主链路
	}
	d.projMu.Unlock()
}

func (d *Dispatcher) runProjectionWorker(tl domain.TimelineStore) {
	defer d.commitWG.Done()
	for {
		select {
		case ck := <-d.projQueue:
			d.drainProjectionKey(tl, ck)
		case <-d.commitCtx.Done():
			return
		}
	}
}

func (d *Dispatcher) drainProjectionKey(tl domain.TimelineStore, ck domain.ConvKey) {
	d.projMu.Lock()
	delete(d.projQueued, ck)
	d.projActive[ck] = struct{}{}
	d.projMu.Unlock()

	defer func() {
		d.projMu.Lock()
		delete(d.projActive, ck)
		_, needMore := d.projResched[ck]
		delete(d.projResched, ck)
		if needMore && d.commitCtx.Err() == nil {
			select {
			case d.projQueue <- ck:
				d.projQueued[ck] = struct{}{}
			default:
			}
		}
		d.projMu.Unlock()
	}()

	sk := ck.String()
	for d.commitCtx.Err() == nil {
		attempt, cancel := context.WithTimeout(d.commitCtx, 2*time.Second)
		head, err := tl.GetConvHeadMeta(attempt, sk)
		cancel()
		if err != nil || head.ReadableSeq <= head.ProjectedSeq {
			return
		}
		if err := d.recoverProjection(d.commitCtx, tl, head); err != nil {
			postCtx, pCancel := context.WithTimeout(d.commitCtx, time.Second)
			_ = tl.PostponeProjection(postCtx, sk, head.ProjectedSeq, time.Now().Add(time.Second))
			pCancel()
			return
		}
		d.metrics.RecoveredProjections.Add(1)
		if head.ReadableSeq-head.ProjectedSeq <= 200 {
			return
		}
	}
}

// projLockFor 返回按 ConvKey 哈希的分片互斥锁：保证同一会话实时投影与后台补偿投影严格串行，同时允许不同会话高并发执行。
func (d *Dispatcher) projLockFor(appID, convID string) *sync.Mutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(domain.NormalizeAppID(appID)))
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write([]byte(convID))
	return &d.projLocks[h.Sum32()&(projLockShards-1)]
}

// RecoverPendingProjections 显式执行一轮未完成摘要投影恢复（供后台定时扫描及故障注入测试直接触发）。
func (d *Dispatcher) RecoverPendingProjections(ctx context.Context, limit int) (int, error) {
	d.timelineMu.RLock()
	tl := d.timeline
	d.timelineMu.RUnlock()
	if tl == nil || d.convs == nil {
		return 0, nil
	}
	heads, err := tl.ListUnprojectedConvs(ctx, limit)
	if err != nil {
		return 0, err
	}
	recovered := 0
	var firstErr error
	for _, h := range heads {
		if err := ctx.Err(); err != nil {
			return recovered, err
		}
		if h.ReadableSeq <= h.ProjectedSeq {
			continue
		}
		if err := d.recoverProjection(ctx, tl, h); err != nil {
			key := domain.ScopedConvID(h.AppID, h.ConvID)
			deferErr := tl.PostponeProjection(ctx, key, h.ProjectedSeq, time.Now().Add(time.Second))
			if firstErr == nil {
				firstErr = errors.Join(fmt.Errorf("%s at seq %d: %w", key, h.ProjectedSeq, err), deferErr)
			}
			continue
		}
		d.metrics.RecoveredProjections.Add(1)
		recovered++
	}
	return recovered, firstErr
}

// recoverProjection 对单个会话从 ProjectedSeq 向后做一次补偿投影。
// 持分片投影锁，确保与实时投影严格互斥；带 2s 超时防止慢会话拖死后台扫描。
// 由 RecoverPendingProjections 调用。
func (d *Dispatcher) recoverProjection(ctx context.Context, tl domain.TimelineStore, head domain.ConvHeadMeta) error {
	attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	lock := d.projLockFor(head.AppID, head.ConvID)
	lock.Lock()
	defer lock.Unlock()

	key := domain.ScopedConvID(head.AppID, head.ConvID)
	span := min(head.ReadableSeq-head.ProjectedSeq, 200) // 每轮最多补 200 条，控制单次处理规模
	targetSeq := head.ProjectedSeq + span
	msgs, err := tl.ReadRange(attempt, key, head.ProjectedSeq, targetSeq, int(span))
	if err != nil {
		return err
	}
	if err := d.projectRangeLocked(attempt, head.AppID, head.ConvID, msgs, head.ProjectedSeq, targetSeq); err != nil {
		return err
	}
	return tl.AdvanceProjectedSeq(attempt, key, targetSeq)
}

// runCommitShard 是每个提交分片的消费协程：串行处理本分片的在线推送任务。
// 收到停止信号后以非阻塞方式排空队列，避免已入队批次被静默丢弃。
// 由 NewDispatcher 启动。
func (d *Dispatcher) runCommitShard(ch <-chan committedBatchTask) {
	defer d.commitWG.Done()
	for {
		select {
		case task := <-ch:
			d.processOnlinePushBatch(context.Background(), task.appID, task.convID, task.msgs)
		case <-d.commitCtx.Done():
			for {
				select {
				case task := <-ch:
					d.processOnlinePushBatch(context.Background(), task.appID, task.convID, task.msgs)
				default:
					return
				}
			}
		}
	}
}

// onUserRouteChanged 是路由变更订阅回调：只把受影响 uid 记入脏集合，不立即重建块。
// 真正的补丁在下次取路由时按脏 UID 数量决定走增量补丁还是全量重建。
func (d *Dispatcher) onUserRouteChanged(appID string, uid uint64, _ string) {
	uk := domain.NewUserKey(appID, uid)
	d.cacheMu.Lock()
	convs := d.uidGroups[uk]
	if len(convs) == 0 { // 该用户不在任何缓存会话中，无需标脏
		d.cacheMu.Unlock()
		return
	}
	for ck := range convs {
		if entry, ok := d.routeCache[ck]; ok {
			if entry.dirtyUIDs == nil {
				entry.dirtyUIDs = make(map[uint64]struct{})
			}
			entry.dirtyUIDs[uid] = struct{}{}
		}
	}
	d.cacheMu.Unlock()
}

// SetAppPolicy 按租户覆盖分发策略；由配置热更新或管理接口调用。
// 未指定大群阈值时回落到全局默认值。
func (d *Dispatcher) SetAppPolicy(p domain.AppPolicy) {
	if p.LargeGroupThreshold <= 0 {
		p.LargeGroupThreshold = d.cfg.LargeGroupThreshold
	}
	normApp := domain.NormalizeAppID(p.AppID)
	p.AppID = normApp
	d.policyMu.Lock()
	d.policies[normApp] = p
	d.policyMu.Unlock()
}

// GetAppPolicy 返回租户分发策略，未配置时给出默认值（RouteBlock + 全局大群阈值）。
// 由所有需要判定扩散模式与分发方式的投影/推送路径调用。
func (d *Dispatcher) GetAppPolicy(appID string) domain.AppPolicy {
	normApp := domain.NormalizeAppID(appID)
	d.policyMu.RLock()
	p, ok := d.policies[normApp]
	d.policyMu.RUnlock()
	if ok {
		return p
	}
	return domain.AppPolicy{
		AppID:               normApp,
		FanoutMode:          domain.FanoutModeRouteBlock,
		LargeGroupThreshold: d.cfg.LargeGroupThreshold,
	}
}

// Stop 幂等关闭分发器：退订路由变更、取消后台协程、等待队列排空、停止 Actor。
// 由服务退出流程调用；顺序保证不会再有任务提交后协程却已退出。
func (d *Dispatcher) Stop() {
	d.stopOnce.Do(func() {
		if d.unsubRoutes != nil {
			d.unsubRoutes()
		}
		d.commitCancel()
		d.commitWG.Wait()
		d.actorPool.Stop()
	})
}

func (d *Dispatcher) DroppedPushBatches() int64      { return d.metrics.DroppedPushBatches.Load() }   // DroppedPushBatches 返回因队列满而丢弃的批次数，用于观测推送降级程度。
func (d *Dispatcher) RecoveredProjections() int64    { return d.metrics.RecoveredProjections.Load() } // RecoveredProjections 返回后台补偿已追平的会话数。
func (d *Dispatcher) LocalRoomBroadcastCount() int64 { return d.metrics.LocalRoomBroadcast.Load() }   // LocalRoomBroadcastCount 返回直播间本地广播次数。

// MetricsSnapshot 一次性读取推送类核心指标快照，供监控上报。
func (d *Dispatcher) MetricsSnapshot() (direct, hotPush, installs, savedBytes, attempted, dropped int64) {
	return d.metrics.DirectPushes.Load(),
		d.metrics.RoomwireHotPushes.Load(),
		d.metrics.RoomwireInstalls.Load(),
		d.metrics.SavedMetadataBytes.Load(),
		d.metrics.TotalAttemptedConn.Load(),
		d.metrics.TotalDroppedConn.Load()
}

// RouteCacheStats 返回路由缓存全量重建与增量补丁次数，用于评估缓存策略效果。
func (d *Dispatcher) RouteCacheStats() (fullRebuilds, partialPatches int64) {
	return d.metrics.RouteFullRebuilds.Load(), d.metrics.RoutePartialPatches.Load()
}

// ============================================================
// 1. 持久摘要投影与单向扩散模式判定（实现 transfer.SummaryProjector）
// ============================================================

// ResolveDiffusionMode 查询会话持久化的扩散模式：
// 普通群人数突破阈值时单向升级为 DiffusionRead 并持久化，人数减少绝不自动降回写扩散，杜绝摘要水位断层！
func (d *Dispatcher) ResolveDiffusionMode(ctx context.Context, appID, convID string, convType domain.ConvType, switchSeq int64) (domain.DiffusionMode, bool) {
	normApp := domain.NormalizeAppID(appID)
	policy := d.GetAppPolicy(normApp)
	if policy.FanoutMode == domain.FanoutModeLocalRoom || convType == domain.ConvTypeChannel {
		return domain.DiffusionRead, true
	}
	if convType == domain.ConvTypePrivate {
		return domain.DiffusionWrite, false
	}
	if convType == domain.ConvTypeGroup && d.convs != nil {
		gh, ok, err := d.convs.GetGroupHeader(ctx, normApp, convID, policy.LargeGroupThreshold)
		if err == nil && ok {
			if gh.DiffusionMode == domain.DiffusionRead {
				return domain.DiffusionRead, true
			}
			if gh.NeedsReadUpgrade {
				_, _ = d.convs.UpgradeGroupDiffusionMode(ctx, normApp, convID, switchSeq)
				return domain.DiffusionRead, true
			}
		}
	}
	return domain.DiffusionWrite, false
}

// ProjectRange 执行成员级幂等摘要投影：
//   - 私聊/写扩散小群：为每个成员精确统计 `(st.SummarySeq, toSeq]` 区间内的 `@` 增量，携带精确 `MembershipVersion` 执行 CAS 更新；
//     即使 100 人写完前 80 人后宕机，重放时前 80 人因 `st.SummarySeq == toSeq` 自动幂等跳过，绝不双计 `@`！
//   - 读扩散大群：仅将消息中的定向 `@` 幂等写入稀疏提醒索引 `RecordMentions`，不遍历全群成员。
func (d *Dispatcher) ProjectRange(ctx context.Context, appID, convID string, msgs []domain.Message, fromSeq, toSeq int64) error {
	if d.convs == nil || toSeq <= fromSeq {
		return nil
	}
	lock := d.projLockFor(appID, convID)
	lock.Lock()
	defer lock.Unlock()
	return d.projectRangeLocked(ctx, appID, convID, msgs, fromSeq, toSeq)
}

// projectRangeLocked 是持锁状态下的实际投影逻辑，由 ProjectRange 与 recoverProjection 调用。
// 私聊/写扩散群逐成员做幂等增量统计，读扩散大群只写稀疏 @ 索引。
func (d *Dispatcher) projectRangeLocked(ctx context.Context, appID, convID string, msgs []domain.Message, fromSeq, toSeq int64) error {
	if d.convs == nil || toSeq <= fromSeq {
		return nil
	}
	normApp := domain.NormalizeAppID(appID)

	switch {
	case strings.HasPrefix(convID, "p:"):
		u1, u2, ok := parsePrivate(convID)
		if !ok || len(msgs) == 0 {
			return nil
		}
		last := msgs[len(msgs)-1]
		brief := makeBrief(last)
		type privateConvStateBatchReader interface {
			GetPrivateConvStates(ctx context.Context, appID string, u1, u2 uint64, convID string) (map[uint64]domain.UserConvState, error)
		}
		var batchStates map[uint64]domain.UserConvState
		if br, ok := d.convs.(privateConvStateBatchReader); ok {
			var err error
			batchStates, err = br.GetPrivateConvStates(ctx, normApp, u1, u2, convID)
			if err != nil {
				return err
			}
		}
		type privateSummaryPairApplier interface {
			ApplyPrivateSummaryPair(ctx context.Context, m1, m2 domain.ConvSummaryMutation) (int64, error)
		}
		var muts []domain.ConvSummaryMutation
		for _, uid := range []uint64{u1, u2} {
			var st domain.UserConvState
			var exists bool
			if batchStates != nil {
				st, exists = batchStates[uid]
			} else {
				var err error
				st, exists, err = d.convs.GetUserConvState(ctx, normApp, uid, convID)
				if err != nil {
					return err
				}
			}
			if exists && st.SummarySeq >= toSeq { // 成员级幂等：已投影到该位点则跳过，重放不会双计
				continue
			}
			var prevSum int64
			if exists {
				prevSum = st.SummarySeq
			}
			var advRead int64
			for _, m := range msgs {
				if m.Seq > prevSum && m.SenderID == uid && m.Seq > advRead {
					advRead = m.Seq
				}
			}
			muts = append(muts, domain.ConvSummaryMutation{
				AppID:             normApp,
				UserID:            uid,
				ConvID:            convID,
				ConvType:          domain.ConvTypePrivate,
				MembershipVersion: st.MembershipVersion,
				FromSummarySeq:    prevSum,
				TargetSummarySeq:  toSeq,
				LastMsgSeq:        last.Seq,
				LastMsgBrief:      brief,
				LastMsgTimeMs:     last.CreatedAtMs,
				AdvanceSenderRead: advRead,
			})
		}
		if len(muts) == 2 && u1 != u2 {
			if pa, ok := d.convs.(privateSummaryPairApplier); ok {
				if n, err := pa.ApplyPrivateSummaryPair(ctx, muts[0], muts[1]); err != nil {
					return err
				} else if n == 2 {
					return nil
				}
			}
		}
		for _, mut := range muts {
			if err := d.applyConvSummary(ctx, mut); err != nil {
				return err
			}
		}
		return nil

	case strings.HasPrefix(convID, "g:"):
		policy := d.GetAppPolicy(normApp)
		gh, ok, err := d.convs.GetGroupHeader(ctx, normApp, convID, policy.LargeGroupThreshold)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		mode := gh.DiffusionMode
		if gh.NeedsReadUpgrade {
			mode, err = d.convs.UpgradeGroupDiffusionMode(ctx, normApp, convID, toSeq)
			if err != nil {
				return err
			}
		}
		// 万人大群读扩散模式：仅维护稀疏 @ 索引，不写全量成员行
		if mode == domain.DiffusionRead || policy.FanoutMode == domain.FanoutModeLocalRoom {
			for _, m := range msgs {
				if len(m.AtUserIDs) > 0 {
					if err := d.convs.RecordMentions(ctx, normApp, convID, m.Seq, m.AtUserIDs); err != nil {
						return err
					}
				}
			}
			return nil
		}

		gm, mOK, err := d.groupMetaForHeader(ctx, gh)
		if err != nil {
			return err
		}
		if !mOK || len(msgs) == 0 {
			return nil
		}
		last := msgs[len(msgs)-1]
		brief := makeBrief(last)

		for uid, joinMinSeq := range gm.Members {
			if toSeq <= joinMinSeq { // 消息全在入群之前，对该成员不可见
				continue
			}
			memEpoch := gm.MemberEpochs[uid]
			st, exists, err := d.convs.GetUserConvState(ctx, normApp, uid, convID)
			if err != nil {
				return err
			}
			if !exists {
				continue
			}
			if memEpoch > 0 && st.MembershipVersion > 0 && st.MembershipVersion != memEpoch { // 成员代次已变（退群/重入群），放弃本次投影避免错计
				continue
			}
			if st.SummarySeq >= toSeq { // 同上：群成员幂等短路
				continue
			}
			// 仅统计严格大于该成员自身 st.SummarySeq 且 > joinMinSeq 的消息中的 @ 次数，保证中途宕机重放 100% 幂等！
			var mentionDelta int32
			var advRead int64
			for _, m := range msgs {
				if m.Seq <= st.SummarySeq || m.Seq <= joinMinSeq {
					continue
				}
				if m.SenderID == uid && m.Seq > advRead {
					advRead = m.Seq
				}
				for _, atUID := range m.AtUserIDs {
					if atUID == uid {
						mentionDelta++
						break
					}
				}
			}
			if err := d.applyConvSummary(ctx, domain.ConvSummaryMutation{
				AppID:             normApp,
				UserID:            uid,
				ConvID:            convID,
				ConvType:          domain.ConvTypeGroup,
				MembershipVersion: memEpoch,
				FromSummarySeq:    st.SummarySeq,
				TargetSummarySeq:  toSeq,
				LastMsgSeq:        last.Seq,
				LastMsgBrief:      brief,
				LastMsgTimeMs:     last.CreatedAtMs,
				MentionDelta:      mentionDelta,
				AdvanceSenderRead: advRead,
			}); err != nil {
				return err
			}
		}
		return nil
	}
	return nil
}

// ============================================================
// 2. 异步非阻塞瞬态在线推送（与持久摘要投影物理分离）
// ============================================================

// applyConvSummary 提交单个成员的会话摘要变更，并在 CAS 未生效时复核状态。
// 复核用于区分「并发已完成」（视为成功）与「成员状态/版本已变导致真冲突」（报错触发重试）。
// 由 projectRangeLocked 调用。
func (d *Dispatcher) applyConvSummary(ctx context.Context, mut domain.ConvSummaryMutation) error {
	applied, err := d.convs.ApplyConvSummary(ctx, mut)
	if err != nil || applied {
		return err
	}
	st, exists, err := d.convs.GetUserConvState(ctx, mut.AppID, mut.UserID, mut.ConvID)
	if err != nil {
		return err
	}
	if exists && (st.SummarySeq >= mut.TargetSummarySeq || // 已追平、版本变化、退群或水位越界均视为无需再写
		(mut.MembershipVersion != 0 && st.MembershipVersion != mut.MembershipVersion) ||
		st.MemberStatus == domain.MemberStatusLeft || st.MaxSeq < 0 ||
		(st.MaxSeq > 0 && mut.TargetSummarySeq > st.MaxSeq) ||
		mut.TargetSummarySeq < st.MinSeq) {
		return nil
	}
	return errors.New("conversation summary changed during projection")
}

// loadGroupMeta 按 MemberVersion 复用群元数据缓存；版本变化或查不到头信息即失效重建。
// 超大群不缓存，缓存满时淘汰最早过期条目。由投影与推送两个路径共同调用。
func (d *Dispatcher) loadGroupMeta(ctx context.Context, appID, convID string) (domain.GroupMeta, bool, error) {
	ck := domain.NewConvKey(appID, convID)
	gh, ok, err := d.convs.GetGroupHeader(ctx, ck.AppID, ck.ConvID, 0)
	if err != nil || !ok {
		d.metaMu.Lock()
		delete(d.groupMetaCache, ck)
		d.metaMu.Unlock()
		return domain.GroupMeta{}, false, err
	}
	return d.groupMetaForHeader(ctx, gh)
}

func (d *Dispatcher) groupMetaForHeader(ctx context.Context, gh domain.GroupHeader) (domain.GroupMeta, bool, error) {
	ck := domain.NewConvKey(gh.AppID, gh.ConvID)
	d.metaMu.RLock()
	cached, hit := d.groupMetaCache[ck]
	d.metaMu.RUnlock()
	if hit && cached.MemberVersion == gh.MemberVersion { // 版本一致才复用，避免成员变更后推送给已退群用户
		cached.MutedAll = gh.MutedAll
		cached.DiffusionMode = gh.DiffusionMode
		return cached, true, nil
	}

	gm, ok, err := d.convs.GetGroupMeta(ctx, ck.AppID, ck.ConvID)
	if err != nil || !ok {
		return domain.GroupMeta{}, false, err
	}
	d.metaMu.Lock()
	if len(gm.Members) > maxCachedGroupMembers { // 超大群不进缓存，防止单条目撑爆内存
		delete(d.groupMetaCache, ck)
	} else {
		if _, exists := d.groupMetaCache[ck]; !exists && len(d.groupMetaCache) >= maxCachedGroups {
			for evicted := range d.groupMetaCache {
				delete(d.groupMetaCache, evicted)
				break
			}
		}
		d.groupMetaCache[ck] = gm
	}
	d.metaMu.Unlock()
	return gm, true, nil
}

// 数字相邻的私聊 ID 在 FNV 低位上偏斜明显。将整个 32 位哈希等比例映射到队列，
// 同一租户、同一会话仍只由一个协程按提交顺序处理。此映射与 Kafka 分区无关。
func pushShard(key string, count int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(uint64(h.Sum32()) * uint64(count) >> 32)
}

// OnCommittedBatch 实现异步非阻塞在线推送投递。
func (d *Dispatcher) OnCommittedBatch(_ context.Context, convID string, msgs []domain.Message) {
	if len(msgs) == 0 {
		return
	}
	if d.commitCtx.Err() != nil {
		return
	}
	appID := domain.NormalizeAppID(msgs[0].AppID)
	cp := make([]domain.Message, len(msgs))
	copy(cp, msgs)

	sk := domain.ScopedConvID(appID, convID)
	idx := pushShard(sk, len(d.commitShards))

	select {
	case d.commitShards[idx] <- committedBatchTask{appID: appID, convID: convID, msgs: cp}:
	default:
		d.metrics.DroppedPushBatches.Add(1)
	}
}

// processOnlinePushBatch 按会话类型选择推送路径：私聊直推、小群按入群边界切分后直推、
// 大群/直播间走 Sharded Actor 的在线批次聚合。由 runCommitShard 调用。
func (d *Dispatcher) processOnlinePushBatch(ctx context.Context, appID, convID string, msgs []domain.Message) {
	if len(msgs) == 0 {
		return
	}
	normApp := domain.NormalizeAppID(appID)
	policy := d.GetAppPolicy(normApp)
	scopedKey := domain.ScopedConvID(normApp, convID)
	first := msgs[0]
	// A projection/replay batch can straddle a mode or membership transition.
	for i := 1; i < len(msgs); i++ {
		if msgs[i].HotPush != first.HotPush || msgs[i].GuildVersion != first.GuildVersion {
			d.processOnlinePushBatch(ctx, appID, convID, msgs[:i])
			d.processOnlinePushBatch(ctx, appID, convID, msgs[i:])
			return
		}
	}
	if first.HotPush {
		if first.ConvType == domain.ConvTypeGroup && first.GuildVersion > 0 {
			d.pushGuild(ctx, domain.NewConvKey(normApp, convID), msgs)
		}
		return
	}
	switch first.ConvType {
	case domain.ConvTypePrivate:
		u1, u2, ok := parsePrivate(convID)
		if ok {
			d.pushDirectToUsers(ctx, normApp, []uint64{u1, u2}, convID, msgs)
		}
	case domain.ConvTypeGroup:
		gh, ok, err := d.convs.GetGroupHeader(ctx, normApp, convID, policy.LargeGroupThreshold)
		if err != nil || !ok {
			return
		}
		if gh.DiffusionMode == domain.DiffusionRead || gh.NeedsReadUpgrade || // 大群/读扩散改走块推送，避免逐个成员直推
			policy.FanoutMode == domain.FanoutModeLocalRoom {
			d.submitOnlineBatch(scopedKey, msgs)
			return
		}
		if gm, ok, err := d.groupMetaForHeader(ctx, gh); err == nil && ok {
			for _, chunk := range splitAtJoinBoundaries(msgs, gm.Members) {
				uids := make([]uint64, 0, len(gm.Members))
				for uid, joinSeq := range gm.Members {
					if chunk[0].Seq > joinSeq {
						uids = append(uids, uid)
					}
				}
				d.pushDirectToUsers(ctx, normApp, uids, convID, chunk)
			}
		}
	case domain.ConvTypeChannel:
		if policy.FanoutMode == domain.FanoutModeLocalRoom {
			d.submitOnlineBatch(scopedKey, msgs)
		} else if _, ok, err := d.convs.GetGroupHeader(ctx, normApp, convID, 0); err == nil && ok {
			d.submitOnlineBatch(scopedKey, msgs)
		}
	}
}

// submitOnlineBatch 将消息逐条非阻塞提交给按会话哈希的 Actor 分片。
// TrySubmit 失败即计入 DroppedPushBatches 并立即返回：在线推送是尽力而为，绝不反压主链路。
func (d *Dispatcher) submitOnlineBatch(scopedKey string, msgs []domain.Message) {
	appID := domain.ParseConvKey(scopedKey).AppID
	for _, m := range msgs {
		m.AppID = appID
		if !d.actorPool.TrySubmit(scopedKey, m) {
			d.metrics.DroppedPushBatches.Add(1)
			return
		}
	}
}

// Within each chunk, every member is eligible for either all or none of the
// messages. Splitting only at join boundaries keeps ordinary batches intact.
// splitAtJoinBoundaries 仅在成员入群水位处切分批次，保证每个分片内成员资格一致，
// 使「该成员是否可见整批消息」可在分片粒度一次性判定。
func splitAtJoinBoundaries(msgs []domain.Message, members map[uint64]int64) [][]domain.Message {
	if len(msgs) == 0 {
		return nil
	}
	lo, hi := msgs[0].Seq, msgs[0].Seq
	for _, msg := range msgs[1:] {
		lo, hi = min(lo, msg.Seq), max(hi, msg.Seq)
	}
	if lo == hi {
		return [][]domain.Message{msgs}
	}
	var thresholds []int64
	for _, seq := range members {
		if seq >= lo && seq < hi {
			thresholds = append(thresholds, seq)
		}
	}
	slices.Sort(thresholds)
	boundary := func(seq int64) int {
		if seq <= 0 {
			return -1
		}
		return sort.Search(len(thresholds), func(i int) bool { return thresholds[i] >= seq })
	}
	var chunks [][]domain.Message
	start, current := 0, boundary(msgs[0].Seq)
	for i := 1; i < len(msgs); i++ {
		next := boundary(msgs[i].Seq)
		if next != current {
			chunks = append(chunks, msgs[start:i])
			start, current = i, next
		}
	}
	return append(chunks, msgs[start:])
}

// handleLargeGroupMergedBatch 是 Change Merger 的刷批回调：把聚合后的消息编码成帧，
// 按网关维度用 Roomwire 块批量推送；直播间本地广播走无差别的 BroadcastLocalRoom。
// 由 actor.MergerPool 在攒够 N 条或等满 T 毫秒后调用。
func (d *Dispatcher) handleLargeGroupMergedBatch(ctx context.Context, scopedKey string, batch []domain.Message) {
	if len(batch) == 0 || d.gateways == nil {
		return
	}
	ck := domain.ParseConvKey(scopedKey)
	policy := d.GetAppPolicy(ck.AppID)
	if batch[0].ConvType == domain.ConvTypeChannel && policy.FanoutMode == domain.FanoutModeLocalRoom {
		frames, err := encodeBatchFrames(ck.ConvID, batch)
		if err != nil {
			return
		}
		for _, frame := range frames {
			for _, gw := range d.gateways.AllGateways() {
				attempted, dropped := gw.BroadcastLocalRoom(ctx, scopedKey, frame)
				d.metrics.LocalRoomBroadcast.Add(1)
				d.metrics.TotalAttemptedConn.Add(int64(attempted))
				d.metrics.TotalDroppedConn.Add(int64(dropped))
			}
		}
		return
	}

	gm, ok, err := d.loadGroupMeta(ctx, ck.AppID, ck.ConvID)
	if err != nil || !ok || len(gm.Members) == 0 {
		return
	}
	byGW := d.getOrBuildGroupRoute(ctx, gm, domain.FanoutModeRouteBlock)
	for _, chunk := range splitAtJoinBoundaries(batch, gm.Members) {
		if chunk[0].Seq <= 0 { // 无有效 seq 的批次无法按入群水位过滤，跳过
			continue
		}
		frames, err := encodeBatchFrames(ck.ConvID, chunk)
		if err != nil {
			continue
		}
		minSeq := chunk[0].Seq
		for _, m := range chunk[1:] {
			minSeq = min(minSeq, m.Seq)
		}
		for gwID, blocks := range byGW {
			if gw, exists := d.gateways.GetGateway(gwID); exists {
				d.pushGroupFrames(ctx, gw, scopedKey, minSeq, blocks, frames)
			}
		}
	}
}

// pushGroupFrames 对每个网关、每个 Roomwire 块、每帧执行推送。
// 块缺失时先安装再重推（冷启动路径）；命中则累计 SavedMetadataBytes，量化省下的路由元数据带宽。
func (d *Dispatcher) pushGroupFrames(ctx context.Context, gw domain.GatewayPusher, scopedKey string,
	minSeq int64, blocks []roomwire.Block, frames []protocol.ImmutableFrame,
) {
	for _, frame := range frames {
		for _, blk := range blocks {
			attempted, dropped, missing := gw.PushByBlock(ctx, blk.Key, scopedKey, minSeq, frame)
			if missing { // 网关本地尚无该块：先安装，安装失败则放弃本次推送
				if err := gw.InstallBlock(ctx, blk); err != nil {
					continue
				}
				d.metrics.RoomwireInstalls.Add(1)
				attempted, dropped, _ = gw.PushByBlock(ctx, blk.Key, scopedKey, minSeq, frame)
			} else {
				d.metrics.RoomwireHotPushes.Add(1) // 命中缓存，省去逐成员下发路由元数据
				d.metrics.SavedMetadataBytes.Add(int64(roomwire.RawTargetBytes(len(blk.Targets))))
			}
			d.metrics.TotalAttemptedConn.Add(int64(attempted))
			d.metrics.TotalDroppedConn.Add(int64(dropped))
		}
	}
}

// buildBlocksByGateway 按网关聚合「成员 -> ConnID/UserID/入群水位」，再用内容寻址哈希切成块。
// 只有仍在成员表中的在线端才进入块，避免向已退群连接推送。
func buildBlocksByGateway(scopedConv string, members map[uint64]int64, userRoutes map[uint64][]domain.DeviceRoute) (map[string][]roomwire.Block, int) {
	perGW := make(map[string][]roomwire.Target)
	totalTargets := 0
	for uid, devRoutes := range userRoutes {
		minSeq, isMem := members[uid]
		if !isMem { // 路由指向的已非群成员，跳过
			continue
		}
		for _, r := range devRoutes {
			perGW[r.GatewayID] = append(perGW[r.GatewayID], roomwire.Target{
				UserID: uid,
				ConnID: r.ConnID,
				MinSeq: minSeq,
			})
			totalTargets++
		}
	}
	byGW := make(map[string][]roomwire.Block, len(perGW))
	for gwID, targets := range perGW {
		byGW[gwID] = roomwire.BuildHashBucketBlocks(scopedConv, targets)
	}
	return byGW, totalTargets
}

// cloneGatewayBlocks 深拷贝路由块快照，使读路径在锁外安全使用，不受后续缓存重建影响。
func cloneGatewayBlocks(src map[string][]roomwire.Block) map[string][]roomwire.Block {
	out := make(map[string][]roomwire.Block, len(src))
	for k, v := range src {
		cp := make([]roomwire.Block, len(v))
		copy(cp, v)
		out[k] = cp
	}
	return out
}

// getOrBuildGroupRoute 取会话的路由块：缓存有效且无脏成员时直接返回快照；
// 脏成员数量不多时走增量补丁，否则全量重建。补丁与重建均在写锁内二次校验成员版本，
// 防止并发成员变更导致用旧版本块推送。
func (d *Dispatcher) getOrBuildGroupRoute(ctx context.Context, gm domain.GroupMeta, mode domain.FanoutMode) map[string][]roomwire.Block {
	now := time.Now()
	ck := domain.NewConvKey(gm.AppID, gm.ConvID)
	scopedConv := ck.String()

	d.cacheMu.RLock()
	cached, ok := d.routeCache[ck]
	if ok && cached.mode == mode && cached.memberVersion == gm.MemberVersion && now.Before(cached.expiresAt) && len(cached.dirtyUIDs) == 0 { // 缓存完全有效且无脏 UID，直接返回快照
		snap := cloneGatewayBlocks(cached.byGateway)
		d.cacheMu.RUnlock()
		return snap
	}
	var dirtySlice []uint64
	canPatch := ok && cached.mode == mode && cached.memberVersion == gm.MemberVersion && now.Before(cached.expiresAt) &&
		len(cached.dirtyUIDs) > 0 && len(cached.dirtyUIDs) <= maxIncrementalDirtyUIDs
	if canPatch {
		dirtySlice = make([]uint64, 0, len(cached.dirtyUIDs))
		for uid := range cached.dirtyUIDs {
			dirtySlice = append(dirtySlice, uid)
		}
	}
	d.cacheMu.RUnlock()

	if canPatch && d.routes != nil {
		patchedRoutes, err := d.routes.BatchGetUserRoutes(ctx, ck.AppID, dirtySlice)
		if err == nil {
			d.cacheMu.Lock()
			cur, stillOK := d.routeCache[ck]
			if stillOK && cur.mode == mode && cur.memberVersion == gm.MemberVersion && now.Before(cur.expiresAt) {
				for _, uid := range dirtySlice {
					if devs := patchedRoutes[uid]; len(devs) > 0 {
						cur.userRoutes[uid] = devs
					} else {
						delete(cur.userRoutes, uid)
					}
					delete(cur.dirtyUIDs, uid)
				}
				d.routeCacheWeight -= cur.totalTargets
				cur.byGateway, cur.totalTargets = buildBlocksByGateway(scopedConv, cur.members, cur.userRoutes)
				d.routeCacheWeight += cur.totalTargets
				snap := cloneGatewayBlocks(cur.byGateway)
				d.trimRouteCacheLocked(now)
				d.cacheMu.Unlock()
				d.metrics.RoutePartialPatches.Add(1)
				return snap
			}
			d.cacheMu.Unlock()
		}
	}

	uids := make([]uint64, 0, len(gm.Members))
	membersCopy := make(map[uint64]int64, len(gm.Members))
	for uid, minSeq := range gm.Members {
		uids = append(uids, uid)
		membersCopy[uid] = minSeq
	}
	var userRoutes map[uint64][]domain.DeviceRoute
	if d.routes != nil {
		var err error
		userRoutes, err = d.routes.BatchGetUserRoutes(ctx, ck.AppID, uids)
		if err != nil {
			return nil
		}
	}
	if userRoutes == nil {
		userRoutes = make(map[uint64][]domain.DeviceRoute)
	}
	byGW, totalTargets := buildBlocksByGateway(scopedConv, membersCopy, userRoutes)

	built := &cachedGroupRoute{
		mode:          mode,
		memberVersion: gm.MemberVersion,
		expiresAt:     now.Add(d.cfg.RouteCacheTTL),
		members:       membersCopy,
		userRoutes:    userRoutes,
		dirtyUIDs:     make(map[uint64]struct{}),
		byGateway:     byGW,
		totalTargets:  totalTargets,
	}

	d.cacheMu.Lock()
	d.removeRouteLocked(ck)
	if len(membersCopy)+totalTargets > maxRouteCacheWeight {
		d.cacheMu.Unlock()
		return byGW
	}
	d.routeCache[ck] = built
	d.routeCacheWeight += len(membersCopy) + totalTargets
	for uid := range membersCopy {
		uk := domain.NewUserKey(ck.AppID, uid)
		set, has := d.uidGroups[uk]
		if !has {
			set = make(map[domain.ConvKey]struct{})
			d.uidGroups[uk] = set
		}
		set[ck] = struct{}{}
	}
	snap := cloneGatewayBlocks(built.byGateway)
	d.trimRouteCacheLocked(now)
	d.cacheMu.Unlock()

	d.metrics.RouteFullRebuilds.Add(1)
	return snap
}

// removeRouteLocked 删除一条路由缓存并同步扣减权重与反向索引；调用方须持有 cacheMu 写锁。
func (d *Dispatcher) removeRouteLocked(key domain.ConvKey) {
	entry, exists := d.routeCache[key]
	if !exists {
		return
	}
	delete(d.routeCache, key)
	d.routeCacheWeight -= len(entry.members) + entry.totalTargets
	for uid := range entry.members {
		user := domain.NewUserKey(key.AppID, uid)
		groups := d.uidGroups[user]
		delete(groups, key)
		if len(groups) == 0 {
			delete(d.uidGroups, user)
		}
	}
}

// trimRouteCacheLocked 清理过期条目，并在条目数或总权重超限时按最早过期优先淘汰。
// 调用方须持有 cacheMu 写锁。
func (d *Dispatcher) trimRouteCacheLocked(now time.Time) {
	for key, entry := range d.routeCache {
		if !now.Before(entry.expiresAt) {
			d.removeRouteLocked(key)
		}
	}
	for len(d.routeCache) > maxCachedGroups || d.routeCacheWeight > maxRouteCacheWeight {
		var oldest domain.ConvKey
		var expires time.Time
		for key, entry := range d.routeCache {
			if expires.IsZero() || entry.expiresAt.Before(expires) {
				oldest, expires = key, entry.expiresAt
			}
		}
		d.removeRouteLocked(oldest)
	}
}

// pushDirectToUsers 用于私聊/小群：按用户点查在线路由，按网关聚合 ConnID 后直推。
// 查询或编码失败直接放弃，推送是尽力而为。
func (d *Dispatcher) pushDirectToUsers(ctx context.Context, appID string, userIDs []uint64, convID string, msgs []domain.Message) {
	if len(userIDs) == 0 || len(msgs) == 0 || d.routes == nil || d.gateways == nil {
		return
	}
	frames, err := encodeBatchFrames(convID, msgs)
	if err != nil || len(frames) == 0 {
		return
	}
	routesByUser, err := d.routes.BatchGetUserRoutes(ctx, appID, userIDs)
	if err != nil {
		return
	}
	perGW := make(map[string][]uint64)
	for _, devList := range routesByUser {
		for _, r := range devList {
			perGW[r.GatewayID] = append(perGW[r.GatewayID], r.ConnID)
		}
	}
	for gwID, connIDs := range perGW {
		gw, ok := d.gateways.GetGateway(gwID)
		if !ok {
			continue
		}
		for _, frame := range frames {
			attempted, dropped := gw.PushDirect(ctx, connIDs, frame)
			d.metrics.DirectPushes.Add(1)
			d.metrics.TotalAttemptedConn.Add(int64(attempted))
			d.metrics.TotalDroppedConn.Add(int64(dropped))
		}
	}
}

// BizGroupPush 供内部业务向指定用户集合下发系统消息，返回实际触达的连接数。
// 不经过会话摘要投影，仅做一次瞬态直推。
func (d *Dispatcher) BizGroupPush(ctx context.Context, appID string, userIDs []uint64, contentType int32, payload []byte) int {
	if len(userIDs) == 0 || d.routes == nil || d.gateways == nil {
		return 0
	}
	normApp := domain.NormalizeAppID(appID)
	msg := domain.Message{
		AppID:       normApp,
		ConvID:      "sys:" + normApp,
		ConvType:    domain.ConvTypeSystem,
		ContentType: contentType,
		Payload:     payload,
		CreatedAtMs: time.Now().UnixMilli(),
	}
	frames, err := encodeBatchFrames(msg.ConvID, []domain.Message{msg})
	if err != nil || len(frames) == 0 {
		return 0
	}
	routesByUser, _ := d.routes.BatchGetUserRoutes(ctx, normApp, userIDs)
	perGW := make(map[string][]uint64)
	for _, list := range routesByUser {
		for _, r := range list {
			perGW[r.GatewayID] = append(perGW[r.GatewayID], r.ConnID)
		}
	}
	targeted := 0
	for gwID, connIDs := range perGW {
		gw, ok := d.gateways.GetGateway(gwID)
		if !ok {
			continue
		}
		for _, frame := range frames {
			attempted, _ := gw.PushDirect(ctx, connIDs, frame)
			targeted += attempted
		}
	}
	return targeted
}

// PushRecallControl 实现 msgcore.DownlinkHook：把撤回控制消息走正常在线推送链路下发。
func (d *Dispatcher) PushRecallControl(ctx context.Context, msg domain.Message) {
	d.OnCommittedBatch(ctx, msg.ConvID, []domain.Message{msg})
}

// PushReadSync 实现 msgcore.DownlinkHook：向同一用户的其他在线端推送已读游标同步帧。
func (d *Dispatcher) PushReadSync(ctx context.Context, appID string, userID uint64, convID string, hasReadSeq int64) {
	if d.routes == nil || d.gateways == nil {
		return
	}
	data, err := json.Marshal(domain.ReadReportAck{
		Code:       0,
		ConvID:     convID,
		HasReadSeq: hasReadSeq,
	})
	if err != nil {
		return
	}
	frame, err := protocol.Encode(protocol.CmdReadAck, data)
	if err != nil {
		return
	}
	routes, _ := d.routes.GetUserRoutes(ctx, domain.NormalizeAppID(appID), userID)
	perGW := make(map[string][]uint64)
	for _, r := range routes {
		perGW[r.GatewayID] = append(perGW[r.GatewayID], r.ConnID)
	}
	for gwID, connIDs := range perGW {
		if gw, ok := d.gateways.GetGateway(gwID); ok {
			gw.PushDirect(ctx, connIDs, frame)
		}
	}
}

// encodeBatchFrames 把一批消息编码为下行帧：单条走 CmdDownlinkPush，多条按 60KiB 预算
// 打包成 CmdDownlinkBatch；批量编码失败时降级为逐条单帧，避免整批消息丢失。
func encodeBatchFrames(convID string, msgs []domain.Message) ([]protocol.ImmutableFrame, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	var frames []protocol.ImmutableFrame
	var chunk []domain.Message
	chunkBytes := 0

	flushChunk := func() error {
		if len(chunk) == 0 {
			return nil
		}
		if len(chunk) == 1 { // 单条无需批量封装
			data, err := json.Marshal(chunk[0])
			if err != nil {
				return err
			}
			f, err := protocol.Encode(protocol.CmdDownlinkPush, data)
			if err != nil {
				return err
			}
			frames = append(frames, f)
		} else {
			data, err := json.Marshal(domain.DownlinkBatch{ConvID: convID, Items: chunk})
			if err != nil {
				return err
			}
			f, err := protocol.Encode(protocol.CmdDownlinkBatch, data) // 批量编码失败时逐条降级
			if err != nil {
				for _, single := range chunk {
					sData, sErr := json.Marshal(single)
					if sErr != nil {
						return sErr
					}
					sf, sfErr := protocol.Encode(protocol.CmdDownlinkPush, sData)
					if sfErr != nil {
						return sfErr
					}
					frames = append(frames, sf)
				}
				chunk = nil
				chunkBytes = 0
				return nil
			}
			frames = append(frames, f)
		}
		chunk = nil
		chunkBytes = 0
		return nil
	}

	for _, m := range msgs {
		itemRaw, err := json.Marshal(m)
		if err != nil {
			return nil, err
		}
		if len(chunk) > 0 && chunkBytes+len(itemRaw)+64 > maxDownlinkFrameBudget { // +64 预留协议封装开销
			if err := flushChunk(); err != nil {
				return nil, err
			}
		}
		chunk = append(chunk, m)
		chunkBytes += len(itemRaw) + 2
	}
	if err := flushChunk(); err != nil {
		return nil, err
	}
	return frames, nil
}

// makeBrief 生成会话列表用的消息摘要：已撤回固定文案，超 48 字节截断并加省略号。
func makeBrief(m domain.Message) string {
	if m.Status == domain.MsgStatusRecalled {
		return "[消息已撤回]"
	}
	s := string(m.Payload)
	if len(s) > 48 {
		return s[:48] + "..."
	}
	return s
}

// parsePrivate 解析 p:<u1>:<u2> 私聊会话 ID，返回两位参与者。
func parsePrivate(convID string) (uint64, uint64, bool) {
	parts := strings.Split(convID, ":")
	if len(parts) != 3 || parts[0] != "p" {
		return 0, 0, false
	}
	u1, e1 := strconv.ParseUint(parts[1], 10, 64)
	u2, e2 := strconv.ParseUint(parts[2], 10, 64)
	if e1 != nil || e2 != nil {
		return 0, 0, false
	}
	return u1, u2, true
}
