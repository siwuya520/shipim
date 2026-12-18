// Package transfer 是消息落库管道：消费 Kafka 批次，在单一事务内完成发号、去重绑定、
// 分桶落库与水位推进，再基于持久检查点驱动摘要投影与在线推送。
// writer_epoch 是 Kafka 侧的写入代数，仅由本包认领并随写入请求下发；
// 摘要投影侧（conv.Dispatcher）按 seq 区间推进，绝不触碰 writer_epoch。
package transfer

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/shipim/shipim/internal/domain"
)

// commitIdempTTL 是已提交位点回执在 L2 幂等存储中的保留时长。
const commitIdempTTL = 10 * time.Minute

// PushConsumer 承接已完成持久化落库并进入连续可读水位的消息，触发在线推送与可重试持久摘要投影。
type PushConsumer interface {
	// OnCommittedBatch 在消息进入连续可读水位后调用，触发在线推送与可重试摘要投影。
	OnCommittedBatch(ctx context.Context, convID string, msgs []domain.Message)
}

// SummaryProjector 是可选的可重试持久摘要投影扩展接口（与瞬态在线推送分离，支持成员级幂等与检查点恢复）。
type SummaryProjector interface {
	// ProjectRange 按 [fromSeq, toSeq] 做幂等摘要投影，必须可重入。
	ProjectRange(ctx context.Context, appID, convID string, msgs []domain.Message, fromSeq, toSeq int64) error
	// ResolveDiffusionMode 判定会话扩散模式，返回是否读扩散及是否需要更新会话头摘要。
	ResolveDiffusionMode(ctx context.Context, appID, convID string, convType domain.ConvType, nextSeqHint int64) (domain.DiffusionMode, bool)
}

type multiBatchTimelineStore interface {
	ClaimWriterEpochs(ctx context.Context, convKeys []string) (map[string]uint64, error)
	CommitMultiBatchTx(ctx context.Context, reqs []domain.CommitBatchReq) ([]domain.CommitBatchResult, error)
}

type projectionNotifier interface {
	NotifyProjectionPending(appID, convID string)
}

// Pipeline 实现强一致持久化流水线：
//  1. 绑定 Kafka 分区生命周期（OnAssigned / OnRevoked / OnLost）：失权或命中 ErrStaleWriterEpoch 后永久锁定围栏，严禁旧实例原地重抢代数！
//  2. 默认启用 TimelineStore.CommitBatchTx 单事务统一发号、绑定、Write-Once 落桶与水位推进（彻底根除跨存储 Malloc 空洞）；
//     兼容传入独立 SeqAllocator 的测试场景时，通过同代数预分配复用 + 无主空洞条件封口保证零永久空洞。
//  3. 基于持久检查点 ProjectedSeq < ReadableSeq 驱动摘要投影与下游交付：即使落库后首次读水位/写摘要失败，重试或重放仍能 100% 补齐下游任务。
type Pipeline struct {
	guilds       domain.GuildStore
	bus          domain.EventBus         // 事件总线，提供 Kafka 批次消费与发布
	seq          domain.SeqAllocator     // 可选外部序号分配器；nil 时走 CommitBatchTx 单事务发号
	timeline     domain.TimelineStore    // 时间线存储，负责落库、水位与检查点
	idemp        domain.IdempotencyStore // L2 幂等存储，用于回填已提交位点
	pusher       PushConsumer            // 下游交付接口，聚合在线推送与摘要投影
	projectAsync bool                    // true 时走 NewDurable 路径：落库与投影解耦，由持久检查点兜底

	epochMu         sync.Mutex                    // 保护全部代数/分区/围栏状态
	convEpochs      map[string]uint64             // scopedConv -> writerEpoch
	convPartition   map[string]int32              // scopedConv -> partition
	partConvs       map[int32]map[string]struct{} // partition -> set(scopedConv)
	revokedParts    map[int32]bool                // 已撤销/丢失所有权的分区集合
	fencedConvs     map[string]bool               // 已被更高代数围栏驱逐的会话（禁止自动重 Claim！）
	pendingAllocSeq map[string]map[string]int64   // 兼容外部 SeqAllocator 模式：scopedConv -> dedupKey -> 预分 Seq
}

// New 构造流水线并初始化代数与分区索引；调用方需再调用 Start 订阅事件总线。
func New(bus domain.EventBus, seq domain.SeqAllocator, timeline domain.TimelineStore, idemp domain.IdempotencyStore, pusher PushConsumer) *Pipeline {
	return &Pipeline{
		bus:             bus,
		seq:             seq,
		timeline:        timeline,
		idemp:           idemp,
		pusher:          pusher,
		convEpochs:      make(map[string]uint64),
		convPartition:   make(map[string]int32),
		partConvs:       make(map[int32]map[string]struct{}),
		revokedParts:    make(map[int32]bool),
		fencedConvs:     make(map[string]bool),
		pendingAllocSeq: make(map[string]map[string]int64),
	}
}

// NewDurable commits message batches to MongoDB and projects summaries asynchronously.
// Ordered guild commands additionally journal membership changes in MySQL.
func NewDurable(bus domain.EventBus, timeline domain.TimelineStore, pusher PushConsumer) *Pipeline {
	p := New(bus, nil, timeline, nil, pusher)
	p.projectAsync = true
	return p
}

// Start 订阅事件总线：优先挂载 rebalance 生命周期钩子，退化路径直接按批次消费。
// 由服务启动入口调用。
func (p *Pipeline) Start(ctx context.Context) error {
	hooks := domain.PartitionLifecycleHooks{
		OnAssigned: p.OnPartitionsAssigned,
		OnRevoked:  func(_ context.Context, parts []int32) { p.OnPartitionsRevoked(parts) },
		OnLost:     p.OnPartitionsLost,
	}
	if p.projectAsync && p.seq == nil {
		if _, ok := p.timeline.(multiBatchTimelineStore); ok {
			if gbBus, ok := p.bus.(domain.GroupBatchEventBus); ok {
				return gbBus.SubscribeWithGroupBatch(ctx, hooks, p.handlePartitionGroupBatch, p.handlePartitionBatch)
			}
		}
	}
	if rbBus, ok := p.bus.(domain.RebalanceAwareEventBus); ok {
		return rbBus.SubscribeWithLifecycle(ctx, hooks, p.handlePartitionBatch)
	}
	return p.bus.Subscribe(ctx, func(ctx context.Context, partitionKey string, batch []domain.Message) error {
		return p.handlePartitionBatch(ctx, -1, partitionKey, batch)
	})
}

// OnPartitionsAssigned 在消费组协调器正式授予分区所有权时解除该分区的撤销围栏，允许按需认领新写代数。
// 由 Kafka 消费组协调器在分区重新分配后回调。
func (p *Pipeline) OnPartitionsAssigned(partitions []int32) {
	p.epochMu.Lock()
	defer p.epochMu.Unlock()
	for _, part := range partitions {
		delete(p.revokedParts, part)
		for sk := range p.partConvs[part] {
			delete(p.fencedConvs, sk)
			delete(p.convEpochs, sk)
			delete(p.pendingAllocSeq, sk)
		}
	}
}

// OnPartitionsRevoked 在分区正常撤销时清空本地写代数并锁定分区失权状态，阻止残余请求继续写入或重抢代数。
// 由 Kafka 消费组协调器在分区正常撤销前回调。
func (p *Pipeline) OnPartitionsRevoked(partitions []int32) {
	p.revokePartitionsInternal(partitions)
}

// OnPartitionsLost 在分区异常丢失时立即作废该分区所有会话写代数。
// 由 Kafka 消费组协调器在分区异常丢失后回调。
func (p *Pipeline) OnPartitionsLost(partitions []int32) {
	p.revokePartitionsInternal(partitions)
}

// revokePartitionsInternal 是撤销/丢失分区的公共收尾：标记分区失权、清空本地代数，
// 并对该分区下所有会话打上围栏，防止旧实例原地重抢代数写入。
// 由 OnPartitionsRevoked / OnPartitionsLost 调用。
func (p *Pipeline) revokePartitionsInternal(partitions []int32) {
	p.epochMu.Lock()
	defer p.epochMu.Unlock()
	for _, part := range partitions {
		p.revokedParts[part] = true
		for sk := range p.partConvs[part] {
			delete(p.convEpochs, sk)
			delete(p.pendingAllocSeq, sk)
			p.fencedConvs[sk] = true
		}
		// 保留会话索引，直到重新分配时清除旧围栏。
	}
}

// ClaimConv 在拥有合法分区所有权的前提下显式认领新写代数（供新分区拥有者接管时调用）。
// ClaimConv 在确认分区仍归本实例的前提下认领新写代数。
// 由 ensureConvEpoch 或新分区拥有者显式调用。
func (p *Pipeline) ClaimConv(ctx context.Context, convKey string) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	sk := domain.ParseConvKey(convKey).String()

	p.epochMu.Lock()
	if part, hasPart := p.convPartition[sk]; hasPart && p.revokedParts[part] { // 分区已撤销：拒绝认领，避免在失权分区写入
		p.epochMu.Unlock()
		return 0, domain.ErrPartitionOwnershipLost
	}
	p.epochMu.Unlock()

	var allocCeiling int64
	if p.seq != nil {
		if cur, err := p.seq.CurrentMax(ctx, sk); err == nil {
			allocCeiling = cur
		}
	}
	ep, err := p.timeline.ClaimWriterEpoch(ctx, sk, allocCeiling)
	if err != nil {
		return 0, err
	}
	p.epochMu.Lock()
	if part, hasPart := p.convPartition[sk]; hasPart && p.revokedParts[part] { // 分区已撤销：拒绝认领，避免在失权分区写入
		p.epochMu.Unlock()
		return 0, domain.ErrPartitionOwnershipLost
	}
	p.convEpochs[sk] = ep
	delete(p.fencedConvs, sk) // 成功认领新代数后解除围栏
	delete(p.pendingAllocSeq, sk)
	p.epochMu.Unlock()
	return ep, nil
}

// ensureConvEpoch 记录会话与分区的归属映射，并返回本实例当前的写代数。
// 一旦曾被更高代数驱逐（fencedConvs），直接返回 ErrStaleWriterEpoch，严禁自动重认领。
// 由 handlePartitionBatch 在每批处理前调用。
func (p *Pipeline) ensureConvEpoch(ctx context.Context, part int32, sk string) (uint64, error) {
	p.epochMu.Lock()
	if part >= 0 {
		if p.revokedParts[part] {
			p.epochMu.Unlock()
			return 0, domain.ErrPartitionOwnershipLost
		}
		p.convPartition[sk] = part
		set, ok := p.partConvs[part]
		if !ok {
			set = make(map[string]struct{})
			p.partConvs[part] = set
		}
		set[sk] = struct{}{}
	}
	// 一旦当前实例曾被更高写代数驱逐（fencedConvs[sk]==true），严禁在未收到新分区分配前自动重调 ClaimConv！
	if p.fencedConvs[sk] {
		p.epochMu.Unlock()
		return 0, domain.ErrStaleWriterEpoch
	}
	ep, ok := p.convEpochs[sk]
	p.epochMu.Unlock()
	if ok && ep > 0 {
		return ep, nil
	}
	return p.ClaimConv(ctx, sk)
}

// markStaleEpoch 在收到 ErrStaleWriterEpoch 后永久围栏该会话：清代数与预分配，
// 打上 fenced 标记，直到重新分配分区才允许再认领。
// 由所有写入路径的错误处理分支调用。
func (p *Pipeline) markStaleEpoch(sk string) {
	p.epochMu.Lock()
	delete(p.convEpochs, sk)
	delete(p.pendingAllocSeq, sk)
	p.fencedConvs[sk] = true
	p.epochMu.Unlock()
}

// HandleBatch 执行单批幂等定序、落库、持久摘要投影与异步推送。
// HandleBatch 是 handlePartitionBatch 的无分区包装，供单测与手动注入批次调用。
func (p *Pipeline) HandleBatch(ctx context.Context, convKey string, batch []domain.Message) error {
	return p.handlePartitionBatch(ctx, -1, convKey, batch)
}

// handlePartitionBatch 是消费主链路：确认代数 -> 单事务落库 -> 回填幂等位点 ->
// 按 ProjectedSeq < ReadableSeq 驱动下游投影与推送。
// 由 Start 的订阅回调或 HandleBatch 调用。
func (p *Pipeline) handlePartitionBatch(ctx context.Context, part int32, convKey string, batch []domain.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(batch) == 0 {
		return nil
	}
	ck := resolveBatchConvKey(convKey, batch)
	sk := ck.String()

	writerEpoch, err := p.ensureConvEpoch(ctx, part, sk)
	if err != nil {
		return err
	}

	if p.projectAsync { // NewDurable 模式：投影交给后台 worker 按检查点追平
		return p.commitOrdered(ctx, ck, writerEpoch, batch)
	}

	for _, m := range batch {
		if m.GuildCommand != nil {
			return errors.New("ordered guild commands require durable transfer")
		}
	}
	var diffMode domain.DiffusionMode
	updateHeadSummary := false
	if proj, ok := p.pusher.(SummaryProjector); ok {
		diffMode, updateHeadSummary = proj.ResolveDiffusionMode(ctx, ck.AppID, ck.ConvID, batch[0].ConvType, 0)
	}

	var committed []domain.Message
	var prevProjected, newReadable int64

	if p.seq == nil {
		// 主路径：MongoDB 副本集（或内存）单事务统一完成「核验代数 + 查重 + 发号 + 绑定 + 分桶 + 推进水位」
		txRes, err := p.timeline.CommitBatchTx(ctx, domain.CommitBatchReq{
			AppID:             ck.AppID,
			ConvID:            ck.ConvID,
			WriterEpoch:       writerEpoch,
			Msgs:              batch,
			UpdateHeadSummary: updateHeadSummary,
			DiffusionMode:     diffMode,
		})
		if err != nil {
			if errors.Is(err, domain.ErrStaleWriterEpoch) { // 代数过期：围栏该会话，本批失败等待重分配
				p.markStaleEpoch(sk)
			}
			return err
		}
		committed = txRes.Committed
		prevProjected = txRes.PrevProjected
		newReadable = txRes.NewReadable
	} else {
		// 兼容路径（当外部测试显式注入自定义 SeqAllocator 时）：支持预分序号内存复用 + 无主空洞同代数条件封口
		var cErr error
		committed, prevProjected, newReadable, cErr = p.commitWithExternalSeqAlloc(ctx, ck, sk, writerEpoch, batch)
		if cErr != nil {
			return cErr
		}
	}

	// 步骤 3：回填 L2 已提交位点（事务外执行，避免事务回调产生外部副作用）
	for _, m := range committed {
		if m.ClientMsgID != "" && m.SenderID > 0 {
			_ = p.idemp.Complete(ctx, ck.AppID, m.SenderID, ck.ConvID, m.ClientMsgID, domain.UplinkAck{
				Code:         0,
				Message:      "committed",
				ClientMsgID:  m.ClientMsgID,
				ServerMsgID:  m.ServerMsgID,
				Seq:          m.Seq,
				ServerTimeMs: m.CreatedAtMs,
			}, commitIdempTTL)
		}
	}

	// 步骤 4：基于持久检查点 ProjectedSeq < ReadableSeq 驱动下游摘要投影与在线推送
	// 即使前一次落库后读水位或写摘要失败，重试/重放进入时因 ProjectedSeq 仍小于 ReadableSeq，必然完整补做下游交付！
	for from := prevProjected; from < newReadable; { // 按检查点逐段交付，任一段失败都会在下次重放时补齐
		to := from + min(newReadable-from, 200)
		deliverMsgs, err := p.timeline.ReadRange(ctx, sk, from, to, int(to-from))
		if err != nil {
			return err
		}
		if proj, ok := p.pusher.(SummaryProjector); ok {
			if err := proj.ProjectRange(ctx, ck.AppID, ck.ConvID, deliverMsgs, from, to); err != nil { // 投影只按 seq 区间推进，绝不传入或修改 writer_epoch
				return err
			}
		}
		if err := p.timeline.AdvanceProjectedSeq(ctx, sk, to); err != nil {
			return err
		}
		if p.pusher != nil && len(deliverMsgs) > 0 {
			p.pusher.OnCommittedBatch(ctx, ck.ConvID, deliverMsgs)
		}
		from = to
	}

	return nil
}

// commitDurable 是 NewDurable 模式的落库路径：单事务提交后仅把新进入连续水位区间的消息
// 交给下游推送；摘要投影由后台 worker 按持久水位独立追平，不在此处执行。
func (p *Pipeline) commitDurable(ctx context.Context, key domain.ConvKey, writerEpoch uint64, batch []domain.Message) error {
	result, err := p.timeline.CommitBatchTx(ctx, domain.CommitBatchReq{
		AppID: key.AppID, ConvID: key.ConvID, WriterEpoch: writerEpoch,
		Msgs: batch, UpdateHeadSummary: true,
	})
	if err != nil {
		if errors.Is(err, domain.ErrStaleWriterEpoch) { // 代数过期：围栏该会话，本批失败等待重分配
			p.markStaleEpoch(key.String())
		}
		return err
	}
	if p.pusher != nil && result.NewReadable > result.PrevReadable {
		visible := make([]domain.Message, 0, len(result.Committed))
		for _, m := range result.Committed {
			if m.Seq > result.PrevReadable && m.Seq <= result.NewReadable {
				visible = append(visible, m)
			}
		}
		if len(visible) > 0 {
			p.pusher.OnCommittedBatch(ctx, key.ConvID, visible)
		}
		if pn, ok := p.pusher.(projectionNotifier); ok {
			pn.NotifyProjectionPending(key.AppID, key.ConvID)
		}
	}
	return nil
}

// handlePartitionGroupBatch 将同分区内多个互不相交的普通消息会话合并为单次 MongoDB 组提交事务。
// 遇到有序公会命令、写代数失效或批量事务异常时返回错误，由上游回退到单会话 handlePartitionBatch 精确隔离。
func (p *Pipeline) handlePartitionGroupBatch(ctx context.Context, part int32, groups []domain.PartitionConvBatch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(groups) == 0 {
		return nil
	}
	mb, ok := p.timeline.(multiBatchTimelineStore)
	if !ok || !p.projectAsync || p.seq != nil {
		return errors.New("group batch commit not supported")
	}

	keys := make([]domain.ConvKey, len(groups))
	sks := make([]string, len(groups))
	for i, g := range groups {
		if len(g.Msgs) == 0 {
			continue
		}
		for _, m := range g.Msgs {
			if m.GuildCommand != nil {
				return errors.New("guild command requires single-conversation path")
			}
		}
		ck := resolveBatchConvKey(g.PartitionKey, g.Msgs)
		keys[i] = ck
		sks[i] = ck.String()
	}

	epochs := make([]uint64, len(groups))
	var missingSKs []string
	var missingIdxs []int

	p.epochMu.Lock()
	if part >= 0 && p.revokedParts[part] {
		p.epochMu.Unlock()
		return domain.ErrPartitionOwnershipLost
	}
	for i, sk := range sks {
		if sk == "" {
			continue
		}
		if part >= 0 {
			p.convPartition[sk] = part
			set, exists := p.partConvs[part]
			if !exists {
				set = make(map[string]struct{})
				p.partConvs[part] = set
			}
			set[sk] = struct{}{}
		}
		if p.fencedConvs[sk] {
			p.epochMu.Unlock()
			return domain.ErrStaleWriterEpoch
		}
		if ep, exists := p.convEpochs[sk]; exists && ep > 0 {
			epochs[i] = ep
		} else {
			missingSKs = append(missingSKs, sk)
			missingIdxs = append(missingIdxs, i)
		}
	}
	p.epochMu.Unlock()

	if len(missingSKs) > 0 {
		claimed, err := mb.ClaimWriterEpochs(ctx, missingSKs)
		if err != nil {
			return err
		}
		p.epochMu.Lock()
		if part >= 0 && p.revokedParts[part] {
			p.epochMu.Unlock()
			return domain.ErrPartitionOwnershipLost
		}
		var fallbackIdxs []int
		for _, idx := range missingIdxs {
			sk := sks[idx]
			if ep, ok := claimed[sk]; ok && ep > 0 {
				p.convEpochs[sk] = ep
				delete(p.fencedConvs, sk)
				delete(p.pendingAllocSeq, sk)
				epochs[idx] = ep
			} else {
				fallbackIdxs = append(fallbackIdxs, idx)
			}
		}
		p.epochMu.Unlock()

		for _, idx := range fallbackIdxs {
			ep, err := p.ClaimConv(ctx, sks[idx])
			if err != nil {
				return err
			}
			epochs[idx] = ep
		}
	}

	reqs := make([]domain.CommitBatchReq, 0, len(groups))
	reqKeys := make([]domain.ConvKey, 0, len(groups))
	for i, g := range groups {
		if len(g.Msgs) == 0 {
			continue
		}
		reqs = append(reqs, domain.CommitBatchReq{
			AppID:             keys[i].AppID,
			ConvID:            keys[i].ConvID,
			WriterEpoch:       epochs[i],
			Msgs:              g.Msgs,
			UpdateHeadSummary: true,
		})
		reqKeys = append(reqKeys, keys[i])
	}
	if len(reqs) == 0 {
		return nil
	}

	results, err := mb.CommitMultiBatchTx(ctx, reqs)
	if err != nil {
		return err
	}
	pn, hasPN := p.pusher.(projectionNotifier)
	for i, res := range results {
		if p.pusher != nil && res.NewReadable > res.PrevReadable {
			visible := make([]domain.Message, 0, len(res.Committed))
			for _, m := range res.Committed {
				if m.Seq > res.PrevReadable && m.Seq <= res.NewReadable {
					visible = append(visible, m)
				}
			}
			if len(visible) > 0 {
				p.pusher.OnCommittedBatch(ctx, reqKeys[i].ConvID, visible)
			}
			if hasPN {
				pn.NotifyProjectionPending(reqKeys[i].AppID, reqKeys[i].ConvID)
			}
		}
	}
	return nil
}

// commitWithExternalSeqAlloc 是兼容外部 SeqAllocator 的落库路径：
// 批内去重 -> 查既有绑定 -> 复用预分配序号 -> 按需 Malloc -> 条件封口无主空洞 ->
// 绑定 -> 按 seq 排序 -> Write-Once 追加 -> 读取最新可读水位。
// 由 handlePartitionBatch 在注入了自定义 SeqAllocator 时调用。
func (p *Pipeline) commitWithExternalSeqAlloc(
	ctx context.Context,
	ck domain.ConvKey,
	sk string,
	writerEpoch uint64,
	batch []domain.Message,
) ([]domain.Message, int64, int64, error) {
	unique := make([]domain.Message, 0, len(batch))
	seenKeys := make(map[string]struct{}, len(batch))
	dedupKeys := make([]string, 0, len(batch))

	for _, m := range batch {
		m.AppID = ck.AppID
		m.ConvID = ck.ConvID
		dk := domain.MessageDedupKey(m)
		if dk != "" {
			if _, dup := seenKeys[dk]; dup { // at-least-once 重复消费：批内先去重
				continue
			}
			seenKeys[dk] = struct{}{}
			dedupKeys = append(dedupKeys, dk)
		}
		unique = append(unique, m)
	}

	headBefore, err := p.timeline.GetConvHeadMeta(ctx, sk)
	if err != nil {
		return nil, 0, 0, err
	}
	prevProjected := headBefore.ProjectedSeq

	boundMap, err := p.timeline.LookupMsgBindings(ctx, sk, dedupKeys)
	if err != nil {
		return nil, 0, 0, err
	}
	if boundMap == nil {
		boundMap = make(map[string]domain.MsgBinding)
	}

	var needBindIdx []int
	var needMallocIdx []int

	p.epochMu.Lock()
	pendMap := p.pendingAllocSeq[sk]
	if pendMap == nil {
		pendMap = make(map[string]int64)
		p.pendingAllocSeq[sk] = pendMap
	}
	for i := range unique {
		m := &unique[i]
		if m.Seq > 0 {
			continue
		}
		dk := domain.MessageDedupKey(*m)
		if dk != "" {
			if b, ok := boundMap[dk]; ok && b.Seq > 0 { // 已绑定：复用既有 seq 与 ServerMsgID，保证跨重试幂等
				m.Seq = b.Seq
				if b.ServerMsgID > 0 {
					m.ServerMsgID = b.ServerMsgID
				}
				delete(pendMap, dk)
				continue
			}
			// 同实例原地重试直接复用已 Malloc 但尚未写入绑定表的序号，绝不二次发号制造空洞！
			if cachedSeq, hasCached := pendMap[dk]; hasCached && cachedSeq > 0 { // 同实例重试：复用已 Malloc 未落定的序号，避免二次发号制造空洞
				m.Seq = cachedSeq
				needBindIdx = append(needBindIdx, i)
				continue
			}
		}
		needMallocIdx = append(needMallocIdx, i)
		needBindIdx = append(needBindIdx, i)
	}
	p.epochMu.Unlock()

	if len(needMallocIdx) > 0 {
		startSeq, _, err := p.seq.Malloc(ctx, sk, int64(len(needMallocIdx)))
		if err != nil {
			return nil, 0, 0, err
		}
		// 若此前曾发生过 Malloc 服务端成功但网络响应超时，[headBefore.ReadableSeq+1, startSeq-1] 中的无主空洞在当前写代数下安全条件封口
		if startSeq > headBefore.ReadableSeq+1 { // 上次 Malloc 成功但响应超时留下的无主空洞，在当前代数下安全封口
			p.epochMu.Lock()
			inPending := make(map[int64]bool, len(p.pendingAllocSeq[sk]))
			for _, cachedSeq := range p.pendingAllocSeq[sk] {
				if cachedSeq > 0 {
					inPending[cachedSeq] = true
				}
			}
			p.epochMu.Unlock()
			for s := headBefore.ReadableSeq + 1; s < startSeq; s++ {
				if inPending[s] { // 仍被在途请求占用的序号不能封口
					continue
				}
				_ = p.timeline.RecordSeqSkipWithEpoch(ctx, sk, writerEpoch, s, s)
			}
		}

		p.epochMu.Lock()
		if p.pendingAllocSeq[sk] == nil {
			p.pendingAllocSeq[sk] = make(map[string]int64)
		}
		for offset, idx := range needMallocIdx {
			assigned := startSeq + int64(offset)
			unique[idx].Seq = assigned
			if dk := domain.MessageDedupKey(unique[idx]); dk != "" {
				p.pendingAllocSeq[sk][dk] = assigned
			}
		}
		p.epochMu.Unlock()
	}

	if len(needBindIdx) > 0 {
		proposed := make(map[string]domain.MsgBinding, len(needBindIdx))
		for _, idx := range needBindIdx {
			if dk := domain.MessageDedupKey(unique[idx]); dk != "" {
				proposed[dk] = domain.MsgBinding{
					AppID:       ck.AppID,
					ConvID:      ck.ConvID,
					DedupKey:    dk,
					ServerMsgID: unique[idx].ServerMsgID,
					Seq:         unique[idx].Seq,
					Written:     false,
				}
			}
		}
		if len(proposed) > 0 {
			canonical, err := p.timeline.BindMsgBindings(ctx, sk, writerEpoch, proposed)
			if err != nil {
				if errors.Is(err, domain.ErrStaleWriterEpoch) {
					p.markStaleEpoch(sk)
				}
				return nil, 0, 0, err
			}
			var unusedSeqs []int64
			p.epochMu.Lock()
			for _, idx := range needBindIdx {
				assigned := unique[idx].Seq
				if dk := domain.MessageDedupKey(unique[idx]); dk != "" {
					delete(p.pendingAllocSeq[sk], dk)
					if win, ok := canonical[dk]; ok && win.Seq > 0 { // 并发重放胜出：采用规范绑定，弃用本次自分配序号
						unique[idx].Seq = win.Seq
						if win.ServerMsgID > 0 {
							unique[idx].ServerMsgID = win.ServerMsgID
						}
						if assigned > 0 && win.Seq != assigned {
							unusedSeqs = append(unusedSeqs, assigned)
						}
					}
				}
			}
			p.epochMu.Unlock()

			// 并发重放命中了历史绑定时，将本次弃用的新序号在当前写代数下安全条件封口
			for _, orphan := range unusedSeqs { // 弃用序号条件封口，避免永久空洞
				_ = p.timeline.RecordSeqSkipWithEpoch(ctx, sk, writerEpoch, orphan, orphan)
			}
		}
	}

	sort.SliceStable(unique, func(i, j int) bool { // 按 seq 排序保证落库顺序与会话内顺序一致
		return unique[i].Seq < unique[j].Seq
	})

	if err := p.timeline.BatchAppendWithEpoch(ctx, sk, writerEpoch, unique); err != nil {
		if errors.Is(err, domain.ErrStaleWriterEpoch) { // 代数过期：围栏该会话，本批失败等待重分配
			p.markStaleEpoch(sk)
		}
		return nil, 0, 0, err
	}

	// 读取最新连续可读水位：若此次读取失败必须返回 error 触发重试（绝不静默返回 nil 导致整批下游任务丢失！）
	newReadable, err := p.timeline.GetConvHead(ctx, sk) // 读水位失败必须返回错误触发重试，绝不静默返回
	if err != nil {
		return nil, 0, 0, err
	}
	return unique, prevProjected, newReadable, nil
}

// resolveBatchConvKey 从分区键或批次首条消息解析出租户隔离的会话键。
func resolveBatchConvKey(convKey string, batch []domain.Message) domain.ConvKey {
	if stringsIndexByte(convKey, '|') >= 0 {
		return domain.ParseConvKey(convKey)
	}
	appID := ""
	if len(batch) > 0 {
		appID = batch[0].AppID
	}
	return domain.NewConvKey(appID, convKey)
}

// stringsIndexByte 是轻量字节查找，用于判断 convKey 是否为规范的租户隔离格式。
func stringsIndexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}
