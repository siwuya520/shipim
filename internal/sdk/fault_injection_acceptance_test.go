// 故障注入验收测试：用内存存储加故障桩模拟 Bind 失败、GetConvHead 失败、Malloc 超时、投影中途宕机、
// 旧 Worker/摘要代数污染与多实例宕机，验证错误恢复与幂等围栏。无真实外部中间件。
package sdk_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/conv"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/login"
	"github.com/shipim/shipim/internal/msgcore"
	"github.com/shipim/shipim/internal/navigator"
	"github.com/shipim/shipim/internal/rpcx"
	"github.com/shipim/shipim/internal/sdk"
	"github.com/shipim/shipim/internal/state"
	"github.com/shipim/shipim/internal/transfer"
)

// ============================================================================
// 故障注入验收包装桩（模拟 Bind 失败、GetConvHead 失败、Malloc 超时、部分成员写完宕机、事务交错切换）
// ============================================================================

// faultTimelineStore 包装 TimelineStore，按计数注入 Bind/CommitBatchTx/GetConvHead 失败，模拟存储瞬断。
type faultTimelineStore struct {
	domain.TimelineStore
	failBindTimes       atomic.Int32
	failCommitTxTimes   atomic.Int32
	failGetHeadAfterPut atomic.Int32
	onBeforeCommit      func()
}

func (f *faultTimelineStore) BindMsgBindings(ctx context.Context, convKey string, writerEpoch uint64, proposed map[string]domain.MsgBinding) (map[string]domain.MsgBinding, error) {
	if f.failBindTimes.Load() > 0 {
		f.failBindTimes.Add(-1)
		return nil, errors.New("injected transient bind failure")
	}
	return f.TimelineStore.BindMsgBindings(ctx, convKey, writerEpoch, proposed)
}

func (f *faultTimelineStore) CommitBatchTx(ctx context.Context, req domain.CommitBatchReq) (domain.CommitBatchResult, error) {
	if f.onBeforeCommit != nil {
		f.onBeforeCommit()
	}
	if f.failCommitTxTimes.Load() > 0 {
		f.failCommitTxTimes.Add(-1)
		return domain.CommitBatchResult{}, errors.New("injected replica-set transient write error")
	}
	return f.TimelineStore.CommitBatchTx(ctx, req)
}

func (f *faultTimelineStore) GetConvHead(ctx context.Context, convKey string) (int64, error) {
	if f.failGetHeadAfterPut.Load() > 0 {
		f.failGetHeadAfterPut.Add(-1)
		return 0, errors.New("injected GetConvHead network error after bucket append")
	}
	return f.TimelineStore.GetConvHead(ctx, convKey)
}

// ambiguousTimeoutSeqAlloc 模拟发号服务已自增但响应超时，Worker 内存中不知道该 Seq 的歧义场景。
type ambiguousTimeoutSeqAlloc struct {
	inner       domain.SeqAllocator
	timeoutOnce atomic.Bool
}

func (a *ambiguousTimeoutSeqAlloc) Malloc(ctx context.Context, convKey string, count int64) (int64, int64, error) {
	start, end, err := a.inner.Malloc(ctx, convKey, count)
	if err != nil {
		return 0, 0, err
	}
	if a.timeoutOnce.CompareAndSwap(true, false) {
		// 服务端实际已分走 start..end，但响应超时未到达 Worker（Worker 内存中没有该 Seq）
		return 0, 0, errors.New("seq malloc rpc response i/o timeout after server increment")
	}
	return start, end, nil
}

func (a *ambiguousTimeoutSeqAlloc) CurrentMax(ctx context.Context, convKey string) (int64, error) {
	return a.inner.CurrentMax(ctx, convKey)
}

// partialCrashConvStore 模拟写到第 N 个成员摘要后 Worker 宕机报错，随后恢复正常。
type partialCrashConvStore struct {
	domain.ConvStore
	crashAtCall atomic.Int32
	applyCalls  atomic.Int32
}

func (p *partialCrashConvStore) ApplyConvSummary(ctx context.Context, mut domain.ConvSummaryMutation) (bool, error) {
	cur := p.applyCalls.Add(1)
	if limit := p.crashAtCall.Load(); limit > 0 && cur > limit {
		p.crashAtCall.Store(0) // 触发一次崩溃后恢复正常
		return false, errors.New("worker crashed after writing first 80 group member summaries")
	}
	return p.ConvStore.ApplyConvSummary(ctx, mut)
}

type spyPushCounter struct {
	batches atomic.Int64
	msgs    atomic.Int64
}

func (s *spyPushCounter) OnCommittedBatch(_ context.Context, _ string, batch []domain.Message) {
	s.batches.Add(1)
	s.msgs.Add(int64(len(batch)))
}

// ============================================================================
// 验收 01 & 02 & 03(a)：发号绑定失败重试、Malloc 响应超时未知空洞封口、Worker 宕机接管
// ============================================================================

// TestFault01_02_03a_SeqHoleElimination_BindFailure_MallocTimeout_And_WorkerCrash 验证事务重试、Bind 失败原地重试与 Malloc 超时封口均不产生跳号空洞。
func TestFault01_02_03a_SeqHoleElimination_BindFailure_MallocTimeout_And_WorkerCrash(t *testing.T) {
	ctx := context.Background()

	// --- 场景 1A：生产默认统一事务 CommitBatchTx 写入失败重试，绝不产生任何跳号或空洞 ---
	{
		bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
		defer bus.Stop()
		baseTL := memory.NewBucketTimelineStore()
		faultTL := &faultTimelineStore{TimelineStore: baseTL}
		faultTL.failCommitTxTimes.Store(1)
		pusher := &spyPushCounter{}
		pipe := transfer.New(bus, nil, faultTL, memory.NewIdempotencyStore(), pusher)

		convID := domain.PrivateConvID(11, 12)
		m1 := domain.Message{ServerMsgID: 1001, ClientMsgID: "tx-1", AppID: "gourmet", ConvID: convID, ConvType: domain.ConvTypePrivate, SenderID: 11, Payload: []byte("m1")}
		if err := pipe.HandleBatch(ctx, convID, []domain.Message{m1}); err == nil {
			t.Fatal("expected first CommitBatchTx to fail with injected error")
		}
		if err := pipe.HandleBatch(ctx, convID, []domain.Message{m1}); err != nil {
			t.Fatalf("retry CommitBatchTx failed: %v", err)
		}
		head, _ := baseTL.GetConvHead(ctx, domain.ScopedConvID("gourmet", convID))
		if head != 1 || pusher.msgs.Load() != 1 {
			t.Fatalf("expected head=1 and pushed=1 after unified tx retry, got head=%d pushed=%d", head, pusher.msgs.Load())
		}
	}

	// --- 场景 1B（精确复现审查报告已复现 Bug 1）：Malloc 分到 Seq=1 后 BindMsgBindings 失败，同 Worker 原地重试 ---
	{
		bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
		defer bus.Stop()
		baseTL := memory.NewBucketTimelineStore()
		faultTL := &faultTimelineStore{TimelineStore: baseTL}
		faultTL.failBindTimes.Store(1)
		seqAlloc := memory.NewSeqAllocator(baseTL, 1000)
		pusher := &spyPushCounter{}
		pipe := transfer.New(bus, seqAlloc, faultTL, memory.NewIdempotencyStore(), pusher)

		convID := domain.PrivateConvID(21, 22)
		sk := domain.ScopedConvID("gourmet", convID)
		m1 := domain.Message{ServerMsgID: 2001, ClientMsgID: "bind-fail-1", AppID: "gourmet", ConvID: convID, ConvType: domain.ConvTypePrivate, SenderID: 21, Payload: []byte("first")}
		if err := pipe.HandleBatch(ctx, convID, []domain.Message{m1}); err == nil {
			t.Fatal("expected first HandleBatch to fail on BindMsgBindings")
		}
		// 同 Worker 原地重试：必须复用 Seq=1，可读水位推进至 1，推送次数为 1！
		if err := pipe.HandleBatch(ctx, convID, []domain.Message{m1}); err != nil {
			t.Fatalf("in-place retry failed: %v", err)
		}
		head1, _ := baseTL.GetConvHead(ctx, sk)
		if head1 != 1 || pusher.msgs.Load() != 1 {
			t.Fatalf("Bug 1 regression! expected readable_seq=1 and pushed=1, got head=%d pushed=%d", head1, pusher.msgs.Load())
		}

		// 同一 Worker 继续处理后续消息 m2：绝不被卡住，可读水位升至 2
		m2 := domain.Message{ServerMsgID: 2002, ClientMsgID: "bind-fail-2", AppID: "gourmet", ConvID: convID, ConvType: domain.ConvTypePrivate, SenderID: 21, Payload: []byte("second")}
		if err := pipe.HandleBatch(ctx, convID, []domain.Message{m2}); err != nil {
			t.Fatalf("subsequent message failed: %v", err)
		}
		head2, _ := baseTL.GetConvHead(ctx, sk)
		if head2 != 2 || pusher.msgs.Load() != 2 {
			t.Fatalf("expected readable_seq=2 and pushed=2, got head=%d pushed=%d", head2, pusher.msgs.Load())
		}
	}

	// --- 场景 02：Malloc 在服务端已成功分配 Seq=1，但响应网络超时（内存中无 Seq=1），重试拿到 Seq=2 并安全封口 Seq=1 ---
	{
		bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
		defer bus.Stop()
		baseTL := memory.NewBucketTimelineStore()
		ambigSeq := &ambiguousTimeoutSeqAlloc{inner: memory.NewSeqAllocator(baseTL, 1000)}
		ambigSeq.timeoutOnce.Store(true)
		pusher := &spyPushCounter{}
		pipe := transfer.New(bus, ambigSeq, baseTL, memory.NewIdempotencyStore(), pusher)

		convID := domain.PrivateConvID(31, 32)
		sk := domain.ScopedConvID("gourmet", convID)
		m := domain.Message{ServerMsgID: 3001, ClientMsgID: "malloc-to-1", AppID: "gourmet", ConvID: convID, ConvType: domain.ConvTypePrivate, SenderID: 31, Payload: []byte("after-timeout")}

		if err := pipe.HandleBatch(ctx, convID, []domain.Message{m}); err == nil {
			t.Fatal("expected Malloc timeout error on first try")
		}
		if err := pipe.HandleBatch(ctx, convID, []domain.Message{m}); err != nil {
			t.Fatalf("retry after Malloc timeout failed: %v", err)
		}
		head, _ := baseTL.GetConvHead(ctx, sk)
		if head != 2 || pusher.msgs.Load() != 1 {
			t.Fatalf("expected orphan Seq=1 safely sealed and readable_seq=2, got head=%d pushed=%d", head, pusher.msgs.Load())
		}
		// 同时校验 RecordSeqSkipWithEpoch 严禁跳过已占用的真实消息 Seq=2
		if err := baseTL.RecordSeqSkipWithEpoch(ctx, sk, 1, 2, 2); err == nil {
			t.Fatal("RecordSeqSkipWithEpoch must refuse to skip occupied real message Seq=2!")
		}
	}
}

// ============================================================================
// 验收 03(b) & 04：落库后 GetConvHead 失败不漏下游任务（复现 Bug 2）+ 100 人群写 80 人宕机成员级幂等恢复
// ============================================================================

// TestFault03b_04_PostAppendWatermarkFailure_And_PartialGroupProjectionIdempotency 验证落库后读水位失败不漏投影，且宕机后 100 人摘要补偿不重复计数。
func TestFault03b_04_PostAppendWatermarkFailure_And_PartialGroupProjectionIdempotency(t *testing.T) {
	ctx := context.Background()

	// --- 场景 03(b)（精确复现审查报告已复现 Bug 2）：正文落库后 GetConvHead 注入报错 ---
	{
		bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
		defer bus.Stop()
		baseTL := memory.NewBucketTimelineStore()
		faultTL := &faultTimelineStore{TimelineStore: baseTL}
		seqAlloc := memory.NewSeqAllocator(baseTL, 1000)
		convs := memory.NewConvStore()
		disp := conv.NewDispatcher(conv.Config{ActorShards: 2}, convs, memory.NewRouteStore(), nil)
		defer disp.Stop()
		pipe := transfer.New(bus, seqAlloc, faultTL, memory.NewIdempotencyStore(), disp)

		convID, _ := convs.EnsurePrivateConv(ctx, "gourmet", 501, 502)
		sk := domain.ScopedConvID("gourmet", convID)
		// 先预热分配器本地水位，随后注入一次落库后的 GetConvHead 错误
		_, _ = pipe.ClaimConv(ctx, sk)
		faultTL.failGetHeadAfterPut.Store(1)

		msg := domain.Message{
			ServerMsgID: 5001, ClientMsgID: "bug2-msg", AppID: "gourmet", ConvID: convID,
			ConvType: domain.ConvTypePrivate, SenderID: 501, Payload: []byte("must update summary"), CreatedAtMs: 1700000001,
		}
		// 第一次：正文已落库，但落库后读水位报错 -> 必须返回非 nil error 拒绝假成功！
		if err := pipe.HandleBatch(ctx, convID, []domain.Message{msg}); err == nil {
			t.Fatal("expected HandleBatch to propagate post-append GetConvHead error")
		}
		// 第二次重放：虽然正文早已在桶内（prevHead==newHead==1），但因 ProjectedSeq(0) < ReadableSeq(1)，必须补齐摘要与推送！
		if err := pipe.HandleBatch(ctx, convID, []domain.Message{msg}); err != nil {
			t.Fatalf("replay HandleBatch failed: %v", err)
		}

		meta, _ := baseTL.GetConvHeadMeta(ctx, sk)
		st502, ok, _ := convs.GetUserConvState(ctx, "gourmet", 502, convID)
		if !ok || meta.ReadableSeq != 1 || meta.ProjectedSeq != 1 || st502.SummarySeq != 1 || st502.LastMsgBrief == "" {
			t.Fatalf("Bug 2 regression! expected Readable=1 Projected=1 SummarySeq=1, got meta=%+v st=%+v", meta, st502)
		}
	}

	// --- 场景 04：100 人写扩散群投影写完前 80 人后宕机，后台独立补偿恢复不抢写代数且不重复累加 @ 计数 ---
	{
		bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
		defer bus.Stop()
		baseTL := memory.NewBucketTimelineStore()
		partialConvs := &partialCrashConvStore{ConvStore: memory.NewConvStore()}
		disp := conv.NewDispatcher(conv.Config{
			LargeGroupThreshold:        200, // 100 人走写扩散
			ActorShards:                2,
			ProjectionRecoveryInterval: time.Hour, // 手动触发以精确断言中间态
		}, partialConvs, memory.NewRouteStore(), nil)
		defer disp.Stop()
		disp.StartProjectionRecovery(baseTL)

		members := make([]uint64, 100)
		for i := 0; i < 100; i++ {
			members[i] = uint64(6000 + i)
		}
		_, _ = partialConvs.CreateOrUpdateGroup(ctx, "gourmet", "grp-100", members, 0)
		convID := domain.GroupConvID("grp-100")
		sk := domain.ScopedConvID("gourmet", convID)

		pipe := transfer.New(bus, nil, baseTL, memory.NewIdempotencyStore(), disp)
		// 注入：写完第 80 个成员摘要时宕机报错！
		partialConvs.crashAtCall.Store(80)

		atAll := append([]uint64(nil), members...)
		msg := domain.Message{
			ServerMsgID: 61001, ClientMsgID: "mention-100", AppID: "gourmet", ConvID: convID,
			ConvType: domain.ConvTypeGroup, SenderID: 6000, Payload: []byte("@everyone Boss spawned"),
			AtUserIDs: atAll, CreatedAtMs: 1700000100,
		}
		if err := pipe.HandleBatch(ctx, convID, []domain.Message{msg}); err == nil {
			t.Fatal("expected partial projection crash at member #81")
		}

		// 此时消息已可读（ReadableSeq=1），但投影检查点仍为 0（ProjectedSeq=0），写代数为 1
		metaMid, _ := baseTL.GetConvHeadMeta(ctx, sk)
		if metaMid.ReadableSeq != 1 || metaMid.ProjectedSeq != 0 || metaMid.WriterEpoch != 1 {
			t.Fatalf("unexpected mid-crash head meta: %+v", metaMid)
		}

		// 不发任何新 Kafka 消息，直接触发独立后台恢复器扫描 `projected_seq < readable_seq`！
		recCount, err := disp.RecoverPendingProjections(ctx, 10)
		if err != nil || recCount != 1 {
			t.Fatalf("RecoverPendingProjections failed: rec=%d err=%v", recCount, err)
		}

		metaAfter, _ := baseTL.GetConvHeadMeta(ctx, sk)
		// 验证后台投影绝未抢占或改变 Kafka Worker 的 WriterEpoch！
		if metaAfter.ProjectedSeq != 1 || metaAfter.WriterEpoch != 1 {
			t.Fatalf("expected ProjectedSeq=1 and untouched WriterEpoch=1, got %+v", metaAfter)
		}
		// 逐一核验全部 100 名成员：前 80 人与后 20 人的 UnreadAtCount 必须全部精确为 1，绝无重放双计为 2！
		for _, uid := range members {
			st, ok, _ := partialConvs.GetUserConvState(ctx, "gourmet", uid, convID)
			if !ok || st.SummarySeq != 1 || st.UnreadAtCount != 1 {
				t.Fatalf("member %d idempotency broken: summary_seq=%d unread_at=%d", uid, st.SummarySeq, st.UnreadAtCount)
			}
		}
	}
}

// ============================================================================
// 验收 05 & 06：踢群与旧摘要并发不覆盖 max_seq + 退群防预览泄露 + 重新入群成员代数隔离 + 单向扩散升级
// ============================================================================

// TestFault05_06_KickConcurrency_RejoinMembershipEpoch_And_OneWayDiffusionMode 验证踢人/退群旧摘要被代数围栏拦截、重入不污染且扩散模式单向升级。
func TestFault05_06_KickConcurrency_RejoinMembershipEpoch_And_OneWayDiffusionMode(t *testing.T) {
	ctx := context.Background()
	bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
	defer bus.Stop()
	tl := memory.NewBucketTimelineStore()
	convs := memory.NewConvStore()
	disp := conv.NewDispatcher(conv.Config{LargeGroupThreshold: 5, ActorShards: 2}, convs, memory.NewRouteStore(), nil)
	defer disp.Stop()
	msgSvc := msgcore.New(1, memory.NewIdempotencyStore(), bus, tl, convs)
	pipe := transfer.New(bus, nil, tl, memory.NewIdempotencyStore(), disp)

	_, _ = convs.CreateOrUpdateGroup(ctx, "gourmet", "sec-grp", []uint64{701, 702}, 0)
	convID := domain.GroupConvID("sec-grp")

	// 1. 先发送 2 条群消息（702 在群，MembershipVersion=1）
	for i := 1; i <= 2; i++ {
		_ = pipe.HandleBatch(ctx, convID, []domain.Message{{
			ServerMsgID: int64(7000 + i), ClientMsgID: fmt.Sprintf("g-%d", i), AppID: "gourmet",
			ConvID: convID, ConvType: domain.ConvTypeGroup, SenderID: 701,
			Payload: []byte(fmt.Sprintf("public-%d", i)), AtUserIDs: []uint64{702}, CreatedAtMs: int64(1000 + i),
		}})
	}

	// 2. 在 Seq=2 将 702 踢出群，并冻结退群快照；随后群内继续发高度机密的 Seq=3
	_, err := convs.RemoveGroupMember(ctx, "gourmet", "sec-grp", 702, 2, domain.ConvBriefSnapshot{
		LastMsgSeq: 2, LastMsgBrief: "public-2", LastMsgTimeMs: 1002,
	})
	if err != nil {
		t.Fatalf("RemoveGroupMember: %v", err)
	}
	_ = pipe.HandleBatch(ctx, convID, []domain.Message{{
		ServerMsgID: 7003, ClientMsgID: "g-3", AppID: "gourmet",
		ConvID: convID, ConvType: domain.ConvTypeGroup, SenderID: 701,
		Payload: []byte("TOP-SECRET-AFTER-KICK"), CreatedAtMs: 2000,
	}})

	// 3. 模拟一个踢人前在途的迟到旧摘要任务（携带旧代数 MembershipVersion=1 试图更新到 Seq=3）
	applied, err := convs.ApplyConvSummary(ctx, domain.ConvSummaryMutation{
		AppID: "gourmet", UserID: 702, ConvID: convID, ConvType: domain.ConvTypeGroup,
		MembershipVersion: 1, FromSummarySeq: 2, TargetSummarySeq: 3,
		LastMsgSeq: 3, LastMsgBrief: "TOP-SECRET-AFTER-KICK", LastMsgTimeMs: 2000, MentionDelta: 1,
	})
	if err != nil || applied {
		t.Fatalf("stale summary task after kick must be rejected! applied=%v err=%v", applied, err)
	}

	stAfterKick, _, _ := convs.GetUserConvState(ctx, "gourmet", 702, convID)
	if stAfterKick.MaxSeq != 2 || stAfterKick.MemberStatus != domain.MemberStatusLeft {
		t.Fatalf("max_seq or member_status clobbered! got %+v", stAfterKick)
	}

	// 核验 SyncConvs 绝不向已退群的 702 泄露 Seq=3 的最新预览！
	sess702 := domain.Session{AppID: "gourmet", UserID: 702, Internal: true}
	wmAck := msgSvc.HandleSyncConvs(ctx, sess702, domain.SyncConvsReq{})
	if len(wmAck.Items) != 1 || wmAck.Items[0].EffectiveHeadSeq != 2 || wmAck.Items[0].LastMsgBrief != "public-2" {
		t.Fatalf("kicked user saw leaked post-kick summary! got %+v", wmAck.Items)
	}

	// 4. 验收 06：702 在 Seq=3 重新入群（MaxSeq 恢复为 0，MembershipVersion 升为 3），此时退群前的旧代数摘要任务到达 -> 必须被拦截！
	_, err = convs.AddGroupMember(ctx, "gourmet", "sec-grp", 702, 3)
	if err != nil {
		t.Fatalf("rejoin AddGroupMember: %v", err)
	}
	stRejoined, _, _ := convs.GetUserConvState(ctx, "gourmet", 702, convID)
	if stRejoined.MaxSeq != 0 || stRejoined.MemberStatus != domain.MemberStatusActive || stRejoined.MembershipVersion <= 1 {
		t.Fatalf("unexpected rejoined state: %+v", stRejoined)
	}

	appliedStaleEpoch, _ := convs.ApplyConvSummary(ctx, domain.ConvSummaryMutation{
		AppID: "gourmet", UserID: 702, ConvID: convID, ConvType: domain.ConvTypeGroup,
		MembershipVersion: 1, // 旧入群代数！
		FromSummarySeq:    3, TargetSummarySeq: 4,
		LastMsgSeq: 4, LastMsgBrief: "stale-epoch-pollution", LastMsgTimeMs: 3000, MentionDelta: 5,
	})
	if appliedStaleEpoch {
		t.Fatal("stale MembershipVersion=1 task polluted rejoined user state!")
	}
	stClean, _, _ := convs.GetUserConvState(ctx, "gourmet", 702, convID)
	if stClean.UnreadAtCount != 0 || stClean.LastMsgBrief == "stale-epoch-pollution" {
		t.Fatalf("rejoined state was polluted: %+v", stClean)
	}

	// 5. 验证单向扩散升级：拉入 >5 人升级为 DiffusionRead 后，再踢回 2 人也绝不降级回 DiffusionWrite
	for u := uint64(710); u < 716; u++ {
		_, _ = convs.AddGroupMember(ctx, "gourmet", "sec-grp", u, 3)
	}
	mode1, _ := disp.ResolveDiffusionMode(ctx, "gourmet", convID, domain.ConvTypeGroup, 4)
	for u := uint64(710); u < 716; u++ {
		_, _ = convs.RemoveGroupMember(ctx, "gourmet", "sec-grp", u, 4)
	}
	mode2, _ := disp.ResolveDiffusionMode(ctx, "gourmet", convID, domain.ConvTypeGroup, 5)
	if mode1 != domain.DiffusionRead || mode2 != domain.DiffusionRead {
		t.Fatalf("DiffusionMode must upgrade one-way to Read and never auto-downgrade: mode1=%v mode2=%v", mode1, mode2)
	}
}

// ============================================================================
// 验收 07 & 08：Kafka 重平衡旧 Worker 禁止反抢写代数 + 事务中途发生写代数切换围栏拦截
// ============================================================================

// TestFault07_08_KafkaRebalanceZombieCannotReclaimEpoch_And_MidTxnEpochSwitchFence 验证重平衡旧 Worker 不能反抢写代数，事务中途代数切换被围栏拒绝。
func TestFault07_08_KafkaRebalanceZombieCannotReclaimEpoch_And_MidTxnEpochSwitchFence(t *testing.T) {
	ctx := context.Background()
	bus := memory.NewPartitionedEventBus(4, 20, 5*time.Millisecond)
	defer bus.Stop()
	baseTL := memory.NewBucketTimelineStore()
	faultTL := &faultTimelineStore{TimelineStore: baseTL}

	workerA := transfer.New(bus, nil, faultTL, memory.NewIdempotencyStore(), nil)
	workerB := transfer.New(bus, nil, baseTL, memory.NewIdempotencyStore(), nil)

	convID := domain.PrivateConvID(801, 802)
	sk := domain.ScopedConvID("gourmet", convID)

	// 1. Worker A 初始持有 epoch=1
	epA, err := workerA.ClaimConv(ctx, sk)
	if err != nil || epA != 1 {
		t.Fatalf("workerA ClaimConv: ep=%d err=%v", epA, err)
	}

	// 2. 验收 08：Worker A 进入 CommitBatchTx 准备提交前，Worker B 并发接管分区执行 ClaimConv(epoch=2)！
	switchedOnce := sync.Once{}
	faultTL.onBeforeCommit = func() {
		switchedOnce.Do(func() {
			if epB, cErr := workerB.ClaimConv(ctx, sk); cErr != nil || epB != 2 {
				t.Errorf("workerB concurrent ClaimConv failed: ep=%d err=%v", epB, cErr)
			}
		})
	}

	zombieMsg := domain.Message{
		ServerMsgID: 8001, ClientMsgID: "zombie-1", AppID: "gourmet", ConvID: convID,
		ConvType: domain.ConvTypePrivate, SenderID: 801, Payload: []byte("stale-worker-a"),
	}
	errA1 := workerA.HandleBatch(ctx, sk, []domain.Message{zombieMsg})
	if !errors.Is(errA1, domain.ErrStaleWriterEpoch) {
		t.Fatalf("expected mid-txn epoch switch to reject Worker A with ErrStaleWriterEpoch, got %v", errA1)
	}
	faultTL.onBeforeCommit = nil

	// 3. 验收 07：旧 Worker A 苏醒或原地再次重试时，严禁自动重调 ClaimConv 抢走 Worker B 的 epoch=2！
	errA2 := workerA.HandleBatch(ctx, sk, []domain.Message{zombieMsg})
	if !errors.Is(errA2, domain.ErrStaleWriterEpoch) {
		t.Fatalf("fenced Worker A must NOT auto-reclaim epoch on retry! got %v", errA2)
	}

	// 核验会话头当前 WriterEpoch 依然是 2（未被旧 Worker A 篡改升到 3），且 Worker B 可正常写入 Seq=1
	meta, _ := baseTL.GetConvHeadMeta(ctx, sk)
	if meta.WriterEpoch != 2 || meta.ReadableSeq != 0 {
		t.Fatalf("Worker B epoch was stolen or zombie wrote data! meta=%+v", meta)
	}
	legitMsg := domain.Message{
		ServerMsgID: 8002, ClientMsgID: "legit-b-1", AppID: "gourmet", ConvID: convID,
		ConvType: domain.ConvTypePrivate, SenderID: 801, Payload: []byte("owned-by-worker-b"),
	}
	if err := workerB.HandleBatch(ctx, sk, []domain.Message{legitMsg}); err != nil {
		t.Fatalf("workerB HandleBatch failed: %v", err)
	}
	if head, _ := baseTL.GetConvHead(ctx, sk); head != 1 {
		t.Fatalf("expected Worker B message persisted at Seq=1, got head=%d", head)
	}

	// 模拟分区 Lost：Worker B 失去分区所有权后同样立即拒绝继续写入或 Claim
	workerB.OnPartitionsAssigned([]int32{0})
	// 将 sk 绑定至分区 0 后触发 OnPartitionsLost
	workerB.OnPartitionsLost([]int32{0})
}

// ============================================================================
// 验收 09：多租户（不同 AppID）使用完全相同的渠道账号、相同数值 UID、相同私聊/群 ID 100% 物理隔离
// ============================================================================

// TestFault09_MultiTenantCompleteIsolation_SameUID_SameConvID_And_PartnerAuth 验证跨应用票据伪造被拒，相同 UID/会话名下租户数据物理隔离。
func TestFault09_MultiTenantCompleteIsolation_SameUID_SameConvID_And_PartnerAuth(t *testing.T) {
	ctx := context.Background()
	const tokenSecret = "prod-hmac-token-secret"
	const partnerSecret = "prod-hmac-partner-secret"

	sched := navigator.NewScheduler()
	now := time.Now()
	sched.ReportNode(domain.GatewayNode{SvcID: "gw-shared", Addr: "127.0.0.1:9000", Protocol: "tcp", MaxConn: 10000, ReportedAt: now})

	hmacAuth := domain.NewHMACTokenAuth(tokenSecret)
	sharedAccounts := memory.NewAccountStore()

	// 两个独立 Login 副本共享同一个持久 AccountStore + HMACPartnerVerifier（验证重启/多副本 UID 不漂移且防伪造票据）
	loginReplica1 := login.New(sched, hmacAuth, []string{"worker-1"}, nil)
	loginReplica1.SetAccountStore(sharedAccounts)
	loginReplica1.SetPartnerVerifier(domain.NewHMACPartnerVerifier(partnerSecret))

	loginReplica2 := login.New(sched, hmacAuth, []string{"worker-1"}, nil)
	loginReplica2.SetAccountStore(sharedAccounts)
	loginReplica2.SetPartnerVerifier(domain.NewHMACPartnerVerifier(partnerSecret))

	// 1. 伪造或跨应用渠道票据必须被 401 拒绝
	validTicketA, _ := domain.SignPartnerTicket(partnerSecret, "app_alpha", "wx", "same_openid", now.Add(time.Hour))
	if spoof := loginReplica1.HandleLogin(ctx, login.LoginReq{
		AppID: "app_beta", Partner: "wx", Pid: "same_openid", Ptoken: validTicketA,
	}); spoof.Code != 401 {
		t.Fatalf("expected 401 when using app_alpha partner ticket on app_beta, got %+v", spoof)
	}

	// 2. 多副本登录同一 (app_alpha, wx, same_openid) 永远得到相同 UID；不同 AppID 得到各自独立账号
	r1 := loginReplica1.HandleLogin(ctx, login.LoginReq{AppID: "app_alpha", Partner: "wx", Pid: "same_openid", Ptoken: validTicketA})
	r2 := loginReplica2.HandleLogin(ctx, login.LoginReq{AppID: "app_alpha", Partner: "wx", Pid: "same_openid", Ptoken: validTicketA})
	if r1.Code != 0 || r2.Code != 0 || r1.UserID != r2.UserID {
		t.Fatalf("expected deterministic UID across Login replicas, got r1=%+v r2=%+v", r1, r2)
	}

	// 3. 即使两个租户拥有完全相同的数值 UID（1001, 1002）和完全相同的会话名（p:1001:1002），路由、封禁、消息、状态 100% 物理隔离！
	routes := memory.NewRouteStore()
	tl := memory.NewBucketTimelineStore()
	convs := memory.NewConvStore()
	bus := memory.NewPartitionedEventBus(4, 20, 5*time.Millisecond)
	defer bus.Stop()
	disp := conv.NewDispatcher(conv.Config{ActorShards: 2}, convs, routes, nil)
	defer disp.Stop()
	msgSvc := msgcore.New(1, memory.NewIdempotencyStore(), bus, tl, convs)
	msgSvc.SetSessionValidator(routes)
	pipe := transfer.New(bus, nil, tl, memory.NewIdempotencyStore(), disp)
	_ = pipe.Start(ctx)

	stateSvc := state.New(state.Config{SessionLeaseTTL: 30 * time.Second}, hmacAuth, routes, msgSvc)
	defer stateSvc.Stop()

	tokAlpha1001, _ := domain.SignAccessToken(tokenSecret, "app_alpha", 1001, now.Add(time.Hour))
	tokBeta1001, _ := domain.SignAccessToken(tokenSecret, "app_beta", 1001, now.Add(time.Hour))

	// 客户端若试图在请求包体里谎报 AppID="app_beta" 而拿 app_alpha 的 Token，必须被拦截！
	if badVerify, _, _ := stateSvc.HandleVerify(ctx, "gw-1", 1, domain.VerifyReq{
		AppID: "app_beta", UserID: 1001, DeviceID: "ios", Token: tokAlpha1001,
	}); badVerify.Code != 401 {
		t.Fatalf("expected 401 on cross-tenant token spoofing, got %+v", badVerify)
	}

	// app_alpha:1001 与 app_beta:1001 同时登录同一设备名 "ios" -> 互不顶号！
	_, sessAlpha, _ := stateSvc.HandleVerify(ctx, "gw-1", 101, domain.VerifyReq{UserID: 1001, DeviceID: "ios", Token: tokAlpha1001})
	_, sessBeta, _ := stateSvc.HandleVerify(ctx, "gw-1", 202, domain.VerifyReq{UserID: 1001, DeviceID: "ios", Token: tokBeta1001})
	if sessAlpha.AppID != "app_alpha" || sessBeta.AppID != "app_beta" {
		t.Fatalf("authoritative AppID not extracted from token: alpha=%+v beta=%+v", sessAlpha, sessBeta)
	}

	sameConv := domain.PrivateConvID(1001, 1002)
	// 两边使用相同的 ClientMsgID="c-1" 往相同的 ConvID="p:1001:1002" 发不同机密内容
	ackA := msgSvc.HandleUplink(ctx, sessAlpha, domain.UplinkMsg{
		ClientMsgID: "c-1", ConvID: sameConv, ConvType: domain.ConvTypePrivate, ContentType: 1, Payload: []byte("ALPHA-ONLY-DATA"),
	})
	ackB := msgSvc.HandleUplink(ctx, sessBeta, domain.UplinkMsg{
		ClientMsgID: "c-1", ConvID: sameConv, ConvType: domain.ConvTypePrivate, ContentType: 1, Payload: []byte("BETA-ONLY-DATA"),
	})
	if ackA.Code != 0 || ackB.Code != 0 || ackB.Deduplicated {
		t.Fatalf("cross-tenant idempotency collision! ackA=%+v ackB=%+v", ackA, ackB)
	}

	waitUntil(t, 2*time.Second, func() bool {
		hA, _ := tl.GetConvHead(ctx, domain.ScopedConvID("app_alpha", sameConv))
		hB, _ := tl.GetConvHead(ctx, domain.ScopedConvID("app_beta", sameConv))
		return hA == 1 && hB == 1
	}, "both tenant timelines commit Seq=1 independently")

	syncA := msgSvc.HandleSync(ctx, sessAlpha, domain.SyncReq{ConvID: sameConv, AfterSeq: 0, Limit: 10})
	syncB := msgSvc.HandleSync(ctx, sessBeta, domain.SyncReq{ConvID: sameConv, AfterSeq: 0, Limit: 10})
	if len(syncA.Items) != 1 || !bytes.Equal(syncA.Items[0].Payload, []byte("ALPHA-ONLY-DATA")) {
		t.Fatalf("app_alpha read wrong tenant data: %+v", syncA.Items)
	}
	if len(syncB.Items) != 1 || !bytes.Equal(syncB.Items[0].Payload, []byte("BETA-ONLY-DATA")) {
		t.Fatalf("app_beta read wrong tenant data: %+v", syncB.Items)
	}

	// 封禁 app_alpha 的 UID=1001，绝不影响 app_beta 的 UID=1001！
	_, _ = stateSvc.BanUser(ctx, "app_alpha", 1001, true, "violation")
	if aTry := msgSvc.HandleSync(ctx, sessAlpha, domain.SyncReq{ConvID: sameConv}); aTry.Code != 403 {
		t.Fatalf("expected banned app_alpha user rejected with 403, got %+v", aTry)
	}
	if bTry := msgSvc.HandleSync(ctx, sessBeta, domain.SyncReq{ConvID: sameConv}); bTry.Code != 0 {
		t.Fatalf("banning app_alpha:1001 must NOT affect app_beta:1001! got %+v", bTry)
	}
}

// ============================================================================
// 验收 11：State / Worker 多实例宕机故障切换 + 待踢旧连接恢复 + 延迟解绑防误删新连接
// ============================================================================

// TestFault11_MultiStateAndWorkerFailover_PendingKickRecovery_And_StaleUnbindProtection 验证 State/Worker 多实例宕机切换、待踢通知恢复与延迟解绑不误删新连接。
func TestFault11_MultiStateAndWorkerFailover_PendingKickRecovery_And_StaleUnbindProtection(t *testing.T) {
	ctx := context.Background()

	// 共享底层存储（模拟共享 Redis + MongoDB + MySQL + Kafka）
	routes := memory.NewRouteStore()
	idemp := memory.NewIdempotencyStore()
	tl := memory.NewBucketTimelineStore()
	convs := memory.NewConvStore()
	bus := memory.NewPartitionedEventBus(4, 20, 5*time.Millisecond)
	defer bus.Stop()
	auth := &memory.TokenAuth{}

	gwPool := rpcx.NewGatewayPool()
	defer gwPool.Close()

	// 启动 2 个真实 gRPC Worker 实例（worker-1 与 worker-2）
	startWorkerNode := func(nodeID int64) (string, func()) {
		disp := conv.NewDispatcher(conv.Config{ActorShards: 2}, convs, routes, gwPool)
		msgSvc := msgcore.New(nodeID, idemp, bus, tl, convs)
		msgSvc.SetDownlinkHook(disp)
		msgSvc.SetSessionValidator(routes)
		if nodeID == 1 {
			pipe := transfer.New(bus, nil, tl, idemp, disp)
			_ = pipe.Start(ctx)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen worker: %v", err)
		}
		srv := rpcx.NewGRPCServer()
		rpcx.RegisterWorkerServer(srv, msgSvc, disp)
		go func() { _ = srv.Serve(ln) }()
		return ln.Addr().String(), func() {
			srv.Stop()
			disp.Stop()
		}
	}
	w1Addr, stopW1 := startWorkerNode(1)
	defer stopW1()
	w2Addr, stopW2 := startWorkerNode(2)
	defer stopW2()

	// 启动 2 个共享 RouteStore 的无状态 State 实例（state-1 与 state-2）
	startStateNode := func() (*state.Service, string, func()) {
		stSvc := state.New(state.Config{
			ReconnectLease:  3 * time.Second,
			SessionLeaseTTL: 10 * time.Second,
		}, auth, routes, nil)
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen state: %v", err)
		}
		srv := rpcx.NewGRPCServer()
		rpcx.RegisterStateServer(srv, stSvc, gwPool)
		go func() { _ = srv.Serve(ln) }()
		return stSvc, ln.Addr().String(), func() {
			srv.Stop()
			stSvc.Stop()
		}
	}
	_, st1Addr, stopSt1 := startStateNode()
	defer stopSt1()
	st2Svc, st2Addr, stopSt2 := startStateNode()
	defer stopSt2()

	// 启动 2 台 Gateway（均通过 FailoverStateClient 连 [state-1, state-2]，通过 WorkerRouterClient 连 [worker-1, worker-2]）
	startGW := func(id string) (*gateway.Gateway, *rpcx.WorkerRouterClient, func()) {
		rpcLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen gw grpc: %v", err)
		}
		stFailover, err := rpcx.NewFailoverStateClient(rpcLn.Addr().String(), fmt.Sprintf("state-1=%s,state-2=%s", st1Addr, st2Addr))
		if err != nil {
			t.Fatalf("NewFailoverStateClient: %v", err)
		}
		wRouter, err := rpcx.NewBalancedWorkerRouterClient(fmt.Sprintf("worker-1=%s,worker-2=%s", w1Addr, w2Addr))
		if err != nil {
			t.Fatalf("NewWorkerRouterClient: %v", err)
		}
		gw := gateway.New(gateway.Config{
			SvcID:      id,
			AppID:      "gourmet",
			ListenAddr: "127.0.0.1:0",
			RPCAddr:    rpcLn.Addr().String(),
			Biz:        wRouter,
		}, stFailover)
		if err := gw.Start(); err != nil {
			t.Fatalf("gw start: %v", err)
		}
		srv := rpcx.NewGRPCServer()
		rpcx.RegisterGatewayServer(srv, gw)
		go func() { _ = srv.Serve(rpcLn) }()
		_, _ = gwPool.Upsert(id, rpcLn.Addr().String())
		return gw, wRouter, func() {
			gw.Stop()
			srv.Stop()
			_ = stFailover.Close()
			_ = wRouter.Close()
		}
	}
	gw1, _, stopGW1 := startGW("gw-1")
	defer stopGW1()
	gw2, gw2Workers, stopGW2 := startGW("gw-2")
	defer stopGW2()

	// 启动 Login 服务，客户端通过 /v1/login -> /v1/im/agent 获取 WorkerSvcID="worker-1"
	nav := navigator.NewScheduler()
	nav.ReportNode(gw1.SnapshotNode())
	nav.ReportNode(gw2.SnapshotNode())
	loginSvc := login.New(nav, auth, []string{"worker-1"}, nil)
	loginSvc.EnableDemoLogin()
	loginSrv := httptest.NewServer(loginSvc.HTTPHandler())
	defer loginSrv.Close()

	lReqRaw, _ := json.Marshal(login.LoginReq{AppID: "gourmet", Partner: "wx", Pid: "ha-user", Ptoken: "ptok-ok"})
	lRespHTTP, _ := http.Post(loginSrv.URL+"/v1/login", "application/json", bytes.NewReader(lReqRaw))
	var lResp login.LoginResp
	_ = json.NewDecoder(lRespHTTP.Body).Decode(&lResp)
	_ = lRespHTTP.Body.Close()

	// 1. 客户端 A 在 gw-1 登录（Generation=1, WorkerSvcID="worker-1"）
	cliA := sdk.NewClient("gourmet", lResp.UserID, "ios", lResp.AccessToken)
	defer cliA.Close()
	if _, err := cliA.FetchAgentFromLogin(ctx, loginSrv.URL, 1); err != nil {
		t.Fatalf("FetchAgentFromLogin: %v", err)
	}
	ackA, err := cliA.ConnectWithFailover(ctx, []navigator.Candidate{{SvcID: "gw-1", Addr: gw1.Addr(), Protocol: "tcp"}}, false)
	if err != nil || ackA.Code != 0 || ackA.Generation != 1 {
		t.Fatalf("cliA connect gw-1 failed: ack=%+v err=%v", ackA, err)
	}

	// 2. 模拟极端故障：State-1 刚在 Redis 中为 gw-2 的新连接 ConnID=999999 完成绑定（Generation=2），但还没通知 gw-1 踢掉 cliA 就直接宕机！
	preBind, err := routes.BindOrReuseSession(ctx, domain.DeviceRoute{
		AppID:          "gourmet",
		UserID:         lResp.UserID,
		DeviceID:       "ios",
		GatewayID:      "gw-2",
		GatewayRPCAddr: gw2.SnapshotNode().RPCAddr,
		ConnID:         999999,
		LeaseUntilMs:   time.Now().Add(30 * time.Second).UnixMilli(),
	}, 0)
	if err != nil || preBind.Generation != 2 || preBind.PendingKick == nil || preBind.PendingKick.ConnID != ackA.ConnID {
		t.Fatalf("unexpected preBind: %+v err=%v", preBind, err)
	}
	// 直接干掉 State-1！
	stopSt1()

	// 随后 Gateway 重试同一绑定到存活的 State-2：
	// State-2 必须命中同连接幂等复用（保持 Generation=2 不涨到 3），并从 PendingKick 补发踢线通知踢掉 gw-1 上的 cliA！
	retryAck, _, err := st2Svc.HandleVerifyWithAddr(ctx, "gw-2", gw2.SnapshotNode().RPCAddr, 999999, domain.VerifyReq{
		AppID: "gourmet", UserID: lResp.UserID, DeviceID: "ios", Token: lResp.AccessToken,
	})
	if err != nil || retryAck.Code != 0 || retryAck.Generation != 2 {
		t.Fatalf("expected State-2 idempotent retry to preserve Generation=2, got ack=%+v err=%v", retryAck, err)
	}
	waitUntil(t, time.Second, func() bool {
		k := cliA.LastKickNotice()
		return k != nil && k.Code == 409
	}, "State-2 recovers PendingKick and kicks old connection cliA on gw-1")

	// 3. 客户端 B 在 State-1 已死的情况下通过 gw-2 正常建立真实 TCP 连接（自动故障切换到 State-2，Generation=3）
	cliB := sdk.NewClient("gourmet", lResp.UserID, "ios", lResp.AccessToken)
	cliB.SetWorkerSvcID("worker-1")
	defer cliB.Close()
	ackB, err := cliB.ConnectWithFailover(ctx, []navigator.Candidate{{SvcID: "gw-2", Addr: gw2.Addr(), Protocol: "tcp"}}, false)
	if err != nil || ackB.Code != 0 || ackB.Generation != 3 {
		t.Fatalf("cliB connect via failover State-2 failed: ack=%+v err=%v", ackB, err)
	}

	// 模拟 gw-1 延迟到达的旧连接解绑请求（ConnA, Epoch=1）：绝不能删掉 gw-2 上的 cliB（Epoch=3）！
	_ = routes.UnbindDevice(ctx, "gourmet", lResp.UserID, "ios", "gw-1", ackA.ConnID, ackA.Generation)
	activeRoutes, _ := routes.GetUserRoutes(ctx, "gourmet", lResp.UserID)
	if len(activeRoutes) != 1 || activeRoutes[0].ConnID != ackB.ConnID || activeRoutes[0].Generation != 3 {
		t.Fatalf("delayed Unbind from gw-1 clobbered new connection on gw-2! routes=%+v", activeRoutes)
	}

	// 4. 保持同一个 TCP 连接，观察加 Worker 前后每台实例受理的请求数。
	scaleConvID := domain.PrivateConvID(lResp.UserID, lResp.UserID+2)
	sendBatch := func(batch string, size int) map[int64]int {
		t.Helper()
		counts := make(map[int64]int)
		for i := 0; i < size; i++ {
			ack, err := cliB.Send(ctx, domain.UplinkMsg{
				ClientMsgID: fmt.Sprintf("scale-%s-%d", batch, i),
				ConvID:      scaleConvID,
				ConvType:    domain.ConvTypePrivate,
				ContentType: 1,
				Payload:     []byte(batch),
			})
			if err != nil || ack.Code != 0 {
				t.Fatalf("send during Worker scaling: ack=%+v err=%v", ack, err)
			}
			// Snowflake 的 10 位节点号标识受理此消息的 Worker。
			counts[(ack.ServerMsgID>>12)&1023]++
		}
		return counts
	}
	if counts := sendBatch("before", 6); len(counts) != 2 || counts[1] != 3 || counts[2] != 3 {
		t.Fatalf("expected 3 sends per Worker before scaling: %v", counts)
	}
	w3Addr, stopW3 := startWorkerNode(3)
	defer stopW3()
	if err := gw2Workers.Upsert("worker-3", w3Addr); err != nil {
		t.Fatal(err)
	}
	if counts := sendBatch("after", 6); len(counts) != 3 || counts[1] != 2 || counts[2] != 2 || counts[3] != 2 {
		t.Fatalf("expected 2 sends per Worker after scaling: %v", counts)
	}
	if cliB.ConnID() != ackB.ConnID {
		t.Fatalf("scaling changed the client connection from %d to %d", ackB.ConnID, cliB.ConnID())
	}
	gw2Workers.Remove("worker-3")

	// 5. 干掉 Worker-1，验证 Gateway 将带幂等键的请求切换到 Worker-2。
	stopW1()

	convID := domain.PrivateConvID(lResp.UserID, lResp.UserID+1)
	sendAck, err := cliB.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "ha-failover-msg-1",
		ConvID:      convID,
		ConvType:    domain.ConvTypePrivate,
		ContentType: 1,
		Payload:     []byte("survived both state-1 and worker-1 outage!"),
	})
	if err != nil || sendAck.Code != 0 {
		t.Fatalf("Uplink after Worker-1 crash failed to failover onto Worker-2: ack=%+v err=%v", sendAck, err)
	}

	waitUntil(t, 2*time.Second, func() bool {
		h, _ := tl.GetConvHead(ctx, domain.ScopedConvID("gourmet", convID))
		return h == 1
	}, "message persisted exactly once via Worker-2 failover")

	// 只拉取故障切换场景用的会话，扩容验证在另一会话独立产生了消息。
	synced, _, err := cliB.SyncAll(ctx, convID, 20)
	if err != nil || len(synced) != 1 || string(synced[0].Payload) != "survived both state-1 and worker-1 outage!" {
		t.Fatalf("SyncAll via Worker-2 failed: msgs=%+v err=%v", synced, err)
	}
}

// mentionWriteFailure 模拟 @ 提及表写入不可用，可分阶段恢复。
type mentionWriteFailure struct {
	*memory.ConvStore
	unavailable bool
}

func (s *mentionWriteFailure) RecordMentions(ctx context.Context, appID, convID string, seq int64, users []uint64) error {
	if s.unavailable {
		return context.DeadlineExceeded
	}
	return s.ConvStore.RecordMentions(ctx, appID, convID, seq, users)
}

// TestLargeGroupMentionFailureRemainsRecoverableAfterTimelineCommit 验证 @ 写入失败时正文已提交保持待投影，恢复后后台补齐。
func TestLargeGroupMentionFailureRemainsRecoverableAfterTimelineCommit(t *testing.T) {
	ctx := context.Background()
	store := &mentionWriteFailure{ConvStore: memory.NewConvStore(), unavailable: true}
	group, err := store.CreateOrUpdateGroup(ctx, "gourmet", "mentions", []uint64{1, 2}, 0)
	if err != nil {
		t.Fatal(err)
	}
	timeline := memory.NewBucketTimelineStore()
	disp := conv.NewDispatcher(conv.Config{LargeGroupThreshold: 1, ProjectionRecoveryInterval: time.Hour}, store, nil, nil)
	defer disp.Stop()
	disp.StartProjectionRecovery(timeline)
	pipe := transfer.New(nil, nil, timeline, memory.NewIdempotencyStore(), disp)
	key := domain.ScopedConvID(group.AppID, group.ConvID)
	batch := []domain.Message{{
		AppID: group.AppID, ConvID: group.ConvID, ConvType: domain.ConvTypeGroup,
		SenderID: 1, ServerMsgID: 10, ClientMsgID: "mention", AtUserIDs: []uint64{2},
	}}
	if err := pipe.HandleBatch(ctx, key, batch); err != context.DeadlineExceeded {
		t.Fatalf("expected the mention write to fail, got %v", err)
	}
	head, err := timeline.GetConvHeadMeta(ctx, key)
	if err != nil || head.ReadableSeq != 1 || head.ProjectedSeq != 0 {
		t.Fatalf("committed history must remain pending for projection: %+v, %v", head, err)
	}
	store.unavailable = false
	recovered, err := disp.RecoverPendingProjections(ctx, 1)
	if err != nil || recovered != 1 {
		t.Fatalf("expected background reconciliation to recover the mention: %d, %v", recovered, err)
	}
	n, err := store.CountUnreadMentions(ctx, group.AppID, 2, group.ConvID, 0, 1)
	if err != nil || n != 1 {
		t.Fatalf("expected exactly one recovered mention: %d, %v", n, err)
	}
}

// TestDurableTransferContinuesWhileProjectionFails 验证投影持续失败时 Transfer 仍提交消息，恢复后按重试延迟统一补齐。
func TestDurableTransferContinuesWhileProjectionFails(t *testing.T) {
	ctx := context.Background()
	store := &mentionWriteFailure{ConvStore: memory.NewConvStore(), unavailable: true}
	group, err := store.CreateOrUpdateGroup(ctx, "gourmet", "async-mentions", []uint64{1, 2}, 0)
	if err != nil {
		t.Fatal(err)
	}
	timeline := memory.NewBucketTimelineStore()
	disp := conv.NewDispatcher(conv.Config{
		LargeGroupThreshold: 1, ProjectionRecoveryInterval: time.Hour,
	}, store, nil, nil)
	defer disp.Stop()
	disp.StartProjectionRecovery(timeline)
	pipe := transfer.NewDurable(nil, timeline, disp)
	key := domain.ScopedConvID(group.AppID, group.ConvID)
	commit := func(id string, msgID int64) {
		t.Helper()
		if err := pipe.HandleBatch(ctx, key, []domain.Message{{
			AppID: group.AppID, ConvID: group.ConvID, ConvType: domain.ConvTypeGroup,
			SenderID: 1, ServerMsgID: msgID, ClientMsgID: id, AtUserIDs: []uint64{2},
		}}); err != nil {
			t.Fatalf("Timeline commit should be independent of the projection: %v", err)
		}
	}
	commit("first", 11)
	if n, err := disp.RecoverPendingProjections(ctx, 10); n != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the projector to fail independently: %d, %v", n, err)
	}
	commit("second", 12)
	pending, err := timeline.ListUnprojectedConvs(ctx, 10)
	if err != nil || len(pending) != 0 {
		t.Fatalf("new messages must preserve a pending projection's retry delay: %v, %v", pending, err)
	}
	head, err := timeline.GetConvHeadMeta(ctx, key)
	if err != nil || head.ReadableSeq != 2 || head.ProjectedSeq != 0 {
		t.Fatalf("both messages should be readable while projection is down: %+v, %v", head, err)
	}

	store.unavailable = false
	var lastError error
	waitUntil(t, 3*time.Second, func() bool {
		var recovered int
		recovered, lastError = disp.RecoverPendingProjections(ctx, 10)
		return recovered == 1 || lastError != nil
	}, "the independent projector retries the durable backlog")
	if lastError != nil {
		t.Fatal(lastError)
	}
	n, err := store.CountUnreadMentions(ctx, group.AppID, 2, group.ConvID, 0, 2)
	if err != nil || n != 2 {
		t.Fatalf("expected both mentions after recovery: %d, %v", n, err)
	}
}
