// 消息落库管道测试：用内存 bus/Store 验证重放幂等、崩溃后绑定号段恢复收敛、乱序落桶不越水位、
// 撤回状态不被重放复活、写代数围栏僵尸消费者与逻辑身份兜底去重。
package transfer_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/msgcore"
	"github.com/shipim/shipim/internal/transfer"
)

// countingPusher 是下游推送桩，仅统计已提交批次的消息条数。
type countingPusher struct {
	pushedMsgs atomic.Int64
}

func (c *countingPusher) OnCommittedBatch(_ context.Context, _ string, msgs []domain.Message) {
	c.pushedMsgs.Add(int64(len(msgs)))
}

// TestReplaySameServerMsgIDProducesSingleHistorySeq 验证同一 ServerMsgID 重放只落一条历史且只触发一次在线推送。
func TestReplaySameServerMsgIDProducesSingleHistorySeq(t *testing.T) {
	ctx := context.Background()
	bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
	defer bus.Stop()
	timeline := memory.NewBucketTimelineStore()
	seqAlloc := memory.NewSeqAllocator(timeline, 1000)
	idemp := memory.NewIdempotencyStore()
	pusher := &countingPusher{}

	pipe := transfer.New(bus, seqAlloc, timeline, idemp, pusher)
	convID := domain.PrivateConvID(10, 20)

	msg1 := domain.Message{
		ServerMsgID: 500001,
		ClientMsgID: "cmsg-1",
		AppID:       "gourmet",
		ConvID:      convID,
		ConvType:    domain.ConvTypePrivate,
		SenderID:    10,
		ContentType: 1,
		Payload:     []byte("hello once"),
		CreatedAtMs: time.Now().UnixMilli(),
	}

	if err := pipe.HandleBatch(ctx, convID, []domain.Message{msg1, msg1}); err != nil {
		t.Fatalf("first batch failed: %v", err)
	}
	if err := pipe.HandleBatch(ctx, convID, []domain.Message{msg1}); err != nil {
		t.Fatalf("replayed batch failed: %v", err)
	}

	scopedConv := domain.ScopedConvID("gourmet", convID)
	head, _ := timeline.GetConvHead(ctx, scopedConv)
	if head != 1 {
		t.Fatalf("expected ConvHead=1 after replay, got %d", head)
	}
	items, _ := timeline.ReadRange(ctx, scopedConv, 0, 10, 10)
	if len(items) != 1 || items[0].Seq != 1 || items[0].ServerMsgID != 500001 {
		t.Fatalf("expected single message with Seq=1, got %+v", items)
	}
	if pushed := pusher.pushedMsgs.Load(); pushed != 1 {
		t.Fatalf("expected downstream online push triggered only once, got %d", pushed)
	}

	msg2 := msg1
	msg2.ServerMsgID = 500002
	msg2.ClientMsgID = "cmsg-2"
	msg2.Payload = []byte("hello second")
	if err := pipe.HandleBatch(ctx, convID, []domain.Message{msg1, msg2}); err != nil {
		t.Fatalf("mixed replay batch failed: %v", err)
	}

	headAfter, _ := timeline.GetConvHead(ctx, scopedConv)
	if headAfter != 2 {
		t.Fatalf("expected ConvHead=2 after mixed replay, got %d", headAfter)
	}
	all, _ := timeline.ReadRange(ctx, scopedConv, 0, 10, 10)
	if len(all) != 2 || all[0].Seq != 1 || all[1].Seq != 2 || all[1].ServerMsgID != 500002 {
		t.Fatalf("expected [Seq=1(500001), Seq=2(500002)], got %+v", all)
	}
	if pushed := pusher.pushedMsgs.Load(); pushed != 2 {
		t.Fatalf("expected total pushed=2 (1+1), got %d", pushed)
	}
}

// TestCrashAfterBindSeqBeforeBucketAppendConvergesOnReplay 验证绑定号段后崩溃的重放在恢复时收敛到唯一 Seq=1。
func TestCrashAfterBindSeqBeforeBucketAppendConvergesOnReplay(t *testing.T) {
	ctx := context.Background()
	bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
	defer bus.Stop()
	timeline := memory.NewBucketTimelineStore()
	seqAlloc := memory.NewSeqAllocator(timeline, 1000)
	idemp := memory.NewIdempotencyStore()
	pusher := &countingPusher{}
	pipe := transfer.New(bus, seqAlloc, timeline, idemp, pusher)

	convID := domain.PrivateConvID(30, 40)
	_, _, _ = seqAlloc.Malloc(ctx, convID, 1)
	replayed := domain.Message{
		ServerMsgID: 777001,
		ClientMsgID: "crash-1",
		ConvID:      convID,
		ConvType:    domain.ConvTypePrivate,
		SenderID:    30,
		Payload:     []byte("recovered after partial crash"),
	}
	dk := domain.MessageDedupKey(replayed)
	_, _ = timeline.BindMsgBindings(ctx, convID, 0, map[string]domain.MsgBinding{
		dk: {DedupKey: dk, ServerMsgID: 777001, Seq: 1, Written: false},
	})

	if err := pipe.HandleBatch(ctx, convID, []domain.Message{replayed}); err != nil {
		t.Fatalf("recovery replay failed: %v", err)
	}

	head, _ := timeline.GetConvHead(ctx, convID)
	if head != 1 {
		t.Fatalf("expected ConvHead=1 after recovery, got %d", head)
	}
	items, _ := timeline.ReadRange(ctx, convID, 0, 5, 5)
	if len(items) != 1 || items[0].Seq != 1 {
		t.Fatalf("expected recovered item at Seq=1, got %+v", items)
	}
}

// TestOutOfOrderWriteDoesNotAdvanceReadableWatermarkPastUnwrittenSeq 验证第二轮问题 2(a)：
// 先绑定 Seq=1（正文尚未落桶），此时 Seq=2 先落桶：
//  1. 可读水位 GetConvHead 必须保持在 0（绝不能提前升到 2 导致客户端补拉永久跨过 1）；
//  2. 待 Seq=1 随后落桶完成，可读水位自动从 0 一次性弥合推进至 2，客户端补拉完整拿到 [Seq=1, Seq=2]！
func TestOutOfOrderWriteDoesNotAdvanceReadableWatermarkPastUnwrittenSeq(t *testing.T) {
	ctx := context.Background()
	bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
	defer bus.Stop()
	timeline := memory.NewBucketTimelineStore()
	convs := memory.NewConvStore()
	msgSvc := msgcore.New(1, memory.NewIdempotencyStore(), bus, timeline, convs)

	convID := domain.PrivateConvID(101, 102)
	_, _ = convs.EnsurePrivateConv(ctx, "gourmet", 101, 102)

	m1 := domain.Message{
		ServerMsgID: 8001, ClientMsgID: "m1", AppID: "gourmet", ConvID: convID,
		ConvType: domain.ConvTypePrivate, Seq: 1, SenderID: 101, Payload: []byte("first-delayed"),
	}
	m2 := domain.Message{
		ServerMsgID: 8002, ClientMsgID: "m2", AppID: "gourmet", ConvID: convID,
		ConvType: domain.ConvTypePrivate, Seq: 2, SenderID: 101, Payload: []byte("second-arrived-early"),
	}

	// 1. 先认领写代数 epoch=1，m1 仅完成序号绑定（正文未写桶），m2 先完成 BatchAppend 写桶
	scopedConv := domain.ScopedConvID("gourmet", convID)
	ep, err := timeline.ClaimWriterEpoch(ctx, scopedConv, 0)
	if err != nil || ep != 1 {
		t.Fatalf("ClaimWriterEpoch: ep=%d err=%v", ep, err)
	}
	dk1 := domain.MessageDedupKey(m1)
	_, err = timeline.BindMsgBindings(ctx, scopedConv, ep, map[string]domain.MsgBinding{
		dk1: {DedupKey: dk1, ServerMsgID: m1.ServerMsgID, Seq: 1, Written: false},
	})
	if err != nil {
		t.Fatalf("BindMsgBindings m1: %v", err)
	}
	if err := timeline.BatchAppendWithEpoch(ctx, scopedConv, ep, []domain.Message{m2}); err != nil {
		t.Fatalf("BatchAppend m2: %v", err)
	}

	// 核验：Seq=1 尚未落盘，对外可见水位必须停留在 0！
	headBefore, _ := timeline.GetConvHead(ctx, scopedConv)
	if headBefore != 0 {
		t.Fatalf("readable watermark must stay 0 while Seq=1 is unwritten, got %d", headBefore)
	}
	sess := domain.Session{AppID: "gourmet", UserID: 102, Internal: true}
	earlySync := msgSvc.HandleSync(ctx, sess, domain.SyncReq{ConvID: convID, AfterSeq: 0, Limit: 50})
	if len(earlySync.Items) != 0 || earlySync.NextSeq != 0 {
		t.Fatalf("client syncing while Seq=1 is unwritten must NOT advance cursor past 0, got %+v", earlySync)
	}

	// 2. 晚到的 m1 完成写桶 -> 可读水位立即自动弥合推进至 2！
	if err := timeline.BatchAppendWithEpoch(ctx, scopedConv, ep, []domain.Message{m1}); err != nil {
		t.Fatalf("BatchAppend m1: %v", err)
	}
	headAfter, _ := timeline.GetConvHead(ctx, scopedConv)
	if headAfter != 2 {
		t.Fatalf("expected readable watermark to advance to 2 once Seq=1 lands, got %d", headAfter)
	}

	fullSync := msgSvc.HandleSync(ctx, sess, domain.SyncReq{ConvID: convID, AfterSeq: 0, Limit: 50})
	if len(fullSync.Items) != 2 || fullSync.Items[0].Seq != 1 || fullSync.Items[1].Seq != 2 {
		t.Fatalf("expected both [Seq=1, Seq=2] synced in order, got %+v", fullSync.Items)
	}
}

// TestReplayOriginalMessagePreservesRecalledStatus 验证第二轮问题 2(b)：
// 消息落库并被撤回（MarkRecalled）后，若原始明文消息发生重放，撤回状态必须保持不变，明文正文绝不能复活！
func TestReplayOriginalMessagePreservesRecalledStatus(t *testing.T) {
	ctx := context.Background()
	bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
	defer bus.Stop()
	timeline := memory.NewBucketTimelineStore()
	seqAlloc := memory.NewSeqAllocator(timeline, 1000)
	idemp := memory.NewIdempotencyStore()
	pipe := transfer.New(bus, seqAlloc, timeline, idemp, nil)

	convID := domain.PrivateConvID(201, 202)
	orig := domain.Message{
		ServerMsgID: 91001,
		ClientMsgID: "recall-target",
		AppID:       "gourmet",
		ConvID:      convID,
		ConvType:    domain.ConvTypePrivate,
		SenderID:    201,
		ContentType: 1,
		Payload:     []byte("sensitive text that was recalled"),
		Status:      domain.MsgStatusNormal,
		CreatedAtMs: time.Now().UnixMilli(),
	}

	scopedConv := domain.ScopedConvID("gourmet", convID)
	if err := pipe.HandleBatch(ctx, convID, []domain.Message{orig}); err != nil {
		t.Fatalf("initial commit: %v", err)
	}
	if err := timeline.MarkRecalled(ctx, scopedConv, 1, orig.ServerMsgID); err != nil {
		t.Fatalf("MarkRecalled: %v", err)
	}

	// 重放原始明文消息（Status=Normal, Payload!=nil）
	if err := pipe.HandleBatch(ctx, convID, []domain.Message{orig}); err != nil {
		t.Fatalf("replay after recall: %v", err)
	}

	stored, err := timeline.ReadRange(ctx, scopedConv, 0, 1, 1)
	if err != nil || len(stored) != 1 {
		t.Fatalf("ReadRange: %v len=%d", err, len(stored))
	}
	if stored[0].Status != domain.MsgStatusRecalled || len(stored[0].Payload) != 0 {
		t.Fatalf("recalled message resurrected on replay! status=%v payload=%q", stored[0].Status, string(stored[0].Payload))
	}
}

// TestWriterEpochFencesZombieConsumerAndSealsOrphanGap 验证分区交接写围栏与孤儿号段封口。
func TestWriterEpochFencesZombieConsumerAndSealsOrphanGap(t *testing.T) {
	ctx := context.Background()
	bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
	defer bus.Stop()
	timeline := memory.NewBucketTimelineStore()
	seqAlloc := memory.NewSeqAllocator(timeline, 1000)
	idemp := memory.NewIdempotencyStore()

	convID := domain.PrivateConvID(301, 302)
	oldConsumer := transfer.New(bus, seqAlloc, timeline, idemp, nil)
	newConsumer := transfer.New(bus, seqAlloc, timeline, idemp, nil)

	// 1. 旧消费者认领 epoch=1，并在崩溃前从 SeqAllocator 烧掉了 Seq=1（未执行 BindMsgBindings）
	ep1, err := oldConsumer.ClaimConv(ctx, convID)
	if err != nil || ep1 != 1 {
		t.Fatalf("oldConsumer ClaimConv: ep=%d err=%v", ep1, err)
	}
	burnedStart, _, _ := seqAlloc.Malloc(ctx, convID, 1)
	if burnedStart != 1 {
		t.Fatalf("expected burned Seq=1, got %d", burnedStart)
	}

	// 2. 新消费者接管分区认领 epoch=2：自动封口无主孤儿空洞 Seq=1，并成功写入 M1(Seq=2) 推进可读水位到 2
	ep2, err := newConsumer.ClaimConv(ctx, convID)
	if err != nil || ep2 != 2 {
		t.Fatalf("newConsumer ClaimConv: ep=%d err=%v", ep2, err)
	}
	m1 := domain.Message{
		ServerMsgID: 95001, ClientMsgID: "handoff-1", ConvID: convID,
		ConvType: domain.ConvTypePrivate, SenderID: 301, Payload: []byte("handled by new owner"),
	}
	if err := newConsumer.HandleBatch(ctx, convID, []domain.Message{m1}); err != nil {
		t.Fatalf("newConsumer HandleBatch: %v", err)
	}
	head, _ := timeline.GetConvHead(ctx, convID)
	if head != 2 {
		t.Fatalf("expected readable head=2 across sealed orphan Seq=1, got %d", head)
	}

	// 3. 假死苏醒的旧消费者（仍持有缓存的旧 epoch=1）尝试写入新消息 -> 必须被 ErrStaleWriterEpoch 拒绝！
	staleMsg := domain.Message{
		ServerMsgID: 95002, ClientMsgID: "zombie-write", ConvID: convID,
		ConvType: domain.ConvTypePrivate, SenderID: 301, Payload: []byte("zombie"),
	}
	if err := oldConsumer.HandleBatch(ctx, convID, []domain.Message{staleMsg}); !errors.Is(err, domain.ErrStaleWriterEpoch) {
		t.Fatalf("expected ErrStaleWriterEpoch for fenced old consumer, got %v", err)
	}
}

// TestLogicalIdentityDedupSurvivesChangedServerMsgID 验证第二轮问题 3 落库兜底：
// 即使两次尝试因极端缓存丢失携带了不同 ServerMsgID，只要 (conv_id, sender_id, client_msg_id) 相同，Timeline 仍只落盘唯一一条。
func TestLogicalIdentityDedupSurvivesChangedServerMsgID(t *testing.T) {
	ctx := context.Background()
	bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
	defer bus.Stop()
	timeline := memory.NewBucketTimelineStore()
	seqAlloc := memory.NewSeqAllocator(timeline, 1000)
	idemp := memory.NewIdempotencyStore()
	pipe := transfer.New(bus, seqAlloc, timeline, idemp, nil)

	convID := domain.PrivateConvID(401, 402)
	attempt1 := domain.Message{
		ServerMsgID: 60001, ClientMsgID: "same-logical-id", ConvID: convID,
		ConvType: domain.ConvTypePrivate, SenderID: 401, Payload: []byte("hello"),
	}
	attempt2DifferentServerID := domain.Message{
		ServerMsgID: 60002, ClientMsgID: "same-logical-id", ConvID: convID,
		ConvType: domain.ConvTypePrivate, SenderID: 401, Payload: []byte("hello"),
	}

	if err := pipe.HandleBatch(ctx, convID, []domain.Message{attempt1}); err != nil {
		t.Fatalf("attempt1 failed: %v", err)
	}
	if err := pipe.HandleBatch(ctx, convID, []domain.Message{attempt2DifferentServerID}); err != nil {
		t.Fatalf("attempt2 failed: %v", err)
	}

	head, _ := timeline.GetConvHead(ctx, convID)
	items, _ := timeline.ReadRange(ctx, convID, 0, 10, 10)
	if head != 1 || len(items) != 1 || items[0].ServerMsgID != 60001 {
		t.Fatalf("expected single persisted message with canonical ServerMsgID=60001, got head=%d items=%+v", head, items)
	}
}
