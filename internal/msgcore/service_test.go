// 消息核心测试：用内存 bus/Store 与故障注入桩验证发布失败重试、在途重复 409、大帧预算、
// 会话鉴权 fail-closed、确认丢失幂等、已读游标封顶与撤回 outbox 重试。
package msgcore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/msgcore"
	"github.com/shipim/shipim/internal/transfer"
	"github.com/shipim/shipim/pkg/protocol"
)

// flakyEventBus 包装事件总线，按次数注入 Kafka 发布失败或阻塞，模拟 broker 瞬断。
type flakyEventBus struct {
	inner     domain.EventBus
	failTimes atomic.Int32
	attempts  atomic.Int32
	blockCh   chan struct{}
	failErr   error
}

func (b *flakyEventBus) Publish(ctx context.Context, partitionKey string, msg domain.Message) error {
	b.attempts.Add(1)
	if b.blockCh != nil {
		<-b.blockCh
	}
	for {
		rem := b.failTimes.Load()
		if rem <= 0 {
			break
		}
		if b.failTimes.CompareAndSwap(rem, rem-1) {
			if b.failErr != nil {
				return b.failErr
			}
			return errors.New("kafka broker leader not available")
		}
	}
	return b.inner.Publish(ctx, partitionKey, msg)
}

func (b *flakyEventBus) Subscribe(ctx context.Context, handler func(ctx context.Context, partitionKey string, batch []domain.Message) error) error {
	return b.inner.Subscribe(ctx, handler)
}

// failingConvStore 包装内存会话存储，可注入 GetUserConvState 的 MySQL 读错误。
type failingConvStore struct {
	*memory.ConvStore
	failStateRead bool
}

func (f *failingConvStore) GetUserConvState(ctx context.Context, appID string, userID uint64, convID string) (domain.UserConvState, bool, error) {
	if f.failStateRead {
		return domain.UserConvState{}, false, errors.New("mysql connection reset")
	}
	return f.ConvStore.GetUserConvState(ctx, appID, userID, convID)
}

// TestPublishFailureReleasesPendingIdempotencyKey 验证复现问题 1：
// Kafka 发布失败返回 503 时必须清理 pending 幂等键；客户端用同一 client_msg_id 立即重试必须真正重新发布，绝不能误返 Code=0 / in_flight_duplicate。
func TestPublishFailureReleasesPendingIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	memBus := memory.NewPartitionedEventBus(4, 50, 5*time.Millisecond)
	defer memBus.Stop()
	flaky := &flakyEventBus{inner: memBus}
	flaky.failTimes.Store(1)

	idemp := memory.NewIdempotencyStore()
	timeline := memory.NewBucketTimelineStore()
	convs := memory.NewConvStore()
	svc := msgcore.New(1, idemp, flaky, timeline, convs)

	sess := domain.Session{AppID: "gourmet", UserID: 1001, DeviceID: "ios", ConnID: 1}
	req := domain.UplinkMsg{
		ClientMsgID: "retry-cmsg-1",
		ConvID:      domain.PrivateConvID(1001, 1002),
		ConvType:    domain.ConvTypePrivate,
		ContentType: 1,
		Payload:     []byte("important message"),
	}

	// 第 1 次：模拟 Kafka 发布失败 -> 返 503 且释放 pending
	ack1 := svc.HandleUplink(ctx, sess, req)
	if ack1.Code != 503 {
		t.Fatalf("expected 503 on first publish failure, got %+v", ack1)
	}

	// 第 2 次：使用完全相同的 client_msg_id 立即重试 -> 必须真正重新触发 Publish、复用首次绑定的同一 ServerMsgID 并返回 Code=0
	ack2 := svc.HandleUplink(ctx, sess, req)
	if ack2.Code != 0 || ack2.Deduplicated || ack2.ServerMsgID == 0 {
		t.Fatalf("expected clean retry success (Deduplicated=false), got %+v", ack2)
	}
	if ack1.ServerMsgID != 0 && ack2.ServerMsgID != ack1.ServerMsgID {
		t.Fatalf("expected sticky ServerMsgID across retry: first=%d retry=%d", ack1.ServerMsgID, ack2.ServerMsgID)
	}
	if got := flaky.attempts.Load(); got != 2 {
		t.Fatalf("expected 2 real publish attempts, got %d", got)
	}

	// 第 3 次：发布已成功后再次重发同一 client_msg_id -> 命中 L1 幂等返回同一 ServerMsgID，不再重复写 Kafka
	ack3 := svc.HandleUplink(ctx, sess, req)
	if ack3.Code != 0 || !ack3.Deduplicated || ack3.ServerMsgID != ack2.ServerMsgID {
		t.Fatalf("expected L1 deduplicated ack with same ServerMsgID=%d, got %+v", ack2.ServerMsgID, ack3)
	}
	if got := flaky.attempts.Load(); got != 2 {
		t.Fatalf("expected publish attempts to remain 2 after L1 hit, got %d", got)
	}
}

// TestInFlightDuplicateReturns409NotFakeSuccess 验证真实并发在途请求不会伪造 Code=0。
func TestInFlightDuplicateReturns409NotFakeSuccess(t *testing.T) {
	ctx := context.Background()
	memBus := memory.NewPartitionedEventBus(2, 10, 5*time.Millisecond)
	defer memBus.Stop()
	blockCh := make(chan struct{})
	flaky := &flakyEventBus{inner: memBus, blockCh: blockCh}

	svc := msgcore.New(1, memory.NewIdempotencyStore(), flaky, memory.NewBucketTimelineStore(), memory.NewConvStore())
	sess := domain.Session{AppID: "gourmet", UserID: 1001, DeviceID: "ios", ConnID: 1}
	req := domain.UplinkMsg{
		ClientMsgID: "concurrent-1",
		ConvID:      domain.PrivateConvID(1001, 1002),
		ConvType:    domain.ConvTypePrivate,
		ContentType: 1,
		Payload:     []byte("in-flight test"),
	}

	done := make(chan domain.UplinkAck, 1)
	go func() {
		done <- svc.HandleUplink(ctx, sess, req)
	}()
	time.Sleep(20 * time.Millisecond)

	dupAck := svc.HandleUplink(ctx, sess, req)
	if dupAck.Code != 409 || dupAck.RetryAfterMs <= 0 || dupAck.RetryAfterMs > 10_000 {
		t.Fatalf("expected 409 with the reservation time remaining, got %+v", dupAck)
	}
	close(blockCh)
	firstAck := <-done
	if firstAck.Code != 0 {
		t.Fatalf("expected first request to complete with Code=0, got %+v", firstAck)
	}
}

func TestInFlightRetryFindsCommittedMessageWithoutRepublishing(t *testing.T) {
	ctx := context.Background()
	idemp := memory.NewIdempotencyStore()
	timeline := memory.NewBucketTimelineStore()
	memBus := memory.NewPartitionedEventBus(2, 10, 5*time.Millisecond)
	defer memBus.Stop()
	bus := &flakyEventBus{inner: memBus}
	svc := msgcore.New(1, idemp, bus, timeline, memory.NewConvStore())
	sess := domain.Session{AppID: "gourmet", UserID: 101, DeviceID: "ios", ConnID: 1}
	req := domain.UplinkMsg{ClientMsgID: "m1", ConvID: "p:101:102", ConvType: domain.ConvTypePrivate}

	if _, err := idemp.Reserve(ctx, sess.AppID, sess.UserID, req.ConvID, req.ClientMsgID, "old-worker", 42, 10*time.Second, time.Minute); err != nil {
		t.Fatal(err)
	}
	// 原 Worker 没写入 Redis 回执，Transfer 已持久化同一条 Kafka 消息。
	if _, err := timeline.CommitBatchTx(ctx, domain.CommitBatchReq{
		AppID: sess.AppID, ConvID: req.ConvID,
		Msgs: []domain.Message{{SenderID: sess.UserID, ClientMsgID: req.ClientMsgID, ServerMsgID: 42}},
	}); err != nil {
		t.Fatal(err)
	}
	ack := svc.HandleUplink(ctx, sess, req)
	if ack.Code != 0 || ack.Message != "committed" || ack.Seq != 1 ||
		ack.ServerMsgID != 42 || !ack.Deduplicated || ack.RetryAfterMs != 0 {
		t.Fatalf("expected the committed result despite the in-flight reservation, got %+v", ack)
	}
	if got := bus.attempts.Load(); got != 0 {
		t.Fatalf("retry published %d Kafka messages", got)
	}
}

func TestPublishTimeoutKeepsReservation(t *testing.T) {
	ctx := context.Background()
	memBus := memory.NewPartitionedEventBus(2, 10, 5*time.Millisecond)
	defer memBus.Stop()
	bus := &flakyEventBus{inner: memBus, failErr: context.DeadlineExceeded}
	bus.failTimes.Store(1)
	svc := msgcore.New(1, memory.NewIdempotencyStore(), bus, memory.NewBucketTimelineStore(), memory.NewConvStore())
	sess := domain.Session{AppID: "gourmet", UserID: 101, DeviceID: "ios", ConnID: 1}
	req := domain.UplinkMsg{ClientMsgID: "m1", ConvID: "p:101:102", ConvType: domain.ConvTypePrivate}

	first := svc.HandleUplink(ctx, sess, req)
	retry := svc.HandleUplink(ctx, sess, req)
	if first.Code != 503 || retry.Code != 409 || retry.RetryAfterMs <= 0 ||
		retry.ServerMsgID != first.ServerMsgID || bus.attempts.Load() != 1 {
		t.Fatalf("expected one publish attempt and a retained reservation, got first=%+v retry=%+v", first, retry)
	}
}

type delayedReceiptStore struct {
	*memory.IdempotencyStore
	budget time.Duration
}

func (s *delayedReceiptStore) SaveAccepted(ctx context.Context, _ string, _ uint64, _, _ string, _ domain.UplinkAck, _ time.Duration) error {
	deadline, ok := ctx.Deadline()
	if !ok {
		return errors.New("missing receipt cache deadline")
	}
	s.budget = time.Until(deadline)
	<-ctx.Done()
	return ctx.Err()
}

func TestSlowReceiptCacheKeepsAcceptedWithinWorkerDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	memBus := memory.NewPartitionedEventBus(2, 10, 5*time.Millisecond)
	defer memBus.Stop()
	idemp := &delayedReceiptStore{IdempotencyStore: memory.NewIdempotencyStore()}
	svc := msgcore.New(1, idemp, memBus, memory.NewBucketTimelineStore(), memory.NewConvStore())
	sess := domain.Session{AppID: "gourmet", UserID: 101, DeviceID: "ios", ConnID: 1}
	ack := svc.HandleUplink(ctx, sess, domain.UplinkMsg{
		ClientMsgID: "m1", ConvID: "p:101:102", ConvType: domain.ConvTypePrivate,
	})
	if ack.Code != 0 || ack.Message != "accepted" || idemp.budget <= 0 ||
		idemp.budget > 50*time.Millisecond || ctx.Err() != nil {
		t.Fatalf("expected accepted with time left in the worker deadline, got ack=%+v cache budget=%s context=%v", ack, idemp.budget, ctx.Err())
	}
}

// TestOversized49KBPayloadAndSyncFrameBudget 验证复现问题 4：
// 49,000B 载荷在上行入口被 413 明确拦截；合法 40KB 大消息落库补拉后 SyncAck 严格可编码进 64KiB LTV 帧；
// 即使持久库中存在历史遗留 49KB 脏消息，HandleSync 也立即返回可编码错误帧而非超帧静默超时。
func TestOversized49KBPayloadAndSyncFrameBudget(t *testing.T) {
	ctx := context.Background()
	bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
	defer bus.Stop()
	idemp := memory.NewIdempotencyStore()
	timeline := memory.NewBucketTimelineStore()
	seqAlloc := memory.NewSeqAllocator(timeline, 1000)
	convs := memory.NewConvStore()
	svc := msgcore.New(1, idemp, bus, timeline, convs)
	pipe := transfer.New(bus, seqAlloc, timeline, idemp, nil)

	sess := domain.Session{AppID: "gourmet", UserID: 2001, DeviceID: "ios", ConnID: 10}
	convID := domain.PrivateConvID(2001, 2002)

	// 1. 49,000 字节 payload 经 Base64 编码后将突破 64KiB，上行必须直接返回 413
	tooBig := bytes.Repeat([]byte("A"), 49000)
	rej := svc.HandleUplink(ctx, sess, domain.UplinkMsg{
		ClientMsgID: "big-49k", ConvID: convID, ConvType: domain.ConvTypePrivate, ContentType: 1, Payload: tooBig,
	})
	if rej.Code != 413 {
		t.Fatalf("expected 413 for 49,000B payload, got %+v", rej)
	}

	// 2. 两条 38,000 字节合法大消息入库后分页补拉：单页自动按 60KiB 切分为 1 条/页，且可成功编码 LTV 帧
	validLarge := bytes.Repeat([]byte("B"), 38000)
	for i := 1; i <= 2; i++ {
		msg := domain.Message{
			ServerMsgID: int64(9000 + i),
			ClientMsgID: fmt.Sprintf("ok-38k-%d", i),
			AppID:       "gourmet",
			ConvID:      convID,
			ConvType:    domain.ConvTypePrivate,
			SenderID:    2001,
			ContentType: 1,
			Payload:     validLarge,
			CreatedAtMs: time.Now().UnixMilli(),
		}
		if err := pipe.HandleBatch(ctx, convID, []domain.Message{msg}); err != nil {
			t.Fatalf("handleBatch %d: %v", i, err)
		}
	}
	_, _ = convs.EnsurePrivateConv(ctx, "gourmet", 2001, 2002)

	syncPage1 := svc.HandleSync(ctx, sess, domain.SyncReq{ConvID: convID, AfterSeq: 0, Limit: 50})
	if syncPage1.Code != 0 || len(syncPage1.Items) != 1 || !syncPage1.More {
		t.Fatalf("expected 1-item page1 with More=true, got code=%d len=%d more=%v", syncPage1.Code, len(syncPage1.Items), syncPage1.More)
	}
	rawP1, _ := json.Marshal(syncPage1)
	if _, err := protocol.Encode(protocol.CmdSyncAck, rawP1); err != nil {
		t.Fatalf("expected page1 SyncAck to fit in LTV frame, got err=%v (len=%d)", err, len(rawP1))
	}

	// 3. 模拟历史遗留一条 49,000B 超限脏记录已在库里：HandleSync 必须返回可编码的 500 响应帧，绝不超 65,535B
	legacyConv := domain.PrivateConvID(2001, 2003)
	_, _ = convs.EnsurePrivateConv(ctx, "gourmet", 2001, 2003)
	_ = timeline.BatchAppend(ctx, domain.ScopedConvID("gourmet", legacyConv), []domain.Message{{
		ServerMsgID: 99999, ClientMsgID: "legacy-49k", AppID: "gourmet", ConvID: legacyConv,
		ConvType: domain.ConvTypePrivate, Seq: 1, SenderID: 2001, ContentType: 1, Payload: tooBig,
	}})
	legacyAck := svc.HandleSync(ctx, sess, domain.SyncReq{ConvID: legacyConv, AfterSeq: 0, Limit: 50})
	if legacyAck.Code == 0 {
		t.Fatalf("expected error code for unencodable legacy 49KB item, got Code=0")
	}
	legacyRaw, _ := json.Marshal(legacyAck)
	if _, err := protocol.Encode(protocol.CmdSyncAck, legacyRaw); err != nil {
		t.Fatalf("error SyncAck itself must fit in LTV frame, got: %v", err)
	}
}

// TestConversationAuthorizationAndStoreErrorSafety 验证源码审查 P0 鉴权与会话授权缺口已全部关闭。
func TestConversationAuthorizationAndStoreErrorSafety(t *testing.T) {
	ctx := context.Background()
	bus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
	defer bus.Stop()
	convs := &failingConvStore{ConvStore: memory.NewConvStore()}
	timeline := memory.NewBucketTimelineStore()
	svc := msgcore.New(1, memory.NewIdempotencyStore(), bus, timeline, convs)

	privConv := domain.PrivateConvID(101, 102)
	_, _ = convs.EnsurePrivateConv(ctx, "gourmet", 101, 102)
	_ = timeline.BatchAppend(ctx, domain.ScopedConvID("gourmet", privConv), []domain.Message{{
		ServerMsgID: 1, AppID: "gourmet", ConvID: privConv, ConvType: domain.ConvTypePrivate, Seq: 1, SenderID: 101, Payload: []byte("secret"),
	}})
	_, _ = convs.CreateOrUpdateGroup(ctx, "gourmet", "vip", []uint64{101, 102}, 0)
	grpConv := domain.GroupConvID("vip")
	_ = timeline.BatchAppend(ctx, domain.ScopedConvID("gourmet", grpConv), []domain.Message{{
		ServerMsgID: 2, AppID: "gourmet", ConvID: grpConv, ConvType: domain.ConvTypeGroup, Seq: 1, SenderID: 101, Payload: []byte("vip-only"),
	}})

	attacker := domain.Session{AppID: "gourmet", UserID: 999, DeviceID: "web", ConnID: 77}

	// 1. 非私聊双方发私聊 -> 403
	if ack := svc.HandleUplink(ctx, attacker, domain.UplinkMsg{
		ClientMsgID: "atk-1", ConvID: privConv, ConvType: domain.ConvTypePrivate, ContentType: 1, Payload: []byte("spoof"),
	}); ack.Code != 403 {
		t.Fatalf("expected 403 for non-participant private uplink, got %+v", ack)
	}
	// 2. 非私聊双方拉取私聊历史 -> 403
	if sAck := svc.HandleSync(ctx, attacker, domain.SyncReq{ConvID: privConv}); sAck.Code != 403 {
		t.Fatalf("expected 403 for non-participant private sync, got %+v", sAck)
	}
	// 3. 从未入群用户拉取群历史 -> 403
	if gAck := svc.HandleSync(ctx, attacker, domain.SyncReq{ConvID: grpConv}); gAck.Code != 403 {
		t.Fatalf("expected 403 for non-member group sync, got %+v", gAck)
	}
	// 4. 外部客户端伪造系统通知消息 -> 403
	if sysAck := svc.HandleUplink(ctx, attacker, domain.UplinkMsg{
		ClientMsgID: "atk-sys", ConvID: "sys:gourmet", ConvType: domain.ConvTypeSystem, ContentType: 1, Payload: []byte("fake"),
	}); sysAck.Code != 403 {
		t.Fatalf("expected 403 for external ConvTypeSystem uplink, got %+v", sysAck)
	}
	// 5. 会话状态查询报错时绝不允许绕过权限裸读 Timeline -> 必须返 500
	convs.failStateRead = true
	legit := domain.Session{AppID: "gourmet", UserID: 101, DeviceID: "ios", ConnID: 88}
	if errAck := svc.HandleSync(ctx, legit, domain.SyncReq{ConvID: grpConv}); errAck.Code != 500 {
		t.Fatalf("expected 500 when GetUserConvState fails (never fail-open), got %+v", errAck)
	}
}

// ambiguousAckLossBus 模拟 broker 已写入但生产端确认丢失的超时场景。
type ambiguousAckLossBus struct {
	inner    domain.EventBus
	loseOnce atomic.Bool
}

func (b *ambiguousAckLossBus) Publish(ctx context.Context, partitionKey string, msg domain.Message) error {
	// 模拟真实线上最凶险场景：Broker 实际已收下消息写入分区，但生产端在收响应前断连返回超时错误！
	if err := b.inner.Publish(ctx, partitionKey, msg); err != nil {
		return err
	}
	if b.loseOnce.CompareAndSwap(true, false) {
		return errors.New("produce response read tcp i/o timeout after broker append")
	}
	return nil
}

func (b *ambiguousAckLossBus) Subscribe(ctx context.Context, handler func(ctx context.Context, partitionKey string, batch []domain.Message) error) error {
	return b.inner.Subscribe(ctx, handler)
}

// TestAmbiguousPublishTimeoutKeepsSameServerMsgIDAndPersistsOnce 验证第二轮问题 3：
// 当 Kafka 已收下消息但只丢了生产端确认时，客户端重试不会生成新的 ServerMsgID，最终落库严格只有 1 条记录。
func TestAmbiguousPublishTimeoutKeepsSameServerMsgIDAndPersistsOnce(t *testing.T) {
	ctx := context.Background()
	memBus := memory.NewPartitionedEventBus(2, 20, 5*time.Millisecond)
	defer memBus.Stop()
	ambigBus := &ambiguousAckLossBus{inner: memBus}
	ambigBus.loseOnce.Store(true)

	idemp := memory.NewIdempotencyStore()
	timeline := memory.NewBucketTimelineStore()
	seqAlloc := memory.NewSeqAllocator(timeline, 1000)
	convs := memory.NewConvStore()
	svc := msgcore.New(1, idemp, ambigBus, timeline, convs)
	pipe := transfer.New(memBus, seqAlloc, timeline, idemp, nil)
	if err := pipe.Start(ctx); err != nil {
		t.Fatalf("pipe start: %v", err)
	}

	sess := domain.Session{AppID: "gourmet", UserID: 501, DeviceID: "ios", ConnID: 1}
	convID := domain.PrivateConvID(501, 502)
	req := domain.UplinkMsg{
		ClientMsgID: "ambig-cmsg-1",
		ConvID:      convID,
		ConvType:    domain.ConvTypePrivate,
		ContentType: 1,
		Payload:     []byte("exactly once despite kafka ack timeout"),
	}

	// 第一次发送：消息实际已进总线，但返回 503 超时
	ack1 := svc.HandleUplink(ctx, sess, req)
	if ack1.Code != 503 || ack1.ServerMsgID == 0 {
		t.Fatalf("expected 503 with sticky ServerMsgID, got %+v", ack1)
	}

	// 客户端立即重试：无论是命中已消费完的 L2，还是重新发布进总线，都必须返回同一个 ServerMsgID，且 Timeline 绝不出现第 2 条！
	ack2 := svc.HandleUplink(ctx, sess, req)
	if ack2.Code != 0 || ack2.ServerMsgID != ack1.ServerMsgID {
		t.Fatalf("expected retry to keep identical ServerMsgID=%d, got %+v", ack1.ServerMsgID, ack2)
	}

	scopedConv := domain.ScopedConvID("gourmet", convID)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if h, _ := timeline.GetConvHead(ctx, scopedConv); h >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(30 * time.Millisecond)

	head, _ := timeline.GetConvHead(ctx, scopedConv)
	items, _ := timeline.ReadRange(ctx, scopedConv, 0, 10, 10)
	if head != 1 || len(items) != 1 || items[0].ServerMsgID != ack1.ServerMsgID {
		t.Fatalf("expected strictly 1 persisted message (Seq=1, ServerMsgID=%d), got head=%d items=%+v",
			ack1.ServerMsgID, head, items)
	}
}

// TestReadReportCapsCursorAtReadableWatermark 验证已读游标被可读水位封顶，未来消息保持未读。
func TestReadReportCapsCursorAtReadableWatermark(t *testing.T) {
	ctx := context.Background()
	timeline := memory.NewBucketTimelineStore()
	convs := memory.NewConvStore()
	convID, err := convs.EnsurePrivateConv(ctx, "gourmet", 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	key := domain.ScopedConvID("gourmet", convID)
	appendMsg := func(seq int64) {
		t.Helper()
		if err := timeline.BatchAppend(ctx, key, []domain.Message{{Seq: seq, ServerMsgID: seq, SenderID: 2}}); err != nil {
			t.Fatal(err)
		}
	}
	appendMsg(1)
	svc := msgcore.New(1, nil, nil, timeline, convs)
	sess := domain.Session{AppID: "gourmet", UserID: 1}
	ack := svc.HandleReadReport(ctx, sess, domain.ReadReportReq{ConvID: convID, HasReadSeq: 8})
	if ack.Code != 0 || ack.HasReadSeq != 1 {
		t.Fatalf("read cursor crossed the visible watermark: %+v", ack)
	}
	appendMsg(2)
	ack = svc.HandleReadReport(ctx, sess, domain.ReadReportReq{ConvID: convID, HasReadSeq: 1})
	if ack.Code != 0 || ack.HasReadSeq != 1 || ack.Unread != 1 {
		t.Fatalf("a future message must remain unread: %+v", ack)
	}
}

// TestRecallOutboxRetriesAfterPublishFailure 验证撤回先落库、发布失败进入 outbox，后台重试后清空且状态持久。
func TestRecallOutboxRetriesAfterPublishFailure(t *testing.T) {
	ctx := context.Background()
	timeline := memory.NewBucketTimelineStore()
	convs := memory.NewConvStore()
	convID, err := convs.EnsurePrivateConv(ctx, "gourmet", 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	key := domain.ScopedConvID("gourmet", convID)
	if err := timeline.BatchAppend(ctx, key, []domain.Message{{
		Seq: 1, ServerMsgID: 7, SenderID: 1, ConvID: convID, ConvType: domain.ConvTypePrivate,
		Payload: []byte("original"), CreatedAtMs: time.Now().UnixMilli(),
	}}); err != nil {
		t.Fatal(err)
	}
	bus := memory.NewPartitionedEventBus(1, 10, time.Millisecond)
	defer bus.Stop()
	failBus := &flakyEventBus{inner: bus}
	failBus.failTimes.Store(1)
	svc := msgcore.New(1, nil, failBus, timeline, convs)
	ack := svc.HandleRecall(ctx, domain.Session{AppID: "gourmet", UserID: 1}, domain.RecallReq{
		ConvID: convID, Seq: 1, ServerMsgID: 7,
	})
	if ack.Code != 0 {
		t.Fatalf("recall was not durably accepted: %+v", ack)
	}
	pending, err := timeline.ListPendingRecalls(ctx, 10)
	stored, readErr := timeline.ReadRange(ctx, key, 0, 1, 1)
	if err != nil || len(pending) != 1 || readErr != nil || len(stored) != 1 ||
		stored[0].Status != domain.MsgStatusRecalled {
		t.Fatalf("expected recalled history and an undelivered event, pending=%v stored=%v, errors=%v/%v", pending, stored, err, readErr)
	}
	if err := svc.PublishPendingRecalls(ctx); err != nil {
		t.Fatal(err)
	}
	pending, err = timeline.ListPendingRecalls(ctx, 10)
	if err != nil || len(pending) != 0 || failBus.attempts.Load() != 2 {
		t.Fatalf("expected one successful retry and an empty outbox, pending=%v attempts=%d err=%v", pending, failBus.attempts.Load(), err)
	}
}
