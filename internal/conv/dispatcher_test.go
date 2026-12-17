// 群分发器测试：用内存 Store 与 mock 网关验证大群路由缓存局部失效、大帧拆分、异步推送不阻塞 Transfer、
// 投影错误传播与分片锁并发。无外部依赖。
package conv_test

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/conv"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/pkg/protocol"
	"github.com/shipim/shipim/pkg/roomwire"
)

// spyConvStore 包装内存会话存储，额外统计 GroupMeta 全量加载次数以验证缓存局部失效。
type spyConvStore struct {
	*memory.ConvStore
	fullMetaLoads atomic.Int64
}

func (s *spyConvStore) GetGroupMeta(ctx context.Context, appID, convID string) (domain.GroupMeta, bool, error) {
	s.fullMetaLoads.Add(1)
	return s.ConvStore.GetGroupMeta(ctx, appID, convID)
}

// mockGateway 是 GatewayPusher 桩，用 Roomwire 块缓存模拟 InstallBlock/PushByBlock 与热命中。
type mockGateway struct {
	id     string
	mu     sync.Mutex
	blocks *roomwire.BlockCache
	frames []protocol.ImmutableFrame
}

func newMockGateway(id string) *mockGateway {
	return &mockGateway{id: id, blocks: roomwire.NewBlockCache(64)}
}

func (g *mockGateway) GatewayID() string { return g.id }

func (g *mockGateway) PushDirect(_ context.Context, connIDs []uint64, frame protocol.ImmutableFrame) (int, int) {
	g.mu.Lock()
	g.frames = append(g.frames, frame)
	g.mu.Unlock()
	return len(connIDs), 0
}

func (g *mockGateway) InstallBlock(_ context.Context, b roomwire.Block) error {
	return g.blocks.Install(b)
}

func (g *mockGateway) PushByBlock(_ context.Context, key roomwire.Key, convID string, _ int64, frame protocol.ImmutableFrame) (int, int, bool) {
	blk, err := g.blocks.Get(key)
	if err != nil {
		return 0, 0, true
	}
	if blk.ConvID != convID {
		return 0, 0, true
	}
	g.mu.Lock()
	g.frames = append(g.frames, frame)
	g.mu.Unlock()
	return len(blk.Targets), 0, false
}

func (g *mockGateway) BroadcastLocalRoom(_ context.Context, _ string, frame protocol.ImmutableFrame) (int, int) {
	g.mu.Lock()
	g.frames = append(g.frames, frame)
	g.mu.Unlock()
	return 1, 0
}

// mockGWLookup 返回单一 mock 网关，模拟注册中心查表。
type mockGWLookup struct {
	gw *mockGateway
}

func (l mockGWLookup) GetGateway(id string) (domain.GatewayPusher, bool) {
	if id == l.gw.id {
		return l.gw, true
	}
	return nil, false
}
func (l mockGWLookup) AllGateways() []domain.GatewayPusher { return []domain.GatewayPusher{l.gw} }

// TestUnrelatedUserLoginsDoNotInvalidateLargeGroupRouteCache 验证大群路由局部失效范围：
//  1. 500 个无关用户频繁绑定/解绑路由，3,000 人活跃大群触发 0 次路由重建、0 次 GroupMeta 全表重扫；
//  2. 群内单名成员重连时，仅触发 1 次局部增量修补（partialPatch=1, fullRebuild 不变）。
func TestUnrelatedUserLoginsDoNotInvalidateLargeGroupRouteCache(t *testing.T) {
	ctx := context.Background()
	spyConvs := &spyConvStore{ConvStore: memory.NewConvStore()}
	routes := memory.NewRouteStore()
	gw := newMockGateway("gw-1")

	disp := conv.NewDispatcher(conv.Config{
		LargeGroupThreshold: 200,
		ActorShards:         4,
		ChangeMergerBatch:   10,
		ChangeMergerWait:    5 * time.Millisecond,
		RouteCacheTTL:       30 * time.Second,
	}, spyConvs, routes, mockGWLookup{gw: gw})
	defer disp.Stop()

	members := make([]uint64, 1500)
	for i := range members {
		uid := uint64(10000 + i)
		members[i] = uid
		_, _ = routes.BindDevice(ctx, domain.DeviceRoute{
			AppID: "gourmet", UserID: uid, DeviceID: "ios", GatewayID: "gw-1", ConnID: uint64(50000 + i),
		})
	}
	_, _ = spyConvs.CreateOrUpdateGroup(ctx, "gourmet", "mega", members, 0)
	convID := domain.GroupConvID("mega")

	// 第 1 波推送：预热群元数据缓存与路由块缓存
	disp.OnCommittedBatch(ctx, convID, []domain.Message{{
		ServerMsgID: 1, AppID: "gourmet", ConvID: convID, ConvType: domain.ConvTypeGroup, Seq: 1, Payload: []byte("wave-1"),
	}})
	time.Sleep(25 * time.Millisecond)

	full1, partial1 := disp.RouteCacheStats()
	loads1 := spyConvs.fullMetaLoads.Load()
	if full1 != 1 || partial1 != 0 || loads1 != 1 {
		t.Fatalf("expected initial warmup (full=1, partial=0, metaLoads=1), got full=%d partial=%d metaLoads=%d", full1, partial1, loads1)
	}

	// 500 名与该群无关的用户频繁上下线
	for i := 0; i < 500; i++ {
		unrelatedUID := uint64(900000 + i)
		_, _ = routes.BindDevice(ctx, domain.DeviceRoute{
			AppID: "gourmet", UserID: unrelatedUID, DeviceID: "android", GatewayID: "gw-1", ConnID: uint64(800000 + i),
		})
		if i%2 == 0 {
			_ = routes.UnbindDevice(ctx, "gourmet", unrelatedUID, "android", "gw-1", uint64(800000+i), 0)
		}
	}

	// 第 2 波推送：必须 100% 命中热缓存，全量重建与局部修补均为 0 增长，GroupMeta 全表重扫也为 0 增长！
	disp.OnCommittedBatch(ctx, convID, []domain.Message{{
		ServerMsgID: 2, AppID: "gourmet", ConvID: convID, ConvType: domain.ConvTypeGroup, Seq: 2, Payload: []byte("wave-2"),
	}})
	time.Sleep(25 * time.Millisecond)

	full2, partial2 := disp.RouteCacheStats()
	loads2 := spyConvs.fullMetaLoads.Load()
	if full2 != 1 || partial2 != 0 || loads2 != 1 {
		t.Fatalf("unrelated user churn must NOT invalidate group cache! got full=%d partial=%d metaLoads=%d", full2, partial2, loads2)
	}

	// 群内 1 名真实成员（10005）切换连接重连 -> 仅触发 1 次局部增量修补，不触发全量万人重扫
	_, _ = routes.BindDevice(ctx, domain.DeviceRoute{
		AppID: "gourmet", UserID: 10005, DeviceID: "ios", GatewayID: "gw-1", ConnID: 999999,
	})
	disp.OnCommittedBatch(ctx, convID, []domain.Message{{
		ServerMsgID: 3, AppID: "gourmet", ConvID: convID, ConvType: domain.ConvTypeGroup, Seq: 3, Payload: []byte("wave-3"),
	}})
	time.Sleep(25 * time.Millisecond)

	full3, partial3 := disp.RouteCacheStats()
	if full3 != 1 || partial3 != 1 {
		t.Fatalf("expected incremental patch (full=1, partial=1), got full=%d partial=%d", full3, partial3)
	}
}

// TestLargeDownlinkBatchSplitsWithin60KiBFrameBudget 验证合批下行超过 60KiB 时自动拆分为多帧而不丢包。
func TestLargeDownlinkBatchSplitsWithin60KiBFrameBudget(t *testing.T) {
	ctx := context.Background()
	convs := memory.NewConvStore()
	routes := memory.NewRouteStore()
	gw := newMockGateway("gw-1")
	disp := conv.NewDispatcher(conv.Config{}, convs, routes, mockGWLookup{gw: gw})
	defer disp.Stop()

	_, _ = routes.BindDevice(ctx, domain.DeviceRoute{
		AppID: "gourmet", UserID: 2, DeviceID: "ios", GatewayID: "gw-1", ConnID: 100,
	})
	convID := domain.PrivateConvID(1, 2)
	_, _ = convs.EnsurePrivateConv(ctx, "gourmet", 1, 2)

	// 10 条各 15KB 的消息合批（总计 > 200KB Base64 JSON），单帧必超 64KiB，必须自动切分为多帧送达
	chunkPayload := bytes.Repeat([]byte("X"), 15000)
	var batch []domain.Message
	for i := 1; i <= 10; i++ {
		batch = append(batch, domain.Message{
			ServerMsgID: int64(i), AppID: "gourmet", ConvID: convID,
			ConvType: domain.ConvTypePrivate, Seq: int64(i), SenderID: 1, Payload: chunkPayload,
		})
	}
	disp.OnCommittedBatch(ctx, convID, batch)
	disp.Stop()

	gw.mu.Lock()
	frameCount := len(gw.frames)
	gw.mu.Unlock()
	if frameCount < 4 {
		t.Fatalf("expected oversized batch to be split into >= 4 <60KiB LTV frames, got %d frames", frameCount)
	}
}

// blockingGateway 在 PushDirect 处阻塞，模拟卡死的下游网关。
type blockingGateway struct {
	*mockGateway
	unblock chan struct{}
}

func (b *blockingGateway) PushDirect(ctx context.Context, connIDs []uint64, frame protocol.ImmutableFrame) (int, int) {
	<-b.unblock
	return b.mockGateway.PushDirect(ctx, connIDs, frame)
}

// TestAsyncDispatcherNeverBlocksTransferOnSlowGateway 验证推送与提交解耦：
// 即便下游 Gateway 完全卡死且异步推送分片队列被打满，OnCommittedBatch 仍立即无阻塞返回，绝不拖慢 Transfer 提交！
func TestAsyncDispatcherNeverBlocksTransferOnSlowGateway(t *testing.T) {
	ctx := context.Background()
	convs := memory.NewConvStore()
	routes := memory.NewRouteStore()
	unblock := make(chan struct{})
	slowGW := &blockingGateway{mockGateway: newMockGateway("gw-slow"), unblock: unblock}

	disp := conv.NewDispatcher(conv.Config{
		ActorShards:     1,
		CommitQueueSize: 2,
	}, convs, routes, struct {
		conv.GatewayLookup
	}{})
	// 重新用带 blockingGateway 的 lookup 创建
	disp.Stop()

	disp = conv.NewDispatcher(conv.Config{
		ActorShards:     1,
		CommitQueueSize: 2,
	}, convs, routes, blockingLookup{gw: slowGW})

	_, _ = routes.BindDevice(ctx, domain.DeviceRoute{
		AppID: "gourmet", UserID: 2, DeviceID: "ios", GatewayID: "gw-slow", ConnID: 1,
	})
	convID := domain.PrivateConvID(1, 2)
	_, _ = convs.EnsurePrivateConv(ctx, "gourmet", 1, 2)

	start := time.Now()
	for i := 1; i <= 10; i++ {
		disp.OnCommittedBatch(ctx, convID, []domain.Message{{
			ServerMsgID: int64(i), AppID: "gourmet", ConvID: convID,
			ConvType: domain.ConvTypePrivate, Seq: int64(i), SenderID: 1, Payload: []byte("burst"),
		}})
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("OnCommittedBatch blocked caller for %v!", elapsed)
	}
	if disp.DroppedPushBatches() == 0 {
		t.Fatal("expected bounded async queue to drop excess push batches instead of blocking caller")
	}
	close(unblock)
	disp.Stop()
}

type blockingLookup struct {
	gw domain.GatewayPusher
}

func (l blockingLookup) GetGateway(id string) (domain.GatewayPusher, bool) {
	if id == l.gw.GatewayID() {
		return l.gw, true
	}
	return nil, false
}
func (l blockingLookup) AllGateways() []domain.GatewayPusher { return []domain.GatewayPusher{l.gw} }

// projectionLoadFailure 使 GetGroupMeta 恒超时，用于验证投影错误向上传递。
type projectionLoadFailure struct {
	*memory.ConvStore
}

func (s projectionLoadFailure) GetGroupMeta(context.Context, string, string) (domain.GroupMeta, bool, error) {
	return domain.GroupMeta{}, false, context.DeadlineExceeded
}

// TestProjectionReportsGroupMetadataFailure 验证投影时群元数据加载失败被向上返回，不被静默吞掉。
func TestProjectionReportsGroupMetadataFailure(t *testing.T) {
	ctx := context.Background()
	convs := memory.NewConvStore()
	grp, err := convs.CreateOrUpdateGroup(ctx, "gourmet", "projection", []uint64{1, 2}, 0)
	if err != nil {
		t.Fatal(err)
	}
	dispatcher := conv.NewDispatcher(conv.Config{}, projectionLoadFailure{convs}, nil, nil)
	defer dispatcher.Stop()
	err = dispatcher.ProjectRange(ctx, "gourmet", grp.ConvID, []domain.Message{
		{Seq: 1, AppID: "gourmet", ConvID: grp.ConvID, ConvType: domain.ConvTypeGroup},
	}, 0, 1)
	if err != context.DeadlineExceeded {
		t.Fatalf("expected a failed projection to propagate the load error, got %v", err)
	}
}

// slowSummaryConvStore 通过延时与并发计数模拟慢速摘要写入，验证分片锁的并发度。
type slowSummaryConvStore struct {
	*memory.ConvStore
	delay     time.Duration
	inFlight  atomic.Int64
	maxFlight atomic.Int64
}

func (s *slowSummaryConvStore) ApplyConvSummary(ctx context.Context, mut domain.ConvSummaryMutation) (bool, error) {
	cur := s.inFlight.Add(1)
	for {
		prev := s.maxFlight.Load()
		if cur <= prev || s.maxFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	time.Sleep(s.delay)
	defer s.inFlight.Add(-1)
	return s.ConvStore.ApplyConvSummary(ctx, mut)
}

// TestDispatcherShardedProjectionLockConcurrency 验证不同会话的投影可在分片锁下并发执行。
func TestDispatcherShardedProjectionLockConcurrency(t *testing.T) {
	base := memory.NewConvStore()
	store := &slowSummaryConvStore{
		ConvStore: base,
		delay:     25 * time.Millisecond,
	}
	disp := conv.NewDispatcher(conv.Config{}, store, nil, nil)
	defer disp.Stop()

	ctx := context.Background()
	var wg sync.WaitGroup
	// 8 个不同私聊会话同时投影，验证分片锁允许并发执行（最大并发度 > 1）
	for i := 0; i < 8; i++ {
		u1 := uint64(100 + i*2)
		u2 := uint64(101 + i*2)
		cid := domain.PrivateConvID(u1, u2)
		msg := domain.Message{
			AppID:       "gourmet",
			ConvID:      cid,
			Seq:         1,
			SenderID:    u1,
			Payload:     []byte("hello"),
			CreatedAtMs: time.Now().UnixMilli(),
		}
		wg.Add(1)
		go func(convID string, m domain.Message) {
			defer wg.Done()
			if err := disp.ProjectRange(ctx, "gourmet", convID, []domain.Message{m}, 0, 1); err != nil {
				t.Errorf("ProjectRange(%s) failed: %v", convID, err)
			}
		}(cid, msg)
	}
	wg.Wait()

	if got := store.maxFlight.Load(); got < 2 {
		t.Fatalf("expected concurrent projection across distinct conversations (max in-flight >= 2), got %d", got)
	}
}
