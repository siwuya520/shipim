// SDK 端到端测试：进程内起全套服务（真实 TCP + HTTP Navigator，内存存储），覆盖鉴权/私聊/幂等/多端/撤回、
// 网关故障转移租约、Seq 故障转移不回退、大群 Roomwire 踢人，以及多租户策略路由。
package sdk_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/conv"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/msgcore"
	"github.com/shipim/shipim/internal/navigator"
	"github.com/shipim/shipim/internal/sdk"
	"github.com/shipim/shipim/internal/state"
	"github.com/shipim/shipim/internal/transfer"
)

// testCluster wires all 5 ShipIM services in-process over real TCP sockets & HTTP Navigator.
type testCluster struct {
	nav        *navigator.Scheduler
	navHTTP    *httptest.Server
	gw1, gw2   *gateway.Gateway
	stateSvc   *state.Service
	msgSvc     *msgcore.Service
	pipe       *transfer.Pipeline
	dispatcher *conv.Dispatcher

	routes   *memory.RouteStore
	idemp    *memory.IdempotencyStore
	timeline *memory.BucketTimelineStore
	seqAlloc *memory.SeqAllocator
	bus      *memory.PartitionedEventBus
	convs    *memory.ConvStore
}

func startTestCluster(t *testing.T) *testCluster {
	t.Helper()
	ctx := context.Background()

	routes := memory.NewRouteStore()
	idemp := memory.NewIdempotencyStore()
	timeline := memory.NewBucketTimelineStore()
	seqAlloc := memory.NewSeqAllocator(timeline, 1000)
	bus := memory.NewPartitionedEventBus(8, 50, 5*time.Millisecond)
	convs := memory.NewConvStore()
	auth := &memory.TokenAuth{}

	msgSvc := msgcore.New(1, idemp, bus, timeline, convs)
	msgSvc.SetSessionValidator(routes)
	stateSvc := state.New(state.Config{
		HeartbeatTimeout:  10 * time.Second,
		ReconnectLease:    3 * time.Second,
		SessionLeaseTTL:   15 * time.Second,
		WheelTickInterval: 20 * time.Millisecond,
		WheelSlots:        128,
	}, auth, routes, msgSvc)

	dispatcher := conv.NewDispatcher(conv.Config{
		LargeGroupThreshold: 200,
		ActorShards:         8,
		ChangeMergerBatch:   25,
		ChangeMergerWait:    10 * time.Millisecond,
		RouteCacheTTL:       5 * time.Second,
	}, convs, routes, stateSvc)
	msgSvc.SetDownlinkHook(dispatcher)

	pipe := transfer.New(bus, seqAlloc, timeline, idemp, dispatcher)
	if err := pipe.Start(ctx); err != nil {
		t.Fatalf("start transfer pipeline: %v", err)
	}

	gw1 := gateway.New(gateway.Config{
		SvcID: "gw-1", AppID: "gourmet", ListenAddr: "127.0.0.1:0", Zone: "zone-a", MaxConn: 10000, NodeID: 1, Biz: msgSvc,
	}, stateSvc)
	gw2 := gateway.New(gateway.Config{
		SvcID: "gw-2", AppID: "gourmet", ListenAddr: "127.0.0.1:0", Zone: "zone-b", MaxConn: 10000, NodeID: 2, Biz: msgSvc,
	}, stateSvc)
	if err := gw1.Start(); err != nil {
		t.Fatalf("start gw1: %v", err)
	}
	if err := gw2.Start(); err != nil {
		t.Fatalf("start gw2: %v", err)
	}
	stateSvc.RegisterGateway(gw1)
	stateSvc.RegisterGateway(gw2)

	nav := navigator.NewScheduler()
	nav.ReportNode(gw1.SnapshotNode())
	nav.ReportNode(gw2.SnapshotNode())
	navHTTP := httptest.NewServer(nav.HTTPHandler())

	tc := &testCluster{
		nav: nav, navHTTP: navHTTP, gw1: gw1, gw2: gw2,
		stateSvc: stateSvc, msgSvc: msgSvc, pipe: pipe, dispatcher: dispatcher,
		routes: routes, idemp: idemp, timeline: timeline, seqAlloc: seqAlloc, bus: bus, convs: convs,
	}
	t.Cleanup(func() {
		navHTTP.Close()
		gw1.Stop()
		gw2.Stop()
		bus.Stop()
		dispatcher.Stop()
		stateSvc.Stop()
	})
	return tc
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

// TestE2E_Auth_PrivateChat_Idempotency_MultiDevice_Recall 验证空 token 拒绝、私聊幂等与多端 Sendbox、已读与撤回全链路。
func TestE2E_Auth_PrivateChat_Idempotency_MultiDevice_Recall(t *testing.T) {
	tc := startTestCluster(t)
	ctx := context.Background()

	// 1. Verify empty token & wrong token are strictly rejected (GourmetShip auth fix)
	badCli := sdk.NewClient("gourmet", 101, "dev-bad", "")
	cands, err := badCli.FetchCandidates(ctx, tc.navHTTP.URL)
	if err != nil {
		t.Fatalf("fetch candidates: %v", err)
	}
	if ack, err := badCli.ConnectWithFailover(ctx, cands, false); err == nil || ack.Code != 401 {
		t.Fatalf("expected 401 for empty token, got ack=%+v err=%v", ack, err)
	}

	// 2. Connect User 101 on TWO devices (phone + desktop) and User 102 on phone
	u101Phone := sdk.NewClient("gourmet", 101, "ios", "tok:101")
	u101PC := sdk.NewClient("gourmet", 101, "mac", "tok:101")
	u102Phone := sdk.NewClient("gourmet", 102, "android", "tok:102")
	defer u101Phone.Close()
	defer u101PC.Close()
	defer u102Phone.Close()

	for _, cli := range []*sdk.Client{u101Phone, u101PC, u102Phone} {
		cs, err := cli.FetchCandidates(ctx, tc.navHTTP.URL)
		if err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if _, err := cli.ConnectWithFailover(ctx, cs, false); err != nil {
			t.Fatalf("connect: %v", err)
		}
		if err := cli.Ping(ctx); err != nil {
			t.Fatalf("ping: %v", err)
		}
	}

	// 3. Send same client_msg_id 3 times -> verify strict idempotency & Sendbox multi-device sync
	convID := domain.PrivateConvID(101, 102)
	req := domain.UplinkMsg{
		ClientMsgID: "cmsg-unique-1",
		ConvID:      convID,
		ConvType:    domain.ConvTypePrivate,
		ContentType: 1,
		Payload:     []byte("hello from gourmetship!"),
	}
	ack1, err := u101Phone.Send(ctx, req)
	if err != nil || ack1.Code != 0 {
		t.Fatalf("send 1 failed: %+v %v", ack1, err)
	}

	// Wait until pipeline commits & delivers to u102 and u101's PC (Sendbox sync)
	waitUntil(t, 2*time.Second, func() bool {
		return len(u102Phone.ReceivedMessages()) == 1 && len(u101PC.ReceivedMessages()) == 1
	}, "u102 and u101PC receive private message")

	// Retry exact same client_msg_id -> must be deduplicated with committed Seq=1
	ackDup, err := u101Phone.Send(ctx, req)
	if err != nil || !ackDup.Deduplicated || ackDup.Seq != 1 {
		t.Fatalf("expected deduplicated ack with seq=1, got %+v err=%v", ackDup, err)
	}
	scopedConv := domain.ScopedConvID("gourmet", convID)
	head, _ := tc.timeline.GetConvHead(ctx, scopedConv)
	if head != 1 {
		t.Fatalf("expected only 1 message committed, head=%d", head)
	}

	// 4. User 102 reports read -> unread becomes 0
	readAck, err := u102Phone.ReportRead(ctx, convID, 1)
	if err != nil || readAck.Unread != 0 {
		t.Fatalf("expected unread=0, got %+v err=%v", readAck, err)
	}

	// 5. User 101 recalls message 1 -> timeline marked recalled & control message delivered
	recAck, err := u101Phone.Recall(ctx, convID, 1, ack1.ServerMsgID)
	if err != nil || recAck.Code != 0 {
		t.Fatalf("recall failed: %+v err=%v", recAck, err)
	}
	waitUntil(t, 2*time.Second, func() bool {
		return len(u102Phone.ReceivedMessages()) >= 2
	}, "u102 receives recall control msg")

	stored, _ := tc.timeline.ReadRange(ctx, scopedConv, 0, 1, 1)
	if len(stored) != 1 || stored[0].Status != domain.MsgStatusRecalled {
		t.Fatalf("expected recalled status in timeline, got %+v", stored)
	}
}

// TestE2E_GatewayFailover_And_ReconnectGraceLease 验证 gw-1 宕机后客户端在宽限租约内切到 gw-2 并复用租约重连。
func TestE2E_GatewayFailover_And_ReconnectGraceLease(t *testing.T) {
	tc := startTestCluster(t)
	ctx := context.Background()

	// Force client onto gw-1 first, with gw-2 as cross-instance failover candidate
	cands := []navigator.Candidate{
		{SvcID: "gw-1", Addr: tc.gw1.Addr(), Protocol: "tcp", Zone: "zone-a"},
		{SvcID: "gw-2", Addr: tc.gw2.Addr(), Protocol: "tcp", Zone: "zone-b"},
	}
	cli := sdk.NewClient("gourmet", 201, "ios", "tok:201")
	defer cli.Close()

	ack1, err := cli.ConnectWithFailover(ctx, cands, false)
	if err != nil || cli.ActiveGateway() != "gw-1" {
		t.Fatalf("expected initial connection on gw-1, got gw=%s err=%v", cli.ActiveGateway(), err)
	}
	prevConnID := ack1.ConnID

	// Fault injection: abruptly kill gw-1!
	tc.gw1.Stop()
	tc.nav.RemoveNode("gw-1", "tcp")
	time.Sleep(50 * time.Millisecond)

	// Reconnect using ordered candidates [gw-1 (dead), gw-2 (alive)] inside the 3s grace lease
	ack2, err := cli.ConnectWithFailover(ctx, cands, true)
	if err != nil {
		t.Fatalf("failover reconnect failed: %v", err)
	}
	if cli.ActiveGateway() != "gw-2" {
		t.Fatalf("expected failover onto gw-2, got %s", cli.ActiveGateway())
	}
	if ack2.Message != "reused_lease" {
		t.Fatalf("expected State to reuse reconnect grace lease (prevConnID=%d), got %q", prevConnID, ack2.Message)
	}
}

// TestE2E_SeqFailoverNoRollback_BucketStorage_And_FrozenWatermarkSync 验证 100 条分桶、Redis 故障转移后 Seq 只增不回退与分页补拉完整。
func TestE2E_SeqFailoverNoRollback_BucketStorage_And_FrozenWatermarkSync(t *testing.T) {
	tc := startTestCluster(t)
	ctx := context.Background()

	sender := sdk.NewClient("gourmet", 301, "ios", "tok:301")
	defer sender.Close()
	cands, _ := sender.FetchCandidates(ctx, tc.navHTTP.URL)
	if _, err := sender.ConnectWithFailover(ctx, cands, false); err != nil {
		t.Fatalf("connect sender: %v", err)
	}

	convID := domain.PrivateConvID(301, 302)
	// Send 150 messages while user 302 is offline
	for i := 1; i <= 150; i++ {
		ack, err := sender.Send(ctx, domain.UplinkMsg{
			ClientMsgID: fmt.Sprintf("m-%d", i),
			ConvID:      convID,
			ConvType:    domain.ConvTypePrivate,
			ContentType: 1,
			Payload:     []byte(fmt.Sprintf("msg #%d", i)),
		})
		if err != nil || ack.Code != 0 {
			t.Fatalf("send %d failed: %+v %v", i, ack, err)
		}
	}
	scopedConv := domain.ScopedConvID("gourmet", convID)
	waitUntil(t, 3*time.Second, func() bool {
		h, _ := tc.timeline.GetConvHead(ctx, scopedConv)
		return h == 150
	}, "first 150 msgs committed")

	// Verify 100-message Bucket Pattern: 150 messages stored in ONLY 2 bucket documents!
	if bc := tc.timeline.BucketCount(); bc != 2 {
		t.Fatalf("expected 2 bucket docs for 150 msgs (100/bucket), got %d", bc)
	}

	// Fault injection: simulate Redis master crash/flush!
	tc.seqAlloc.SimulateRedisFailover("redis-run-2")

	// Send 50 more messages -> Seq must jump forward above 1000+ and NEVER roll back
	for i := 151; i <= 200; i++ {
		ack, err := sender.Send(ctx, domain.UplinkMsg{
			ClientMsgID: fmt.Sprintf("m-%d", i),
			ConvID:      convID,
			ConvType:    domain.ConvTypePrivate,
			ContentType: 1,
			Payload:     []byte(fmt.Sprintf("msg #%d", i)),
		})
		if err != nil || ack.Code != 0 {
			t.Fatalf("send %d failed: %+v %v", i, ack, err)
		}
	}
	waitUntil(t, 3*time.Second, func() bool {
		h, _ := tc.timeline.GetConvHead(ctx, scopedConv)
		if h < 1150 {
			return false
		}
		all, _ := tc.timeline.ReadRange(ctx, scopedConv, 0, h, 250)
		return len(all) == 200
	}, "all 200 msgs committed with forward Seq jump")

	// User 302 comes online and runs fixed high-watermark paginated SyncAll (page=40)
	receiver := sdk.NewClient("gourmet", 302, "android", "tok:302")
	defer receiver.Close()
	if _, err := receiver.ConnectWithFailover(ctx, cands, false); err != nil {
		t.Fatalf("connect receiver: %v", err)
	}

	synced, _, err := receiver.SyncAll(ctx, convID, 40)
	if err != nil {
		t.Fatalf("SyncAll failed: %v", err)
	}
	if len(synced) != 200 {
		t.Fatalf("expected exactly 200 synced messages across Seq failover gap, got %d", len(synced))
	}
	// Verify strictly increasing order across all 200 messages
	for i := 1; i < len(synced); i++ {
		if synced[i].Seq <= synced[i-1].Seq {
			t.Fatalf("non-monotonic seq at %d: %d <= %d", i, synced[i].Seq, synced[i-1].Seq)
		}
	}
}

// TestE2E_LargeGroup_RoomwireBlocks_And_KickRevocation 验证 3000 人大群 Roomwire 安装+热命中、踢人后零推送且补拉被截断。
func TestE2E_LargeGroup_RoomwireBlocks_And_KickRevocation(t *testing.T) {
	tc := startTestCluster(t)
	ctx := context.Background()

	// Build a 3,000-member alliance group (> 200 read-diffusion threshold)
	groupID := "alliance-999"
	convID := domain.GroupConvID(groupID)
	members := make([]uint64, 3000)
	for i := 0; i < 3000; i++ {
		members[i] = uint64(10000 + i)
	}
	if _, err := tc.convs.CreateOrUpdateGroup(ctx, "gourmet", groupID, members, 0); err != nil {
		t.Fatalf("create group: %v", err)
	}

	// Register 2,990 simulated online routes across gw-1 & gw-2 so Roomwire creates multiple 2048-target blocks
	for i := 10; i < 3000; i++ {
		gwID := "gw-1"
		if i%2 == 1 {
			gwID = "gw-2"
		}
		_, _ = tc.routes.BindDevice(ctx, domain.DeviceRoute{
			AppID: "gourmet", UserID: uint64(10000 + i), DeviceID: "sim", GatewayID: gwID, ConnID: uint64(900000 + i),
		})
	}

	// Connect 3 real TCP clients: sender (10000), staying member (10001), kicked member (10002)
	cands := []navigator.Candidate{{SvcID: "gw-1", Addr: tc.gw1.Addr(), Protocol: "tcp"}}
	sender := sdk.NewClient("gourmet", 10000, "ios", "tok:10000")
	stayer := sdk.NewClient("gourmet", 10001, "ios", "tok:10001")
	kicked := sdk.NewClient("gourmet", 10002, "ios", "tok:10002")
	defer sender.Close()
	defer stayer.Close()
	defer kicked.Close()
	for _, cli := range []*sdk.Client{sender, stayer, kicked} {
		if _, err := cli.ConnectWithFailover(ctx, cands, false); err != nil {
			t.Fatalf("connect group client: %v", err)
		}
	}

	// Send 10 waves of messages so Roomwire installs blocks on wave 1 and hits hot cache on waves 2..10
	for i := 1; i <= 10; i++ {
		ack, err := sender.Send(ctx, domain.UplinkMsg{
			ClientMsgID: fmt.Sprintf("grp-%d", i),
			ConvID:      convID,
			ConvType:    domain.ConvTypeGroup,
			ContentType: 1,
			Payload:     []byte(fmt.Sprintf("alliance rally #%d", i)),
		})
		if err != nil || ack.Code != 0 {
			t.Fatalf("group send %d failed: %+v %v", i, ack, err)
		}
		// Space slightly beyond Change Merger 10ms window to exercise distinct Roomwire hot pushes
		time.Sleep(20 * time.Millisecond)
	}

	waitUntil(t, 3*time.Second, func() bool {
		return len(stayer.ReceivedMessages()) == 10 && len(kicked.ReceivedMessages()) == 10
	}, "stayer and kicked member receive first 10 large-group messages")

	_, hotPushes, installs, savedBytes, _, _ := tc.dispatcher.MetricsSnapshot()
	if installs == 0 || hotPushes == 0 || savedBytes == 0 {
		t.Fatalf("expected Roomwire install + hot cache savings, got installs=%d hotPushes=%d savedBytes=%d",
			installs, hotPushes, savedBytes)
	}
	t.Logf("Roomwire 3000-member group stats: installs=%d hotPushes=%d savedMetadataBytes=%d bytes",
		installs, hotPushes, savedBytes)

	// Kick user 10002 at current seq=10 -> MemberVersion increments & user_max_seq capped at 10
	leaveSeq, _ := tc.timeline.GetConvHead(ctx, domain.ScopedConvID("gourmet", convID))
	if _, err := tc.convs.RemoveGroupMember(ctx, "gourmet", groupID, 10002, leaveSeq); err != nil {
		t.Fatalf("remove member: %v", err)
	}

	// Send 5 post-kick messages
	for i := 11; i <= 15; i++ {
		if _, err := sender.Send(ctx, domain.UplinkMsg{
			ClientMsgID: fmt.Sprintf("grp-%d", i),
			ConvID:      convID,
			ConvType:    domain.ConvTypeGroup,
			ContentType: 1,
			Payload:     []byte(fmt.Sprintf("secret post-kick #%d", i)),
		}); err != nil {
			t.Fatalf("post-kick send %d: %v", i, err)
		}
	}
	waitUntil(t, 3*time.Second, func() bool {
		return len(stayer.ReceivedMessages()) == 15
	}, "stayer receives post-kick messages")

	// Verify kicked user received ZERO post-kick pushes AND cannot Sync past leaveSeq
	if got := len(kicked.ReceivedMessages()); got != 10 {
		t.Fatalf("kicked member must not receive post-kick pushes, got %d messages", got)
	}
	extra, limited, err := kicked.SyncAll(ctx, convID, 50)
	if err != nil {
		t.Fatalf("kicked sync: %v", err)
	}
	if len(extra) != 0 || !limited {
		t.Fatalf("kicked member must be capped at leaveSeq with limited=true, got extra=%d limited=%v", len(extra), limited)
	}

	// Bonus: verify GourmetShip-style internal BizGroupPush to stayer
	targeted := tc.dispatcher.BizGroupPush(ctx, "gourmet", []uint64{10001}, 99, []byte(`{"event":"alliance_boss_spawn"}`))
	if targeted != 1 {
		t.Fatalf("expected BizGroupPush targeted=1, got %d", targeted)
	}
	waitUntil(t, 2*time.Second, func() bool {
		return len(stayer.ReceivedMessages()) == 16
	}, "stayer receives BizGroupPush notification")
}

// TestE2E_MultiAppID_PolicyRouting 验证企业 IM 哈希分桶单人重连只重装 1 桶，以及直播间零名单跨网关广播。
func TestE2E_MultiAppID_PolicyRouting(t *testing.T) {
	tc := startTestCluster(t)
	ctx := context.Background()

	// 配置 2 大正交租户模式：
	// 1. corp_im (与默认 gourmet 共用 FanoutModeRouteBlock) -> 哈希分桶内容寻址路由块（防单人重连雪崩）
	tc.dispatcher.SetAppPolicy(domain.AppPolicy{
		AppID: "corp_im", FanoutMode: domain.FanoutModeRouteBlock, LargeGroupThreshold: 200,
	})
	// 2. live_room -> 网关本地 JoinLocalRoom 订阅表 + 中台零名单纯 room_id 广播
	tc.dispatcher.SetAppPolicy(domain.AppPolicy{
		AppID: "live_room", FanoutMode: domain.FanoutModeLocalRoom, LargeGroupThreshold: 1,
	})

	// === 验证 A：企业 IM 哈希分桶模式，单人重连后其余桶继续热命中 ===
	corpGroup := "corp-all-hands"
	corpConv := domain.GroupConvID(corpGroup)
	uids := make([]uint64, 3000)
	for i := 0; i < 3000; i++ {
		uid := uint64(40000 + i)
		uids[i] = uid
		_, _ = tc.routes.BindDevice(ctx, domain.DeviceRoute{
			AppID: "corp_im", UserID: uid, DeviceID: "phone", GatewayID: "gw-1", ConnID: uint64(700000 + i),
		})
	}
	_, _ = tc.convs.CreateOrUpdateGroup(ctx, "corp_im", corpGroup, uids, 0)

	candsGW1 := []navigator.Candidate{{SvcID: "gw-1", Addr: tc.gw1.Addr(), Protocol: "tcp"}}
	corpSender := sdk.NewClient("corp_im", 40000, "mac", "tok:40000")
	defer corpSender.Close()
	if _, err := corpSender.ConnectWithFailover(ctx, candsGW1, false); err != nil {
		t.Fatalf("connect corp sender: %v", err)
	}

	// 第 1 条安装全部 3 个哈希桶
	if _, err := corpSender.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "corp-1", ConvID: corpConv, ConvType: domain.ConvTypeGroup, ContentType: 1, Payload: []byte("all hands #1"),
	}); err != nil {
		t.Fatalf("corp send 1: %v", err)
	}
	waitUntil(t, 2*time.Second, func() bool {
		_, _, installs, _, _, _ := tc.dispatcher.MetricsSnapshot()
		return installs >= 3
	}, "initial hash bucket install")
	_, _, installsBefore, _, _, _ := tc.dispatcher.MetricsSnapshot()

	// 模拟 1 名员工切 WiFi 重连换了 ConnID
	_, _ = tc.routes.BindDevice(ctx, domain.DeviceRoute{
		AppID: "corp_im", UserID: 40005, DeviceID: "phone", GatewayID: "gw-1", ConnID: 999888,
	})
	if _, err := corpSender.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "corp-2", ConvID: corpConv, ConvType: domain.ConvTypeGroup, ContentType: 1, Payload: []byte("all hands #2"),
	}); err != nil {
		t.Fatalf("corp send 2: %v", err)
	}
	waitUntil(t, 2*time.Second, func() bool {
		_, hot, _, _, _, _ := tc.dispatcher.MetricsSnapshot()
		return hot >= 2
	}, "unchanged hash buckets stay hot-cached after single reconnect")

	_, hotAfter, installsAfter, _, _, _ := tc.dispatcher.MetricsSnapshot()
	if installsAfter-installsBefore != 1 {
		t.Fatalf("expected only 1 bucket reinstalled after single reconnect, got delta=%d (hot=%d)",
			installsAfter-installsBefore, hotAfter)
	}

	// === 验证 B：直播间无名单模式，观众直连 Gateway JoinLocalRoom，中台零名单广播 ===
	roomID := domain.ChannelConvID("live-8888")
	viewer1 := sdk.NewClient("live_room", 60001, "ios", "tok:60001")
	viewer2 := sdk.NewClient("live_room", 60002, "android", "tok:60002")
	defer viewer1.Close()
	defer viewer2.Close()

	candsGW2 := []navigator.Candidate{{SvcID: "gw-2", Addr: tc.gw2.Addr(), Protocol: "tcp"}}
	if _, err := viewer1.ConnectWithFailover(ctx, candsGW1, false); err != nil {
		t.Fatalf("connect viewer1: %v", err)
	}
	if _, err := viewer2.ConnectWithFailover(ctx, candsGW2, false); err != nil {
		t.Fatalf("connect viewer2: %v", err)
	}
	// 观众分别在 gw-1 和 gw-2 本地加入房间（完全不写中台群成员表！）
	tc.gw1.JoinLocalRoom(viewer1.ConnID(), roomID)
	tc.gw2.JoinLocalRoom(viewer2.ConnID(), roomID)

	if _, err := viewer1.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "danmaku-1", ConvID: roomID, ConvType: domain.ConvTypeChannel, ContentType: 1, Payload: []byte("666 主播牛逼!"),
	}); err != nil {
		t.Fatalf("send danmaku: %v", err)
	}
	waitUntil(t, 2*time.Second, func() bool {
		return len(viewer1.ReceivedMessages()) == 1 && len(viewer2.ReceivedMessages()) == 1
	}, "both cross-gateway live room viewers receive zero-list broadcast")

	if tc.dispatcher.LocalRoomBroadcastCount() == 0 {
		t.Fatal("expected LocalRoomBroadcastCount > 0")
	}
}

// TestE2E_GroupOnlinePushRespectsJoinBoundaryInBatch 验证新入群成员对同一批次只收到入群游标之后的可见消息。
func TestE2E_GroupOnlinePushRespectsJoinBoundaryInBatch(t *testing.T) {
	// 覆盖小群(2)与大群(201)两档入群边界。
	for _, members := range []int{2, 201} {
		t.Run(fmt.Sprintf("members-%d", members), func(t *testing.T) {
			tc := startTestCluster(t)
			ctx := context.Background()
			uids := make([]uint64, members-1)
			for i := range uids {
				uids[i] = uint64(30000 + i)
			}
			if _, err := tc.convs.CreateOrUpdateGroup(ctx, "gourmet", "join-boundary", uids, 0); err != nil {
				t.Fatal(err)
			}
			const viewer = 41000
			if _, err := tc.convs.AddGroupMember(ctx, "gourmet", "join-boundary", viewer, 2); err != nil {
				t.Fatal(err)
			}
			client := sdk.NewClient("gourmet", viewer, "phone", "tok:41000")
			defer client.Close()
			if _, err := client.ConnectWithFailover(ctx, []navigator.Candidate{{SvcID: "gw-1", Addr: tc.gw1.Addr()}}, false); err != nil {
				t.Fatal(err)
			}
			convID := domain.GroupConvID("join-boundary")
			var batch []domain.Message
			for seq := int64(1); seq <= 4; seq++ {
				batch = append(batch, domain.Message{
					AppID: "gourmet", ConvID: convID, ConvType: domain.ConvTypeGroup,
					ServerMsgID: seq, SenderID: uids[0], Seq: seq, Payload: []byte("group message"),
				})
			}
			tc.dispatcher.OnCommittedBatch(ctx, convID, batch)
			waitUntil(t, time.Second, func() bool {
				msgs := client.ReceivedMessagesOrdered(convID)
				return len(msgs) > 0 && msgs[len(msgs)-1].Seq == 4
			}, "the joined member receives the visible tail of the batch")
			msgs := client.ReceivedMessagesOrdered(convID)
			if len(msgs) != 2 || msgs[0].Seq != 3 {
				t.Fatalf("join cursor was not applied to the whole batch: %+v", msgs)
			}
		})
	}
}
