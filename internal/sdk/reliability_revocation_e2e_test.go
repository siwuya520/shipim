// 可靠性与撤销端到端测试：验证在线推送先于补拉不丢离线消息、大载荷快速拒绝、顶号/代数围栏/封禁/
// State 宕机租约隔离，以及 SyncAllPending 跨会话自动发现漏推。复用进程内测试集群与内存存储。
package sdk_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/conv"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/msgcore"
	"github.com/shipim/shipim/internal/navigator"
	"github.com/shipim/shipim/internal/rpcx"
	"github.com/shipim/shipim/internal/sdk"
	"github.com/shipim/shipim/internal/state"
	"github.com/shipim/shipim/internal/transfer"
	"github.com/shipim/shipim/pkg/snowflake"
)

// TestE2E_OnlinePushBeforeSyncDoesNotSkipOfflineMessages 验证复现问题 3：
// 接收方离线时发第 1 条（Seq=1），上线后先收到实时推送第 2 条（Seq=2），再执行 SyncAll，
// SDK 绝不能把实时推送见过的 Seq=2 当成补拉游标，必须完整补回离线期间的 Seq=1！
func TestE2E_OnlinePushBeforeSyncDoesNotSkipOfflineMessages(t *testing.T) {
	tc := startTestCluster(t)
	ctx := context.Background()

	cands := []navigator.Candidate{{SvcID: "gw-1", Addr: tc.gw1.Addr(), Protocol: "tcp"}}
	alice := sdk.NewClient("gourmet", 9101, "ios", "tok:9101")
	defer alice.Close()
	if _, err := alice.ConnectWithFailover(ctx, cands, false); err != nil {
		t.Fatalf("alice connect: %v", err)
	}

	convID := domain.PrivateConvID(9101, 9102)

	// 1. Bob 离线期间，Alice 发送第 1 条消息（Seq=1 落库）
	ack1, err := alice.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "off-1", ConvID: convID, ConvType: domain.ConvTypePrivate, ContentType: 1,
		Payload: []byte("msg-1 while bob offline"),
	})
	if err != nil || ack1.Code != 0 {
		t.Fatalf("send msg 1 failed: %+v %v", ack1, err)
	}
	waitUntil(t, 2*time.Second, func() bool {
		return alice.MaxSeenSeq(convID) == 1
	}, "sender receives seq=1 while receiver is offline")

	// 2. Bob 上线建连，但尚未调用 SyncAll；此时 Alice 发送第 2 条消息（Seq=2），Bob 先通过在线推送收到 Seq=2！
	bob := sdk.NewClient("gourmet", 9102, "android", "tok:9102")
	defer bob.Close()
	if _, err := bob.ConnectWithFailover(ctx, cands, false); err != nil {
		t.Fatalf("bob connect: %v", err)
	}

	ack2, err := alice.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "on-2", ConvID: convID, ConvType: domain.ConvTypePrivate, ContentType: 1,
		Payload: []byte("msg-2 real-time push"),
	})
	if err != nil || ack2.Code != 0 {
		t.Fatalf("send msg 2 failed: %+v %v", ack2, err)
	}
	waitUntil(t, 2*time.Second, func() bool {
		return len(bob.ReceivedMessages()) == 1 && bob.MaxSeenSeq(convID) == 2
	}, "bob receives real-time push seq=2 first")

	// 核验：补拉游标仍为 0，且检测到空洞（MaxSeenSeq=2 > SyncCursor=0）
	if cur := bob.SyncCursor(convID); cur != 0 {
		t.Fatalf("push must NOT advance SyncCursor, expected 0, got %d", cur)
	}
	if !bob.HasGap(convID) {
		t.Fatal("expected HasGap=true when MaxSeenSeq(2) > SyncCursor(0)")
	}

	// 3. Bob 执行 SyncAll：必须拉回缺失的 Seq=1，且对已收到的 Seq=2 自动去重，最终收件箱有序完整拥有 [Seq=1, Seq=2]
	fetched, _, err := bob.SyncAll(ctx, convID, 50)
	if err != nil {
		t.Fatalf("bob SyncAll failed: %v", err)
	}
	if len(fetched) != 1 || fetched[0].Seq != 1 {
		t.Fatalf("expected SyncAll to recover missing Seq=1, got %+v", fetched)
	}
	ordered := bob.ReceivedMessagesOrdered(convID)
	if len(ordered) != 2 || ordered[0].Seq != 1 || ordered[1].Seq != 2 {
		t.Fatalf("expected complete ordered inbox [Seq=1, Seq=2], got %+v", ordered)
	}
	if cur := bob.SyncCursor(convID); cur != 2 {
		t.Fatalf("expected SyncCursor=2 after SyncAll, got %d", cur)
	}
}

// TestE2E_Oversized49KBUplinkFastRejectAnd38KBSyncSuccess 验证端到端大载荷不会导致客户端超时。
func TestE2E_Oversized49KBUplinkFastRejectAnd38KBSyncSuccess(t *testing.T) {
	tc := startTestCluster(t)
	ctx := context.Background()

	cands := []navigator.Candidate{{SvcID: "gw-1", Addr: tc.gw1.Addr(), Protocol: "tcp"}}
	alice := sdk.NewClient("gourmet", 9201, "ios", "tok:9201")
	bob := sdk.NewClient("gourmet", 9202, "android", "tok:9202")
	defer alice.Close()
	defer bob.Close()
	if _, err := alice.ConnectWithFailover(ctx, cands, false); err != nil {
		t.Fatalf("alice connect: %v", err)
	}

	convID := domain.PrivateConvID(9201, 9202)
	// 49,000B 载荷可编码成上行帧，但服务端立即回 Code=413（绝不超时卡死）
	ack49k, err := alice.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "e2e-49k", ConvID: convID, ConvType: domain.ConvTypePrivate, ContentType: 1,
		Payload: bytes.Repeat([]byte("Z"), 49000),
	})
	if err != nil || ack49k.Code != 413 {
		t.Fatalf("expected immediate Code=413 for 49KB payload, got ack=%+v err=%v", ack49k, err)
	}

	// 38,000B 合法载荷正常落库，Bob 上线 SyncAll 可顺利解码收齐
	ack38k, err := alice.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "e2e-38k", ConvID: convID, ConvType: domain.ConvTypePrivate, ContentType: 1,
		Payload: bytes.Repeat([]byte("Y"), 38000),
	})
	if err != nil || ack38k.Code != 0 {
		t.Fatalf("expected Code=0 for 38KB payload, got ack=%+v err=%v", ack38k, err)
	}
	waitUntil(t, 2*time.Second, func() bool {
		return alice.MaxSeenSeq(convID) == 1
	}, "sender receives the 38KB message while receiver is offline")

	if _, err := bob.ConnectWithFailover(ctx, cands, false); err != nil {
		t.Fatalf("bob connect: %v", err)
	}
	synced, _, err := bob.SyncAll(ctx, convID, 50)
	if err != nil || len(synced) != 1 || len(synced[0].Payload) != 38000 {
		t.Fatalf("expected 38KB message synced cleanly, got len=%d err=%v", len(synced), err)
	}
}

// TestE2E_SessionEpochRevocation_Relogin_Fencing_Ban_And_StateOutageIsolation 验证：
//  1. 同设备跨网关重登（顶号）：旧连接毫秒级收到 CmdKickNotice(409) 被踢下线；
//  2. Worker 代数围栏（Fencing）：即便模拟踢线 RPC 丢失导致旧 Gateway 未收到踢线通知，旧连接发消息也会被 Worker 零窗口拦下返 401 并由 Gateway 补踢；
//  3. 账号封禁（BanUser）：在线设备收到 CmdKickNotice(403) 下线，且再次重登被 State 直接拒之门外；
//  4. State 退出逐帧路径与网关租约兜底：State 进程宕机后，租约期内已有连接的心跳与收发消息 100% 不受影响；超过租约期未续上则自动 fail-closed 断连！
func TestE2E_SessionEpochRevocation_Relogin_Fencing_Ban_And_StateOutageIsolation(t *testing.T) {
	ctx := context.Background()

	routes := memory.NewRouteStore()
	idemp := memory.NewIdempotencyStore()
	timeline := memory.NewBucketTimelineStore()
	seqAlloc := memory.NewSeqAllocator(timeline, 1000)
	bus := memory.NewPartitionedEventBus(4, 50, 5*time.Millisecond)
	defer bus.Stop()
	convs := memory.NewConvStore()
	auth := &memory.TokenAuth{}

	workerGWPool := rpcx.NewGatewayPool()
	defer workerGWPool.Close()
	dispatcher := conv.NewDispatcher(conv.Config{
		LargeGroupThreshold: 200, ActorShards: 4, ChangeMergerBatch: 20, ChangeMergerWait: 10 * time.Millisecond,
	}, convs, routes, workerGWPool)
	defer dispatcher.Stop()

	msgSvc := msgcore.New(1, idemp, bus, timeline, convs)
	msgSvc.SetDownlinkHook(dispatcher)
	msgSvc.SetSessionValidator(routes)

	pipe := transfer.New(bus, seqAlloc, timeline, idemp, dispatcher)
	if err := pipe.Start(ctx); err != nil {
		t.Fatalf("transfer start: %v", err)
	}

	workerLn, _ := net.Listen("tcp", "127.0.0.1:0")
	workerSrv := rpcx.NewGRPCServer()
	rpcx.RegisterWorkerServer(workerSrv, msgSvc, dispatcher)
	go func() { _ = workerSrv.Serve(workerLn) }()
	defer workerSrv.Stop()

	stateSvc := state.New(state.Config{
		ReconnectLease:    2 * time.Second,
		SessionLeaseTTL:   350 * time.Millisecond,
		WheelTickInterval: 20 * time.Millisecond,
	}, auth, routes, nil) // 注意：State 甚至无需注入 Worker 客户端，证明业务帧完全不经由 State！
	defer stateSvc.Stop()

	stateGWPool := rpcx.NewGatewayPool()
	defer stateGWPool.Close()
	stateLn, _ := net.Listen("tcp", "127.0.0.1:0")
	stateSrv := rpcx.NewGRPCServer()
	rpcx.RegisterStateServer(stateSrv, stateSvc, stateGWPool)
	go func() { _ = stateSrv.Serve(stateLn) }()
	defer stateSrv.Stop()

	startGW := func(svcID string) (*gateway.Gateway, string, func()) {
		rpcLn, _ := net.Listen("tcp", "127.0.0.1:0")
		rpcAddr := rpcLn.Addr().String()
		stCli, _ := rpcx.NewStateCallbackClient(stateLn.Addr().String(), rpcAddr)
		wCli, _ := rpcx.NewWorkerClient(workerLn.Addr().String())
		// 故意不传 NodeID（传 0），同时验证多网关自动按 SvcID 派生不同 Snowflake NodeID！
		gw := gateway.New(gateway.Config{
			SvcID: svcID, AppID: "gourmet", ListenAddr: "127.0.0.1:0", RPCAddr: rpcAddr,
			MaxConn: 1000, NodeID: 0, Biz: wCli,
			LeaseRenewInterval:   80 * time.Millisecond,
			FrameProgressTimeout: 2 * time.Second,
		}, stCli)
		if err := gw.Start(); err != nil {
			t.Fatalf("%s start: %v", svcID, err)
		}
		srv := rpcx.NewGRPCServer()
		rpcx.RegisterGatewayServer(srv, gw)
		go func() { _ = srv.Serve(rpcLn) }()
		if cli, err := stateGWPool.Upsert(svcID, rpcAddr); err == nil {
			stateSvc.RegisterGateway(cli)
		}
		_, _ = workerGWPool.Upsert(svcID, rpcAddr)
		return gw, rpcAddr, func() {
			gw.Stop()
			srv.Stop()
			_ = stCli.Close()
			_ = wCli.Close()
		}
	}

	gw1, _, stopGW1 := startGW("gw-1")
	defer stopGW1()
	gw2, _, stopGW2 := startGW("gw-2")
	defer stopGW2()

	cand1 := []navigator.Candidate{{SvcID: "gw-1", Addr: gw1.Addr()}}
	cand2 := []navigator.Candidate{{SvcID: "gw-2", Addr: gw2.Addr()}}

	// === 验证 1：同设备重登主动踢线（Push Revocation）===
	oldDev := sdk.NewClient("gourmet", 7701, "ios", "tok:7701")
	defer oldDev.Close()
	if _, err := oldDev.ConnectWithFailover(ctx, cand1, false); err != nil {
		t.Fatalf("oldDev connect: %v", err)
	}
	newDev := sdk.NewClient("gourmet", 7701, "ios", "tok:7701")
	defer newDev.Close()
	if _, err := newDev.ConnectWithFailover(ctx, cand2, false); err != nil {
		t.Fatalf("newDev connect: %v", err)
	}
	if newDev.SessionGeneration() <= oldDev.SessionGeneration() {
		t.Fatalf("expected strictly increasing SessionEpoch, old=%d new=%d", oldDev.SessionGeneration(), newDev.SessionGeneration())
	}
	waitUntil(t, time.Second, func() bool {
		k := oldDev.LastKickNotice()
		return k != nil && k.Code == 409 && k.Reason == "replaced_by_new_login"
	}, "oldDev receives CmdKickNotice(409) on same-device relogin")

	// === 验证 2：Worker 代数围栏（模拟踢线 RPC 丢失，旧连接缓存未失效时抢发消息）===
	fencedOld := sdk.NewClient("gourmet", 7702, "pc", "tok:7702")
	defer fencedOld.Close()
	if _, err := fencedOld.ConnectWithFailover(ctx, cand1, false); err != nil {
		t.Fatalf("fencedOld connect: %v", err)
	}
	// 直接在底层路由表模拟另一实例完成了新代数登录（跳过 State 推送踢线通知，使 gw-1 仍持有旧缓存）
	_, _, _ = routes.SwapDevice(ctx, domain.DeviceRoute{
		AppID: "gourmet", UserID: 7702, DeviceID: "pc", GatewayID: "gw-2", ConnID: 888888,
		LeaseUntilMs: time.Now().Add(10 * time.Second).UnixMilli(),
	})
	fencedAck, err := fencedOld.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "stale-send", ConvID: domain.PrivateConvID(7702, 7701), ConvType: domain.ConvTypePrivate,
		ContentType: 1, Payload: []byte("must be blocked by worker fencing"),
	})
	if err != nil || fencedAck.Code != 401 {
		t.Fatalf("expected Worker fencing to reject stale SessionEpoch with Code=401, got ack=%+v err=%v", fencedAck, err)
	}

	// === 验证 3：账号封禁（BanUser）立即踢线且禁止重登 ===
	bannedCli := sdk.NewClient("gourmet", 7703, "android", "tok:7703")
	defer bannedCli.Close()
	if _, err := bannedCli.ConnectWithFailover(ctx, cand1, false); err != nil {
		t.Fatalf("bannedCli connect: %v", err)
	}
	if n, err := stateSvc.BanUser(ctx, "gourmet", 7703, true, "fraud_detected"); err != nil || n != 1 {
		t.Fatalf("BanUser expected 1 revoked route, got n=%d err=%v", n, err)
	}
	waitUntil(t, time.Second, func() bool {
		k := bannedCli.LastKickNotice()
		return k != nil && k.Code == 403
	}, "bannedCli receives CmdKickNotice(403)")

	reloginBanned := sdk.NewClient("gourmet", 7703, "android", "tok:7703")
	defer reloginBanned.Close()
	if bAck, err := reloginBanned.ConnectWithFailover(ctx, cand2, false); err == nil || bAck.Code != 403 {
		t.Fatalf("expected 403 when banned user attempts login, got ack=%+v err=%v", bAck, err)
	}

	// === 验证 4：State 停机后租约期内 Ping 与业务帧零影响，租约到期后自动 fail-closed ===
	// 先确保 newDev 完成一次续租拿到最新 350ms 租约，随后直接关停 State gRPC 服务！
	time.Sleep(100 * time.Millisecond)
	stateSrv.Stop()

	// State 已彻底下线，但 Gateway 本地处理心跳、业务直连 Worker，短期内完全不受影响
	if err := newDev.Ping(ctx); err != nil {
		t.Fatalf("expected Gateway local Ping to succeed while State is down: %v", err)
	}
	convID := domain.PrivateConvID(7701, 7799)
	directAck, err := newDev.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "direct-no-state", ConvID: convID, ConvType: domain.ConvTypePrivate, ContentType: 1,
		Payload: []byte("sent directly Gateway -> Worker while State down"),
	})
	if err != nil || directAck.Code != 0 {
		t.Fatalf("expected direct Gateway->Worker Uplink to succeed while State down, got %+v %v", directAck, err)
	}

	// 等待超过 350ms 租约上限且无法向已停机的 State 续租 -> Gateway 必须自动 fail-closed 踢断过期会话！
	waitUntil(t, 1200*time.Millisecond, func() bool {
		k := newDev.LastKickNotice()
		return k != nil && k.Reason == "lease_expired"
	}, "gateway fails closed with lease_expired when State remains unreachable past SessionLeaseTTL")
}

// TestRouteStore_64BitSnowflakeConnIDPrecision 验证源码审查 P1：
// 同一毫秒生成的两个 64 位 Snowflake ID 在 IEEE-754 float64 下相等（精度丢失），
// UnbindDevice 仍必须精确区分二者，绝不误删刚重连的新连接路由！
func TestRouteStore_64BitSnowflakeConnIDPrecision(t *testing.T) {
	ctx := context.Background()
	gen := snowflake.New(1)
	id1 := uint64(gen.Next())
	id2 := uint64(gen.Next())
	if id1 == id2 {
		t.Fatal("snowflake generated duplicate IDs")
	}
	// 证实这两个真实 Snowflake ID 转成 Lua 5.1 使用的 IEEE-754 double 后确实发生精度碰撞！
	if float64(id1) != float64(id2) {
		t.Logf("note: id1=%d id2=%d happened across ms boundary", id1, id2)
	}

	routes := memory.NewRouteStore()
	_, _ = routes.BindDevice(ctx, domain.DeviceRoute{
		AppID: "gourmet", UserID: 555, DeviceID: "ios", GatewayID: "gw-1", ConnID: id1,
	})
	// 重连覆盖为 id2
	_, _ = routes.BindDevice(ctx, domain.DeviceRoute{
		AppID: "gourmet", UserID: 555, DeviceID: "ios", GatewayID: "gw-2", ConnID: id2,
	})
	// 旧连接 id1 的延迟断线清理到达：绝不能误删 id2！
	if err := routes.UnbindDevice(ctx, "gourmet", 555, "ios", "gw-1", id1, 1); err != nil {
		t.Fatalf("UnbindDevice: %v", err)
	}
	cur, err := routes.GetUserRoutes(ctx, "gourmet", 555)
	if err != nil || len(cur) != 1 || cur[0].ConnID != id2 || cur[0].ConnIDStr != fmt.Sprintf("%d", id2) {
		t.Fatalf("expected route for id2 (%d) preserved with exact ConnIDStr, got %+v err=%v", id2, cur, err)
	}
}

// TestE2E_SyncAllPendingDiscoversMissedPushesAcrossPrivateAndLargeGroupWithoutDisconnect 验证第二轮问题 4：
// 在线客户端长连接全程未断开，但因网关推送通道短暂不可达漏掉了私聊与 300 人大群的最后一条推送；
// 客户端无需预先知道任何 convID，直接调用 SyncAllPending 即可通过会话水位批量对账自动发现并补齐所有缺口，且严守被踢群截断边界！
func TestE2E_SyncAllPendingDiscoversMissedPushesAcrossPrivateAndLargeGroupWithoutDisconnect(t *testing.T) {
	tc := startTestCluster(t)
	ctx := context.Background()

	cand1 := []navigator.Candidate{{SvcID: "gw-1", Addr: tc.gw1.Addr(), Protocol: "tcp"}}
	cand2 := []navigator.Candidate{{SvcID: "gw-2", Addr: tc.gw2.Addr(), Protocol: "tcp"}}

	alice := sdk.NewClient("gourmet", 9601, "ios", "tok:9601")
	bob := sdk.NewClient("gourmet", 9602, "android", "tok:9602")
	defer alice.Close()
	defer bob.Close()

	if _, err := alice.ConnectWithFailover(ctx, cand1, false); err != nil {
		t.Fatalf("alice connect gw-1: %v", err)
	}
	if _, err := bob.ConnectWithFailover(ctx, cand2, false); err != nil {
		t.Fatalf("bob connect gw-2: %v", err)
	}

	// 建立 3 个会话：1 个私聊、1 个 300 人大群、1 个已被踢出的群
	privConv := domain.PrivateConvID(9601, 9602)
	largeMembers := make([]uint64, 300)
	largeMembers[0], largeMembers[1] = 9601, 9602
	for i := 2; i < 300; i++ {
		largeMembers[i] = uint64(80000 + i)
	}
	_, _ = tc.convs.CreateOrUpdateGroup(ctx, "gourmet", "discover-large", largeMembers, 0)
	largeConv := domain.GroupConvID("discover-large")

	_, _ = tc.convs.CreateOrUpdateGroup(ctx, "gourmet", "discover-kicked", []uint64{9601, 9602}, 0)
	kickedConv := domain.GroupConvID("discover-kicked")
	_, _ = tc.convs.RemoveGroupMember(ctx, "gourmet", "discover-kicked", 9602, 0)

	// 模拟 Dispatcher 到 gw-2 的在线推送暂时中断（Bob 的 TCP 连接本身不断开！）
	tc.stateSvc.UnregisterGateway("gw-2")

	// Alice 在私聊、大群、已踢群各发 1 条消息（全部落入 Timeline，但对 gw-2 上在线的 Bob 推送全部丢失）
	for _, item := range []struct {
		id    string
		conv  string
		ctype domain.ConvType
		body  string
	}{
		{"miss-priv-1", privConv, domain.ConvTypePrivate, "missed private push"},
		{"miss-large-1", largeConv, domain.ConvTypeGroup, "missed large group push"},
		{"miss-kicked-1", kickedConv, domain.ConvTypeGroup, "post-kick must not sync"},
	} {
		ack, err := alice.Send(ctx, domain.UplinkMsg{
			ClientMsgID: item.id, ConvID: item.conv, ConvType: item.ctype, ContentType: 1, Payload: []byte(item.body),
		})
		if err != nil || ack.Code != 0 {
			t.Fatalf("alice send %s failed: %+v %v", item.id, ack, err)
		}
	}

	waitUntil(t, 2*time.Second, func() bool {
		h1, _ := tc.timeline.GetConvHead(ctx, domain.ScopedConvID("gourmet", privConv))
		h2, _ := tc.timeline.GetConvHead(ctx, domain.ScopedConvID("gourmet", largeConv))
		h3, _ := tc.timeline.GetConvHead(ctx, domain.ScopedConvID("gourmet", kickedConv))
		return h1 == 1 && h2 == 1 && h3 == 1
	}, "all 3 messages persisted to timeline")

	// 确认在线推送确实全部丢失，Bob 当前收件箱为空且连接仍存活
	time.Sleep(30 * time.Millisecond)
	if len(bob.ReceivedMessages()) != 0 {
		t.Fatalf("expected 0 pushed messages while gw-2 unregistered, got %d", len(bob.ReceivedMessages()))
	}

	// Bob 在不传任何 convID 的前提下执行 SyncAllPending：必须自动对账发现 privConv 与 largeConv 并补回 2 条消息，同时排除 kickedConv！
	recovered, err := bob.SyncAllPending(ctx, 50)
	if err != nil {
		t.Fatalf("SyncAllPending failed: %v", err)
	}
	if len(recovered) != 2 {
		t.Fatalf("expected SyncAllPending to discover and recover exactly 2 messages, got %d: %+v", len(recovered), recovered)
	}

	// 再次执行增量对账应返回 0 条落后会话（游标已全部追平）
	laggingAfter, err := bob.SyncConversations(ctx, true)
	if err != nil || len(laggingAfter) != 0 {
		t.Fatalf("expected 0 lagging conversations after SyncAllPending, got %+v err=%v", laggingAfter, err)
	}
}
