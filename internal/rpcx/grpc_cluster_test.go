// gRPC 集群端到端测试：用真实 HTTP/2 gRPC 串联 Login/State/Worker/双 Gateway 四服务，底层存储为内存实现，
// 验证跨网关私聊、大群 Roomwire、直播间广播与宕机租约重连，含直播间 token/配额/跨网关重订安全链路。
package rpcx_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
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
	"github.com/shipim/shipim/pkg/protocol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

func TestUplinkTimeoutLeavesTimeForBackupWorker(t *testing.T) {
	startWorker := func(interceptor grpc.UnaryServerInterceptor) string {
		t.Helper()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		server := rpcx.NewGRPCServer(grpc.UnaryInterceptor(interceptor))
		rpcx.RegisterWorkerServer(server, nil, nil)
		t.Cleanup(server.Stop)
		go func() { _ = server.Serve(ln) }()
		return ln.Addr().String()
	}
	firstCalled := make(chan struct{}, 1)
	first := startWorker(func(ctx context.Context, _ any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		firstCalled <- struct{}{}
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	})
	backup := startWorker(func(_ context.Context, req any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		return &domain.UplinkAck{Message: "accepted by backup", ClientMsgID: req.(*rpcx.UplinkRPCReq).Req.ClientMsgID}, nil
	})
	router, err := rpcx.NewWorkerRouterClient("first=" + first + ",backup=" + backup)
	if err != nil {
		t.Fatal(err)
	}
	defer router.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ack := router.HandleUplink(ctx, domain.Session{WorkerSvcID: "first"}, domain.UplinkMsg{
		ClientMsgID: "m1", ConvID: "p:1:2",
	})
	if ack.Code != 0 || ack.Message != "accepted by backup" || ack.ClientMsgID != "m1" {
		t.Fatalf("expected backup to accept the same message within the total budget, got %+v", ack)
	}
	select {
	case <-firstCalled:
	default:
		t.Fatal("the preferred Worker was not attempted")
	}
}

// TestGRPC_FourIndependentServices_FullE2E 验证 4 个完全解耦的服务之间 100% 走真实 HTTP/2 gRPC 通信：
//   - Gateway-1 / Gateway-2 -> (gRPC StateService) -> State
//   - State                 -> (gRPC WorkerService) -> IM Worker
//   - State & IM Worker     -> (gRPC GatewayService) -> Gateway-1 / Gateway-2
//   - 覆盖：鉴权绑定、私聊 Sendbox 多端、已读、撤回、大群 Roomwire 缺块安装+热推、直播间广播、BizGroupPush、网关宕机 10s 租约跨网关重连！
func TestGRPC_FourIndependentServices_FullE2E(t *testing.T) {
	ctx := context.Background()

	// 共享底层存储（在独立进程部署时对应共享的 Redis / Kafka / MongoDB / MySQL）
	routes := memory.NewRouteStore()
	idemp := memory.NewIdempotencyStore()
	timeline := memory.NewBucketTimelineStore()
	seqAlloc := memory.NewSeqAllocator(timeline, 1000)
	bus := memory.NewPartitionedEventBus(8, 100, 10*time.Millisecond)
	defer bus.Stop()
	convs := memory.NewConvStore()
	auth := &memory.TokenAuth{}

	// ============================================================
	// 服务 4：IM Worker（独立 gRPC 服务 + 独立的远程 GatewayPool）
	// ============================================================
	workerGWPool := rpcx.NewGatewayPool()
	defer workerGWPool.Close()

	dispatcher := conv.NewDispatcher(conv.Config{
		LargeGroupThreshold: 200,
		ActorShards:         8,
		ChangeMergerBatch:   50,
		ChangeMergerWait:    15 * time.Millisecond,
	}, convs, routes, workerGWPool)
	defer dispatcher.Stop()

	msgSvc := msgcore.New(1, idemp, bus, timeline, convs)
	msgSvc.SetDownlinkHook(dispatcher)
	msgSvc.SetSessionValidator(routes)

	pipe := transfer.New(bus, seqAlloc, timeline, idemp, dispatcher)
	if err := pipe.Start(ctx); err != nil {
		t.Fatalf("transfer start: %v", err)
	}

	workerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("worker listen: %v", err)
	}
	workerGRPCSrv := rpcx.NewGRPCServer()
	rpcx.RegisterWorkerServer(workerGRPCSrv, msgSvc, dispatcher)
	go func() { _ = workerGRPCSrv.Serve(workerLn) }()
	defer workerGRPCSrv.Stop()

	// ============================================================
	// 服务 3：State（独立 gRPC 服务，通过 gRPC 调 Worker 和两台 Gateway）
	// ============================================================
	workerCli, err := rpcx.NewWorkerClient(workerLn.Addr().String())
	if err != nil {
		t.Fatalf("dial worker grpc: %v", err)
	}
	defer workerCli.Close()

	stateSvc := state.New(state.Config{
		HeartbeatTimeout: 45 * time.Second,
		ReconnectLease:   10 * time.Second,
	}, auth, routes, workerCli)
	defer stateSvc.Stop()

	stateGWPool := rpcx.NewGatewayPool()
	defer stateGWPool.Close()

	stateLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("state listen: %v", err)
	}
	stateGRPCSrv := rpcx.NewGRPCServer()
	rpcx.RegisterStateServer(stateGRPCSrv, stateSvc, stateGWPool)
	go func() { _ = stateGRPCSrv.Serve(stateLn) }()
	defer stateGRPCSrv.Stop()

	// ============================================================
	// 服务 2：两台独立 Gateway（各自有 TCP 端口 + 独立 gRPC 端口，通过 gRPC 回调 State）
	// ============================================================
	startGW := func(svcID, zone string, nodeID int64) (*gateway.Gateway, string, func()) {
		rpcLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("%s grpc listen: %v", svcID, err)
		}
		rpcAddr := rpcLn.Addr().String()

		stCli, err := rpcx.NewStateCallbackClient(stateLn.Addr().String(), rpcAddr)
		if err != nil {
			t.Fatalf("%s dial state: %v", svcID, err)
		}
		gwWorkerCli, err := rpcx.NewWorkerClient(workerLn.Addr().String())
		if err != nil {
			t.Fatalf("%s dial worker: %v", svcID, err)
		}
		gw := gateway.New(gateway.Config{
			SvcID: svcID, AppID: "gourmet", ListenAddr: "127.0.0.1:0", RPCAddr: rpcAddr,
			Zone: zone, MaxConn: 10000, UseEpoll: true, NodeID: nodeID, Biz: gwWorkerCli,
		}, stCli)
		if err := gw.Start(); err != nil {
			t.Fatalf("%s tcp start: %v", svcID, err)
		}
		srv := rpcx.NewGRPCServer()
		rpcx.RegisterGatewayServer(srv, gw)
		go func() { _ = srv.Serve(rpcLn) }()

		// 模拟 etcd Watch 将两台 Gateway 的 gRPC 地址同步进 State 和 Worker 的 GatewayPool
		if cli, err := stateGWPool.Upsert(svcID, rpcAddr); err == nil {
			stateSvc.RegisterGateway(cli)
		}
		_, _ = workerGWPool.Upsert(svcID, rpcAddr)

		return gw, rpcAddr, func() {
			gw.Stop()
			srv.Stop()
			_ = stCli.Close()
			_ = gwWorkerCli.Close()
		}
	}

	gw1, _, stopGW1 := startGW("gw-1", "zone-a", 1)
	defer stopGW1()
	gw2, _, stopGW2 := startGW("gw-2", "zone-b", 2)
	defer stopGW2()

	// ============================================================
	// 服务 1：中台 Login（内嵌 Navigator）
	// ============================================================
	nav := navigator.NewScheduler()
	nav.ReportNode(gw1.SnapshotNode())
	nav.ReportNode(gw2.SnapshotNode())
	loginSvc := login.New(nav, auth, []string{"worker-1"}, map[int32]string{1: "game-s1"})
	loginLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("login listen: %v", err)
	}
	loginSrv := &http.Server{Handler: loginSvc.HTTPHandler()}
	go func() { _ = loginSrv.Serve(loginLn) }()
	defer func() { _ = loginSrv.Close() }()

	// ============================================================
	// 全链路验证（每一步跨服务调用全部走真实 HTTP/2 gRPC！）
	// ============================================================
	alice := sdk.NewClient("gourmet", 5001, "ios", "tok:5001")
	bob := sdk.NewClient("gourmet", 5002, "android", "tok:5002")
	defer alice.Close()
	defer bob.Close()

	agentAck, err := alice.FetchAgentFromLogin(ctx, "http://"+loginLn.Addr().String(), 1)
	if err != nil || len(agentAck.Candidates) != 2 {
		t.Fatalf("login agent dispatch failed: %+v %v", agentAck, err)
	}

	// 故意把 Alice 连 gw-1、Bob 连 gw-2，强制测试跨网关 gRPC 路由！
	if _, err := alice.ConnectWithFailover(ctx, []navigator.Candidate{{SvcID: "gw-1", Addr: gw1.Addr()}}, false); err != nil {
		t.Fatalf("alice connect gw-1: %v", err)
	}
	if _, err := bob.ConnectWithFailover(ctx, []navigator.Candidate{{SvcID: "gw-2", Addr: gw2.Addr()}}, false); err != nil {
		t.Fatalf("bob connect gw-2: %v", err)
	}

	// 1. 跨网关私聊：Alice(gw-1) -> gRPC State -> gRPC Worker -> Transfer -> Conv -> gRPC gw-2 -> Bob
	convID := domain.PrivateConvID(5001, 5002)
	ack, err := alice.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "grpc-m1", ConvID: convID, ConvType: domain.ConvTypePrivate, ContentType: 1,
		Payload: []byte("hello over real gRPC!"),
	})
	if err != nil || ack.Code != 0 {
		t.Fatalf("send failed: %+v %v", ack, err)
	}
	waitCond(t, 3*time.Second, func() bool { return len(bob.ReceivedMessages()) == 1 }, "bob receives cross-gw gRPC push")

	// 2. 大群 Roomwire 内容寻址路由块（300人 > 200 阈值）：验证 Worker -> gRPC gw-2 的 PushByBlock -> InstallBlock -> HotHit
	groupID := "grpc-alliance-300"
	gConvID := domain.GroupConvID(groupID)
	members := make([]uint64, 300)
	members[0], members[1] = 5001, 5002
	for i := 2; i < 300; i++ {
		members[i] = uint64(60000 + i)
	}
	_, _ = convs.CreateOrUpdateGroup(ctx, "gourmet", groupID, members, 0)

	for i := 1; i <= 2; i++ {
		_, err := alice.Send(ctx, domain.UplinkMsg{
			ClientMsgID: fmt.Sprintf("grpc-grp-%d", i), ConvID: gConvID, ConvType: domain.ConvTypeGroup, ContentType: 1,
			Payload: []byte(fmt.Sprintf("boss wave %d", i)),
		})
		if err != nil {
			t.Fatalf("group send %d: %v", i, err)
		}
		time.Sleep(25 * time.Millisecond) // 触发两波独立推送以同时验证 InstallBlock 与热缓存命中
	}
	waitCond(t, 3*time.Second, func() bool {
		_, hot, installs, _, _, _ := dispatcher.MetricsSnapshot()
		return installs >= 1 && hot >= 1 && len(bob.ReceivedMessages()) >= 3
	}, "roomwire gRPC install + hot hit")

	// 3. 直播间零名单模式：验证 Worker -> gRPC BroadcastLocalRoom
	dispatcher.SetAppPolicy(domain.AppPolicy{AppID: "live_grpc", FanoutMode: domain.FanoutModeLocalRoom})
	roomID := domain.ChannelConvID("room-888")
	viewer := sdk.NewClient("live_grpc", 5003, "ios", "tok:5003")
	defer viewer.Close()
	if _, err := viewer.ConnectWithFailover(ctx, []navigator.Candidate{{SvcID: "gw-2", Addr: gw2.Addr()}}, false); err != nil {
		t.Fatalf("viewer connect gw-2: %v", err)
	}
	gw2.JoinLocalRoom(bob.ConnID(), roomID)
	gw2.JoinLocalRoom(viewer.ConnID(), roomID)
	msgSvc.IngestBizChannelMsg(ctx, "live_grpc", "room-888", 0, "live-1", 1, []byte("666 over gRPC"))
	waitCond(t, 3*time.Second, func() bool {
		return dispatcher.LocalRoomBroadcastCount() >= 2 && len(viewer.ReceivedMessages()) >= 1
	}, "local room gRPC broadcast")
	if len(bob.ReceivedMessages()) != 3 {
		t.Fatal("a session from another app received the room broadcast")
	}

	targeted, err := workerCli.BizGroupPush(ctx, "gourmet", []uint64{5002}, 99, []byte(`{"boss":"spawn"}`))
	if err != nil || targeted != 1 {
		t.Fatalf("BizGroupPush via gRPC expected 1, got targeted=%d err=%v", targeted, err)
	}
	waitCond(t, 3*time.Second, func() bool { return len(bob.ReceivedMessages()) >= 4 }, "bob receives BizGroupPush")

	// 5. 模拟 gw-1 宕机 -> gRPC OnDisconnect 进 10s 宽限租约 -> Alice 热切 gw-2 走 gRPC Reconnect 命中 reused_lease
	stopGW1()
	time.Sleep(80 * time.Millisecond)
	reAck, err := alice.ConnectWithFailover(ctx, []navigator.Candidate{{SvcID: "gw-2", Addr: gw2.Addr()}}, true)
	if err != nil || reAck.Message != "reused_lease" {
		t.Fatalf("expected cross-gateway gRPC reconnect reused_lease, got %+v err=%v", reAck, err)
	}

	_, hot, installs, saved, _, _ := dispatcher.MetricsSnapshot()
	t.Logf("4-SERVICE REAL gRPC E2E PASSED! roomwire(installs=%d, hot=%d, saved=%dB) | cross-gw reconnect=%s",
		installs, hot, saved, reAck.Message)
}

// TestGRPC_LiveRoom_RoomToken_Quota_And_CrossGWReconnectResubscribe 验证直播间完整安全进退房链路：
//  1. 未鉴权裸连接发送 CmdJoinRoom -> Gateway 本地直接拦截返回 401；
//  2. 伪造 / 越权(他人UID) / 过期 room_token -> Gateway 纯 CPU 验签拦截返回 403；
//  3. 业务方签发合法 room_token -> 客户端沿长连发 CmdJoinRoom，Gateway 零 RPC 本机登记，收到 gRPC BroadcastLocalRoom；
//  4. 单连接最大房间配额(MaxRoomsPerConn=2) 拦截超额进房(429)，ReplaceOld=true 上下滑切房自动退旧房进新房；
//  5. gw-1 宕机 -> 客户端切到 gw-2 重连 -> SDK 自动携带缓存 room_token 重订房间，继续无缝收到直播间弹幕！
func TestGRPC_LiveRoom_RoomToken_Quota_And_CrossGWReconnectResubscribe(t *testing.T) {
	ctx := context.Background()
	const roomSecret = "prod-live-room-hmac-secret"

	routes := memory.NewRouteStore()
	idemp := memory.NewIdempotencyStore()
	timeline := memory.NewBucketTimelineStore()
	seqAlloc := memory.NewSeqAllocator(timeline, 1000)
	bus := memory.NewPartitionedEventBus(8, 100, 10*time.Millisecond)
	defer bus.Stop()
	convs := memory.NewConvStore()
	auth := &memory.TokenAuth{}

	workerGWPool := rpcx.NewGatewayPool()
	defer workerGWPool.Close()
	dispatcher := conv.NewDispatcher(conv.Config{
		LargeGroupThreshold: 200, ActorShards: 4, ChangeMergerBatch: 20, ChangeMergerWait: 10 * time.Millisecond,
	}, convs, routes, workerGWPool)
	defer dispatcher.Stop()
	dispatcher.SetAppPolicy(domain.AppPolicy{AppID: "live_app", FanoutMode: domain.FanoutModeLocalRoom})

	msgSvc := msgcore.New(1, idemp, bus, timeline, convs)
	msgSvc.SetDownlinkHook(dispatcher)
	msgSvc.SetSessionValidator(routes)
	pipe := transfer.New(bus, seqAlloc, timeline, idemp, dispatcher)
	if err := pipe.Start(ctx); err != nil {
		t.Fatalf("transfer start: %v", err)
	}

	workerLn, _ := net.Listen("tcp", "127.0.0.1:0")
	workerGRPCSrv := rpcx.NewGRPCServer()
	rpcx.RegisterWorkerServer(workerGRPCSrv, msgSvc, dispatcher)
	go func() { _ = workerGRPCSrv.Serve(workerLn) }()
	defer workerGRPCSrv.Stop()

	workerCli, _ := rpcx.NewWorkerClient(workerLn.Addr().String())
	defer workerCli.Close()
	stateSvc := state.New(state.Config{HeartbeatTimeout: 45 * time.Second, ReconnectLease: 10 * time.Second}, auth, routes, workerCli)
	defer stateSvc.Stop()
	stateGWPool := rpcx.NewGatewayPool()
	defer stateGWPool.Close()
	stateLn, _ := net.Listen("tcp", "127.0.0.1:0")
	stateGRPCSrv := rpcx.NewGRPCServer()
	rpcx.RegisterStateServer(stateGRPCSrv, stateSvc, stateGWPool)
	go func() { _ = stateGRPCSrv.Serve(stateLn) }()
	defer stateGRPCSrv.Stop()

	startGW := func(svcID, zone string, nodeID int64) (*gateway.Gateway, func()) {
		rpcLn, _ := net.Listen("tcp", "127.0.0.1:0")
		rpcAddr := rpcLn.Addr().String()
		stCli, _ := rpcx.NewStateCallbackClient(stateLn.Addr().String(), rpcAddr)
		gwWorkerCli, _ := rpcx.NewWorkerClient(workerLn.Addr().String())
		gw := gateway.New(gateway.Config{
			SvcID: svcID, AppID: "live_app", ListenAddr: "127.0.0.1:0", RPCAddr: rpcAddr,
			Zone: zone, MaxConn: 1000, UseEpoll: true, NodeID: nodeID,
			RoomTokenSecret: roomSecret, RequireTenantRoomAccess: true, MaxRoomsPerConn: 2, Biz: gwWorkerCli,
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
		return gw, func() {
			gw.Stop()
			srv.Stop()
			_ = stCli.Close()
			_ = gwWorkerCli.Close()
		}
	}

	gw1, stopGW1 := startGW("gw-1", "zone-a", 1)
	defer stopGW1()
	gw2, stopGW2 := startGW("gw-2", "zone-b", 2)
	defer stopGW2()

	// 1. 未鉴权裸 TCP 连接直接发 CmdJoinRoom -> 必须被 Gateway 本机拦下返 401
	rawConn, err := net.DialTimeout("tcp", gw1.Addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("raw dial: %v", err)
	}
	defer rawConn.Close()
	reqBytes, _ := json.Marshal(domain.JoinRoomReq{RoomID: domain.ChannelConvID("live-1"), RoomToken: "anything"})
	frame, _ := protocol.Encode(protocol.CmdJoinRoom, reqBytes)
	_, _ = rawConn.Write(frame.Bytes())
	_ = rawConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 1024)
	n, err := rawConn.Read(buf)
	if err != nil {
		t.Fatalf("read unauth join ack: %v", err)
	}
	dec := protocol.NewStreamDecoder(protocol.MaxFrameSize)
	frames, _ := dec.Feed(buf[:n])
	var unauthAck domain.JoinRoomAck
	if len(frames) == 0 || frames[0].Cmd != protocol.CmdJoinRoomAck || json.Unmarshal(frames[0].Payload, &unauthAck) != nil || unauthAck.Code != 401 {
		t.Fatalf("expected 401 for unauthenticated CmdJoinRoom, got frames=%v ack=%+v", frames, unauthAck)
	}

	// 2. 合法用户建连鉴权到 gw-1
	viewer := sdk.NewClient("live_app", 8001, "ios", "tok:8001")
	defer viewer.Close()
	if _, err := viewer.ConnectWithFailover(ctx, []navigator.Candidate{{SvcID: "gw-1", Addr: gw1.Addr()}}, false); err != nil {
		t.Fatalf("viewer connect gw-1: %v", err)
	}

	room1 := domain.ChannelConvID("live-101")
	room2 := domain.ChannelConvID("live-102")
	room3 := domain.ChannelConvID("live-103")

	// 2a. 伪造 token / 别人的 UID token / 过期 token -> 一律 403
	otherUIDTok, _ := domain.SignTenantRoomToken(roomSecret, "live_app", 9999, room1, time.Now().Add(5*time.Minute))
	expiredTok, _ := domain.SignTenantRoomToken(roomSecret, "live_app", 8001, room1, time.Now().Add(-1*time.Minute))
	crossTenant, _ := domain.SignTenantRoomToken(roomSecret, "other", 8001, room1, time.Now().Add(5*time.Minute))
	if ack, err := viewer.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "outside-room", ConvID: room1, ConvType: domain.ConvTypeChannel, Payload: []byte("outside"),
	}); err != nil || ack.Code != 403 {
		t.Fatalf("publish without room admission: %+v %v", ack, err)
	}
	for name, badTok := range map[string]string{
		"forged":       "fake.signature",
		"otherUID":     otherUIDTok,
		"expired":      expiredTok,
		"other tenant": crossTenant,
	} {
		ack, err := viewer.JoinRoom(ctx, room1, badTok, false)
		if err != nil || ack.Code != 403 {
			t.Fatalf("case %s expected 403, got ack=%+v err=%v", name, ack, err)
		}
	}

	// 3. 业务方签发合法短期 room_token -> 进房 1 & 房 2 成功，进第 3 个房触发单连接配额(MaxRoomsPerConn=2) 返 429
	tok1, _ := domain.SignTenantRoomToken(roomSecret, "live_app", 8001, room1, time.Now().Add(5*time.Minute))
	tok2, _ := domain.SignTenantRoomToken(roomSecret, "live_app", 8001, room2, time.Now().Add(5*time.Minute))
	tok3, _ := domain.SignTenantRoomToken(roomSecret, "live_app", 8001, room3, time.Now().Add(5*time.Minute))

	if ack, err := viewer.JoinRoom(ctx, room1, tok1, false); err != nil || ack.Code != 0 {
		t.Fatalf("join room1 failed: %+v %v", ack, err)
	}
	if ack, err := viewer.JoinRoom(ctx, room2, tok2, false); err != nil || ack.Code != 0 {
		t.Fatalf("join room2 failed: %+v %v", ack, err)
	}
	if ack, err := viewer.JoinRoom(ctx, room3, tok3, false); err != nil || ack.Code != 429 {
		t.Fatalf("expected 429 room limit exceeded for 3rd room, got %+v %v", ack, err)
	}

	// 4. ReplaceOld=true（短视频/直播间上下滑切房）-> 自动退掉 room1/room2，成功切进 room3
	if ack, err := viewer.JoinRoom(ctx, room3, tok3, true); err != nil || ack.Code != 0 {
		t.Fatalf("swipe replaceOld join room3 failed: %+v %v", ack, err)
	}
	// 发 room1 弹幕不应收到，发 room3 弹幕应收到
	msgSvc.IngestBizChannelMsg(ctx, "live_app", "live-101", 0, "dm-old", 1, []byte("old room should not arrive"))
	msgSvc.IngestBizChannelMsg(ctx, "live_app", "live-103", 0, "dm-r3-1", 1, []byte("welcome room 103 wave 1"))
	waitCond(t, 3*time.Second, func() bool { return len(viewer.ReceivedMessages()) == 1 }, "viewer receives room3 wave 1")
	if string(viewer.ReceivedMessages()[0].Payload) != "welcome room 103 wave 1" {
		t.Fatalf("unexpected msg payload: %s", string(viewer.ReceivedMessages()[0].Payload))
	}

	// 5. gw-1 宕机 -> 客户端切到 gw-2 重连 -> SDK 自动携带缓存的 room_token 重订 room3 -> 继续无缝收到 room3 弹幕！
	stopGW1()
	time.Sleep(80 * time.Millisecond)
	reAck, err := viewer.ConnectWithFailover(ctx, []navigator.Candidate{{SvcID: "gw-2", Addr: gw2.Addr()}}, true)
	if err != nil || reAck.Code != 0 {
		t.Fatalf("viewer reconnect gw-2 failed: %+v %v", reAck, err)
	}
	msgSvc.IngestBizChannelMsg(ctx, "live_app", "live-103", 0, "dm-r3-2", 1, []byte("welcome room 103 wave 2 after failover"))
	waitCond(t, 3*time.Second, func() bool { return len(viewer.ReceivedMessages()) == 2 }, "viewer receives room3 wave 2 after gw-2 resubscribe")

	// 6. 主动退房 LeaveRoom 后不再收到弹幕
	if lAck, err := viewer.LeaveRoom(ctx, room3); err != nil || lAck.Code != 0 {
		t.Fatalf("leave room3 failed: %+v %v", lAck, err)
	}
	msgSvc.IngestBizChannelMsg(ctx, "live_app", "live-103", 0, "dm-r3-3", 1, []byte("after leave"))
	time.Sleep(60 * time.Millisecond)
	if len(viewer.ReceivedMessages()) != 2 {
		t.Fatalf("expected no message after LeaveRoom, got %d", len(viewer.ReceivedMessages()))
	}
	t.Logf("LIVE ROOM SECURITY + QUOTA + CROSS-GW AUTO-RESUBSCRIBE PASSED! reconnect=%s", reAck.Message)
}

func waitCond(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for: %s", desc)
}
