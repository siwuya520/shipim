// 全链路真实中间件集成测试：一次拉起 etcd/Redis/Kafka/MongoDB/MySQL 组装完整集群，
// 验证跨区网关发现、多端路由 CAS、幂等、投影水位、补拉与踢人截断。
// 需 SHIPIM_REAL_INFRA=1 及 docker compose 测试栈，否则跳过。
package infra_test

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/conv"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/internal/infra"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/login"
	"github.com/shipim/shipim/internal/msgcore"
	"github.com/shipim/shipim/internal/navigator"
	"github.com/shipim/shipim/internal/sdk"
	"github.com/shipim/shipim/internal/state"
	"github.com/shipim/shipim/internal/transfer"
)

// TestRealInfra_FullClusterE2E 验证真实 etcd + Redis + Apache Kafka + MongoDB + MySQL 全链路集成。
// 运行方式：先启动 `docker compose -f deploy/docker-compose.yml up -d`，再设置环境变量 SHIPIM_REAL_INFRA=1 运行 go test。
func TestRealInfra_FullClusterE2E(t *testing.T) {
	if os.Getenv("SHIPIM_REAL_INFRA") != "1" {
		t.Skip("set SHIPIM_REAL_INFRA=1 to run full integration tests against real MySQL/Redis/Kafka/MongoDB/etcd")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	runTag := fmt.Sprintf("it-%d", time.Now().UnixNano())
	cfg := infra.DefaultRealConfig()
	cfg.KafkaTopic = "shipim." + runTag
	cfg.KafkaGroup = "shipim-group-" + runTag
	cfg.EtcdPrefix = "/shipim/" + runTag + "/gateways/"
	cfg.MongoDB = "shipim_" + runTag

	bundle, err := infra.OpenReal(ctx, cfg)
	if err != nil {
		t.Fatalf("OpenReal failed: %v", err)
	}
	defer bundle.Close()

	// 1. 组装完整业务服务（DDD 端口直接注入真实中间件，零业务代码改动）
	auth := &memory.TokenAuth{}
	msgSvc := msgcore.New(1, bundle.Idemp, bundle.Bus, bundle.Timeline, bundle.Convs)
	msgSvc.SetSessionValidator(bundle.Routes)
	stateSvc := state.New(state.Config{
		HeartbeatTimeout: 45 * time.Second,
		ReconnectLease:   10 * time.Second,
	}, auth, bundle.Routes, nil)
	defer stateSvc.Stop()

	dispatcher := conv.NewDispatcher(conv.Config{
		LargeGroupThreshold: 200,
		ActorShards:         16,
		ChangeMergerBatch:   50,
		ChangeMergerWait:    15 * time.Millisecond,
	}, bundle.Convs, bundle.Routes, stateSvc)
	defer dispatcher.Stop()
	msgSvc.SetDownlinkHook(dispatcher)

	pipe := transfer.NewDurable(bundle.Bus, bundle.Timeline, dispatcher)
	pipe.SetGuildStore(bundle.Convs)
	if err := pipe.Start(ctx); err != nil {
		t.Fatalf("transfer start failed: %v", err)
	}

	gw1 := gateway.New(gateway.Config{
		SvcID: "gw-1", AppID: "gourmet", ListenAddr: "127.0.0.1:0", Zone: "zone-a", MaxConn: 10000, UseEpoll: true, NodeID: 1, Biz: msgSvc,
	}, stateSvc)
	gw2 := gateway.New(gateway.Config{
		SvcID: "gw-2", AppID: "gourmet", ListenAddr: "127.0.0.1:0", Zone: "zone-b", MaxConn: 10000, UseEpoll: true, NodeID: 2, Biz: msgSvc,
	}, stateSvc)
	if err := gw1.Start(); err != nil {
		t.Fatalf("gw1 start: %v", err)
	}
	defer gw1.Stop()
	if err := gw2.Start(); err != nil {
		t.Fatalf("gw2 start: %v", err)
	}
	defer gw2.Stop()
	stateSvc.RegisterGateway(gw1)
	stateSvc.RegisterGateway(gw2)

	// 2. 验证真实 etcd Lease 注册 + Watch 发现
	nav := navigator.NewScheduler()
	stopWatch, err := bundle.Etcd.WatchGateways(ctx, nav)
	if err != nil {
		t.Fatalf("etcd watch: %v", err)
	}
	defer stopWatch()

	stopReg1, err := bundle.Etcd.RegisterGateway(ctx, gw1, 10, time.Second)
	if err != nil {
		t.Fatalf("etcd register gw1: %v", err)
	}
	defer stopReg1()
	stopReg2, err := bundle.Etcd.RegisterGateway(ctx, gw2, 10, time.Second)
	if err != nil {
		t.Fatalf("etcd register gw2: %v", err)
	}
	defer stopReg2()

	// 等待 Watch 同步两台跨 Zone 网关
	var cands []navigator.Candidate
	for i := 0; i < 40; i++ {
		if c, _, err := nav.Dispatch(navigator.DispatchReq{AppID: "gourmet", UserID: 3001, Protocol: "tcp"}); err == nil && len(c) == 2 {
			cands = c
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(cands) != 2 || cands[0].Zone == cands[1].Zone {
		t.Fatalf("expected 2 cross-zone gateways from etcd Watch, got: %+v", cands)
	}

	loginSvc := login.New(nav, auth, []string{"worker-1"}, map[int32]string{1: "game-s1"})
	loginSrv := &http.Server{Addr: "127.0.0.1:0", Handler: loginSvc.HTTPHandler()}
	_ = loginSrv // 直接走 HandleAgent 或 HTTP 均可；此处用 ConnectWithFailover 验证完整长连接

	// 3. 验证真实 Redis 多端路由绑定 + Lua CAS 防误删
	u1 := uint64(time.Now().UnixMicro()) * 2
	u2 := u1 + 1
	alicePhone := sdk.NewClient("gourmet", u1, "ios", fmt.Sprintf("tok:%d", u1))
	alicePC := sdk.NewClient("gourmet", u1, "pc", fmt.Sprintf("tok:%d", u1))
	bob := sdk.NewClient("gourmet", u2, "android", fmt.Sprintf("tok:%d", u2))
	defer alicePhone.Close()
	defer alicePC.Close()
	defer bob.Close()

	if _, err := alicePhone.ConnectWithFailover(ctx, cands, false); err != nil {
		t.Fatalf("alicePhone connect: %v", err)
	}
	if _, err := alicePC.ConnectWithFailover(ctx, cands, false); err != nil {
		t.Fatalf("alicePC connect: %v", err)
	}
	if _, err := bob.ConnectWithFailover(ctx, cands, false); err != nil {
		t.Fatalf("bob connect: %v", err)
	}

	// 验证 CAS Unbind：传错 connID 不得删除真实绑定
	_ = bundle.Routes.UnbindDevice(ctx, "gourmet", u1, "ios", "", 99999999, 0)
	rList, err := bundle.Routes.GetUserRoutes(ctx, "gourmet", u1)
	if err != nil || len(rList) != 2 {
		t.Fatalf("expected 2 redis device routes after wrong-connID CAS unbind, got %d err=%v", len(rList), err)
	}

	convID, err := bundle.Convs.EnsurePrivateConv(ctx, "gourmet", u1, u2)
	if err != nil {
		t.Fatalf("mysql EnsurePrivateConv: %v", err)
	}
	convKey := domain.ScopedConvID("gourmet", convID)
	cMsgID := "it-priv-" + runTag
	if _, err := alicePhone.Send(ctx, domain.UplinkMsg{
		ClientMsgID: cMsgID, ConvID: convID, ConvType: domain.ConvTypePrivate, ContentType: 1,
		Payload: []byte("real-infra-hello"),
	}); err != nil {
		t.Fatalf("alicePhone send: %v", err)
	}

	waitUntil(t, 8*time.Second, func() bool {
		return len(bob.ReceivedMessages()) >= 1 && len(alicePC.ReceivedMessages()) >= 1
	}, "bob and alicePC receive message via Kafka->Transfer->Push")

	// 弱网重发同一 client_msg_id，必须命中真实 Redis 幂等返回同一 Seq
	head, err := bundle.Timeline.GetConvHeadMeta(ctx, convKey)
	if err != nil || head.ReadableSeq != 1 || head.ProjectedSeq != 0 {
		t.Fatalf("expected independently committed Timeline and pending projection: %+v, err=%v", head, err)
	}
	dispatcher.StartProjectionRecovery(bundle.Timeline)
	waitUntil(t, 8*time.Second, func() bool {
		h, headErr := bundle.Timeline.GetConvHeadMeta(ctx, convKey)
		st, found, stateErr := bundle.Convs.GetUserConvState(ctx, "gourmet", u2, convID)
		return headErr == nil && stateErr == nil && found && h.ProjectedSeq == 1 && st.SummarySeq == 1
	}, "indexed pending work advances the MongoDB and MySQL projection watermarks")

	dupAck, err := alicePhone.Send(ctx, domain.UplinkMsg{
		ClientMsgID: cMsgID, ConvID: convID, ConvType: domain.ConvTypePrivate, ContentType: 1,
		Payload: []byte("duplicate-retry"),
	})
	if err != nil || !dupAck.Deduplicated || dupAck.Seq <= 0 {
		t.Fatalf("expected Redis idempotency hit with committed Seq, got %+v err=%v", dupAck, err)
	}

	headBefore, err := bundle.Timeline.GetConvHead(ctx, convKey)
	if err != nil {
		t.Fatalf("query private timeline head before second message: %v", err)
	}
	if _, err := alicePhone.Send(ctx, domain.UplinkMsg{
		ClientMsgID: cMsgID + "-next", ConvID: convID, ConvType: domain.ConvTypePrivate, ContentType: 1,
		Payload: []byte("second-mongo-sequence"),
	}); err != nil {
		t.Fatalf("send second message: %v", err)
	}
	waitUntil(t, 8*time.Second, func() bool {
		return len(bob.ReceivedMessages()) >= 2
	}, "bob receives second message")

	headAfter, err := bundle.Timeline.GetConvHead(ctx, convKey)
	if err != nil {
		t.Fatalf("query private timeline head after second message: %v", err)
	}
	if headBefore != 1 || headAfter != 2 {
		t.Fatalf("expected consecutive MongoDB sequence numbers 1 and 2, got %d and %d", headBefore, headAfter)
	}

	// 用一台全新的离线恢复设备（本地 seenSeq 为空），验证通过真实 MongoDB 100 条分桶跨洞补拉全部 2 条消息
	bobFresh := sdk.NewClient("gourmet", u2, "ipad", fmt.Sprintf("tok:%d", u2))
	defer bobFresh.Close()
	if _, err := bobFresh.ConnectWithFailover(ctx, cands, false); err != nil {
		t.Fatalf("bobFresh connect: %v", err)
	}
	synced, _, err := bobFresh.SyncAll(ctx, convID, 0)
	if err != nil || len(synced) != 2 {
		t.Fatalf("expected MongoDB SyncAll to recover 2 messages from the transactional timeline, got %d err=%v", len(synced), err)
	}
	bobFresh.Close()

	// 6. 验证真实 MySQL 群成员版本递增 + 踢人后 user_max_seq 截断
	groupID := "grp-" + runTag
	gConvID := domain.GroupConvID(groupID)
	groupConvKey := domain.ScopedConvID("gourmet", gConvID)
	gm, err := bundle.Convs.CreateOrUpdateGroup(ctx, "gourmet", groupID, []uint64{u1, u2}, 0)
	if err != nil || gm.MemberVersion < 1 {
		t.Fatalf("mysql CreateOrUpdateGroup: %v", err)
	}
	page, err := bundle.Convs.ListUserConvsPage(ctx, "gourmet", u1, "", 1)
	if err != nil || len(page) != 1 || page[0].ConvID != gConvID {
		t.Fatalf("expected group in first MySQL conversation page: %+v, %v", page, err)
	}
	page, err = bundle.Convs.ListUserConvsPage(ctx, "gourmet", u1, page[0].ConvID, 1)
	if err != nil || len(page) != 1 || page[0].ConvID != convID {
		t.Fatalf("expected private conversation after cursor: %+v, %v", page, err)
	}
	if ack, err := alicePhone.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "g1-" + runTag, ConvID: gConvID, ConvType: domain.ConvTypeGroup, ContentType: 1,
		Payload: []byte("before-kick"),
	}); err != nil || ack.Code != 0 {
		t.Fatalf("group send 1: %+v, err=%v", ack, err)
	}
	kick := domain.GuildCommand{
		ConvKey: domain.ParseConvKey(groupConvKey), EventID: "kick-" + runTag, Action: "leave", UserID: u2,
	}
	// Publish immediately after A was accepted. The caller never reads a
	// MongoDB watermark or waits for the message to be committed.
	if err := msgSvc.PublishGuildCommand(ctx, kick); err != nil {
		t.Fatalf("publish ordered kick: %v", err)
	}
	if ack, err := alicePhone.Send(ctx, domain.UplinkMsg{
		ClientMsgID: "g2-" + runTag, ConvID: gConvID, ConvType: domain.ConvTypeGroup, ContentType: 1,
		Payload: []byte("after-kick-secret"),
	}); err != nil || ack.Code != 0 {
		t.Fatalf("group send 2: %+v, err=%v", ack, err)
	}
	waitUntil(t, 8*time.Second, func() bool {
		h, err := bundle.Timeline.GetConvHead(ctx, groupConvKey)
		return err == nil && h == 2
	}, "both group messages persisted to MongoDB")
	kicked, found, err := bundle.Convs.GuildEvent(ctx, kick.ConvKey, kick.EventID)
	if err != nil || !found || kicked.Rejected != "" || kicked.Boundary != 1 || kicked.MemberVersion <= gm.MemberVersion || kicked.Hot {
		t.Fatalf("expected ordered Roomwire leave after A: %+v found=%v err=%v", kicked, found, err)
	}
	newVer := kicked.MemberVersion

	// 用全新离线设备验证：Bob 已被踢，补拉必须被 MySQL 中的 user_max_seq 截断，只能看到被踢前的 1 条消息
	bobGroupFresh := sdk.NewClient("gourmet", u2, "macbook", fmt.Sprintf("tok:%d", u2))
	defer bobGroupFresh.Close()
	if _, err := bobGroupFresh.ConnectWithFailover(ctx, cands, false); err != nil {
		t.Fatalf("bobGroupFresh connect: %v", err)
	}
	bobSynced, limited, err := bobGroupFresh.SyncAll(ctx, gConvID, 0)
	if err != nil || !limited || len(bobSynced) != 1 {
		t.Fatalf("expected kicked user SyncAll to be truncated (limited=true, len=1), got limited=%v len=%d err=%v",
			limited, len(bobSynced), err)
	}

	bCount, _ := bundle.Timeline.BucketCount(ctx)
	t.Logf("REAL INFRA E2E PASSED! etcd(2 cross-zone GWs) + Redis(Route/CAS/Idemp) + Kafka(topic=%s) + MongoDB(Seq %d->%d, buckets=%d) + MySQL(group ver=%d, kick limited=%v)",
		cfg.KafkaTopic, headBefore, headAfter, bCount, newVer, limited)
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for: %s", desc)
}
