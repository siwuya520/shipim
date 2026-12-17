package infra_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/conv"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/internal/infra"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/msgcore"
	"github.com/shipim/shipim/internal/navigator"
	"github.com/shipim/shipim/internal/rpcx"
	"github.com/shipim/shipim/internal/sdk"
	"github.com/shipim/shipim/internal/state"
	"github.com/shipim/shipim/internal/transfer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func guildBundle(t *testing.T) (context.Context, *infra.RealBundle, domain.ConvKey) {
	t.Helper()
	if os.Getenv("SHIPIM_REAL_INFRA") != "1" {
		t.Skip("requires the real infrastructure test stack")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	app := fmt.Sprintf("guild%d", time.Now().UnixNano())
	cfg := infra.DefaultRealConfig()
	cfg.MongoDB = app
	cfg.KafkaTopic = app
	cfg.KafkaGroup = app
	b, err := infra.OpenReal(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	k := domain.NewConvKey(app, "g:raid")
	members := make([]uint64, 300)
	for i := range members {
		members[i] = 11 + uint64(i)
	}
	if _, err := b.Convs.CreateOrUpdateGroup(ctx, app, "raid", members, 0); err != nil {
		t.Fatal(err)
	}
	return ctx, b, k
}

func guildListener(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func serveGuild(t *testing.T, ln net.Listener, register func(*grpc.Server)) {
	t.Helper()
	srv := rpcx.NewGRPCServer()
	register(srv)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)
}

type countedGuildHeaders struct {
	domain.ConvStore
	count atomic.Int64
}

func (s *countedGuildHeaders) GetGroupHeader(ctx context.Context, app, conv string, threshold int) (domain.GroupHeader, bool, error) {
	s.count.Add(1)
	return s.ConvStore.GetGroupHeader(ctx, app, conv, threshold)
}

type guildCluster struct {
	ctx        context.Context
	b          *infra.RealBundle
	k          domain.ConvKey
	gw, empty  *gateway.Gateway
	admin      *rpcx.WorkerClient
	disp       *conv.Dispatcher
	headers    *countedGuildHeaders
	alice, bob *sdk.Client
	connect    func(uint64, string, *gateway.Gateway) *sdk.Client
	command    func(string, string, uint64) domain.GuildCommit
	send       func(string)
}

func startGuildCluster(t *testing.T, ttl time.Duration, withSubscriptions bool) *guildCluster {
	ctx, b, k := guildBundle(t)
	pool := rpcx.NewGatewayPool()
	t.Cleanup(pool.Close)
	headers := &countedGuildHeaders{ConvStore: b.Convs}
	disp := conv.NewDispatcher(conv.Config{RouteCacheTTL: ttl}, headers, b.Routes, pool)
	disp.StartProjectionRecovery(b.Timeline)
	t.Cleanup(disp.Stop)
	core := msgcore.New(1, b.Idemp, b.Bus, b.Timeline, b.Convs)
	core.SetSessionValidator(b.Routes)
	pipe := transfer.NewDurable(b.Bus, b.Timeline, disp)
	pipe.SetGuildStore(b.Convs)
	if err := pipe.Start(ctx); err != nil {
		t.Fatal(err)
	}
	wl := guildListener(t)
	serveGuild(t, wl, func(s *grpc.Server) { rpcx.RegisterWorkerServer(s, core, disp) })
	admin, err := rpcx.NewWorkerClient(wl.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	st := state.New(state.Config{}, &memory.TokenAuth{}, b.Routes, nil)
	t.Cleanup(st.Stop)
	sl := guildListener(t)
	serveGuild(t, sl, func(s *grpc.Server) { rpcx.RegisterStateServer(s, st, pool) })
	startGateway := func(id string, node int64) *gateway.Gateway {
		gl := guildListener(t)
		ctl, err := rpcx.NewFailoverStateClient(gl.Addr().String(), sl.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { ctl.Close() })
		worker, err := rpcx.NewBalancedWorkerRouterClient("worker=" + wl.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { worker.Close() })
		gw := gateway.New(gateway.Config{SvcID: id, AppID: k.AppID, UseEpoll: true, HotGuilds: withSubscriptions, ListenAddr: "127.0.0.1:0", RPCAddr: gl.Addr().String(), NodeID: node, Biz: worker}, ctl)
		if err := gw.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(gw.Stop)
		serveGuild(t, gl, func(s *grpc.Server) { rpcx.RegisterGatewayServer(s, gw) })
		remote, err := pool.Upsert(id, gl.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		st.RegisterGateway(remote)
		return gw
	}
	gw := startGateway(k.AppID+"-1", 3)
	empty := startGateway(k.AppID+"-2", 4)
	connect := func(uid uint64, device string, target *gateway.Gateway) *sdk.Client {
		c := sdk.NewClient(k.AppID, uid, device, fmt.Sprintf("tok:%s:%d", k.AppID, uid))
		t.Cleanup(c.Close)
		ack, err := c.ConnectWithFailover(ctx, []navigator.Candidate{{SvcID: target.GatewayID(), Addr: target.Addr()}}, false)
		if err != nil || ack.Code != 0 {
			t.Fatalf("verify %v %v", ack, err)
		}
		return c
	}
	alice := connect(11, "sender", gw)
	bob := connect(12, "recipient", gw)
	command := func(id, action string, uid uint64) domain.GuildCommit {
		t.Helper()
		cmd := domain.GuildCommand{ConvKey: k, EventID: id, Action: action, UserID: uid}
		if action == "activate" {
			waitUntil(t, 12*time.Second, func() bool {
				err := admin.SubmitGuild(ctx, cmd)
				if err != nil && status.Code(err) != codes.FailedPrecondition {
					t.Fatal(err)
				}
				return err == nil
			}, "background guild readiness and activation admission")
		} else if err := admin.SubmitGuild(ctx, cmd); err != nil {
			t.Fatal(err)
		}
		var r rpcx.GuildReceipt
		waitUntil(t, 8*time.Second, func() bool { r, err = admin.GuildEvent(ctx, k, id); return err == nil && r.Applied }, action)
		return r.Result
	}
	send := func(id string) {
		t.Helper()
		ack, err := alice.Send(ctx, domain.UplinkMsg{ConvID: k.ConvID, ConvType: domain.ConvTypeGroup, ClientMsgID: id, Payload: []byte(id)})
		if err != nil || ack.Code != 0 {
			t.Fatalf("send %q: %+v %v", id, ack, err)
		}
	}
	return &guildCluster{ctx: ctx, b: b, k: k, gw: gw, empty: empty, admin: admin, disp: disp, headers: headers, alice: alice, bob: bob, connect: connect, command: command, send: send}
}

func TestGuildOrderedLeaveOnRoomwire(t *testing.T) {
	c := startGuildCluster(t, 60*time.Second, false)
	c.send("warm")
	waitUntil(t, 8*time.Second, func() bool {
		head, err := c.b.Timeline.GetConvHead(c.ctx, c.k.String())
		return err == nil && head == 1
	}, "first Kafka consumer assignment and warm message commit")
	waitUntil(t, 4*time.Second, func() bool { return len(c.bob.ReceivedMessages()) == 1 }, "warm pre-kick block")
	initialRebuilds, _ := c.disp.RouteCacheStats()
	if initialRebuilds == 0 {
		t.Fatal("expected an existing Roomwire route")
	}

	c.send("A")
	if err := c.admin.SubmitGuild(c.ctx, domain.GuildCommand{
		ConvKey: c.k, EventID: "leave-bob", Action: "leave", UserID: 12,
	}); err != nil {
		t.Fatal(err)
	}
	c.send("B")
	waitUntil(t, 4*time.Second, func() bool {
		messages := c.alice.ReceivedMessagesOrdered(c.k.ConvID)
		return len(messages) == 3 && messages[2].ClientMsgID == "B"
	}, "B reaches the remaining member through Roomwire")

	event, err := c.admin.GuildEvent(c.ctx, c.k, "leave-bob")
	if err != nil || !event.Applied || event.Result.Boundary != 2 || event.Result.Hot {
		t.Fatalf("expected leave after A with hot delivery disabled: %+v, err=%v", event, err)
	}
	rebuilds, _ := c.disp.RouteCacheStats()
	if rebuilds <= initialRebuilds {
		t.Fatal("Roomwire reused the old route version")
	}
	if _, limited, err := c.bob.SyncAll(c.ctx, c.k.ConvID, 10); err != nil || !limited {
		t.Fatalf("left Sync: limited=%v err=%v", limited, err)
	}
	got := c.bob.ReceivedMessagesOrdered(c.k.ConvID)
	if len(got) != 2 || got[0].Seq != 1 || got[1].Seq != 2 || got[1].ClientMsgID != "A" {
		t.Fatalf("Roomwire or Sync crossed the leave boundary: %+v", got)
	}
	ack, err := c.bob.Send(c.ctx, domain.UplinkMsg{
		ConvID: c.k.ConvID, ConvType: domain.ConvTypeGroup, ClientMsgID: "after-leave", Payload: []byte("message"),
	})
	if err != nil || ack.Code != 403 {
		t.Fatalf("post-leave uplink must be rejected: %+v, err=%v", ack, err)
	}
}

func TestGuildKafkaEpollCutover(t *testing.T) {
	c := startGuildCluster(t, 10*time.Second, true)
	ctx, b, k, gw, empty, admin := c.ctx, c.b, c.k, c.gw, c.empty, c.admin
	alice, bob, connect, command, send := c.alice, c.bob, c.connect, c.command, c.send
	prepared := command("p", "prepare", 0)
	send("before")
	waitUntil(t, 4*time.Second, func() bool { return len(bob.ReceivedMessages()) == 1 }, "baseline delivery")
	if _, _, installs, _, _, _ := c.disp.MetricsSnapshot(); installs == 0 {
		t.Fatal("expected initial Roomwire delivery")
	}
	waitUntil(t, 8*time.Second, func() bool {
		ids, err := b.Routes.GuildReadyGateways(ctx, k, prepared.MemberVersion)
		return err == nil && slices.Equal(ids, []string{gw.GatewayID()})
	}, "current members' gateway is ready without a synchronous prewarm")
	// Simulate a live device whose gateway has not installed its subscription.
	slow := domain.DeviceRoute{AppID: k.AppID, UserID: 13, DeviceID: "pending-gateway", GatewayID: "not-ready", ConnID: 7, LeaseUntilMs: time.Now().Add(time.Minute).UnixMilli()}
	gen, err := b.Routes.BindDevice(ctx, slow)
	if err != nil {
		t.Fatal(err)
	}
	activate := domain.GuildCommand{ConvKey: k, EventID: "on", Action: "activate"}
	if err := admin.SubmitGuild(ctx, activate); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unready activation result: %v", err)
	}
	receipt, err := admin.GuildEvent(ctx, k, "on")
	if err != nil || receipt.Recorded {
		t.Fatalf("unready activation was recorded: %+v %v", receipt, err)
	}
	if err := b.Routes.UnbindDevice(ctx, k.AppID, slow.UserID, slow.DeviceID, slow.GatewayID, slow.ConnID, gen); err != nil {
		t.Fatal(err)
	}
	active := command("on", "activate", 0)
	if active.Boundary != 1 || !active.Hot {
		t.Fatal(active)
	}
	ids, err := b.Routes.GuildGateways(ctx, k)
	if err != nil || len(ids) != 1 || ids[0] != gw.GatewayID() {
		t.Fatalf("target directory %v %v", ids, err)
	}
	send("A")
	waitUntil(t, 4*time.Second, func() bool { return len(bob.ReceivedMessages()) == 2 }, "hot push A")
	kicked := command("kick", "leave", 12)
	send("B")
	waitUntil(t, 4*time.Second, func() bool { return len(alice.ReceivedMessages()) == 3 }, "new version to remaining member")
	repeated := command("kick", "leave", 12)
	if kicked != repeated || kicked.Boundary != 2 || kicked.MemberVersion != active.MemberVersion+1 {
		t.Fatalf("kick %v replay %v", kicked, repeated)
	}
	if err := admin.SubmitGuild(ctx, domain.GuildCommand{ConvKey: k, EventID: "kick", Action: "join", UserID: 12}); err == nil {
		t.Fatal("event ID conflict accepted")
	}
	if _, err := b.Convs.AddGroupMember(ctx, k.AppID, "raid", 12, 3); err == nil {
		t.Fatal("legacy mutation bypassed ordered commands")
	}
	if _, limited, err := bob.SyncAll(ctx, k.ConvID, 10); err != nil || !limited {
		t.Fatalf("left Sync: limited=%v err=%v", limited, err)
	}
	if got := bob.ReceivedMessages(); len(got) != 2 || got[1].ClientMsgID != "A" {
		t.Fatalf("leave boundary violated: %+v", got)
	}
	off := command("off", "deactivate", 0)
	if off.Boundary != 3 || off.Hot {
		t.Fatal(off)
	}
	send("after")
	waitUntil(t, 4*time.Second, func() bool { return len(alice.ReceivedMessages()) == 4 }, "baseline delivery restored")
	history, err := b.Timeline.ReadRange(ctx, k.String(), 0, 4, 8)
	if err != nil || len(history) != 4 {
		t.Fatal(history, err)
	}
	for i, m := range history {
		if m.Seq != int64(i+1) || m.HotPush != (i == 1 || i == 2) {
			t.Fatal(history)
		}
	}
	if history[1].GuildVersion != active.MemberVersion || history[2].GuildVersion != kicked.MemberVersion {
		t.Fatal(history)
	}
	// A new device on the previously empty gateway must register through State.
	command("p2", "prepare", 0)
	command("on2", "activate", 0)
	tablet := connect(11, "tablet", empty)
	// A gateway with no members at cutover can pick up a new connection on
	// its next catalog poll if it has not prepared this guild yet.
	waitUntil(t, 8*time.Second, func() bool { ids, _ := b.Routes.GuildGateways(ctx, k); return len(ids) == 2 }, "first local subscriber")
	send("multi")
	waitUntil(t, 3*time.Second, func() bool { return len(tablet.ReceivedMessages()) == 1 }, "multi-device delivery")
	tablet.Close()
	waitUntil(t, 3*time.Second, func() bool {
		ids, _ := b.Routes.GuildGateways(ctx, k)
		return len(ids) == 1 && ids[0] == gw.GatewayID()
	}, "last subscriber removed")
	command("off2", "deactivate", 0)
	t.Logf("Roomwire/default through seq %d, hot A/B versions %d/%d, leave cap %d, fallback after %d", active.Boundary, active.MemberVersion, kicked.MemberVersion, kicked.Boundary, off.Boundary)
}

type failGuildTimeline struct {
	domain.TimelineStore
	writer domain.GuildTimeline
	once   bool
}

func (f *failGuildTimeline) SetGuildCommit(ctx context.Context, k domain.ConvKey, epoch uint64, c domain.GuildCommit) error {
	if f.once && c.Action == "leave" {
		f.once = false
		return errors.New("injected interruption after MySQL commit")
	}
	return f.writer.SetGuildCommit(ctx, k, epoch, c)
}

func TestGuildReplayAfterSQLCommit(t *testing.T) {
	ctx, b, k := guildBundle(t)
	tl := &failGuildTimeline{TimelineStore: b.Timeline, writer: b.Timeline, once: true}
	p := transfer.NewDurable(b.Bus, tl, nil)
	p.SetGuildStore(b.Convs)
	msg := func(id string) domain.Message {
		return domain.Message{AppID: k.AppID, ConvID: k.ConvID, ConvType: domain.ConvTypeGroup, SenderID: 11, ClientMsgID: id}
	}
	ctl := func(action string, uid uint64) domain.Message {
		return domain.Message{AppID: k.AppID, ConvID: k.ConvID, GuildCommand: &domain.GuildCommand{ConvKey: k, EventID: action, Action: action, UserID: uid}}
	}
	batch := []domain.Message{ctl("prepare", 0), ctl("activate", 0), msg("A"), ctl("leave", 12), msg("B")}
	if err := p.HandleBatch(ctx, k.String(), batch); err == nil {
		t.Fatal("expected injected failure")
	}
	event, ok, err := b.Convs.GuildEvent(ctx, k, "leave")
	if err != nil || !ok || event.Boundary != 1 {
		t.Fatal(event, ok, err)
	}
	// Simulate a different Transfer acquiring the conversation after the crash.
	p = transfer.NewDurable(b.Bus, b.Timeline, nil)
	p.SetGuildStore(b.Convs)
	for range 2 {
		if err := p.HandleBatch(ctx, k.String(), batch); err != nil {
			t.Fatal(err)
		}
	}
	seen, err := b.Timeline.ReadRange(ctx, k.String(), 0, 10, 10)
	if err != nil || len(seen) != 2 || seen[0].Seq != 1 || seen[1].Seq != 2 || seen[0].GuildVersion+1 != event.MemberVersion || seen[1].GuildVersion != event.MemberVersion {
		t.Fatal(seen, err)
	}
	st, _, err := b.Convs.GetUserConvState(ctx, k.AppID, 12, k.ConvID)
	if err != nil || st.MemberStatus != domain.MemberStatusLeft || st.MaxSeq != 1 {
		t.Fatal(st, err)
	}
	stale := ctl("activate", 0)
	stale.GuildCommand.EventID = "stale-activation"
	stale.GuildCommand.ExpectedMemberVersion = event.MemberVersion - 1
	if err := p.HandleBatch(ctx, k.String(), []domain.Message{stale}); err != nil {
		t.Fatal(err)
	}
	rejected, ok, err := b.Convs.GuildEvent(ctx, k, stale.GuildCommand.EventID)
	if err != nil || !ok || rejected.Rejected != "member version changed after readiness check" {
		t.Fatalf("activation version fence: %+v found=%v err=%v", rejected, ok, err)
	}

	join := ctl("join", 12)
	if err := p.HandleBatch(ctx, k.String(), []domain.Message{join, ctl("leave", 12)}); err != nil {
		t.Fatal(err)
	}
	active, found, err := b.Convs.GetUserConvState(ctx, k.AppID, 12, k.ConvID)
	if err != nil || !found || active.MemberStatus != domain.MemberStatusActive || active.MinSeq != 2 || active.MaxSeq != 0 {
		t.Fatalf("old leave replay altered the new membership: %+v found=%v err=%v", active, found, err)
	}
	leave := ctl("leave", 12)
	leave.GuildCommand.EventID = "leave-again"
	if err := p.HandleBatch(ctx, k.String(), []domain.Message{leave}); err != nil {
		t.Fatal(err)
	}
	rejoined, _, err := b.Convs.GetUserConvState(ctx, k.AppID, 12, k.ConvID)
	if err != nil || rejoined.MinSeq != 2 || rejoined.MaxSeq != 2 || rejoined.LastMsgSeq != 0 || rejoined.LastMsgBrief != "" {
		t.Fatalf("empty rejoin interval leaked an old preview: %+v %v", rejoined, err)
	}
	delta, err := b.Convs.GuildChanges(ctx, k, event.MemberVersion, event.MemberVersion+2)
	if err != nil || !delta.Complete || !slices.Equal(delta.UserIDs, []uint64{12, 12}) {
		t.Fatalf("rejoin/leave delta: %+v %v", delta, err)
	}

}

// Run separately from race tests; this measures an end-to-end pilot workload,
// including Kafka and the receiver callback, on the same Linux Docker stack.
func TestGuildFanoutComparison(t *testing.T) {
	if os.Getenv("SHIPIM_GUILD_COMPARE") != "1" {
		t.Skip("set SHIPIM_GUILD_COMPARE=1 to run the 3-arm experiment")
	}
	for _, arm := range []struct {
		name string
		ttl  time.Duration
		hot  bool
	}{
		{"Roomwire10s", 10 * time.Second, false}, {"Roomwire60s", 60 * time.Second, false}, {"Subscriptions", 10 * time.Second, true},
	} {
		t.Run(arm.name, func(t *testing.T) {
			c := startGuildCluster(t, arm.ttl, arm.hot)
			observer := c.connect(13, "observer", c.empty)
			if arm.hot {
				c.command("warm", "prepare", 0)
				c.command("on", "activate", 0)
			}
			c.send("initial")
			waitUntil(t, 4*time.Second, func() bool { return len(observer.ReceivedMessages()) > 0 }, "warm data path")
			type sample struct {
				id string
				at time.Time
			}
			arrived := make(chan sample, 256)
			observer.OnMessage(func(m domain.Message) { arrived <- sample{m.ClientMsgID, time.Now()} })
			initialFull, _ := c.disp.RouteCacheStats()
			initialSQL := c.headers.count.Load()
			const n = 120
			start := time.Now()
			var latencies []time.Duration
			for i := range n {
				id := fmt.Sprintf("sample-%d", i)
				time.Sleep(time.Until(start.Add(time.Duration(i) * 100 * time.Millisecond)))
				before := time.Now()
				c.send(id)
				select {
				case s := <-arrived:
					if s.id != id {
						t.Fatalf("expected %s, received %s", id, s.id)
					}
					latencies = append(latencies, s.at.Sub(before))
				case <-time.After(3 * time.Second):
					t.Fatalf("missing online delivery %s", id)
				}
			}
			elapsed := time.Since(start)
			slices.Sort(latencies)
			full, _ := c.disp.RouteCacheStats()
			t.Logf("300 members, 3 online devices on 2 gateways, %d messages / %s, e2e p99=%s, full rebuilds=%d, dispatcher header reads incl. projection=%d", n, elapsed.Round(time.Millisecond), latencies[118].Round(time.Microsecond), full-initialFull, c.headers.count.Load()-initialSQL)
			const reconnects = 12
			clients := make([]*sdk.Client, reconnects)
			for i := range clients {
				clients[i] = c.connect(uint64(20+i), "mobile", c.gw)
			}
			for _, client := range clients {
				client.Close()
			}
			// Re-establish the same device identities on the other gateway. The server
			// chooses the session generation. Probe until every returning device is online.
			recoveryStart := time.Now()
			for i := range clients {
				clients[i] = c.connect(uint64(20+i), "mobile", c.empty)
			}
			deadline := time.Now().Add(5 * time.Second)
			for i := 0; ; i++ {
				c.send(fmt.Sprintf("probe-%d", i))
				time.Sleep(25 * time.Millisecond)
				if !slices.ContainsFunc(clients, func(v *sdk.Client) bool { return len(v.ReceivedMessages()) == 0 }) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("reconnecting devices did not recover")
				}
			}
			t.Logf("%d re-logins across gateways, all observed an online probe in %s", reconnects, time.Since(recoveryStart).Round(time.Millisecond))
		})
	}
}
