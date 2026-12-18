//go:build linux && !realbench

package main

import (
	"context"
	"fmt"
	"github.com/shipim/shipim/internal/conv"
	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/msgcore"
	"github.com/shipim/shipim/internal/state"
	"github.com/shipim/shipim/internal/transfer"
	"net"
	"runtime"
	"time"
)

var gw [2]*gateway.Gateway

func backend() {
	ctx := context.Background()
	routes := memory.NewRouteStore()
	tl := memory.NewBucketTimelineStore()
	bus := memory.NewPartitionedEventBus(16, 50, 5*time.Millisecond)
	cv := memory.NewConvStore()
	svc := msgcore.New(1, memory.NewIdempotencyStore(), bus, tl, cv)
	svc.SetSessionValidator(routes)
	st := state.New(state.Config{}, &memory.TokenAuth{}, routes, svc)
	disp := conv.NewDispatcher(conv.Config{LargeGroupThreshold: 200, ActorShards: 16, ChangeMergerBatch: 50, ChangeMergerWait: 15 * time.Millisecond}, cv, routes, st)
	svc.SetDownlinkHook(disp)
	disp.StartProjectionRecovery(tl)
	pipe := transfer.NewDurable(bus, tl, disp)
	if e := pipe.Start(ctx); e != nil {
		panic(e)
	}
	for j := 0; j < 2; j++ {
		gw[j] = gateway.New(gateway.Config{
			SvcID: fmt.Sprintf("gw-%d", j), AppID: "gourmet", ListenAddr: "127.0.0.1:0",
			MaxConn: 50000, UseEpoll: true, NodeID: int64(j + 2), Biz: svc,
		}, st)
		if e := gw[j].Start(); e != nil {
			panic(e)
		}
		st.RegisterGateway(gw[j])
	}
}
func address(i int) string    { return gw[i%2].Addr() }
func setupGroups()            {}
func token(uid uint64) string { return fmt.Sprintf("tok:gourmet:%d", uid) }
func verifyFD(i int, id uint64, c net.Conn) error {
	// 网关创建 epoll 失败时会自动回退。标准 TCP 注册时传入 fd=0，
	// 仅 epoll 分支在成功注册有效 fd 后才能读取首包并返回鉴权结果。
	serverConn, ok := gw[i%2].GetConn(id)
	if !ok {
		c.Close()
		return fmt.Errorf("connection %d missing on gateway", id)
	}
	if activeFD, err := serverConn.FDGuard().WithFD(func(int) error { return nil }); !activeFD || err != nil {
		c.Close()
		return fmt.Errorf("connection %d has no active epoll descriptor, refusing fallback", id)
	}

	return nil
}
func validateStart() bool { return online() == int64(*n) }
func validateEnd() int {
	var valid int
	for i, id := range ids {
		if c, ok := gw[i%2].GetConn(id); ok {
			if sess, ok := c.ActiveSession(time.Now().UnixMilli()); ok && sess.UserID == uint64(i+1) {
				valid++
			}
		}
	}

	return valid
}
func online() int64 { return gw[0].ConnCount() + gw[1].ConnCount() }

func report(tag string) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	fmt.Printf("%s t=%.2f login=%d fail=%d gw=%d/%d unauth=%d close=%d slow=%d ping=%d pong=%d sent=%d ack=%d reject=%d received=%d self=%d dup=%d invalid=%d writeErr=%d GoSysMiB=%d\n", tag, time.Since(origin).Seconds(), ready.Load(), fail.Load(), gw[0].ConnCount(), gw[1].ConnCount(), gw[0].UnauthConnCount()+gw[1].UnauthConnCount(), closed.Load(), gw[0].DroppedSlowConns()+gw[1].DroppedSlowConns(), pings.Load(), pongs.Load(), written.Load(), accepted.Load(), rejected.Load(), received.Load(), self.Load(), dup.Load(), invalid.Load(), writeFail.Load(), m.Sys>>20)
}

const drainLimit = 10 * time.Second

func audit(_ string) bool { return true }
