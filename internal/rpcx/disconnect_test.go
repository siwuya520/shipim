package rpcx

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/disconnect"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/state"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func serveDisconnects(t *testing.T, s *state.Service, intercept grpc.UnaryServerInterceptor) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewGRPCServer(grpc.UnaryInterceptor(intercept))
	RegisterStateServer(srv, s, nil)
	t.Cleanup(srv.Stop)
	go func() { _ = srv.Serve(ln) }()
	return ln.Addr().String()
}

func TestDisconnectSessionsFailover(t *testing.T) {
	roles := allowedRoles("/" + stateServiceName + "/DisconnectSessions")
	if len(roles) != 1 || roles[0] != "gateway" {
		t.Fatal(roles)
	}
	var attempts atomic.Int32
	bad := serveDisconnects(t, nil, func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
		attempts.Add(1)
		return nil, status.Error(codes.Unavailable, "injected")
	})
	s := state.New(state.Config{}, nil, memory.NewRouteStore(), nil)
	defer s.Stop()
	good := serveDisconnects(t, s, func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		attempts.Add(1)
		return next(ctx, req)
	})
	cli, err := NewFailoverStateClient("", bad+","+good)
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	ctx := context.Background()
	e := disconnect.Event{Session: domain.Session{GatewayID: "gw", ConnID: 1, UserID: 1, DeviceID: "p", Generation: 1}}
	if err := cli.DisconnectSessions(ctx, []disconnect.Event{e}); err != nil || attempts.Load() != 2 {
		t.Fatalf("attempts=%d err=%v", attempts.Load(), err)
	}
	if err := cli.DisconnectSessions(ctx, make([]disconnect.Event, 513)); status.Code(err) != codes.InvalidArgument || attempts.Load() != 3 {
		t.Fatalf("oversized batch: attempts=%d err=%v", attempts.Load(), err)
	}
}

// Rebind before the old Gateway's report arrives on a different State.
// All old timers must run, including those whose route has already moved.
func TestDisconnectSessionsBurst(t *testing.T) {
	if testing.Short() {
		t.Skip("30k disconnect events")
	}
	const n, online = 10000, 100000
	for _, reconnect := range []int{0, n / 2, n} {
		t.Run(fmt.Sprint(reconnect), func(t *testing.T) {
			ctx := context.Background()
			store := memory.NewRouteStore()
			s := state.New(state.Config{ReconnectLease: 50 * time.Millisecond, WheelTickInterval: 5 * time.Millisecond}, nil, store, nil)
			defer s.Stop()
			var calls atomic.Int32
			addr := serveDisconnects(t, s, func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
				calls.Add(1)
				return next(ctx, req)
			})
			cli, err := NewFailoverStateClient("", addr)
			if err != nil {
				t.Fatal(err)
			}
			defer cli.Close()
			events := make([]disconnect.Event, n)
			ids := make([]uint64, online)
			for i := range online {
				id := uint64(i + 1)
				ids[i] = id
				r := domain.DeviceRoute{AppID: "app", UserID: id, DeviceID: "p", GatewayID: "old", ConnID: id}
				res, err := store.BindOrReuseSession(ctx, r, 0)
				if err != nil {
					t.Fatal(err)
				}
				if i >= n {
					continue // 其余九万条在线路由应保持不变。
				}
				events[i].Session = domain.Session{AppID: "app", UserID: id, DeviceID: "p", GatewayID: "old", ConnID: id, Generation: res.Generation}
				if i < reconnect {
					r.GatewayID, r.ConnID = "new", id+n
					if _, err := store.BindOrReuseSession(ctx, r, id); err != nil {
						t.Fatal(err)
					}
				}
			}
			q := disconnect.New("test", 4, cli.DisconnectSessions)
			start := time.Now()
			for _, e := range events {
				e.AtMs = start.UnixMilli()
				q.Push(e)
			}
			q.Stop()
			if q.Stats().Completed != n || calls.Load() >= n {
				t.Fatalf("rpc=%d queue=%+v", calls.Load(), q.Stats())
			}
			for s.CleanupStats().Completed < n && time.Since(start) < 5*time.Second {
				time.Sleep(5 * time.Millisecond)
			}
			st := s.CleanupStats()
			if st.Completed != n || st.Failed+st.Dropped != 0 {
				t.Fatal(st)
			}
			got, err := store.BatchGetUserRoutes(ctx, "app", ids)
			if err != nil || len(got) != online-n+reconnect {
				t.Fatalf("live=%d want=%d err=%v", len(got), online-n+reconnect, err)
			}
			for _, id := range ids[n:] {
				r := got[id]
				if len(r) != 1 || r[0].ConnID != id || r[0].GatewayID != "old" {
					t.Fatalf("changed unrelated route for uid=%d: %+v", id, r)
				}
			}
			for _, id := range ids[:reconnect] {
				r := got[id]
				if len(r) != 1 || r[0].ConnID != id+n || r[0].GatewayID != "new" {
					t.Fatalf("lost new route for uid=%d: %+v", id, r)
				}
			}
			t.Logf("rpc=%d live=%d cleanup=%+v elapsed=%s", calls.Load(), len(got), st, time.Since(start))
		})
	}
}
