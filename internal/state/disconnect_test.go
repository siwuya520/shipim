package state

import (
	"context"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/disconnect"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/memory"
)

type blockedRoutes struct {
	domain.RouteStore
	started chan struct{}
	release chan struct{}
}

func (r *blockedRoutes) UnbindDevices(ctx context.Context, items []domain.Session) error {
	r.started <- struct{}{}
	select {
	case <-r.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	for _, x := range items {
		if err := r.UnbindDevice(ctx, x.AppID, x.UserID, x.DeviceID, x.GatewayID, x.ConnID, x.Generation); err != nil {
			return err
		}
	}
	return nil
}

func TestDisconnectDelayedAndBlockedCleanup(t *testing.T) {
	ctx := context.Background()
	store := &blockedRoutes{memory.NewRouteStore(), make(chan struct{}, 2), make(chan struct{})}
	s := New(Config{WheelTickInterval: time.Millisecond, ReconnectLease: 10 * time.Second}, &memory.TokenAuth{}, store, nil)
	defer s.Stop()
	req := domain.VerifyReq{AppID: "app", UserID: 1, DeviceID: "phone", Token: "tok:1"}
	ack, old, err := s.HandleVerify(ctx, "g", 7, req)
	if err != nil || ack.Code != 0 {
		t.Fatalf("%+v %v", ack, err)
	}

	// An earlier generation with the same key must not put this session in grace.
	stale := old
	stale.Generation++
	s.HandleDisconnectSession(ctx, stale)
	if _, ok := s.getActiveSession(sessionKey{"g", 7}); !ok {
		t.Fatal("stale hint deactivated the current connection")
	}
	// 10s already elapsed on Gateway. A duplicate must not reset the deadline.
	if err := s.HandleDisconnects(ctx, []disconnect.Event{{Session: old, AtMs: 1}}, 10001); err != nil {
		t.Fatal(err)
	}
	s.HandleDisconnectSession(ctx, old)
	select {
	case <-store.started:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("queued time or retry extended grace")
	}

	ticked := make(chan struct{})
	s.wheel.Set("probe", 2*time.Millisecond, func() { close(ticked) })
	select {
	case <-ticked:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("blocked route cleanup stalled timing wheel")
	}
	ack, current, err := s.HandleVerify(ctx, "g2", 8, req)
	if err != nil || ack.Code != 0 {
		t.Fatalf("%+v %v", ack, err)
	}
	close(store.release)
	s.Stop()
	routes, err := store.GetUserRoutes(ctx, "app", 1)
	if err != nil || len(routes) != 1 || routes[0].ConnID != current.ConnID || routes[0].Generation != current.Generation || s.CleanupStats().Completed != 1 {
		t.Fatalf("routes=%+v stats=%+v err=%v", routes, s.CleanupStats(), err)
	}
}
