//go:build linux

package gateway

import (
	"context"
	"sync"
	"testing"

	"github.com/shipim/shipim/internal/disconnect"
	"github.com/shipim/shipim/internal/domain"
)

type recordingState struct {
	stubRenewStateControl
	events map[uint64]bool
}

func (r *recordingState) DisconnectSessions(ctx context.Context, events []disconnect.Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range events {
		x := e.Session
		r.events[x.ConnID] = x.GatewayID == "g" && x.Generation == 17 && e.AtMs > 0 && !r.events[x.ConnID]
	}
	return ctx.Err()
}

func TestGatewayDisconnectDrain(t *testing.T) {
	const count = 10000
	ctrl := &recordingState{events: make(map[uint64]bool)}
	g := New(Config{SvcID: "g", MaxConn: count + 1}, ctrl)
	defer g.Stop()
	var all []*Conn
	for i := range count + 1 {
		c, err := g.registerConn(nil, -1)
		if err != nil {
			t.Fatal(err)
		}
		if i == count {
			break // Keep one unauthenticated connection.
		}
		c.SetSession(domain.Session{UserID: uint64(i + 1), DeviceID: "ios", Generation: 17})
		all = append(all, c)
	}
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := i; j < len(all); j += 8 {
				all[j].Close()
			}
		})
	}
	g.Stop()
	wg.Wait()
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	st := g.DisconnectStats()
	if len(ctrl.events) != count || st.Completed != count || st.Dropped+st.Failed != 0 || st.Batches >= count {
		t.Fatalf("events=%d stats=%+v", len(ctrl.events), st)
	}
	for _, c := range all {
		if !ctrl.events[c.ID()] {
			t.Fatalf("bad disconnect identity %d", c.ID())
		}
	}
	t.Logf("Gateway concurrent shutdown: %+v", st)
}
