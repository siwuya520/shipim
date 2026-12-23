package gateway

import (
	"context"
	"time"

	"github.com/shipim/shipim/internal/disconnect"
)

type BatchDisconnectControl interface {
	DisconnectSessions(context.Context, []disconnect.Event) error
}

func (g *Gateway) DisconnectStats() disconnect.Stats { return g.disconnects.Stats() }

func (g *Gateway) reportDisconnects(ctx context.Context, batch []disconnect.Event) error {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	cb, bulk := g.cb.(BatchDisconnectControl)
	full := batch[:0]
	for _, event := range batch {
		if err := ctx.Err(); err != nil {
			return err
		}
		s := event.Session
		// 旧 BindUser 路径只有 UID，不能让一条不完整记录导致整批 RPC 被拒。
		if s.UserID == 0 || s.DeviceID == "" || s.Generation == 0 || s.GatewayID == "" {
			g.cb.OnDisconnect(ctx, g, s.ConnID)
		} else if bulk {
			full = append(full, event)
		} else if legacy, ok := g.cb.(SessionDisconnectControl); ok {
			legacy.OnDisconnectSession(ctx, g, s)
		} else {
			g.cb.OnDisconnect(ctx, g, s.ConnID)
		}
	}
	if len(full) > 0 {
		return cb.DisconnectSessions(ctx, full)
	}
	return ctx.Err()
}
