// State 控制面会话隔离测试：验证两台网关产生相同数值 ConnID 时按 (GatewayID, ConnID) 复合主键隔离，
// 一侧断线不影响另一侧续租。用内存 RouteStore，无外部依赖。
package state_test

import (
	"context"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/state"
)

// TestMultiGatewaySameConnIDIsolation 验证源码审查 P1：
// 即便两台独立网关意外产生了数值相同的 ConnID，State 仍按 (GatewayID, ConnID) 复合主键严格隔离两条会话，互不覆盖或误清理。
func TestMultiGatewaySameConnIDIsolation(t *testing.T) {
	ctx := context.Background()
	routes := memory.NewRouteStore()
	st := state.New(state.Config{
		ReconnectLease:  2 * time.Second,
		SessionLeaseTTL: 10 * time.Second,
	}, &memory.TokenAuth{}, routes, nil)
	defer st.Stop()

	const collidingConnID = uint64(424242)

	ack1, sess1, err := st.HandleVerify(ctx, "gw-1", collidingConnID, domain.VerifyReq{
		AppID: "gourmet", UserID: 1001, DeviceID: "ios", Token: "tok:1001",
	})
	if err != nil || ack1.Code != 0 || sess1.UserID != 1001 {
		t.Fatalf("gw-1 verify failed: %+v %v", ack1, err)
	}

	ack2, sess2, err := st.HandleVerify(ctx, "gw-2", collidingConnID, domain.VerifyReq{
		AppID: "gourmet", UserID: 1002, DeviceID: "android", Token: "tok:1002",
	})
	if err != nil || ack2.Code != 0 || sess2.UserID != 1002 {
		t.Fatalf("gw-2 verify failed: %+v %v", ack2, err)
	}

	// gw-1 上的 collidingConnID 断线并超时回收，绝不能影响 gw-2 上同 ConnID 的用户 1002！
	st.HandleDisconnect(ctx, "gw-1", collidingConnID)
	res2, err := st.HandleRenewSessions(ctx, "gw-2", []domain.SessionLeaseItem{{
		AppID: "gourmet", ConnID: collidingConnID, UserID: 1002, DeviceID: "android", Generation: ack2.Generation,
	}})
	if err != nil || len(res2.RevokedConnIDs) != 0 {
		t.Fatalf("expected gw-2 session intact when gw-1 same-ConnID disconnects, got res=%+v err=%v", res2, err)
	}
}
