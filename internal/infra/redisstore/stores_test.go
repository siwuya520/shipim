// Redis 路由存储测试：验证 Redis 不可达时续租错误向上冒泡而不误判为踢线，以及旧代数续租不能覆盖新登录路由。
// 前者用不可达地址模拟瞬断，后者用内存 RouteStore，均不依赖真实 Redis。
package redisstore_test

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/memory"
	"github.com/shipim/shipim/internal/infra/redisstore"
)

// TestRedisRenewDeviceLeasesPropagatesTransportErrorInsteadOfRevoking 验证续租错误处理：
// 当 Redis 不可达或写入失败时，RenewDeviceLeases 必须返回非 nil error 且 revoked 为空，
// 绝不能将网络错误误判为“路由不存在”导致 Gateway 批量误踢在线连接或虚假延期。
func TestRedisRenewDeviceLeasesPropagatesTransportErrorInsteadOfRevoking(t *testing.T) {
	// 指向本地未监听端口模拟 Redis 瞬断
	rdb := redis.NewClient(&redis.Options{
		Addr:        "127.0.0.1:1",
		DialTimeout: 30 * time.Millisecond,
		MaxRetries:  0,
	})
	defer rdb.Close()

	store := redisstore.NewRouteStore(rdb)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	revoked, err := store.RenewDeviceLeases(ctx, "gw-1", []domain.SessionLeaseItem{
		{ConnID: 1001, UserID: 42, DeviceID: "ios", Generation: 1},
	}, time.Now().Add(30*time.Second).UnixMilli())
	if err == nil {
		t.Fatal("expected RenewDeviceLeases to return transport error when Redis is unreachable")
	}
	if len(revoked) != 0 {
		t.Fatalf("expected zero revoked conns on Redis transport error, got %v", revoked)
	}
}

// TestConcurrentReloginNeverClobberedByStaleLeaseRenew 验证会话续租原子性：
// 旧连接上报续租请求时，若同设备已重登升至新代数 Generation=2，旧续租必须返回 revoked 且绝不把新路由倒退覆盖回 Generation=1。
func TestConcurrentReloginNeverClobberedByStaleLeaseRenew(t *testing.T) {
	ctx := context.Background()
	routes := memory.NewRouteStore()

	// 1. 旧连接登录 gw-1 (Generation=1)
	gen1, _, err := routes.SwapDevice(ctx, domain.DeviceRoute{
		AppID: "gourmet", UserID: 888, DeviceID: "ios", GatewayID: "gw-1", ConnID: 111,
		LeaseUntilMs: 1000,
	})
	if err != nil || gen1 != 1 {
		t.Fatalf("initial SwapDevice failed: gen=%d err=%v", gen1, err)
	}

	// 2. 同设备在 gw-2 重登（Generation=2），发生在 gw-1 旧连接续租写回之前
	gen2, prev, err := routes.SwapDevice(ctx, domain.DeviceRoute{
		AppID: "gourmet", UserID: 888, DeviceID: "ios", GatewayID: "gw-2", ConnID: 222,
		LeaseUntilMs: 5000000000000,
	})
	if err != nil || gen2 != 2 || prev == nil || prev.ConnID != 111 {
		t.Fatalf("relogin SwapDevice failed: gen=%d prev=%+v err=%v", gen2, prev, err)
	}

	// 3. gw-1 携带旧快照 (ConnID=111, Generation=1) 请求续租 -> 必须被识别为失效且绝不能覆盖 gw-2 的新路由！
	revoked, err := routes.RenewDeviceLeases(ctx, "gw-1", []domain.SessionLeaseItem{
		{AppID: "gourmet", ConnID: 111, UserID: 888, DeviceID: "ios", Generation: gen1},
	}, 9999999999999)
	if err != nil {
		t.Fatalf("RenewDeviceLeases err: %v", err)
	}
	if len(revoked) != 1 || revoked[0] != 111 {
		t.Fatalf("expected old conn 111 in revoked list, got %v", revoked)
	}

	cur, err := routes.GetUserRoutes(ctx, "gourmet", 888)
	if err != nil || len(cur) != 1 || cur[0].GatewayID != "gw-2" || cur[0].ConnID != 222 || cur[0].Generation != 2 {
		t.Fatalf("new route on gw-2 must remain untouched! got %+v err=%v", cur, err)
	}
}
