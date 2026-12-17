package redisstore

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/shipim/shipim/internal/domain"
)

func TestGuildDirectoryEpochSequenceAndExpiry(t *testing.T) {
	if os.Getenv("SHIPIM_REAL_INFRA") != "1" {
		t.Skip("requires real Redis")
	}
	ctx := context.Background()
	db := redis.NewClient(&redis.Options{Addr: os.Getenv("SHIPIM_REDIS_ADDR")})
	defer db.Close()
	routes := NewRouteStore(db)
	id := fmt.Sprintf("gw-%d", time.Now().UnixNano())
	k := domain.NewConvKey(id, "g:1")
	ep, err := routes.OpenGuildGateway(ctx, id, "boot-1")
	if err != nil {
		t.Fatal(err)
	}
	u := domain.GuildRouteUpdate{ConvKey: k, GatewayID: id, BootID: "boot-1", Epoch: ep, Sequence: 1, Present: true, MemberVersion: 42}
	update := func() {
		t.Helper()
		if err := routes.UpdateGuildRoute(ctx, u); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(n int) {
		t.Helper()
		ids, err := routes.GuildGateways(ctx, k)
		if err != nil || len(ids) != n || (n > 0 && ids[0] != id) {
			t.Fatalf("directory %v, want %d: %v", ids, n, err)
		}
	}
	expectReady := func(version uint64, want bool) {
		t.Helper()
		ids, err := routes.GuildReadyGateways(ctx, k, version)
		if err != nil || (len(ids) > 0) != want || (want && (len(ids) != 1 || ids[0] != id)) {
			t.Fatalf("readiness at %d: %v %v", version, ids, err)
		}
	}

	update()
	expect(1)
	expectReady(42, true)
	expectReady(41, false)
	if ids, err := routes.GuildGateways(ctx, domain.NewConvKey("other-"+id, "g:1")); err != nil || len(ids) != 0 {
		t.Fatal(ids, err)
	}
	u.Sequence = 3
	u.Present = false
	update()
	u.Sequence = 2
	u.Present = true
	update()
	expect(0)
	u.Sequence = 4
	update()
	expect(1)
	next, err := routes.OpenGuildGateway(ctx, id, "boot-2")
	if err != nil || next <= ep {
		t.Fatal(next, err)
	}
	expect(0)
	expectReady(42, false)
	old, err := routes.OpenGuildGateway(ctx, id, "boot-1")
	if err != nil || old != ep {
		t.Fatal(old, err)
	}
	if err := routes.UpdateGuildRoute(ctx, u); err == nil {
		t.Fatal("retired process renewed")
	}
	u.Epoch = next
	u.BootID = "boot-2"
	u.Sequence = 1
	update()
	expect(1)
	// Advance just this fixture's lease to the past on the Redis clock.
	if err := db.ZAdd(ctx, guildKeys(k)[3], redis.Z{Score: 1, Member: id}).Err(); err != nil {
		t.Fatal(err)
	}
	expect(0)
	expectReady(42, false)
	update()
	expect(0)
	u.Sequence++
	update()
	expect(1)
	expectReady(42, true)
	u.Sequence++
	u.MemberVersion = 0 // retained for draining old pushes, not ready for activation
	update()
	expect(1)
	expectReady(42, false)
}
