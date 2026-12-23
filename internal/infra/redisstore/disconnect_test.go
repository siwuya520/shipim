package redisstore

import (
	"context"
	"encoding/json"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/shipim/shipim/internal/domain"
)

// Start an isolated, empty server so the first EVALSHA has to handle NOSCRIPT.
// This test never flushes or modifies a developer's existing Redis.
func TestDisconnectRedisPipeline(t *testing.T) {
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("redis-server is not installed")
	}
	dir := t.TempDir()
	socket := filepath.Join(dir, "redis.sock")
	cmd := exec.Command(bin, "--port", "0", "--unixsocket", socket, "--save", "", "--appendonly", "no", "--dir", dir)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rdb := redis.NewClient(&redis.Options{Network: "unix", Addr: socket})
	defer rdb.Close()
	for rdb.Ping(ctx).Err() != nil {
		if ctx.Err() != nil {
			t.Fatal("temporary Redis failed to start")
		}
		time.Sleep(10 * time.Millisecond)
	}

	store := NewRouteStore(rdb)
	sub := rdb.Subscribe(ctx, routeChangeChannel)
	defer sub.Close()
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	const n = 512
	events := make([]domain.Session, n)
	pipe := rdb.Pipeline()
	for i := range n {
		id := uint64(i + 1)
		conn := uint64(1<<60) + id
		events[i] = domain.Session{AppID: "app", UserID: id, DeviceID: "phone", GatewayID: "gw", ConnID: conn, Generation: 17}
		r := domain.DeviceRoute{AppID: "app", UserID: id, DeviceID: "phone", GatewayID: "gw", ConnID: conn, Generation: 17}
		switch i % 4 {
		case 1:
			r.ConnID++
		case 2:
			r.Generation++
		case 3:
			r.GatewayID = "gw2"
		}
		r.ConnIDStr = strconv.FormatUint(r.ConnID, 10)
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		pipe.HSet(ctx, userRouteKey("app", id), "phone", raw)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.UnbindDevices(ctx, events); err != nil {
			t.Fatal(err)
		}
	}
	if got := store.RouteGeneration(); got != n/4 {
		t.Fatalf("generation=%d", got)
	}
	if err := rdb.Publish(ctx, routeChangeChannel, "done").Err(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= n; i += 4 {
		want := "done"
		if i < n {
			want = "app|" + strconv.Itoa(i+1) + "|phone"
		}
		msg, err := sub.ReceiveTimeout(ctx, 2*time.Second)
		event, ok := msg.(*redis.Message)
		if err != nil || !ok || event.Payload != want {
			t.Fatalf("notification=%v want=%s err=%v", msg, want, err)
		}
	}
	for i, x := range events {
		exists, err := rdb.HExists(ctx, userRouteKey("app", x.UserID), x.DeviceID).Result()
		if err != nil || exists != (i%4 != 0) {
			t.Fatalf("uid=%d exists=%v err=%v", x.UserID, exists, err)
		}
	}
}
