// etcd 服务注册发现测试：验证真实 etcd 下租约被撤销后能自动重注册，以及 watch 被 compact 后能全量 relist 对账。
// 需 SHIPIM_REAL_INFRA=1 与 SHIPIM_ETCD_ENDPOINTS，依赖隔离的 etcd 实例，否则跳过。
package etcdreg

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// realRegistry 在环境变量开启时连接真实 etcd 并挂上超时与清理，否则跳过。
func realRegistry(t *testing.T) (*Registry, context.Context) {
	t.Helper()
	if os.Getenv("SHIPIM_REAL_INFRA") != "1" {
		t.Skip("requires the isolated real-infrastructure test stack")
	}
	r, err := NewRegistry(strings.Split(os.Getenv("SHIPIM_ETCD_ENDPOINTS"), ","), "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return r, ctx
}

func TestRealWorkerNodeLeaseRejectsDuplicateAndStopsAfterRevocation(t *testing.T) {
	r, ctx := realRegistry(t)
	const nodeID = 1001
	owner, err := r.ClaimWorkerNode(ctx, nodeID, "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Release()
	if !owner.Valid() {
		t.Fatal("new owner cannot use its node ID")
	}

	duplicate, err := r.ClaimWorkerNode(ctx, nodeID, "worker-b")
	if err == nil {
		duplicate.Release()
		t.Fatal("a different service ID claimed the same node ID")
	}
	if !strings.Contains(err.Error(), "already in use") {
		t.Fatalf("unexpected error for duplicate node ID: %v", err)
	}

	key := fmt.Sprintf("%ssnowflake/worker/%d", ServicesPrefix, nodeID)
	claim, err := r.cli.Get(ctx, key)
	if err != nil || len(claim.Kvs) != 1 || string(claim.Kvs[0].Value) != "worker-a" {
		t.Fatalf("duplicate claim affected the original owner: %+v, %v", claim, err)
	}
	if _, err := r.cli.Revoke(ctx, clientv3.LeaseID(claim.Kvs[0].Lease)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-owner.Done():
	case <-ctx.Done():
		t.Fatal("worker did not stop renewing after losing its node ID")
	}
	if owner.Valid() {
		t.Fatal("worker can still use IDs after losing its lease")
	}

	replacement, err := r.ClaimWorkerNode(ctx, nodeID, "worker-b")
	if err != nil {
		t.Fatalf("replacement could not claim the released node ID: %v", err)
	}
	defer replacement.Release()
	if !replacement.Valid() {
		t.Fatal("replacement cannot use its node ID")
	}
}

// TestRealRegistryRestoresRevokedLease 验证手动 Revoke 租约后注册键自动挂上新租约。
func TestRealRegistryRestoresRevokedLease(t *testing.T) {
	r, ctx := realRegistry(t)
	ep := domain.ServiceEndpoint{Role: fmt.Sprintf("lease-test-%d", time.Now().UnixNano()), SvcID: "worker", RPCAddr: "127.0.0.1:9000"}
	stop, err := r.RegisterServiceEndpoint(ctx, ep, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	key := r.serviceEndpointKey(ep.Role, ep.SvcID)
	first, err := r.cli.Get(ctx, key)
	if err != nil || len(first.Kvs) != 1 {
		t.Fatalf("initial registration: %+v, %v", first, err)
	}
	lease := first.Kvs[0].Lease
	if _, err := r.cli.Revoke(ctx, clientv3.LeaseID(lease)); err != nil {
		t.Fatal(err)
	}
	for ctx.Err() == nil {
		current, err := r.cli.Get(ctx, key)
		if err == nil && len(current.Kvs) == 1 && current.Kvs[0].Lease != lease {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("endpoint did not acquire a new lease")
}

// TestRealRegistryRelistsAfterCompactedWatch 验证 watch 期间发生 compact 后仍能全量 relist 补齐快照与增量事件。
func TestRealRegistryRelistsAfterCompactedWatch(t *testing.T) {
	r, ctx := realRegistry(t)
	role := fmt.Sprintf("watch-test-%d", time.Now().UnixNano())
	put := func(id string) {
		t.Helper()
		value, err := json.Marshal(domain.ServiceEndpoint{Role: role, SvcID: id, RPCAddr: "127.0.0.1:9000"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.cli.Put(ctx, r.serviceEndpointKey(role, id), string(value)); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"old", "new"} {
		defer func() { _, _ = r.cli.Delete(ctx, r.serviceEndpointKey(role, id)) }()
	}
	put("old")
	listed := make(chan struct{})
	resume := make(chan struct{}, 1)
	defer func() {
		select {
		case resume <- struct{}{}:
		default:
		}
	}()
	changes := make(chan string, 10)
	type watchResult struct {
		stop func()
		err  error
	}
	ready := make(chan watchResult, 1)
	go func() {
		stop, err := r.WatchServiceEndpoints(ctx, role, func(ep domain.ServiceEndpoint) {
			if ep.SvcID == "old" {
				close(listed)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			} else {
				changes <- "+" + ep.SvcID
			}
		}, func(id string) { changes <- "-" + id })
		ready <- watchResult{stop, err}
	}()
	select {
	case <-listed:
	case result := <-ready:
		t.Fatalf("watch ended before taking its snapshot: %v", result.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := r.cli.Delete(ctx, r.serviceEndpointKey(role, "old")); err != nil {
		t.Fatal(err)
	}
	put("new")
	state, err := r.cli.Get(ctx, r.serviceEndpointKey(role, "new"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.cli.Compact(ctx, state.Header.Revision); err != nil {
		t.Fatal(err)
	}
	resume <- struct{}{}
	result := <-ready
	if result.err != nil {
		t.Fatal(result.err)
	}
	defer result.stop()
	seen := make(map[string]bool)
	for !seen["-old"] || !seen["+new"] {
		select {
		case change := <-changes:
			seen[change] = true
		case <-ctx.Done():
			t.Fatalf("watch did not reconcile its snapshot: %v", seen)
		}
	}
}
