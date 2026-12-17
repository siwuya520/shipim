// 网关调度器测试：验证按剩余连接数与出口带宽加权选主、满载节点过滤、故障转移候选去重，
// 以及亲和性与并发读写安全。纯内存实现，无外部依赖。
package navigator

import (
	"sync"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
)

// TestBandwidthWeightedSchedulingAndFailoverCandidate 验证带宽加权偏好、满载节点过滤且故障转移候选为主节点之外的实例。
func TestBandwidthWeightedSchedulingAndFailoverCandidate(t *testing.T) {
	sched := NewScheduler()
	now := time.Now()
	sched.nowFn = func() time.Time { return now }

	// gw-1: 2000 remaining conns, idle egress -> weight ~2000
	sched.ReportNode(domain.GatewayNode{
		SvcID: "gw-1", AppID: "gourmet", Addr: "10.0.0.1:9000", Protocol: "tcp", Zone: "zone-a",
		ConnNum: 8000, MaxConn: 10000, EgressBps: 0, SafeEgressBudget: 100_000_000, ReportedAt: now,
	})
	// gw-2: 6000 remaining conns, 90% egress saturated -> weight ~600
	sched.ReportNode(domain.GatewayNode{
		SvcID: "gw-2", AppID: "gourmet", Addr: "10.0.0.2:9000", Protocol: "tcp", Zone: "zone-b",
		ConnNum: 4000, MaxConn: 10000, EgressBps: 90_000_000, SafeEgressBudget: 100_000_000, ReportedAt: now,
	})
	// gw-3: full capacity -> must be filtered out
	sched.ReportNode(domain.GatewayNode{
		SvcID: "gw-3", AppID: "gourmet", Addr: "10.0.0.3:9000", Protocol: "tcp", Zone: "zone-c",
		ConnNum: 10000, MaxConn: 10000, EgressBps: 0, SafeEgressBudget: 100_000_000, ReportedAt: now,
	})

	counts := map[string]int{}
	for i := 0; i < 1000; i++ {
		cands, ttl, err := sched.Dispatch(DispatchReq{AppID: "gourmet", Protocol: "tcp"})
		if err != nil {
			t.Fatalf("dispatch error: %v", err)
		}
		if ttl == 0 || len(cands) != 2 {
			t.Fatalf("expected 2 distinct candidates and ttl>0, got len=%d ttl=%d", len(cands), ttl)
		}
		if cands[0].SvcID == cands[1].SvcID {
			t.Fatalf("failover candidate must be a distinct instance: %+v", cands)
		}
		if cands[0].SvcID == "gw-3" || cands[1].SvcID == "gw-3" {
			t.Fatalf("full gateway gw-3 must not be selected")
		}
		counts[cands[0].SvcID]++
	}
	// gw-1 (~2000) should receive significantly more primary selections than saturated gw-2 (~600)
	if counts["gw-1"] <= counts["gw-2"]*2 {
		t.Fatalf("expected bandwidth-weighted preference for gw-1, got counts=%v", counts)
	}
}

// TestAffinityAndConcurrentUpdates 验证 PreferSvcID 亲和命中，以及并发派发与节点上报不 panic、不损坏状态。
func TestAffinityAndConcurrentUpdates(t *testing.T) {
	sched := NewScheduler()
	now := time.Now()
	sched.nowFn = func() time.Time { return now }

	sched.ReportNode(domain.GatewayNode{
		SvcID: "gw-a", AppID: "app1", Addr: "127.0.0.1:9001", Protocol: "tcp", Zone: "z1",
		ConnNum: 100, MaxConn: 1000, ReportedAt: now,
	})
	sched.ReportNode(domain.GatewayNode{
		SvcID: "gw-b", AppID: "app1", Addr: "127.0.0.1:9002", Protocol: "tcp", Zone: "z2",
		ConnNum: 100, MaxConn: 1000, ReportedAt: now,
	})

	cands, _, err := sched.Dispatch(DispatchReq{AppID: "app1", Protocol: "tcp", PreferSvcID: "gw-b"})
	if err != nil || cands[0].SvcID != "gw-b" {
		t.Fatalf("expected affinity hit gw-b, got %+v err=%v", cands, err)
	}

	// Verify lock-free concurrent reads and writes do not panic or corrupt state
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_, _, _ = sched.Dispatch(DispatchReq{AppID: "app1", Protocol: "tcp"})
			}
		}()
	}
	for i := 0; i < 100; i++ {
		sched.ReportNode(domain.GatewayNode{
			SvcID: "gw-a", AppID: "app1", Addr: "127.0.0.1:9001", Protocol: "tcp", Zone: "z1",
			ConnNum: int64(i), MaxConn: 1000, EgressBps: int64(i * 1000), SafeEgressBudget: 1_000_000, ReportedAt: now,
		})
	}
	wg.Wait()
}
