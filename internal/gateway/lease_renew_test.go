//go:build linux

// Gateway 会话租约续期测试（仅 Linux）：验证 renewOnce 按批大小分片续租、单批失败被隔离不影响其余批。
// 用 net.Pipe 模拟连接与 stub State 控制面，纯内存无外部依赖。
package gateway

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
)

// stubRenewStateControl 是 State 控制面的桩，按调用序号控制批量失败与撤销，模拟续租 RPC 结果。
type stubRenewStateControl struct {
	mu          sync.Mutex
	batchSizes  []int
	failBatchNo int // 1-based; 0 = never fail
	revokeFirst bool
	leaseUntil  int64
}

func (s *stubRenewStateControl) VerifySession(context.Context, *Gateway, uint64, domain.VerifyReq) (domain.VerifyAck, domain.Session, error) {
	return domain.VerifyAck{}, domain.Session{}, nil
}

func (s *stubRenewStateControl) ReconnectSession(context.Context, *Gateway, uint64, domain.ReconnectReq) (domain.VerifyAck, domain.Session, error) {
	return domain.VerifyAck{}, domain.Session{}, nil
}

func (s *stubRenewStateControl) OnDisconnect(context.Context, *Gateway, uint64) {}

func (s *stubRenewStateControl) RenewSessions(_ context.Context, _ *Gateway, items []domain.SessionLeaseItem) (domain.RenewSessionsResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batchSizes = append(s.batchSizes, len(items))
	callNo := len(s.batchSizes)
	if s.failBatchNo > 0 && callNo == s.failBatchNo {
		return domain.RenewSessionsResult{}, errors.New("injected batch renew error")
	}
	res := domain.RenewSessionsResult{LeaseUntilMs: s.leaseUntil}
	if s.revokeFirst && callNo == 1 && len(items) > 0 {
		res.RevokedConnIDs = []uint64{items[0].ConnID}
	}
	return res, nil
}

// TestGatewayRenewOnceBatchesAndIsolatesErrors 验证 5 条连接按 [2,2,1] 分批，第 2 批失败时其余 3 条仍完成续租。
func TestGatewayRenewOnceBatchesAndIsolatesErrors(t *testing.T) {
	nowMs := time.Now().UnixMilli()
	newLeaseMs := nowMs + 60_000
	ctrl := &stubRenewStateControl{
		failBatchNo: 2, // 第 2 批失败，第 1、3 批仍应正常完成续租
		leaseUntil:  newLeaseMs,
	}

	gw := New(Config{
		SvcID:               "gw-batch-test",
		LeaseRenewInterval:  20 * time.Millisecond,
		LeaseRenewBatchSize: 2,
	}, ctrl)
	defer gw.Stop()

	var conns []*Conn
	var peers []net.Conn
	defer func() {
		for _, p := range peers {
			_ = p.Close()
		}
	}()

	for i := 0; i < 5; i++ {
		c1, c2 := net.Pipe()
		peers = append(peers, c2)
		c, err := gw.registerConn(c1, 0)
		if err != nil {
			t.Fatalf("registerConn %d failed: %v", i, err)
		}
		c.SetSession(domain.Session{
			AppID:        "gourmet",
			UserID:       uint64(1000 + i),
			DeviceID:     "dev-1",
			ConnID:       c.ID(),
			Generation:   1,
			LeaseUntilMs: nowMs + 5_000,
		})
		conns = append(conns, c)
	}

	gw.renewOnce()

	ctrl.mu.Lock()
	sizes := append([]int(nil), ctrl.batchSizes...)
	ctrl.mu.Unlock()

	if len(sizes) != 3 || sizes[0] != 2 || sizes[1] != 2 || sizes[2] != 1 {
		t.Fatalf("expected 3 batches of sizes [2 2 1], got %v", sizes)
	}

	renewed := 0
	for _, c := range conns {
		if c.SessionSnapshot().LeaseUntilMs == newLeaseMs {
			renewed++
		}
	}
	// 5 条连接中第 2 批（2 条）失败，其余 3 条（第 1 批 2 条 + 第 3 批 1 条）均应成功续租
	if renewed != 3 {
		t.Fatalf("expected 3 connections renewed despite batch #2 failure, got %d", renewed)
	}
}
