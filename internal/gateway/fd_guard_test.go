//go:build linux

// Gateway FDGuard 防串流测试（仅 Linux/epoll）：验证 64 位 ConnID 在事件高低位槽中无损编解码，
// 以及 fd 解绑后内核复用同一整数 fd 时，旧连接在途操作次数为 0、陈旧事件不会命中新连接。
// 纯内存并发模拟，不启动真实 epoll 或外部服务。
package gateway_test

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/pkg/snowflake"
)

// TestFDGuardAndConnIDEventPreventsFDReuseCrossTalk 验证故障注入验收清单 #10：
//  1. 64 位 Snowflake ConnID 在 EpollEvent(Fd, Pad) 高低 32 位有符号槽中 100% 无损编解码（消除 fdToConn）；
//  2. 连接关闭（DetachAndInvalidate）后，即使内核立即将同一整数 FD 复用给新连接，旧连接在途协程对原 FD 的 Read/MOD 调用次数严格为 0；
//  3. 已从 epoll 返回的旧事件因携带旧 ConnID，绝不可能命中复用该 FD 的新连接。
func TestFDGuardAndConnIDEventPreventsFDReuseCrossTalk(t *testing.T) {
	idGen := snowflake.New(511)
	samples := []uint64{
		1,
		0x7fffffff,
		0x80000000,
		0xffffffff,
		0x8000000180000002,
		0xffffffffffffffff,
		uint64(idGen.Next()),
		uint64(idGen.Next()),
	}
	for _, orig := range samples {
		lo, hi := gateway.EncodeConnIDEvent(orig)
		got := gateway.DecodeConnIDEvent(lo, hi)
		if got != orig {
			t.Fatalf("64-bit ConnID roundtrip mismatch: orig=%#x lo=%d hi=%d got=%#x", orig, lo, hi, got)
		}
	}

	// 模拟内核复用同一个整数 fd=42：并发读协程 + 并发关闭 + 立即复用给新连接
	for round := 0; round < 200; round++ {
		const sharedFD = 42
		oldConnID := uint64(100000 + round*2)
		newConnID := uint64(100000 + round*2 + 1)

		var detached atomic.Bool
		var postCloseTouches atomic.Int64

		oldGuard := gateway.NewFDGuard(sharedFD)
		err := oldGuard.RegisterAndBind(
			func(fd int) error { return nil },
			func(fd int) {
				if fd != sharedFD {
					t.Errorf("unexpected fd in detach: %d", fd)
				}
				detached.Store(true)
			},
		)
		if err != nil {
			t.Fatalf("RegisterAndBind failed: %v", err)
		}

		// 新连接立即复用同一个整数 fd=42，但注册在全新的 ConnID 下
		conns := map[uint64]*gateway.FDGuard{
			oldConnID: oldGuard,
		}
		var mapMu sync.RWMutex

		var wg sync.WaitGroup
		for w := 0; w < 8; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 50; i++ {
					_, _ = oldGuard.WithFD(func(fd int) error {
						if detached.Load() || fd != sharedFD {
							postCloseTouches.Add(1)
						}
						return nil
					})
				}
			}()
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			oldGuard.DetachAndInvalidate()
			mapMu.Lock()
			delete(conns, oldConnID)
			conns[newConnID] = gateway.NewFDGuard(sharedFD)
			mapMu.Unlock()
		}()

		wg.Wait()

		if !detached.Load() {
			t.Fatalf("round %d: expected EPOLL_CTL_DEL detach hook invoked", round)
		}
		if touches := postCloseTouches.Load(); touches != 0 {
			t.Fatalf("round %d: detected %d illegal FD operations after DetachAndInvalidate!", round, touches)
		}

		// 模拟 EpollWait 已取出的旧批次事件晚到：按事件内编码的 oldConnID 查找，绝不误触 newConnID
		evLo, evHi := gateway.EncodeConnIDEvent(oldConnID)
		targetID := gateway.DecodeConnIDEvent(evLo, evHi)
		mapMu.RLock()
		hit := conns[targetID]
		mapMu.RUnlock()
		if hit != nil {
			t.Fatalf("stale epoll event for oldConnID=%d must not resolve to new connection reusing fd=%d", oldConnID, sharedFD)
		}
	}
}
