// 时间轮定时器测试：验证 Set/Reset/Cancel 语义与跨多圈长定时任务不会提前触发。
// 按真实时间推进，纯内存无外部依赖。
package timingwheel

import (
	"sync/atomic"
	"testing"
	"time"
)

// TestWheelSetResetCancel 验证已取消的定时器不触发、Reset 延期后旧期限失效且到期后计数正确。
func TestWheelSetResetCancel(t *testing.T) {
	w := New(20*time.Millisecond, 16)
	w.Start()
	defer w.Stop()

	var fired atomic.Int32
	w.Set("conn-1", 60*time.Millisecond, func() {
		fired.Add(1)
	})
	w.Set("conn-2", 60*time.Millisecond, func() {
		fired.Add(10)
	})

	// Cancel conn-2 before expiry
	if !w.Cancel("conn-2") {
		t.Fatal("expected cancel to succeed")
	}

	// Reset conn-1 to extend deadline
	time.Sleep(35 * time.Millisecond)
	w.Set("conn-1", 80*time.Millisecond, func() {
		fired.Add(1)
	})

	// Should not have fired yet
	time.Sleep(35 * time.Millisecond)
	if fired.Load() != 0 {
		t.Fatalf("expected timer not fired after reset, got %d", fired.Load())
	}

	// Now let it expire
	time.Sleep(100 * time.Millisecond)
	if got := fired.Load(); got != 1 {
		t.Fatalf("expected fired=1, got %d", got)
	}
	if w.Len() != 0 {
		t.Fatalf("expected wheel empty, got %d", w.Len())
	}
}

// TestWheelMultiRound 验证超过单圈时长的定时任务在多圈之后才触发，不会提前回调。
func TestWheelMultiRound(t *testing.T) {
	w := New(10*time.Millisecond, 4) // 1 full rotation = 40ms
	w.Start()
	defer w.Stop()

	done := make(chan struct{})
	start := time.Now()
	w.Set("long-timer", 95*time.Millisecond, func() {
		close(done)
	})

	select {
	case <-done:
		if elapsed := time.Since(start); elapsed < 75*time.Millisecond {
			t.Fatalf("fired too early: %v", elapsed)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("multi-round timer timed out")
	}
}
