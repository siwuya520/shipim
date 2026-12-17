// 协议帧编解码测试：验证 LTV 帧在 TCP 粘包/拆包下的增量解码，以及非法长度、超长帧的明确拒绝。
// 纯内存编解码，无外部依赖。
package protocol

import (
	"bytes"
	"errors"
	"testing"
)

// TestEncodeAndIncrementalDecode 验证任意分块喂入字节流均能正确还原全部帧，且解码器无残留缓冲。
func TestEncodeAndIncrementalDecode(t *testing.T) {
	f1, err := Encode(CmdUplinkMsg, []byte("hello world"))
	if err != nil {
		t.Fatalf("encode f1: %v", err)
	}
	f2, err := Encode(CmdPing, nil)
	if err != nil {
		t.Fatalf("encode f2: %v", err)
	}
	f3, err := Encode(CmdDownlinkPush, bytes.Repeat([]byte("a"), 512))
	if err != nil {
		t.Fatalf("encode f3: %v", err)
	}

	stream := append(append(append([]byte(nil), f1.Bytes()...), f2.Bytes()...), f3.Bytes()...)
	dec := NewStreamDecoder(MaxFrameSize)

	var decoded []Frame
	// Feed byte-by-byte and irregular chunks to exercise sticky & split TCP packets.
	chunks := [][]byte{stream[:1], stream[1:3], stream[3:10], stream[10:25], stream[25:]}
	for _, ch := range chunks {
		got, err := dec.Feed(ch)
		if err != nil {
			t.Fatalf("feed error: %v", err)
		}
		decoded = append(decoded, got...)
	}

	if dec.BufferedLen() != 0 {
		t.Fatalf("expected 0 remaining bytes, got %d", dec.BufferedLen())
	}
	if len(decoded) != 3 {
		t.Fatalf("expected 3 frames, got %d", len(decoded))
	}
	if decoded[0].Cmd != CmdUplinkMsg || string(decoded[0].Payload) != "hello world" {
		t.Fatalf("unexpected frame 0: %+v", decoded[0])
	}
	if decoded[1].Cmd != CmdPing || len(decoded[1].Payload) != 0 {
		t.Fatalf("unexpected frame 1: %+v", decoded[1])
	}
	if decoded[2].Cmd != CmdDownlinkPush || len(decoded[2].Payload) != 512 {
		t.Fatalf("unexpected frame 2: len=%d", len(decoded[2].Payload))
	}
}

// TestInvalidAndOversizedFrames 验证长度字段过小与超过 MaxFrameSize 的帧分别返回 ErrInvalidFrameLen 与 ErrFrameTooLarge。
func TestInvalidAndOversizedFrames(t *testing.T) {
	dec := NewStreamDecoder(128)
	// Length = 1 (< CmdFieldSize)
	if _, err := dec.Feed([]byte{0x01, 0x00}); !errors.Is(err, ErrInvalidFrameLen) {
		t.Fatalf("expected ErrInvalidFrameLen, got %v", err)
	}

	dec2 := NewStreamDecoder(128)
	// Length = 200 (> 128)
	if _, err := dec2.Feed([]byte{200, 0x00}); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge, got %v", err)
	}
}

// TestStreamDecoderLazyAllocBudgetAndDynamicLimit 验证懒分配、全局半包内存预算与未鉴权小帧快拒。
func TestStreamDecoderLazyAllocBudgetAndDynamicLimit(t *testing.T) {
	budget := NewReadBufferBudget(12 * 1024)

	// 1. 懒分配：新建解码器不占任何预算；未鉴权 4KB 上限下，收到声明 65535 的 2B 帧头立即拒收且不申请内存
	d1 := NewStreamDecoder(4 * 1024)
	d1.SetBudget(budget)
	if budget.Used() != 0 {
		t.Fatalf("expected 0 initial budget used, got %d", budget.Used())
	}
	if _, err := d1.Feed([]byte{0xFF, 0xFF}); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge on 64KB header with 4KB limit, got %v", err)
	}
	if budget.Used() != 0 {
		t.Fatalf("expected 0 budget used after rejecting oversized header, got %d", budget.Used())
	}

	// 2. 鉴权后放宽至 16KB：挂一个 10KB 半包占用预算；第二条连接同样挂 10KB 触发全局 12KB 硬顶
	d1.SetMaxSize(16 * 1024)
	partial := make([]byte, 2+10*1024)
	partial[0] = byte((12 * 1024) & 0xff)
	partial[1] = byte(((12 * 1024) >> 8) & 0xff)
	if _, err := d1.Feed(partial); err != nil {
		t.Fatalf("d1 partial feed failed: %v", err)
	}
	if budget.Used() <= 0 || budget.Used() > 12*1024 {
		t.Fatalf("expected d1 budget in (0, 12KB], got %d", budget.Used())
	}

	d2 := NewStreamDecoder(16 * 1024)
	d2.SetBudget(budget)
	if _, err := d2.Feed(partial); !errors.Is(err, ErrReadBufferQuotaExceeded) {
		t.Fatalf("expected ErrReadBufferQuotaExceeded on second 10KB partial under 12KB budget, got %v", err)
	}

	// 3. 释放 d1 后全局预算彻底归零
	d1.Release()
	if budget.Used() != 0 {
		t.Fatalf("expected 0 budget after Release, got %d", budget.Used())
	}
}
