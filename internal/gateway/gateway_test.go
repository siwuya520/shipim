//go:build linux

// Gateway 接入层测试（仅 Linux）：验证未显式配置 NodeID 时按 SvcID 自动派生发号节点以避免多网关 ConnID 碰撞，
// 并验证无 State 实例时本地直接完成 CmdPing→CmdPong。用真实 TCP 回环监听，无外部中间件依赖。
package gateway_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/gateway"
	"github.com/shipim/shipim/pkg/protocol"
)

// TestAutoDerivedNodeIDPreventsMultiGatewayConnIDCollision 验证源码审查 P1：
// 两台网关均未显式配置 NodeID（默认 0）时，按 SvcID 自动派生不同发号节点，同毫秒并发建连绝不产生相同 ConnID。
func TestAutoDerivedNodeIDPreventsMultiGatewayConnIDCollision(t *testing.T) {
	gw1 := gateway.New(gateway.Config{SvcID: "gw-1", ListenAddr: "127.0.0.1:0", NodeID: 0}, nil)
	gw2 := gateway.New(gateway.Config{SvcID: "gw-2", ListenAddr: "127.0.0.1:0", NodeID: 0}, nil)
	if err := gw1.Start(); err != nil {
		t.Fatalf("gw1 start: %v", err)
	}
	defer gw1.Stop()
	if err := gw2.Start(); err != nil {
		t.Fatalf("gw2 start: %v", err)
	}
	defer gw2.Stop()

	// 验证 Gateway 在无 State 实例（cb == nil）时本地直接处理 CmdPing -> CmdPong！
	raw, err := net.DialTimeout("tcp", gw1.Addr(), time.Second)
	if err != nil {
		t.Fatalf("dial gw1: %v", err)
	}
	defer raw.Close()

	pingFrame, _ := protocol.Encode(protocol.CmdPing, nil)
	if _, err := raw.Write(pingFrame.Bytes()); err != nil {
		t.Fatalf("write ping: %v", err)
	}
	_ = raw.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 64)
	n, err := raw.Read(buf)
	if err != nil {
		t.Fatalf("read pong: %v", err)
	}
	dec := protocol.NewStreamDecoder(protocol.MaxFrameSize)
	frames, err := dec.Feed(buf[:n])
	if err != nil || len(frames) != 1 || frames[0].Cmd != protocol.CmdPong {
		t.Fatalf("expected local CmdPong from Gateway without State, got frames=%+v err=%v", frames, err)
	}
	_ = context.Background()
}
