//go:build linux

package gateway

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/pkg/protocol"
)

func TestGatewayAdmissionAndReadBufferCleanup(t *testing.T) {
	gw := New(Config{
		SvcID:                "gw-dos-test",
		MaxConn:              100,
		MaxUnauthConns:       2,
		MaxUnauthFrameSize:   4 * 1024,
		MaxAuthedFrameSize:   16 * 1024,
		MaxTotalReadBufBytes: 12 * 1024,
		FrameProgressTimeout: 10 * time.Second,
		AuthTimeout:          120 * time.Millisecond,
	}, nil)
	defer gw.Stop()

	var peers []net.Conn
	defer func() {
		for _, p := range peers {
			_ = p.Close()
		}
	}()

	mkConn := func() (*Conn, error) {
		c1, c2 := net.Pipe()
		peers = append(peers, c2)
		c, err := gw.registerConn(c1, 0)
		if err != nil {
			_ = c1.Close()
			return nil, err
		}
		return c, nil
	}

	// 1. 未鉴权连接数达到上限 2，第 3 条匿名连接直接被拒
	c1, err := mkConn()
	if err != nil {
		t.Fatalf("register c1: %v", err)
	}
	c2, err := mkConn()
	if err != nil {
		t.Fatalf("register c2: %v", err)
	}
	if _, err := mkConn(); !errors.Is(err, ErrGatewayOverloaded) {
		t.Fatalf("expected ErrGatewayOverloaded when exceeding MaxUnauthConns, got %v", err)
	}
	if gw.UnauthConnCount() != 2 {
		t.Fatalf("expected UnauthConnCount=2, got %d", gw.UnauthConnCount())
	}

	// 2. 未鉴权连接发 64KB 声明头立刻被 4KB 上限拒绝
	if _, err := c1.decoder.Feed([]byte{0xFF, 0xFF}); !errors.Is(err, protocol.ErrFrameTooLarge) {
		t.Fatalf("expected unauth 64KB frame rejected, got %v", err)
	}

	// 3. 鉴权后归还匿名名额，同时允许符合已登录帧上限的业务数据。
	c1.SetSession(domain.Session{AppID: "gourmet", UserID: 1001, DeviceID: "d1", ConnID: c1.ID(), Generation: 1})
	if gw.UnauthConnCount() != 1 {
		t.Fatalf("expected UnauthConnCount=1 after c1 authed, got %d", gw.UnauthConnCount())
	}
	partial := make([]byte, 2+8*1024)
	partial[0] = byte((10 * 1024) & 0xff)
	partial[1] = byte(((10 * 1024) >> 8) & 0xff)
	if _, err := c1.decoder.Feed(partial); err != nil {
		t.Fatalf("expected authed 8KB partial accepted within 16KB limit, got %v", err)
	}
	if gw.ReadBufferBytes() == 0 {
		t.Fatalf("expected ReadBufferBytes > 0 while partial frame held")
	}

	// 4. The first connection exceeds the ordinary frame-progress timeout,
	// and the second exceeds the authentication deadline despite recent activity.
	now := time.Now()
	c1.lastFrame.Store(now.Add(-gw.cfg.FrameProgressTimeout - time.Second).UnixNano())
	c2.createdAt = now.Add(-gw.cfg.AuthTimeout - time.Second).UnixNano()
	c2.lastFrame.Store(now.UnixNano())
	gw.wg.Add(1)
	go gw.scanFrameProgress()

	deadline := time.Now().Add(800 * time.Millisecond)
	for time.Now().Before(deadline) {
		if gw.ConnCount() == 0 && gw.UnauthConnCount() == 0 && gw.ReadBufferBytes() == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if gw.ConnCount() != 0 || gw.UnauthConnCount() != 0 || gw.ReadBufferBytes() != 0 {
		t.Fatalf("expected both expired connections and their buffers to be cleaned up, got conns=%d unauth=%d readBuf=%d",
			gw.ConnCount(), gw.UnauthConnCount(), gw.ReadBufferBytes())
	}
}
