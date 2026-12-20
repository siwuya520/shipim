package gateway

import (
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/pkg/protocol"
)

func TestExpiredQueuedUplinkReturnsRetryableAck(t *testing.T) {
	g := New(Config{MaxConcurrentBiz: 1}, nil)
	defer g.cancel()
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	c := newConn(1, server, -1, g)

	// 已满的并发信号量不能挡住过期请求，也不能让它进入 Worker。
	g.bizSem <- struct{}{}
	payload, err := protocol.MarshalReply(domain.UplinkMsg{ClientMsgID: "queued"}, 7)
	if err != nil {
		t.Fatal(err)
	}
	go g.processQueuedFrame(c, queuedFrame{
		frame:    protocol.Frame{Cmd: protocol.CmdUplinkMsg, Payload: payload},
		deadline: time.Now().Add(-time.Second),
	})

	buf := make([]byte, 1024)
	n, err := client.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	decoder := protocol.NewStreamDecoder(protocol.MaxFrameSize)
	frames, err := decoder.Feed(buf[:n])
	if err != nil || len(frames) != 1 {
		t.Fatalf("expected one deadline reply, frames=%+v, err=%v", frames, err)
	}
	frame := frames[0]
	var ack domain.UplinkAck
	if err := json.Unmarshal(frame.Payload, &ack); err != nil {
		t.Fatal(err)
	}
	if frame.Cmd != protocol.CmdUplinkAck || protocol.RequestID(frame.Payload) != 7 ||
		ack.Code != 503 || ack.ClientMsgID != "queued" {
		t.Fatalf("unexpected deadline reply: %+v, frame=%+v", ack, frame)
	}
}
