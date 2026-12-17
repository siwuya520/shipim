// SDK 请求-响应匹配测试：用 net.Pipe 假连接验证按 request_id 关联应答，旧请求迟到回复不串到新会话，
// 增量同步不上传大游标 map，以及多端已读通知不误完成本端请求。纯内存无外部依赖。
package sdk

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/pkg/protocol"
)

// pipeClient 用 net.Pipe 建立客户端与服务端的假连接，并启动真实 readLoop 驱动请求-应答流程。
func pipeClient(t *testing.T) (*Client, net.Conn) {
	t.Helper()
	client := NewClient("test", 1, "dev", "")
	local, peer := net.Pipe()
	t.Cleanup(client.Close)
	t.Cleanup(func() { _ = peer.Close() })
	client.conn, client.readDone = local, make(chan struct{})
	go client.readLoop(local, client.readDone)
	_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
	return client, peer
}

func readTestFrame(t *testing.T, peer net.Conn) protocol.Frame {
	t.Helper()
	header := make([]byte, protocol.LengthFieldSize)
	if _, err := io.ReadFull(peer, header); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, int(header[0])+int(header[1])*256)
	if _, err := io.ReadFull(peer, data); err != nil {
		t.Fatal(err)
	}
	frames, err := protocol.NewStreamDecoder(protocol.MaxFrameSize).Feed(append(header, data...))
	if err != nil || len(frames) != 1 {
		t.Fatalf("decode frame: %v, count %d", err, len(frames))
	}
	return frames[0]
}

func replyTestFrame(t *testing.T, peer net.Conn, cmd uint16, body any, id uint64) {
	t.Helper()
	payload, err := protocol.MarshalReply(body, id)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := protocol.Encode(cmd, payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Write(frame.Bytes()); err != nil {
		t.Fatal(err)
	}
}

// TestLateSyncReplyDoesNotAdvanceAnotherConversation 验证已取消请求的迟到 SyncAck 按 request_id 丢弃，不推进其他会话游标。
func TestLateSyncReplyDoesNotAdvanceAnotherConversation(t *testing.T) {
	c, peer := pipeClient(t)
	start := func(ctx context.Context, convID string) <-chan error {
		out := make(chan error, 1)
		go func() { _, _, err := c.SyncAll(ctx, convID, 1); out <- err }()
		return out
	}
	oldCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	old := start(oldCtx, "p:1:2")
	oldFrame := readTestFrame(t, peer)
	cancel()
	if err := <-old; err != context.Canceled {
		t.Fatalf("first sync: %v", err)
	}

	current := start(context.Background(), "p:1:3")
	currentFrame := readTestFrame(t, peer)
	replyTestFrame(t, peer, protocol.CmdSyncAck, domain.SyncAck{ConvID: "p:1:2", NextSeq: 42}, protocol.RequestID(oldFrame.Payload))
	replyTestFrame(t, peer, protocol.CmdSyncAck, domain.SyncAck{ConvID: "p:1:3", NextSeq: 3}, protocol.RequestID(currentFrame.Payload))
	if err := <-current; err != nil || c.SyncCursor("p:1:3") != 3 || c.SyncCursor("p:1:2") != 0 {
		t.Fatalf("sync err=%v, cursors=%d/%d", err, c.SyncCursor("p:1:2"), c.SyncCursor("p:1:3"))
	}
}

// TestDeltaSyncPagesWithoutSendingLargeCursorMap 验证会话同步只传分页游标，不上传全量已读游标 map。
func TestDeltaSyncPagesWithoutSendingLargeCursorMap(t *testing.T) {
	c, peer := pipeClient(t)
	for i := 0; i < 5000; i++ {
		c.advanceSyncCursor(fmt.Sprintf("p:1234567890:%d", 1000000000+i), 100)
	}
	type result struct {
		items []domain.ConvWatermark
		err   error
	}
	out := make(chan result, 1)
	go func() {
		items, err := c.SyncConversations(context.Background(), true)
		out <- result{items, err}
	}()
	for _, after := range []string{"", "p:1234567890:1000000000"} {
		frame := readTestFrame(t, peer)
		var req domain.SyncConvsReq
		if err := json.Unmarshal(frame.Payload, &req); err != nil || req.AfterConvID != after || len(req.KnownCursors) != 0 {
			t.Fatalf("unexpected request %s: %v", frame.Payload, err)
		}
		ack := domain.SyncConvsAck{Items: []domain.ConvWatermark{
			{ConvID: "p:1234567890:1000000000", EffectiveHeadSeq: 100},
		}, More: after == "", NextConvID: "p:1234567890:1000000000"}
		if !ack.More {
			ack.Items[0] = domain.ConvWatermark{ConvID: "p:1234567890:1000000001", EffectiveHeadSeq: 101}
		}
		replyTestFrame(t, peer, protocol.CmdSyncConvsAck, ack, protocol.RequestID(frame.Payload))
	}
	if got := <-out; got.err != nil || len(got.items) != 1 || got.items[0].EffectiveHeadSeq != 101 {
		t.Fatalf("delta sync: %+v, %v", got.items, got.err)
	}
}

// TestReadNotificationDoesNotCompleteReadRequest 验证其他设备的已读通知走回调，而非误完成本端请求。
func TestReadNotificationDoesNotCompleteReadRequest(t *testing.T) {
	c, peer := pipeClient(t)
	notifications := make(chan string, 1)
	c.OnReadSync(func(ack domain.ReadReportAck) { notifications <- ack.ConvID })
	out := make(chan domain.ReadReportAck, 1)
	errs := make(chan error, 1)
	go func() {
		ack, err := c.ReportRead(context.Background(), "p:1:3", 8)
		errs <- err
		out <- ack
	}()
	frame := readTestFrame(t, peer)
	replyTestFrame(t, peer, protocol.CmdReadAck, domain.ReadReportAck{ConvID: "p:1:2"}, 0)
	replyTestFrame(t, peer, protocol.CmdReadAck, domain.ReadReportAck{ConvID: "p:1:3"}, protocol.RequestID(frame.Payload))
	if err, ack := <-errs, <-out; err != nil || ack.ConvID != "p:1:3" {
		t.Fatalf("report read received %+v, %v", ack, err)
	}
	select {
	case convID := <-notifications:
		if convID != "p:1:2" {
			t.Fatalf("notification was for %s", convID)
		}
	default:
		t.Fatal("missing multi-device read notification")
	}
}
