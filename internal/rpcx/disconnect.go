package rpcx

import (
	"context"
	"time"

	"github.com/shipim/shipim/internal/disconnect"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type DisconnectSessionsReq struct {
	Events   []disconnect.Event `json:"events"`
	SentAtMs int64              `json:"sent_at_ms"`
}

func (s *stateServerImpl) DisconnectSessions(ctx context.Context, req *DisconnectSessionsReq) (*OnDisconnectResp, error) {
	if len(req.Events) == 0 || len(req.Events) > disconnect.MaxBatch {
		return nil, status.Error(codes.InvalidArgument, "invalid disconnect batch size")
	}
	for _, e := range req.Events {
		x := e.Session
		if x.GatewayID == "" || x.ConnID == 0 || x.UserID == 0 || x.DeviceID == "" || x.Generation == 0 {
			return nil, status.Error(codes.InvalidArgument, "incomplete disconnect identity")
		}
	}
	if err := s.st.HandleDisconnects(ctx, req.Events, req.SentAtMs); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	return &OnDisconnectResp{}, nil
}

func (c *StateCallbackClient) DisconnectSessions(ctx context.Context, events []disconnect.Event) error {
	call, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	req := &DisconnectSessionsReq{Events: events, SentAtMs: time.Now().UnixMilli()}
	return c.cc.Invoke(call, "/"+stateServiceName+"/DisconnectSessions", req, new(OnDisconnectResp))
}

func (f *FailoverStateClient) DisconnectSessions(ctx context.Context, events []disconnect.Event) error {
	nodes := f.snapshotClients()
	if len(nodes) == 0 {
		return status.Error(codes.Unavailable, "no State available")
	}
	// 只重试一次，保留原始断线时刻。滚动上线时优先升级 State。
	err := nodes[0].DisconnectSessions(ctx, events)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Unimplemented:
		if len(nodes) > 1 {
			return nodes[1].DisconnectSessions(ctx, events)
		}
		if status.Code(err) != codes.Unimplemented {
			return nodes[0].DisconnectSessions(ctx, events)
		}
	}
	return err
}
