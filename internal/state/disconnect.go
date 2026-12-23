package state

import (
	"context"
	"time"

	"github.com/shipim/shipim/internal/disconnect"
	"github.com/shipim/shipim/internal/domain"
)

func (s *Service) CleanupStats() disconnect.Stats { return s.cleanup.Stats() }

// DisconnectSessions 与 Gateway 批量 RPC 共用同一条宽限期处理路径。
func (s *Service) DisconnectSessions(ctx context.Context, events []disconnect.Event) error {
	return s.HandleDisconnects(ctx, events, time.Now().UnixMilli())
}

func (s *Service) HandleDisconnects(ctx context.Context, events []disconnect.Event, sentAtMs int64) error {
	received := time.Now()
	for _, e := range events {
		if err := ctx.Err(); err != nil {
			return err
		}
		// 两个时间戳都来自 Gateway，扣除排队和重试等待，不依赖两机时钟同步。
		var age time.Duration
		if e.AtMs > 0 && sentAtMs > e.AtMs {
			age = time.Duration(min(sentAtMs-e.AtMs, s.cfg.ReconnectLease.Milliseconds())) * time.Millisecond
		}
		s.beginGrace(e.Session, received.Add(s.cfg.ReconnectLease-age))
	}
	return nil
}

func (s *Service) HandleDisconnectSession(_ context.Context, hint Session) {
	s.beginGrace(hint, time.Now().Add(s.cfg.ReconnectLease))
}

func (s *Service) beginGrace(hint Session, deadline time.Time) {
	k := sessionKey{gwID: hint.GatewayID, connID: hint.ConnID}
	s.mu.Lock()
	defer s.mu.Unlock()
	sess := s.sessions[k]
	if sess == nil && hint.GatewayID == "" {
		// 兼容历史仅有 connID 的回调。
		for key, old := range s.sessions {
			if key.connID == k.connID {
				k, sess = key, old
				break
			}
		}
	}
	if sess == nil {
		if hint.UserID == 0 || hint.DeviceID == "" || hint.Generation == 0 || k.gwID == "" || k.connID == 0 {
			return
		}
		sess = &hint
		s.sessions[k] = sess
	} else {
		if sess.InGrace {
			return // 重复事件不能延长已有宽限期。
		}
		if hint.UserID != 0 && (hint.UserID != sess.UserID ||
			domain.NormalizeAppID(hint.AppID) != domain.NormalizeAppID(sess.AppID) ||
			hint.DeviceID != sess.DeviceID || hint.Generation != sess.Generation) {
			return
		}
	}
	s.wheel.Cancel(hbKey(k))
	sess.InGrace = true
	s.scheduleExpiry(k, sess, deadline)
}

// 调用方持有 s.mu。即使 Cancel 时旧回调已出轮，也只能移除原来那条记录。
func (s *Service) scheduleExpiry(k sessionKey, expected *Session, deadline time.Time) {
	s.wheel.Set(leaseKey(k), time.Until(deadline), func() {
		s.mu.Lock()
		if s.sessions[k] != expected || !expected.InGrace {
			s.mu.Unlock()
			return
		}
		if time.Now().Before(deadline) {
			s.scheduleExpiry(k, expected, deadline)
			s.mu.Unlock()
			return
		}
		snap := *expected
		delete(s.sessions, k)
		s.mu.Unlock()
		s.cleanup.Push(disconnect.Event{Session: snap})
	})
}

type batchUnbinder interface {
	UnbindDevices(context.Context, []domain.Session) error
}

func (s *Service) unbindExpired(ctx context.Context, events []disconnect.Event) error {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if store, ok := s.routes.(batchUnbinder); ok {
		items := make([]domain.Session, len(events))
		for i, e := range events {
			items[i] = e.Session
		}
		return store.UnbindDevices(ctx, items)
	}
	// 兼容内存存储和仅提供单条解绑的实现，单条失败仍继续清理其他设备。
	var first error
	for _, event := range events {
		if err := ctx.Err(); err != nil {
			return err
		}
		x := event.Session
		if err := s.routes.UnbindDevice(ctx, x.AppID, x.UserID, x.DeviceID, x.GatewayID, x.ConnID, x.Generation); err != nil && first == nil {
			first = err
		}
	}
	return first
}
