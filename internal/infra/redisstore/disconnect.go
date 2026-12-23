package redisstore

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
	"github.com/shipim/shipim/internal/domain"
)

// UnbindDevices 每设备单独执行 CAS。脚本在成功删除后发布变更，避免额外的网络往返。
func (s *RouteStore) UnbindDevices(ctx context.Context, items []domain.Session) error {
	for _, x := range items {
		if x.GatewayID == "" || x.ConnID == 0 || x.Generation == 0 || x.UserID == 0 || x.DeviceID == "" {
			return fmt.Errorf("incomplete identity in conditional route cleanup")
		}
	}
	var first error
	for attempt := 0; len(items) > 0 && attempt < 2; attempt++ {
		pipe := s.rdb.Pipeline()
		cmds := make([]*redis.Cmd, len(items))
		for i, x := range items {
			app := domain.NormalizeAppID(x.AppID)
			keys := []string{userRouteKey(app, x.UserID)}
			args := []any{x.DeviceID, x.GatewayID, strconv.FormatUint(x.ConnID, 10),
				strconv.FormatUint(x.Generation, 10), routeChangeChannel,
				fmt.Sprintf("%s|%d|%s", app, x.UserID, x.DeviceID)}
			if attempt == 0 {
				cmds[i] = pipe.EvalSha(ctx, s.unbindScript.Hash(), keys, args...)
			} else {
				cmds[i] = pipe.Eval(ctx, casUnbindLua, keys, args...)
			}
		}
		_, execErr := pipe.Exec(ctx)
		// Pipeline 可能部分成功，逐项处理返回值，仅对未命中脚本缓存的命令重试。
		var retry []domain.Session
		for i, cmd := range cmds {
			deleted, err := cmd.Int64()
			switch {
			case attempt == 0 && err != nil && strings.Contains(err.Error(), "NOSCRIPT"):
				retry = append(retry, items[i])
			case err != nil:
				if first == nil {
					first = err
				}
			case deleted > 0:
				x := items[i]
				s.localGen.Add(1)
				s.notifyLocalSubscribers(domain.NormalizeAppID(x.AppID), x.UserID, x.DeviceID)
			}
		}
		if execErr != nil && first == nil && len(retry) == 0 {
			first = execErr
		}
		items = retry
	}
	return first
}
