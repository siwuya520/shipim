package redisstore

import (
	"context"
	"encoding/base64"
	"errors"
	"strconv"

	"github.com/redis/go-redis/v9"
	"github.com/shipim/shipim/internal/domain"
)

// Keep control keys on one Redis Cluster slot so replacement and route CAS are atomic.
const guildPrefix = "im:{guild-directory}:"

var guildOpen = redis.NewScript(`
local previous=redis.call('HGET',KEYS[2],ARGV[2])
if previous then return tonumber(previous) end
local epoch=redis.call('HINCRBY',KEYS[1],ARGV[1],1)
redis.call('HSET',KEYS[2],ARGV[2],epoch)
redis.call('HSET',KEYS[3],ARGV[1],ARGV[2])
return epoch`)

func (s *RouteStore) OpenGuildGateway(ctx context.Context, id, boot string) (int64, error) {
	if id == "" || len(id) > 128 || boot == "" || len(boot) > 128 {
		return 0, errors.New("invalid gateway identity")
	}
	return guildOpen.Run(ctx, s.rdb, []string{guildPrefix + "epochs", guildPrefix + "boots:" + id, guildPrefix + "owners"}, id, boot).Int64()
}

func guildKeys(k domain.ConvKey) []string {
	tag := base64.RawURLEncoding.EncodeToString([]byte(k.String()))
	return []string{guildPrefix + "epochs", guildPrefix + "owners", guildPrefix + "seq:" + tag, guildPrefix + "routes:" + tag, guildPrefix + "generation:" + tag, guildPrefix + "ready-version:" + tag}
}

var guildUpdate = redis.NewScript(`
local id=ARGV[1]
if redis.call('HGET',KEYS[1],id)~=ARGV[2] or redis.call('HGET',KEYS[2],id)~=ARGV[3] then return -1 end
local epoch=redis.call('HGET',KEYS[5],id)
if epoch==ARGV[2] and tonumber(redis.call('HGET',KEYS[3],id) or '0')>=tonumber(ARGV[4]) then return 0 end
redis.call('HSET',KEYS[5],id,ARGV[2])
redis.call('HSET',KEYS[3],id,ARGV[4])
if ARGV[5]=='1' then
 local now=redis.call('TIME')
 redis.call('ZADD',KEYS[4],now[1]+30,id)
 redis.call('HSET',KEYS[6],id,ARGV[6])
else
 redis.call('ZREM',KEYS[4],id)
 redis.call('HDEL',KEYS[6],id)
end
return 1`)

func (s *RouteStore) UpdateGuildRoute(ctx context.Context, u domain.GuildRouteUpdate) error {
	if !u.ConvKey.ValidGuild() || u.Epoch <= 0 || u.Sequence <= 0 || u.Sequence > 1<<53 || u.GatewayID == "" || u.BootID == "" {
		return errors.New("invalid guild registration")
	}
	n, err := guildUpdate.Run(ctx, s.rdb, guildKeys(u.ConvKey), u.GatewayID, u.Epoch, u.BootID, u.Sequence, u.Present, strconv.FormatUint(u.MemberVersion, 10)).Int()
	if err == nil && n < 0 {
		return errors.New("guild gateway instance superseded")
	}
	return err
}

var guildList = redis.NewScript(`
local now=redis.call('TIME')
for _,id in ipairs(redis.call('ZRANGEBYSCORE',KEYS[4],'-inf',now[1])) do
 redis.call('HDEL',KEYS[6],id)
end
redis.call('ZREMRANGEBYSCORE',KEYS[4],'-inf',now[1])
local result={}
for _,id in ipairs(redis.call('ZRANGE',KEYS[4],0,-1)) do
 if redis.call('HGET',KEYS[5],id)==redis.call('HGET',KEYS[1],id)
  and (ARGV[1]=='' or redis.call('HGET',KEYS[6],id)==ARGV[1]) then
  table.insert(result,id)
 end
end
return result`)

func (s *RouteStore) GuildGateways(ctx context.Context, k domain.ConvKey) ([]string, error) {
	return guildList.Run(ctx, s.rdb, guildKeys(k), "").StringSlice()
}

func (s *RouteStore) GuildReadyGateways(ctx context.Context, k domain.ConvKey, version uint64) ([]string, error) {
	if version == 0 {
		return nil, errors.New("readiness requires a member version")
	}
	return guildList.Run(ctx, s.rdb, guildKeys(k), strconv.FormatUint(version, 10)).StringSlice()
}
