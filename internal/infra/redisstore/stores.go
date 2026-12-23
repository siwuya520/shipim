// Package redisstore 以 Redis 实现 domain 中的 RouteStore、IdempotencyStore 与 SeqAllocator 等端口。
//
// 键空间约定：所有键以 shipim: 开头，并用 {app_id:uid} 或 {scopedConv} 作为 Hash Tag，
// 保证同一用户的路由、代数、封禁、待踢键以及同一会话的发号键落在 Cluster 的同一槽位；
// 这是多个键能在同一个 Lua 脚本里被原子访问的前提，跨槽位键无法做到。
// TTL 策略：路由与代数键不设 TTL，靠租约字段与封禁键显式失效；幂等记录与处理中锁用 PX 过期自动回收；
// 发号键不设 TTL，靠 run_id 比对与持久化水位在故障恢复时安全跳号。
// 原子性与幂等：读-改-写与多键校验都放进 Lua 在 Redis 内单线程执行；
// 幂等靠全身份 CAS（gateway_id + conn_id + generation）与 dedupKey 粘性绑定 ServerMsgID 实现，
// 重试请求不会推进代数，也不会改动已提交的回执。
// seq_malloc.lua 由本包 SeqAllocator.Malloc 调用：会话内用 INCRBY 原子发号，保证 seq 单调递增且不重复；
// 主从切换或计数键丢失时比对 run_id 与持久化水位，按 step 跳号并登记空洞，避免回退到已分配区间。
package redisstore

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/shipim/shipim/internal/domain"
)

// 脚本由 SeqAllocator.Malloc 的快、慢两条路径共用，返回 {start_seq, end_seq, jump_from, jump_to}；
// 只有 durable_watermark 与 run_id 校验通过才发号，否则返回 -1 让调用方回查权威水位后重试。
// seqMallocLua 通过 go:embed 嵌入同目录 seq_malloc.lua，负责在单次 Redis 脚本调用内原子分配防回退的会话 Seq 号段。
//
//go:embed seq_malloc.lua
var seqMallocLua string

// casUnbindLua 执行全身份比对（GatewayID + ConnIDStr + Generation）的原子条件删除，杜绝延迟解绑误删新连接。
//
//	KEYS[1] = shipim:{app:uid}:route
//	ARGV[1] = device_id
//	ARGV[2] = expect_gateway_id（空字符串表示不校验）
//	ARGV[3] = expect_conn_id_str（空或 "0" 表示不校验）
//	ARGV[4] = expect_generation_str（空或 "0" 表示不校验）
//
// ARGV[5..6] 批量清理时传入通知频道和消息，匹配成功才发布。
// 返回：1 表示匹配并已删除，0 表示不存在或身份不匹配未删除。
// 用 Lua 而非先 GET 后 DEL，是为了把身份比对与删除合成一步，避免并发解绑与重绑交错时误删新连接。
const casUnbindLua = `
local raw = redis.call("HGET", KEYS[1], ARGV[1])
if not raw then
    return 0
end
local expectGW = ARGV[2]
local expectConnStr = ARGV[3]
local expectGenStr = ARGV[4]

if (expectGW == "") and (expectConnStr == "" or expectConnStr == "0") and (expectGenStr == "" or expectGenStr == "0") then
    redis.call("HDEL", KEYS[1], ARGV[1])
    return 1
end

local ok, obj = pcall(cjson.decode, raw)
if not ok or type(obj) ~= "table" then
    return 0
end

if expectGW ~= "" and (obj["gateway_id"] or "") ~= expectGW then
    return 0
end

local storedConn = obj["conn_id_str"]
if not storedConn or storedConn == "" then
    storedConn = tostring(obj["conn_id"])
end
if expectConnStr ~= "" and expectConnStr ~= "0" and storedConn ~= expectConnStr then
    return 0
end

if expectGenStr ~= "" and expectGenStr ~= "0" and tostring(obj["generation"]) ~= expectGenStr then
    return 0
end

redis.call("HDEL", KEYS[1], ARGV[1])
if ARGV[5] and ARGV[6] then
    redis.call("PUBLISH", ARGV[5], ARGV[6])
end
return 1
`

// bindOrReuseSessionLua 在同一 Redis Cluster Hash Slot 下单步原子完成：
//
//	KEYS[1] = shipim:{app:uid}:route
//	KEYS[2] = shipim:{app:uid}:epoch        (无 TTL，保证单设备代数单调不归零)
//	KEYS[3] = shipim:{app:uid}:ban
//	KEYS[4] = shipim:{app:uid}:pending_kick (保留未确认踢断的旧连接路由，供故障切换后的新 State 补踢)
//
//	ARGV[1] = device_id
//	ARGV[2] = raw_route_json_template (含 "generation":0)
//	ARGV[3] = gateway_id
//	ARGV[4] = conn_id_str
//	ARGV[5] = prev_conn_id_str
//	ARGV[6] = now_ms_str
//	ARGV[7] = lease_until_ms_str
//
// 返回: {generation, reused_lease(0|1), reused_same_conn(0|1), pending_kick_raw}
// 四个键共享 Hash Tag，脚本在一次 EVAL 内完成全部判定，避免跨实例并发绑定产生双代数或漏踢旧连接。
const bindOrReuseSessionLua = `
if redis.call("EXISTS", KEYS[3]) == 1 then
    return {-1, 0, 0, ""}
end

local dev = ARGV[1]
local cur = redis.call("HGET", KEYS[1], dev)
local nowMs = tonumber(ARGV[6])
local reusedLease = 0
local pendingKick = ""

if cur then
    local ok, obj = pcall(cjson.decode, cur)
    if ok and type(obj) == "table" then
        local storedGW = obj["gateway_id"] or ""
        local storedConn = obj["conn_id_str"]
        if not storedConn or storedConn == "" then
            storedConn = tostring(obj["conn_id"])
        end
        local storedLease = tonumber(obj["lease_until_ms"] or 0)
        local storedGen = tonumber(obj["generation"] or 0)

        -- 1. 相同连接幂等重绑（例如 State A 写完 Redis 后宕机，Gateway 切到 State B 重试）：不递增代数，保留并返回 pending_kick
        if ARGV[4] ~= "" and ARGV[4] ~= "0" and storedConn == ARGV[4] and storedGW == ARGV[3] and (storedLease == 0 or nowMs <= storedLease) then
            local updated = cur
            local n1
            updated, n1 = string.gsub(updated, ',"lease_until_ms":%-?%d+', ',"lease_until_ms":' .. ARGV[7], 1)
            if n1 == 0 then
                updated = string.gsub(updated, '}$', ',"lease_until_ms":' .. ARGV[7] .. '}', 1)
            end
            updated = string.gsub(updated, ',"updated_at":%-?%d+', ',"updated_at":' .. ARGV[6], 1)
            redis.call("HSET", KEYS[1], dev, updated)
            local pk = redis.call("HGET", KEYS[4], dev) or ""
            return {storedGen, 1, 1, pk}
        end

        -- 2. 校验断线重连宽限租约是否命中（无需依赖单个 State 实例的进程内存）
        if ARGV[5] ~= "" and ARGV[5] ~= "0" and storedConn == ARGV[5] and (storedLease == 0 or nowMs <= storedLease) then
            reusedLease = 1
        end

        -- 3. 旧连接与新连接不同时，原子持久化进 pending_kick 以便踢线失败后恢复补踢
        if storedGW ~= ARGV[3] or storedConn ~= ARGV[4] then
            redis.call("HSET", KEYS[4], dev, cur)
            pendingKick = cur
        end
    end
else
    pendingKick = redis.call("HGET", KEYS[4], dev) or ""
end

local epoch = redis.call("HINCRBY", KEYS[2], dev, 1)
local fresh = string.gsub(ARGV[2], '"generation":0', '"generation":' .. tostring(epoch), 1)
redis.call("HSET", KEYS[1], dev, fresh)
return {epoch, reusedLease, 0, pendingKick}
`

// ackPendingKickLua 仅当待踢记录中的 (conn_id_str, generation) 匹配时条件清除，防止误删更新一轮的待踢旧连接。
//
//	KEYS[1] = shipim:{app:uid}:pending_kick
//	ARGV[1] = device_id
//	ARGV[2] = kicked_conn_id_str（空或 "0" 表示不校验）
//	ARGV[3] = kicked_generation_str（空或 "0" 表示不校验）
//
// 返回：1 表示已清除（含坏 JSON 兜底清理），0 表示记录不存在或身份不匹配。
// 条件清除放进 Lua 是为了把“读记录-比对身份-删除”合成原子操作，避免并发确认误删下一轮待踢记录。
const ackPendingKickLua = `
local raw = redis.call("HGET", KEYS[1], ARGV[1])
if not raw then
    return 0
end
local ok, obj = pcall(cjson.decode, raw)
if not ok or type(obj) ~= "table" then
    redis.call("HDEL", KEYS[1], ARGV[1])
    return 1
end
local storedConn = obj["conn_id_str"]
if not storedConn or storedConn == "" then
    storedConn = tostring(obj["conn_id"])
end
if ARGV[2] ~= "" and ARGV[2] ~= "0" and storedConn ~= ARGV[2] then
    return 0
end
if ARGV[3] ~= "" and ARGV[3] ~= "0" and tostring(obj["generation"]) ~= ARGV[3] then
    return 0
end
redis.call("HDEL", KEYS[1], ARGV[1])
return 1
`

// renewDeviceLeaseLua 在同一 Hash Slot 内原子核验未封禁且 gateway_id + conn_id_str + generation 全匹配后原位延期。
//
//	KEYS[1] = shipim:{app:uid}:route
//	KEYS[2] = shipim:{app:uid}:ban
//	ARGV[1] = device_id
//	ARGV[2] = gateway_id（空字符串表示不校验）
//	ARGV[3] = conn_id_str
//	ARGV[4] = generation_str
//	ARGV[5] = new_lease_until_ms_str
//	ARGV[6] = now_ms_str
//
// 返回：1 表示续租成功，0 表示用户已封禁、路由不存在或身份不匹配（调用方应将其视作已吊销连接）。
// 续租必须在脚本内先校验封禁键与全身份，否则会出现“用户刚被封禁又靠旧凭证续活”的窗口。
const renewDeviceLeaseLua = `
if redis.call("EXISTS", KEYS[2]) == 1 then
    return 0
end
local raw = redis.call("HGET", KEYS[1], ARGV[1])
if not raw then
    return 0
end
local ok, obj = pcall(cjson.decode, raw)
if not ok or type(obj) ~= "table" then
    return 0
end
if ARGV[2] ~= "" and obj["gateway_id"] ~= ARGV[2] then
    return 0
end
local storedConn = obj["conn_id_str"]
if not storedConn or storedConn == "" then
    storedConn = tostring(obj["conn_id"])
end
if storedConn ~= ARGV[3] then
    return 0
end
if tostring(obj["generation"]) ~= ARGV[4] then
    return 0
end

local updated = raw
local n1
updated, n1 = string.gsub(updated, ',"lease_until_ms":%-?%d+', ',"lease_until_ms":' .. ARGV[5], 1)
if n1 == 0 then
    updated = string.gsub(updated, '}$', ',"lease_until_ms":' .. ARGV[5] .. '}', 1)
end
updated = string.gsub(updated, ',"updated_at":%-?%d+', ',"updated_at":' .. ARGV[6], 1)
redis.call("HSET", KEYS[1], ARGV[1], updated)
return 1
`

// idempReserveLua 实现上行消息四态幂等占位（未命中/租约过期/可重试 -> 粘性复用原 ServerMsgID 并写入 __reserving__ 占位锁；处理中 -> 返回 InFlight；已受理/已提交 -> 返回已有回执）。
//
//	KEYS[1] = shipim:idemp:{app:sender_uid}:conv_id:client_msg_id
//	ARGV[1] = token（本次占位租约持有者令牌，用于后续 Release 校验）
//	ARGV[2] = proposed_server_msg_id_str（首次占位时建议绑定的服务端消息 ID）
//	ARGV[3] = now_ms_str
//	ARGV[4] = lock_until_ms_str（处理中占位锁的过期毫秒时间戳）
//	ARGV[5] = record_ttl_ms_str（整条幂等记录的 Redis PX 过期毫秒数）
//
// 返回：{stateCode, boundServerMsgID, existingAckJSON 或在途剩余毫秒数}
//   - stateCode == 1：占位成功，调用方获得执行权并应使用 boundServerMsgID
//   - stateCode == 2：已有并发请求仍在锁有效期内处理中（InFlight）
//   - stateCode == 3：已完成受理或提交，existingAckJSON 为持久化的 UplinkAck JSON
//
// 四态状态机（reserving / retryable / accepted / committed）全靠单个键的字符串前缀表达；
// 用 Lua 把判状态、占位与设 PX 过期合成原子操作，避免并发重传同时拿到执行权。
const idempReserveLua = `
local cur = redis.call("GET", KEYS[1])
local nowMs = tonumber(ARGV[3])
local lockUntilMs = tonumber(ARGV[4])
local ttlMs = tonumber(ARGV[5])

if not cur then
    local val = "__reserving__|" .. ARGV[1] .. "|" .. ARGV[2] .. "|" .. tostring(lockUntilMs)
    redis.call("SET", KEYS[1], val, "PX", ttlMs)
    return {1, ARGV[2], ""}
end

if string.sub(cur, 1, 14) == "__reserving__|" then
    local rest = string.sub(cur, 15)
    local p1 = string.find(rest, "|", 1, true)
    local p2 = p1 and string.find(rest, "|", p1 + 1, true)
    if p1 and p2 then
        local origID = string.sub(rest, p1 + 1, p2 - 1)
        local expMs = tonumber(string.sub(rest, p2 + 1)) or 0
        if nowMs < expMs then
            return {2, origID, expMs - nowMs}
        end
        local val = "__reserving__|" .. ARGV[1] .. "|" .. origID .. "|" .. tostring(lockUntilMs)
        redis.call("SET", KEYS[1], val, "PX", ttlMs)
        return {1, origID, ""}
    end
end

if string.sub(cur, 1, 14) == "__retryable__|" then
    local origID = string.sub(cur, 15)
    local val = "__reserving__|" .. ARGV[1] .. "|" .. origID .. "|" .. tostring(lockUntilMs)
    redis.call("SET", KEYS[1], val, "PX", ttlMs)
    return {1, origID, ""}
end

return {3, "", cur}
`

// idempReleaseLua 在请求失败且需允许重试时，仅当当前处于 __reserving__ 且 token 匹配时将其转为 __retryable__ 并保留原始 ServerMsgID。
//
//	KEYS[1] = shipim:idemp:{app:sender_uid}:conv_id:client_msg_id
//	ARGV[1] = token（必须与占位时的持有者令牌一致）
//	ARGV[2] = record_ttl_ms_str（可重试状态保留时长，毫秒）
//
// 返回：1 表示成功释放为可重试态，0 表示状态或令牌不匹配未变更。
// token 比对保证只有本次占位者能回滚，避免并发重试把他人处理中的记录改回可重试态。
const idempReleaseLua = `
local cur = redis.call("GET", KEYS[1])
if not cur or string.sub(cur, 1, 14) ~= "__reserving__|" then
    return 0
end
local rest = string.sub(cur, 15)
local p1 = string.find(rest, "|", 1, true)
local p2 = p1 and string.find(rest, "|", p1 + 1, true)
if not p1 or not p2 then
    return 0
end
local curTok = string.sub(rest, 1, p1 - 1)
local origID = string.sub(rest, p1 + 1, p2 - 1)
if curTok ~= ARGV[1] then
    return 0
end
redis.call("SET", KEYS[1], "__retryable__|" .. origID, "PX", tonumber(ARGV[2]))
return 1
`

// idempSaveAcceptedLua 保存已受理（Accepted）回执；若键中已存在 seq > 0 的已提交（Committed）回执则拒绝降级覆盖。
//
//	KEYS[1] = shipim:idemp:{app:sender_uid}:conv_id:client_msg_id
//	ARGV[1] = ack_json（序列化后的 UplinkAck）
//	ARGV[2] = ttl_ms_str（回执保留时长，毫秒）
//
// 返回：1 表示写入成功，0 表示已有更终态（seq > 0）回执而跳过覆盖。
// 只允许受理回执覆盖更早期的状态；已写入 seq 的提交回执不可被无 seq 的受理回执降级。
const idempSaveAcceptedLua = `
local cur = redis.call("GET", KEYS[1])
if cur and string.sub(cur, 1, 14) ~= "__reserving__|" and string.sub(cur, 1, 14) ~= "__retryable__|" then
    local ok, obj = pcall(cjson.decode, cur)
    if ok and type(obj) == "table" and tonumber(obj["seq"] or 0) > 0 then
        return 0
    end
end
redis.call("SET", KEYS[1], ARGV[1], "PX", tonumber(ARGV[2]))
return 1
`

// run_id 缓存只保留 100ms：太短会频繁打 INFO，太长会延迟感知主从切换而回退发号。
const (
	routeChangeChannel = "shipim:route:chg"     // Redis Pub/Sub 路由变更广播频道，用于跨节点实时失效本地路由缓存
	runIDRefreshTTL    = 100 * time.Millisecond // Redis server run_id 本地缓存刷新周期，用于感知主从切换
)

// ============================================================
// 1. 租户隔离多端在线路由表（Redis Cluster 同槽位 Hash Tag + Lua 原子租约）
// ============================================================

// 本地订阅表由 subMu 保护，pubsubOnce 保证监听协程唯一；这些派生状态不持久化，
// 路由真值始终以 Redis Hash 为准，进程重启后靠重新订阅与按需读取重建。
// RouteStore 基于 Redis 实现租户隔离的多端在线路由表，依赖 `{app_id:uid}` 同槽位 Lua 脚本保证会话绑定、续租、解绑与待踢记录的原子一致性。
type RouteStore struct {
	rdb           *redis.Client // 底层 Redis 客户端实例
	unbindScript  *redis.Script // 预编译的条件解绑 Lua 脚本（casUnbindLua）
	bindScript    *redis.Script // 预编译的会话绑定/幂等重绑 Lua 脚本（bindOrReuseSessionLua）
	ackKickScript *redis.Script // 预编译的待踢记录确认清除 Lua 脚本（ackPendingKickLua）
	renewScript   *redis.Script // 预编译的设备租约原位续期 Lua 脚本（renewDeviceLeaseLua）
	localGen      atomic.Uint64 // 本实例观测到的本地路由变更单调代数，供上层快速检测缓存脏状态

	subMu      sync.RWMutex                           // 保护本地路由变更订阅表的读写锁
	nextSub    uint64                                 // 递增分配的本地订阅者 ID
	subs       map[uint64]func(string, uint64, string) // 本地路由变更回调映射：subID -> callback(appID, userID, deviceID)
	pubsubOnce sync.Once                              // 保证 Redis Pub/Sub 路由变更监听协程仅启动一次
}

// NewRouteStore 构造基于 Redis 的 RouteStore 并预加载各原子操作 Lua 脚本。
func NewRouteStore(rdb *redis.Client) *RouteStore {
	return &RouteStore{
		rdb:           rdb,
		unbindScript:  redis.NewScript(casUnbindLua),
		bindScript:    redis.NewScript(bindOrReuseSessionLua),
		ackKickScript: redis.NewScript(ackPendingKickLua),
		renewScript:   redis.NewScript(renewDeviceLeaseLua),
		subs:          make(map[uint64]func(string, uint64, string)),
	}
}

// Hash Tag 既是 Cluster 路由约束，也是 Lua 多键操作的硬性前提。
// 使用 Redis Cluster Hash Tag `{<app_id>:<uid>}` 确保同一用户的路由、代数、封禁、待踢键严格落在同一 Hash Slot！

// userRouteKey 生成用户在线设备路由 Hash 的 Redis 键（field 为 device_id，value 为 DeviceRoute JSON）。
func userRouteKey(appID string, uid uint64) string {
	return fmt.Sprintf("shipim:{%s}:route", domain.NewUserKey(appID, uid).HashTag())
}

// userEpochKey 生成用户单设备单调代数 Hash 的 Redis 键（无 TTL，防止删键后代数归零）。
func userEpochKey(appID string, uid uint64) string {
	return fmt.Sprintf("shipim:{%s}:epoch", domain.NewUserKey(appID, uid).HashTag())
}

// userBanKey 生成用户封禁标记的 Redis 键（存在即表示该用户在租户内被封禁）。
func userBanKey(appID string, uid uint64) string {
	return fmt.Sprintf("shipim:{%s}:ban", domain.NewUserKey(appID, uid).HashTag())
}

// userPendingKickKey 生成用户待踢旧连接路由 Hash 的 Redis 键（field 为 device_id，供故障切换后补踢）。
func userPendingKickKey(appID string, uid uint64) string {
	return fmt.Sprintf("shipim:{%s}:pending_kick", domain.NewUserKey(appID, uid).HashTag())
}

// 由 State 在设备首次上线时调用；返回代数供后续 ValidateSession 与 KickConnWithNotice 做 fencing。
// BindDevice 绑定设备在线路由并返回分配的会话代数（不携带断线续租前序连接 ID）。
func (s *RouteStore) BindDevice(ctx context.Context, r domain.DeviceRoute) (uint64, error) {
	res, err := s.BindOrReuseSession(ctx, r, 0)
	if err != nil {
		return 0, err
	}
	return res.Generation, nil
}

// SwapDevice 原子替换设备路由，返回新会话代数及需要被踢断的旧连接路由（如有）。
func (s *RouteStore) SwapDevice(ctx context.Context, r domain.DeviceRoute) (uint64, *domain.DeviceRoute, error) {
	res, err := s.BindOrReuseSession(ctx, r, 0)
	if err != nil {
		return 0, nil, err
	}
	return res.Generation, res.PendingKick, nil
}

// 由 State 建连或重连时调用，是 domain.RouteStore.BindOrReuseSession 的实现；
// 返回的 PendingKick 供切换成功后补踢旧连接，ReusedSameConn 用于抑制重复广播。
// BindOrReuseSession 通过单次同槽位 Lua 脚本原子完成封禁校验、同连接幂等重绑、断线宽限租约复用、待踢旧连接落盘及新代数分配。
func (s *RouteStore) BindOrReuseSession(ctx context.Context, r domain.DeviceRoute, prevConnID uint64) (domain.BindSessionResult, error) {
	r.AppID = domain.NormalizeAppID(r.AppID)
	nowMs := time.Now().UnixMilli()
	if r.UpdatedAt == 0 {
		r.UpdatedAt = nowMs
	}
	// 序列化前将 ConnID 转为字符串并把 Generation 置 0，供 Lua 脚本用真实 epoch 原位替换
	r.ConnIDStr = strconv.FormatUint(r.ConnID, 10)
	r.Generation = 0
	rawTemplate, err := json.Marshal(r)
	if err != nil {
		return domain.BindSessionResult{}, err
	}

	prevStr := ""
	if prevConnID > 0 {
		prevStr = strconv.FormatUint(prevConnID, 10)
	}
	// 四个键共享 `{app_id:uid}` Hash Tag，保证在 Redis Cluster 中命中同一槽位
	vals, err := s.bindScript.Run(ctx, s.rdb,
		[]string{
			userRouteKey(r.AppID, r.UserID),
			userEpochKey(r.AppID, r.UserID),
			userBanKey(r.AppID, r.UserID),
			userPendingKickKey(r.AppID, r.UserID),
		},
		r.DeviceID,
		string(rawTemplate),
		r.GatewayID,
		r.ConnIDStr,
		prevStr,
		strconv.FormatInt(nowMs, 10),
		strconv.FormatInt(r.LeaseUntilMs, 10),
	).Slice()
	if err != nil {
		return domain.BindSessionResult{}, err
	}
	if len(vals) != 4 {
		return domain.BindSessionResult{}, fmt.Errorf("unexpected bindOrReuseSessionLua result len=%d", len(vals))
	}
	epochInt, _ := vals[0].(int64)
	if epochInt < 0 {
		// Lua 返回 -1 表示命中封禁键
		return domain.BindSessionResult{}, domain.ErrUserBanned
	}
	reusedLeaseInt, _ := vals[1].(int64)
	reusedSameInt, _ := vals[2].(int64)
	pkStr, _ := vals[3].(string)

	var pendingKick *domain.DeviceRoute
	if pkStr != "" {
		var old domain.DeviceRoute
		if json.Unmarshal([]byte(pkStr), &old) == nil && old.ConnID > 0 {
			pendingKick = &old
		}
	}

	// 仅在发生实质路由切换（非同连接幂等重绑）时推进本地代数并广播变更
	if reusedSameInt == 0 {
		s.localGen.Add(1)
		s.publishRouteChange(ctx, r.AppID, r.UserID, r.DeviceID)
	}
	return domain.BindSessionResult{
		Generation:     uint64(epochInt),
		ReusedLease:    reusedLeaseInt == 1,
		ReusedSameConn: reusedSameInt == 1,
		PendingKick:    pendingKick,
	}, nil
}

// 由踢线流程在旧连接确认断开后调用；不匹配时脚本返回 0 不清除，留给后续重试继续补踢。
// AckPendingKick 在旧连接确认踢断后，按 (kickedConnID, kickedGen) 条件清除 pending_kick 记录。
func (s *RouteStore) AckPendingKick(ctx context.Context, appID string, userID uint64, deviceID string, kickedConnID uint64, kickedGen uint64) error {
	connStr := ""
	if kickedConnID > 0 {
		connStr = strconv.FormatUint(kickedConnID, 10)
	}
	genStr := ""
	if kickedGen > 0 {
		genStr = strconv.FormatUint(kickedGen, 10)
	}
	return s.ackKickScript.Run(ctx, s.rdb,
		[]string{userPendingKickKey(appID, userID)},
		deviceID, connStr, genStr,
	).Err()
}

// 由 Gateway 断连回调经 State 调用；全身份 CAS 保证迟到的旧连接解绑不会删掉同设备的新路由。
// UnbindDevice 按 (gatewayID, connID, generation) 执行原子 CAS 解绑，仅当真实删除路由时广播变更。
func (s *RouteStore) UnbindDevice(ctx context.Context, appID string, userID uint64, deviceID string, gatewayID string, connID uint64, generation uint64) error {
	normApp := domain.NormalizeAppID(appID)
	connStr := ""
	if connID > 0 {
		connStr = strconv.FormatUint(connID, 10)
	}
	genStr := ""
	if generation > 0 {
		genStr = strconv.FormatUint(generation, 10)
	}
	deleted, err := s.unbindScript.Run(ctx, s.rdb,
		[]string{userRouteKey(normApp, userID)},
		deviceID, gatewayID, connStr, genStr,
	).Int64()
	if err != nil {
		return err
	}
	if deleted > 0 {
		s.localGen.Add(1)
		s.publishRouteChange(ctx, normApp, userID, deviceID)
	}
	return nil
}

// 由 State 分发消息前查询目标用户在线设备；过期租约在此过滤，避免把僵尸连接当作推送目标。
// GetUserRoutes 查询单个用户当前未封禁且租约未过期的所有在线设备路由。
func (s *RouteStore) GetUserRoutes(ctx context.Context, appID string, userID uint64) ([]domain.DeviceRoute, error) {
	if banned, err := s.rdb.Exists(ctx, userBanKey(appID, userID)).Result(); err == nil && banned > 0 {
		return nil, nil
	}
	m, err := s.rdb.HGetAll(ctx, userRouteKey(appID, userID)).Result()
	if err != nil {
		return nil, err
	}
	nowMs := time.Now().UnixMilli()
	out := make([]domain.DeviceRoute, 0, len(m))
	for _, raw := range m {
		var r domain.DeviceRoute
		if json.Unmarshal([]byte(raw), &r) == nil {
			// 过滤已超过租约截止时间的僵尸路由
			if r.LeaseUntilMs > 0 && nowMs > r.LeaseUntilMs {
				continue
			}
			out = append(out, r)
		}
	}
	return out, nil
}

// 群分发场景按成员批量取路由，用 Pipeline 把 N 次往返压成一次。
// BatchGetUserRoutes 通过 Redis Pipeline 批量查询多个用户的在线设备路由，自动过滤已封禁用户与过期租约。
func (s *RouteStore) BatchGetUserRoutes(ctx context.Context, appID string, userIDs []uint64) (map[uint64][]domain.DeviceRoute, error) {
	if len(userIDs) == 0 {
		return map[uint64][]domain.DeviceRoute{}, nil
	}
	normApp := domain.NormalizeAppID(appID)
	pipe := s.rdb.Pipeline()
	banCmds := make([]*redis.IntCmd, len(userIDs))
	cmds := make([]*redis.MapStringStringCmd, len(userIDs))
	for i, uid := range userIDs {
		banCmds[i] = pipe.Exists(ctx, userBanKey(normApp, uid))
		cmds[i] = pipe.HGetAll(ctx, userRouteKey(normApp, uid))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	nowMs := time.Now().UnixMilli()
	out := make(map[uint64][]domain.DeviceRoute, len(userIDs))
	for i, cmd := range cmds {
		if banned, bErr := banCmds[i].Result(); bErr == nil && banned > 0 {
			continue
		}
		m, err := cmd.Result()
		if err != nil || len(m) == 0 {
			continue
		}
		list := make([]domain.DeviceRoute, 0, len(m))
		for _, raw := range m {
			var r domain.DeviceRoute
			if json.Unmarshal([]byte(raw), &r) == nil {
				if r.LeaseUntilMs > 0 && nowMs > r.LeaseUntilMs {
					continue
				}
				list = append(list, r)
			}
		}
		if len(list) > 0 {
			out[userIDs[i]] = list
		}
	}
	return out, nil
}

// 由 Worker 处理每条上行业务帧前调用，是会话代数围栏（Fencing）的核心检查点。
// ValidateSession 校验指定会话是否仍处于未封禁、身份完全匹配且租约未过期的有效状态。
func (s *RouteStore) ValidateSession(ctx context.Context, sess domain.Session) error {
	if sess.Internal {
		return nil
	}
	if sess.ConnID == 0 || sess.DeviceID == "" {
		return domain.ErrSessionRevoked
	}
	normApp := domain.NormalizeAppID(sess.AppID)
	// 单次 Pipeline 同时拉取封禁标记与设备路由，减少网络往返
	pipe := s.rdb.Pipeline()
	banCmd := pipe.Exists(ctx, userBanKey(normApp, sess.UserID))
	routeCmd := pipe.HGet(ctx, userRouteKey(normApp, sess.UserID), sess.DeviceID)
	_, _ = pipe.Exec(ctx)

	banned, bErr := banCmd.Result()
	if bErr != nil {
		return bErr
	}
	if banned > 0 {
		return domain.ErrUserBanned
	}
	raw, err := routeCmd.Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return domain.ErrSessionRevoked
		}
		return err
	}
	var cur domain.DeviceRoute
	if err := json.Unmarshal([]byte(raw), &cur); err != nil {
		return domain.ErrSessionRevoked
	}
	// 逐项核验 ConnID、Generation、GatewayID 与租约有效期
	if cur.ConnID != sess.ConnID || cur.Generation != sess.Generation {
		return domain.ErrSessionRevoked
	}
	if sess.GatewayID != "" && cur.GatewayID != "" && cur.GatewayID != sess.GatewayID {
		return domain.ErrSessionRevoked
	}
	if cur.LeaseUntilMs > 0 && time.Now().UnixMilli() > cur.LeaseUntilMs {
		return domain.ErrSessionRevoked
	}
	return nil
}

// 由 Gateway 心跳驱动 State 定时调用；返回被吊销的 ConnID 供 State 触发踢线与清理本地会话。
// RenewDeviceLeases 通过 Pipeline 批量执行 renewDeviceLeaseLua 为指定网关下的活跃连接续租，返回续租失败（已吊销/封禁）的 ConnID 列表。
func (s *RouteStore) RenewDeviceLeases(ctx context.Context, gatewayID string, items []domain.SessionLeaseItem, newLeaseUntilMs int64) ([]uint64, error) {
	if len(items) == 0 {
		return nil, nil
	}
	runBatch := func(useEval bool) ([]uint64, error) {
		nowStr := strconv.FormatInt(time.Now().UnixMilli(), 10)
		leaseStr := strconv.FormatInt(newLeaseUntilMs, 10)
		pipe := s.rdb.Pipeline()
		cmds := make([]*redis.Cmd, len(items))
		for i, it := range items {
			normApp := domain.NormalizeAppID(it.AppID)
			keys := []string{userRouteKey(normApp, it.UserID), userBanKey(normApp, it.UserID)}
			args := []any{
				it.DeviceID,
				gatewayID,
				strconv.FormatUint(it.ConnID, 10),
				strconv.FormatUint(it.Generation, 10),
				leaseStr,
				nowStr,
			}
			if useEval {
				cmds[i] = pipe.Eval(ctx, renewDeviceLeaseLua, keys, args...)
			} else {
				cmds[i] = pipe.EvalSha(ctx, s.renewScript.Hash(), keys, args...)
			}
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, err
		}
		var revoked []uint64
		for i, cmd := range cmds {
			val, err := cmd.Int64()
			if err != nil {
				return nil, err
			}
			if val == 0 {
				revoked = append(revoked, items[i].ConnID)
			}
		}
		return revoked, nil
	}

	// 优先走 EVALSHA 减少带宽；若 Redis 重启导致脚本缓存丢失（NOSCRIPT），则重新加载或降级为 EVAL 重试
	revoked, err := runBatch(false)
	if err != nil && strings.Contains(err.Error(), "NOSCRIPT") {
		if loadErr := s.renewScript.Load(ctx, s.rdb).Err(); loadErr != nil {
			return runBatch(true)
		}
		return runBatch(false)
	}
	return revoked, err
}

// 封禁与吊销在同一次调用内完成但并非事务：先种封禁键保证后续绑定被脚本拒绝，
// 即使吊销部分失败，新连接仍被封禁键挡住，旧连接由 ValidateSession 兜底失效。
// SetUserBanned 设置或解除用户封禁状态；封禁时会同步吊销该用户所有在线设备路由并返回被踢路由列表。
func (s *RouteStore) SetUserBanned(ctx context.Context, appID string, userID uint64, banned bool) ([]domain.DeviceRoute, error) {
	normApp := domain.NormalizeAppID(appID)
	if !banned {
		return nil, s.rdb.Del(ctx, userBanKey(normApp, userID)).Err()
	}
	if err := s.rdb.Set(ctx, userBanKey(normApp, userID), "1", 0).Err(); err != nil {
		return nil, err
	}
	return s.RevokeUserRoutes(ctx, normApp, userID, "")
}

// 递增 epoch 是关键：只删路由不增代数的话，宽限租约内的旧凭证会被 BindOrReuseSession 复用。
// RevokeUserRoutes 强制吊销用户指定设备（deviceID 非空）或全部设备（deviceID 为空）的在线路由，并递增对应设备代数以阻断旧连接复活用。
func (s *RouteStore) RevokeUserRoutes(ctx context.Context, appID string, userID uint64, deviceID string) ([]domain.DeviceRoute, error) {
	normApp := domain.NormalizeAppID(appID)
	rKey := userRouteKey(normApp, userID)
	eKey := userEpochKey(normApp, userID)
	var removed []domain.DeviceRoute

	if deviceID != "" {
		raw, err := s.rdb.HGet(ctx, rKey, deviceID).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return nil, err
		}
		if raw != "" {
			var r domain.DeviceRoute
			if json.Unmarshal([]byte(raw), &r) == nil {
				removed = append(removed, r)
			}
		}
		// 删除设备路由的同时递增该设备 epoch，确保旧会话凭证立即失效
		pipe := s.rdb.Pipeline()
		pipe.HDel(ctx, rKey, deviceID)
		pipe.HIncrBy(ctx, eKey, deviceID, 1)
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, err
		}
	} else {
		m, err := s.rdb.HGetAll(ctx, rKey).Result()
		if err != nil {
			return nil, err
		}
		pipe := s.rdb.Pipeline()
		pipe.Del(ctx, rKey)
		for devID, raw := range m {
			var r domain.DeviceRoute
			if json.Unmarshal([]byte(raw), &r) == nil {
				removed = append(removed, r)
			}
			pipe.HIncrBy(ctx, eKey, devID, 1)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return nil, err
		}
	}

	for _, r := range removed {
		s.localGen.Add(1)
		s.publishRouteChange(ctx, normApp, r.UserID, r.DeviceID)
	}
	return removed, nil
}

// SubscribeRouteChanges 注册路由变更监听回调（同时接收本进程与跨进程 Redis Pub/Sub 通知），返回取消订阅函数。
func (s *RouteStore) SubscribeRouteChanges(fn func(appID string, userID uint64, deviceID string)) func() {
	if fn == nil {
		return func() {}
	}
	s.startPubSubLoopOnce()
	s.subMu.Lock()
	s.nextSub++
	id := s.nextSub
	s.subs[id] = fn
	s.subMu.Unlock()
	return func() {
		s.subMu.Lock()
		delete(s.subs, id)
		s.subMu.Unlock()
	}
}

// startPubSubLoopOnce 懒启动后台协程订阅 Redis 路由变更频道，将收到的事件分发给本地订阅者。
func (s *RouteStore) startPubSubLoopOnce() {
	s.pubsubOnce.Do(func() {
		go func() {
			ps := s.rdb.Subscribe(context.Background(), routeChangeChannel)
			defer ps.Close()
			for msg := range ps.Channel() {
				parts := strings.SplitN(msg.Payload, "|", 3)
				if len(parts) != 3 {
					continue
				}
				uid, err := strconv.ParseUint(parts[1], 10, 64)
				if err != nil {
					continue
				}
				s.notifyLocalSubscribers(parts[0], uid, parts[2])
			}
		}()
	})
}

// publishRouteChange 先同步通知本进程订阅者，再向 Redis Pub/Sub 广播以通知集群内其他节点。
func (s *RouteStore) publishRouteChange(ctx context.Context, appID string, userID uint64, deviceID string) {
	normApp := domain.NormalizeAppID(appID)
	s.notifyLocalSubscribers(normApp, userID, deviceID)
	_ = s.rdb.Publish(ctx, routeChangeChannel, fmt.Sprintf("%s|%d|%s", normApp, userID, deviceID)).Err()
}

// notifyLocalSubscribers 在读锁下快照当前回调切片后锁外依次调用，避免回调重入导致死锁。
func (s *RouteStore) notifyLocalSubscribers(appID string, userID uint64, deviceID string) {
	s.subMu.RLock()
	fns := make([]func(string, uint64, string), 0, len(s.subs))
	for _, fn := range s.subs {
		fns = append(fns, fn)
	}
	s.subMu.RUnlock()
	for _, fn := range fns {
		fn(appID, userID, deviceID)
	}
}

// 供本地缓存持有者比较代际，避免每次推送前都回源 Redis。
// RouteGeneration 返回本实例维护的本地路由变更单调版本号。
func (s *RouteStore) RouteGeneration() uint64 {
	return s.localGen.Load()
}

// ============================================================
// 2. 租户隔离粘性身份四态幂等存储
// ============================================================

// 三条 Lua 脚本对应占位、回滚与受理保护；完成态用普通 SET 覆盖，因为它是终态且带 TTL。
// IdempotencyStore 基于 Redis 实现上行消息的四态（reserving / retryable / accepted / committed）幂等存储，
// 保证客户端重传时始终粘性绑定同一个 ServerMsgID 且绝不降级已提交回执。
type IdempotencyStore struct {
	rdb           *redis.Client // 底层 Redis 客户端实例
	reserveScript *redis.Script // 预编译的原子占位 Lua 脚本（idempReserveLua）
	releaseScript *redis.Script // 预编译的条件释放为可重试态 Lua 脚本（idempReleaseLua）
	acceptScript  *redis.Script // 预编译的已受理回执保护写入 Lua 脚本（idempSaveAcceptedLua）
}

// NewIdempotencyStore 构造基于 Redis 的 IdempotencyStore 并预加载三段幂等状态机 Lua 脚本。
func NewIdempotencyStore(rdb *redis.Client) *IdempotencyStore {
	return &IdempotencyStore{
		rdb:           rdb,
		reserveScript: redis.NewScript(idempReserveLua),
		releaseScript: redis.NewScript(idempReleaseLua),
		acceptScript:  redis.NewScript(idempSaveAcceptedLua),
	}
}

// 键含 senderID、convID 与 clientMsgID，保证同一客户端消息在任何重试路径上落到同一个幂等记录。
// idempKey 生成幂等记录的 Redis 键，使用 `{app_id:sender_uid}` Hash Tag 保证同发送者键落入同一槽位。
func idempKey(appID string, senderID uint64, convID, clientMsgID string) string {
	return fmt.Sprintf("shipim:idemp:{%s}:%s:%s", domain.NewUserKey(appID, senderID).HashTag(), convID, clientMsgID)
}

// 由 Worker 在入队前调用；只有占位成功的调用方才获得处理权，其余情况直接回传 Existing 或 InFlight。
// Reserve 尝试为指定上行消息执行原子幂等占位：
//   - 首次请求、锁已过期或处于 retryable 时获取执行权，并粘性沿用历史绑定的 ServerMsgID；
//   - 若前序请求仍在 lockTTL 内处理中，返回 InFlight=true；
//   - 若已有已受理/已提交回执，直接反序列化并返回 Existing。
func (s *IdempotencyStore) Reserve(ctx context.Context, appID string, senderID uint64, convID, clientMsgID, token string, proposedServerMsgID int64, lockTTL, recordTTL time.Duration) (domain.IdempReserveResult, error) {
	if lockTTL <= 0 {
		lockTTL = 10 * time.Second
	}
	if recordTTL <= 0 {
		recordTTL = 10 * time.Minute
	}
	nowMs := time.Now().UnixMilli()
	lockUntilMs := nowMs + lockTTL.Milliseconds()
	vals, err := s.reserveScript.Run(ctx, s.rdb,
		[]string{idempKey(appID, senderID, convID, clientMsgID)},
		token,
		strconv.FormatInt(proposedServerMsgID, 10),
		nowMs,
		lockUntilMs,
		recordTTL.Milliseconds(),
	).Slice()
	if err != nil {
		return domain.IdempReserveResult{}, err
	}
	if len(vals) != 3 {
		return domain.IdempReserveResult{}, fmt.Errorf("unexpected idempReserveLua len=%d", len(vals))
	}
	stateCode, _ := vals[0].(int64)
	msgIDStr, _ := vals[1].(string)
	// 解析脚本返回的粘性 ServerMsgID，若未返回有效值则回退至本次建议值
	boundMsgID := proposedServerMsgID
	if msgIDStr != "" {
		if parsed, pErr := strconv.ParseInt(msgIDStr, 10, 64); pErr == nil && parsed > 0 {
			boundMsgID = parsed
		}
	}
	switch stateCode {
	case 1: // 占位成功，调用方获得执行权
		return domain.IdempReserveResult{ServerMsgID: boundMsgID}, nil
	case 2: // 并发请求仍在占位锁有效期内处理中
		remainingMs, _ := vals[2].(int64)
		return domain.IdempReserveResult{InFlight: true, ServerMsgID: boundMsgID, RetryAfterMs: remainingMs}, nil
	case 3: // 已存在持久化回执（accepted 或 committed）
		rawStr, _ := vals[2].(string)
		var ack domain.UplinkAck
		if err := json.Unmarshal([]byte(rawStr), &ack); err != nil {
			// 回执反序列化异常时保守按处理中返回，避免误判放行重复写
			return domain.IdempReserveResult{InFlight: true, ServerMsgID: boundMsgID}, nil
		}
		return domain.IdempReserveResult{Existing: &ack, ServerMsgID: ack.ServerMsgID}, nil
	default:
		return domain.IdempReserveResult{}, fmt.Errorf("unknown idemp state=%d", stateCode)
	}
}

// 由入队失败或上游超时的调用方回滚占位；保留原 ServerMsgID 使客户端重试仍拿到同一个 ID。
// Release 在处理失败需允许客户端安全重试时，凭占位 token 将记录原子回退为 __retryable__ 并保留原 ServerMsgID。
func (s *IdempotencyStore) Release(ctx context.Context, appID string, senderID uint64, convID, clientMsgID, token string, recordTTL time.Duration) error {
	if recordTTL <= 0 {
		recordTTL = 10 * time.Minute
	}
	return s.releaseScript.Run(ctx, s.rdb,
		[]string{idempKey(appID, senderID, convID, clientMsgID)},
		token, recordTTL.Milliseconds(),
	).Err()
}

// 在异步受理完成后调用，此时尚无最终 Seq；脚本拒绝覆盖已有 seq>0 的回执，防止终态回退。
// SaveAccepted 保存异步受理阶段（无最终 Seq）的回执，脚本层保证不会覆盖已写入 seq > 0 的最终提交回执。
func (s *IdempotencyStore) SaveAccepted(ctx context.Context, appID string, senderID uint64, convID, clientMsgID string, ack domain.UplinkAck, ttl time.Duration) error {
	raw, err := json.Marshal(ack)
	if err != nil {
		return err
	}
	return s.acceptScript.Run(ctx, s.rdb,
		[]string{idempKey(appID, senderID, convID, clientMsgID)},
		string(raw), ttl.Milliseconds(),
	).Err()
}

// 在消息落库拿到 Seq 后调用，写入终态回执；直接 SET 覆盖是安全的，因为此时已是最高态。
// Complete 写入最终已提交（Committed，含确定 Seq）的 UplinkAck 回执并设置保留 TTL。
func (s *IdempotencyStore) Complete(ctx context.Context, appID string, senderID uint64, convID, clientMsgID string, ack domain.UplinkAck, ttl time.Duration) error {
	raw, err := json.Marshal(ack)
	if err != nil {
		return err
	}
	return s.rdb.Set(ctx, idempKey(appID, senderID, convID, clientMsgID), raw, ttl).Err()
}

// ============================================================
// 3. 兼容历史空洞迁移的防回退 Seq 分配器
// ============================================================

// 这是 domain.SeqAllocator 的实现，保留给历史空洞迁移与兼容测试；
// 正常消息链路已升级为 TimelineStore.CommitBatchTx 在单事务内统一发号。
// SeqAllocator 基于 Redis Lua 脚本与持久化 TimelineStore 实现防回退会话 Seq 分配器；
// 当检测到 Redis 重启或主从切换（run_id 变化）时，自动以持久化水位为基础跳跃步长并登记空洞跳过区间。
type SeqAllocator struct {
	rdb      *redis.Client        // 底层 Redis 客户端实例
	timeline domain.TimelineStore // 持久化时间线存储，用于在冷启动/切换时回查权威水位并登记 Seq 跳号区间
	step     int64                // 故障恢复或缓存丢失时的安全跳跃步长（默认 1000）
	script   *redis.Script        // 预编译的原子分配 Lua 脚本（seq_malloc.lua）

	mu             sync.Mutex       // 保护 run_id 缓存与本地单调下界表的互斥锁
	cachedRunID    string           // 最近一次从 Redis INFO server 读取的实例 run_id
	cachedRunUntil time.Time        // cachedRunID 的缓存过期时间
	overrideRun    string           // 测试故障注入用的强制 run_id 覆盖值
	localFloor     map[string]int64 // 本进程已观测到的各会话最高分配 Seq（scopedConv -> endSeq），用于快路径防回退校验
}

// 由装配层在需要兼容旧发号路径时构造，传入 TimelineStore 用于回查权威水位并登记跳号空洞。
// NewSeqAllocator 构造基于 Redis 的 SeqAllocator；当 step <= 0 时默认使用 1000 作为安全跳跃步长。
func NewSeqAllocator(rdb *redis.Client, timeline domain.TimelineStore, step int64) *SeqAllocator {
	if step <= 0 {
		step = 1000
	}
	return &SeqAllocator{
		rdb:        rdb,
		timeline:   timeline,
		step:       step,
		script:     redis.NewScript(seqMallocLua),
		localFloor: make(map[string]int64),
	}
}

// 短缓存避免每条消息都打 INFO；overrideRun 仅用于集成测试注入主从切换。
// currentRunID 获取当前连接的 Redis 实例 run_id（带短周期本地缓存与测试覆盖支持），用于识别主从切换。
func (a *SeqAllocator) currentRunID(ctx context.Context) string {
	now := time.Now()
	a.mu.Lock()
	if a.overrideRun != "" {
		r := a.overrideRun
		a.mu.Unlock()
		return r
	}
	if a.cachedRunID != "" && now.Before(a.cachedRunUntil) {
		r := a.cachedRunID
		a.mu.Unlock()
		return r
	}
	a.mu.Unlock()

	// 缓存未命中或已过期时，查询 Redis INFO server 提取 run_id 字段
	info, err := a.rdb.Info(ctx, "server").Result()
	if err == nil {
		for _, line := range strings.Split(info, "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "run_id:") {
				rid := strings.TrimPrefix(line, "run_id:")
				a.mu.Lock()
				a.cachedRunID = rid
				a.cachedRunUntil = time.Now().Add(runIDRefreshTTL)
				a.mu.Unlock()
				return rid
			}
		}
	}
	return "default-run-id"
}

// 脚本报错后强制下次重新探测 run_id，防止拿旧身份误判 Redis 未发生切换。
// invalidateRunID 使本地缓存的 Redis run_id 立即失效，在脚本执行出错后强制下次重新探测实例身份。
func (a *SeqAllocator) invalidateRunID() {
	a.mu.Lock()
	a.cachedRunUntil = time.Time{}
	a.mu.Unlock()
}

// 仅供测试：覆写 run_id 并删除计数键，模拟主从切换后计数丢失的场景。
// SimulateFailoverRunID 供集成测试模拟 Redis 主从切换：覆写 run_id 并删除指定会话的当前计数键。
func (a *SeqAllocator) SimulateFailoverRunID(ctx context.Context, convKey, newRunID string) {
	sk := domain.ParseConvKey(convKey).String()
	a.mu.Lock()
	a.overrideRun = newRunID
	a.mu.Unlock()
	_ = a.rdb.Del(ctx, seqConvKey(sk)).Err()
}

// 两个键共用 Hash Tag，必须落在同一槽位，Lua 才能原子比对 run_id 与计数。
// seqConvKey 生成会话当前已分配最大 Seq 的 Redis 键（按 `{scopedConv}` 同槽位）。
func seqConvKey(scopedConv string) string  { return "shipim:seq:{" + scopedConv + "}:cur" }

// seqRunIDKey 生成记录该会话最近一次发号所处 Redis run_id 的键（与 seqConvKey 同槽位）。
func seqRunIDKey(scopedConv string) string { return "shipim:seq:{" + scopedConv + "}:run" }

// 由需要兼容旧发号路径的调用方使用；生产主链路应走 TimelineStore.CommitBatchTx 事务发号。
// 单调性由 Lua 内的 INCRBY 保证，唯一性由 run_id 比对加持久化水位兜底共同保证。
// Malloc 为指定会话原子申请一段连续的 [start, end]（长度为 count）Seq 号段：
// 1. 快路径：若本地已记录该会话下界，先尝试免查数据库的快速 Lua 分配（allowInit="0"）；
// 2. 慢路径（冷启动或检测到 Redis run_id 变化/丢键）：回查 TimelineStore 持久化水位后以 allowInit="1" 执行分配，
//    若 Lua 触发了安全跳号，则在返回前将跳过区间持久化登记到 TimelineStore，防止读水位永久卡死。
func (a *SeqAllocator) Malloc(ctx context.Context, convKey string, count int64) (int64, int64, error) {
	if count <= 0 {
		return 0, 0, errors.New("count must be positive")
	}
	sk := domain.ParseConvKey(convKey).String()
	runID := a.currentRunID(ctx)

	a.mu.Lock()
	floor, knownConv := a.localFloor[sk]
	a.mu.Unlock()

	// 快路径：仅当本地已知该会话且 Redis 状态未发生切换/丢失时直接一步分配
	if knownConv {
		vals, err := a.script.Run(ctx, a.rdb,
			[]string{seqConvKey(sk), seqRunIDKey(sk)},
			count, runID, floor, a.step, "0",
		).Int64Slice()
		if err != nil {
			a.invalidateRunID()
			return 0, 0, err
		}
		if len(vals) == 4 && vals[0] > 0 {
			a.recordFloor(sk, vals[1])
			return vals[0], vals[1], nil
		}
	}

	// 慢路径：结合持久化 TimelineStore 的权威水位计算防回退基线，再以 allowInit="1" 执行初始化/跳步分配
	durable := floor
	if a.timeline != nil {
		head, err := a.timeline.GetConvHead(ctx, sk)
		if err != nil {
			return 0, 0, err
		}
		if head > durable {
			durable = head
		}
	}
	vals, err := a.script.Run(ctx, a.rdb,
		[]string{seqConvKey(sk), seqRunIDKey(sk)},
		count, runID, durable, a.step, "1",
	).Int64Slice()
	if err != nil {
		a.invalidateRunID()
		return 0, 0, err
	}
	if len(vals) != 4 || vals[0] <= 0 {
		return 0, 0, fmt.Errorf("unexpected lua seq result: %v", vals)
	}
	// vals[2]..vals[3] 非空表示因故障恢复产生了安全跳号区间，需立即登记到 TimelineStore 的 skipRanges
	if vals[2] > 0 && vals[3] >= vals[2] && a.timeline != nil {
		if err := a.timeline.RecordSeqSkip(ctx, sk, vals[2], vals[3]); err != nil {
			return 0, 0, err
		}
	}
	a.recordFloor(sk, vals[1])
	return vals[0], vals[1], nil
}

// 只升不降：本地下界一旦抬高，后续快路径即便看到 Redis 计数回退也会被慢路径拦截。
// recordFloor 单调更新本进程记录的会话最高已分配 Seq 下界。
func (a *SeqAllocator) recordFloor(scopedConv string, endSeq int64) {
	a.mu.Lock()
	if endSeq > a.localFloor[scopedConv] {
		a.localFloor[scopedConv] = endSeq
	}
	a.mu.Unlock()
}

// 取 Redis 实时值与持久化水位中的较大者，避免只读 Redis 时看到故障恢复前的小值。
// CurrentMax 查询指定会话当前已知的最大 Seq，取 Redis 实时计数与 TimelineStore 持久化水位的较大值。
func (a *SeqAllocator) CurrentMax(ctx context.Context, convKey string) (int64, error) {
	sk := domain.ParseConvKey(convKey).String()
	var durable int64
	if a.timeline != nil {
		if h, err := a.timeline.GetConvHead(ctx, sk); err == nil {
			durable = h
		}
	}
	raw, err := a.rdb.Get(ctx, seqConvKey(sk)).Result()
	if err == nil {
		if v, pErr := strconv.ParseInt(raw, 10, 64); pErr == nil && v >= durable {
			return v, nil
		}
	}
	return durable, nil
}
