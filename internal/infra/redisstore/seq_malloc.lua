-- Production Redis Lua script for rollback-safe batch Seq allocation (OpenIM Malloc x Plato runID jump).
-- KEYS[1]: shipim:seq:conv:{conv_id} (integer current seq)
-- KEYS[2]: shipim:seq:run:{conv_id}  (last verified Redis master run_id for this conv)
-- ARGV[1]: count                     (batch size >= 1)
-- ARGV[2]: current_run_id            (current Redis server run_id)
-- ARGV[3]: durable_watermark         (known/MongoDB committed seq floor, >= 0)
-- ARGV[4]: jump_step                 (safety jump step on failover/recovery, e.g. 1000)
-- ARGV[5]: has_authoritative_durable ("1" if caller queried durable store, "0" on hot fast-path)
-- Returns: {start_seq, end_seq, jump_from, jump_to}

local count = tonumber(ARGV[1])
local cur_run_id = ARGV[2]
local durable = tonumber(ARGV[3]) or 0
local step = tonumber(ARGV[4]) or 1000
local has_auth = (ARGV[5] == "1")

local stored_run_id = redis.call("GET", KEYS[2])
local cur_seq = tonumber(redis.call("GET", KEYS[1]))

local jump_from = 0
local jump_to = 0
local need_recover = (not cur_seq) or (stored_run_id ~= cur_run_id) or (cur_seq < durable)
if need_recover then
    if not has_auth then
        return {-1, -1, 0, 0}
    end
    local prev_known = cur_seq or 0
    if durable > prev_known then
        prev_known = durable
    end
    if prev_known > 0 then
        local skip_start = durable
        if cur_seq and cur_seq > skip_start then
            skip_start = cur_seq
        end
        jump_from = (durable > 0 and (durable + 1)) or 1
        cur_seq = prev_known + step
        jump_to = cur_seq
    else
        cur_seq = 0
    end
    redis.call("SET", KEYS[1], cur_seq)
    redis.call("SET", KEYS[2], cur_run_id)
end

local end_seq = redis.call("INCRBY", KEYS[1], count)
local start_seq = end_seq - count + 1
return {start_seq, end_seq, jump_from, jump_to}
