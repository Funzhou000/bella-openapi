-- 主动取消冻结（CANCEL）与僵尸超时回收（CANCEL_ZOMBIE）原子脚本
--
-- KEYS:
--   KEYS[1]: childBalKey
--   KEYS[2]: reqKey
--   KEYS[3]: zsetKey
--   KEYS[4]: parentBalKey（可选，仅当 parentAk ~= '' 时传入，防 Cluster CROSSSLOT）
--
-- ARGV:
--   ARGV[1]: parentAk（独立 AK 传空串 ''）
--   ARGV[2]: zsetMember（requestId|akCode|parentAkCode|yyyy-MM）
--   ARGV[3]: isZombie（'1' = Reaper 僵尸回收，'0' = 业务主动取消）
--   ARGV[4]: nowMs（当前毫秒时间戳）
--
-- 返回值 (MULTI):
--   {'OK', 'CANCELLED', frozenAmt}
--   {'OK', 'CANCELLED' | 'COMMITTED' | 'MISSING' | otherStatus}
--   {'NOT_EXPIRED', expireAt}

local childBalKey = KEYS[1]
local reqKey = KEYS[2]
local zsetKey = KEYS[3]

local parentAk = ARGV[1]
local hasParent = (parentAk ~= nil and parentAk ~= '')
local parentBalKey = hasParent and KEYS[4] or nil

local zsetMember = ARGV[2]
local isZombie = ARGV[3]
local nowMs = tonumber(ARGV[4]) or 0

-- 安全扣减 frozen：账本不存在时不创建脏 Key；异常驱逐重建后下限钳位到 0，防止 frozen 变负
local function safeDecrFrozen(balKey, delta)
    if not balKey or delta <= 0 then
        return
    end
    if redis.call('EXISTS', balKey) == 0 then
        return
    end
    local curFrozen = tonumber(redis.call('HGET', balKey, 'frozen') or '0') or 0
    if curFrozen >= delta then
        redis.call('HINCRBY', balKey, 'frozen', -delta)
    else
        redis.call('HSET', balKey, 'frozen', '0')
    end
end

-- 注意：Redis Lua 中 HGET 未命中返回 false 而非 nil
local status = redis.call('HGET', reqKey, 'status')

if not status or status == 'CANCELLED' or status == 'COMMITTED' then
    redis.call('ZREM', zsetKey, zsetMember)
    return {'OK', status or 'MISSING'}
end

if status == 'FROZEN' then
    if isZombie == '1' then
        local expireAt = tonumber(redis.call('HGET', reqKey, 'expireAt') or '0') or 0
        if nowMs < expireAt then
            return {'NOT_EXPIRED', expireAt}
        end
    end

    local frozenAmt = tonumber(redis.call('HGET', reqKey, 'frozenAmt') or '0') or 0
    safeDecrFrozen(childBalKey, frozenAmt)
    if hasParent then
        safeDecrFrozen(parentBalKey, frozenAmt)
    end

    redis.call('HSET', reqKey, 'status', 'CANCELLED')
    redis.call('ZREM', zsetKey, zsetMember)
    return {'OK', 'CANCELLED', frozenAmt}
end

-- 防御性兜底：未知状态仅清理过期索引，避免僵尸扫描死循环
redis.call('ZREM', zsetKey, zsetMember)
return {'OK', tostring(status)}
