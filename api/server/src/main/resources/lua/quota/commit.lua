-- 结算原子脚本（COMMIT）
-- 覆盖全部 4 种状态转移：COMMITTED 幂等 / FROZEN 正常结算 / CANCELLED 迟到补记 / 孤儿提交
--
-- KEYS:
--   KEYS[1]: childBalKey
--   KEYS[2]: reqKey
--   KEYS[3]: zsetKey
--   KEYS[4]: streamKey
--   KEYS[5]: parentBalKey（可选，仅当 parentAk ~= '' 时传入，防 Cluster CROSSSLOT）
--
-- ARGV:
--   ARGV[1]: requestId
--   ARGV[2]: akCode
--   ARGV[3]: parentAk（独立 AK 传空串 ''）
--   ARGV[4]: month（yyyy-MM）
--   ARGV[5]: actualAmt（微厘，非负整数字符串）
--   ARGV[6]: zsetMember（requestId|akCode|parentAkCode|yyyy-MM）
--   ARGV[7]: billingSource（UPSTREAM_USAGE / ESTIMATED_ON_ABORT）
--   ARGV[8]: isShadow（'1' = 影子模式绝不 XADD，'0' = 正式写入 Stream）
--   ARGV[9]: reqTtlSeconds（凭证 TTL，默认 2h = 7200）
--   ARGV[10]: endpoint（可选，默认空串 ''）
--   ARGV[11]: model（可选，默认空串 ''）
--   ARGV[12]: channelCode（可选，默认空串 ''）
--
-- 返回值契约 (MULTI):
--   {'OK', 'IDEMPOTENT'}
--   {'NEED_INIT', missingChildFlag, missingParentFlag}
--   {'OK', 'NORMAL', frozenAmt, actualAmt}
--   {'LATE_COMMITTED', frozenAmt, actualAmt}
--   {'ORPHAN_COMMITTED', 0, actualAmt}

local childBalKey = KEYS[1]
local reqKey = KEYS[2]
local zsetKey = KEYS[3]
local streamKey = KEYS[4]

local requestId = ARGV[1]
local akCode = ARGV[2]
local parentAk = ARGV[3]
local hasParent = (parentAk ~= nil and parentAk ~= '')
local parentBalKey = hasParent and KEYS[5] or nil

local month = ARGV[4]
local actualAmtRaw = ARGV[5]
local actualAmt = tonumber(actualAmtRaw)
local zsetMember = ARGV[6]
local billingSource = ARGV[7]
local isShadow = ARGV[8]
local reqTtlSeconds = tonumber(ARGV[9])
local endpoint = ARGV[10] or ''
local model = ARGV[11] or ''
local channelCode = ARGV[12] or ''

if not actualAmt or actualAmt < 0 then
    return redis.error_reply('ERR invalid actualAmt')
end

-- 辅助函数 1：安全扣减 frozen（极端驱逐重建导致 curFrozen < delta 时下限钳位到 0，严禁扣成负数）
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

-- 辅助函数 2：非影子模式下写入结算 Stream（包含 8 个标准字段 + 3 个可选元数据字段）
local function emitStreamIfNotShadow(frozenAmt, commitType)
    if isShadow ~= '1' then
        redis.call('XADD', streamKey, '*',
            'requestId', requestId,
            'akCode', akCode,
            'parentAk', parentAk,
            'month', month,
            'frozenAmt', string.format('%.0f', frozenAmt),
            'actualAmt', actualAmtRaw,
            'commitType', commitType,
            'billingSource', billingSource,
            'endpoint', endpoint,
            'model', model,
            'channelCode', channelCode)
    end
end

-- 注意：Redis Lua 中 HGET 未命中返回 false 而非 nil
local status = redis.call('HGET', reqKey, 'status')

-- 1. COMMITTED 幂等早返回（不修改账本、不重复 XADD）
if status == 'COMMITTED' then
    return {'OK', 'IDEMPOTENT'}
end

-- 2. 冷启动存在性检查（子/父账本必须已初始化，避免隐式建 Key 导致 used 倒挂）
local missingChild = (redis.call('EXISTS', childBalKey) == 0) and 1 or 0
local missingParent = (hasParent and redis.call('EXISTS', parentBalKey) == 0) and 1 or 0

if missingChild == 1 or missingParent == 1 then
    return {'NEED_INIT', missingChild, missingParent}
end

-- 3. FROZEN -> COMMITTED（正常结算，无条件允许 actual > frozen）
if status == 'FROZEN' then
    local frozenAmt = tonumber(redis.call('HGET', reqKey, 'frozenAmt') or '0') or 0
    safeDecrFrozen(childBalKey, frozenAmt)
    if hasParent then
        safeDecrFrozen(parentBalKey, frozenAmt)
    end
    redis.call('HINCRBY', childBalKey, 'used', actualAmtRaw)
    if hasParent then
        redis.call('HINCRBY', parentBalKey, 'used', actualAmtRaw)
    end
    redis.call('HSET', reqKey, 'status', 'COMMITTED', 'actualAmt', actualAmtRaw, 'billingSource', billingSource)
    -- 结算完成后续期 TTL，保证长请求结算后仍享有完整 2h 防重试幂等窗口
    if reqTtlSeconds and reqTtlSeconds > 0 then
        redis.call('EXPIRE', reqKey, reqTtlSeconds)
    end
    redis.call('ZREM', zsetKey, zsetMember)
    emitStreamIfNotShadow(frozenAmt, 'NORMAL')
    return {'OK', 'NORMAL', frozenAmt, actualAmt}
end

-- 4. CANCELLED -> COMMITTED（僵尸回收后迟到提交 LATE_COMMIT，严禁再扣减 frozen）
if status == 'CANCELLED' then
    local frozenAmt = tonumber(redis.call('HGET', reqKey, 'frozenAmt') or '0') or 0
    redis.call('HINCRBY', childBalKey, 'used', actualAmtRaw)
    if hasParent then
        redis.call('HINCRBY', parentBalKey, 'used', actualAmtRaw)
    end
    redis.call('HSET', reqKey, 'status', 'COMMITTED', 'actualAmt', actualAmtRaw, 'billingSource', billingSource)
    -- 结算完成后续期 TTL，保证长请求结算后仍享有完整 2h 防重试幂等窗口
    if reqTtlSeconds and reqTtlSeconds > 0 then
        redis.call('EXPIRE', reqKey, reqTtlSeconds)
    end
    redis.call('ZREM', zsetKey, zsetMember)
    emitStreamIfNotShadow(frozenAmt, 'LATE_COMMIT')
    return {'LATE_COMMITTED', frozenAmt, actualAmt}
end

-- 5. not status -> COMMITTED（凭证超 2h TTL 过期或丢失 -> ORPHAN_COMMIT，严禁碰 frozen）
if not status then
    redis.call('HINCRBY', childBalKey, 'used', actualAmtRaw)
    if hasParent then
        redis.call('HINCRBY', parentBalKey, 'used', actualAmtRaw)
    end
    redis.call('HSET', reqKey, 'status', 'COMMITTED', 'akCode', akCode, 'parentAk', parentAk,
        'frozenAmt', '0', 'actualAmt', actualAmtRaw, 'billingSource', billingSource)
    -- 新建终态凭证默认 TTL = -1，必须显式设过期防止内存泄漏
    if reqTtlSeconds and reqTtlSeconds > 0 then
        redis.call('EXPIRE', reqKey, reqTtlSeconds)
    end
    redis.call('ZREM', zsetKey, zsetMember)
    emitStreamIfNotShadow(0, 'ORPHAN_COMMIT')
    return {'ORPHAN_COMMITTED', 0, actualAmt}
end

return redis.error_reply('ERR unexpected req status: ' .. tostring(status))
