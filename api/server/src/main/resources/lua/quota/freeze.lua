-- 预冻结原子脚本（FREEZE）
-- 原则：先幂等 -> 再冷启动检查 -> 再父子只读全校验（零副作用）-> 最后统一原子写
--
-- KEYS:
--   KEYS[1]: childBalKey
--   KEYS[2]: reqKey
--   KEYS[3]: zsetKey
--   KEYS[4]: parentBalKey（可选，仅当 parentAk ~= '' 时传入，防 Cluster CROSSSLOT）
--
-- ARGV:
--   ARGV[1]: akCode
--   ARGV[2]: parentAk（独立 AK 传空串 ''）
--   ARGV[3]: frozenAmt（微厘，非负整数字符串）
--   ARGV[4]: childQuota（微厘；独立 AK 必校验，子 AK 仅 > 0 时校验）
--   ARGV[5]: parentQuota（微厘；有父 AK 时必校验）
--   ARGV[6]: expireAtMs（僵尸回收时间戳，毫秒）
--   ARGV[7]: zsetMember（requestId|akCode|parentAkCode|yyyy-MM）
--   ARGV[8]: reqTtlSeconds（凭证 TTL，默认 2h = 7200）
--
-- 返回值契约 (MULTI):
--   {'ALREADY_EXISTS', existingStatus}
--   {'NEED_INIT', missingChildFlag, missingParentFlag}   -- flag 为 1 或 0
--   {'REJECT_CHILD_QUOTA', childUsed, childFrozen}
--   {'REJECT_PARENT_QUOTA', parentUsed, parentFrozen}
--   {'OK', frozenAmt}

local childBalKey = KEYS[1]
local reqKey = KEYS[2]
local zsetKey = KEYS[3]

local akCode = ARGV[1]
local parentAk = ARGV[2]
local hasParent = (parentAk ~= nil and parentAk ~= '')
local parentBalKey = hasParent and KEYS[4] or nil

local frozenAmtRaw = ARGV[3]
local frozenAmt = tonumber(frozenAmtRaw)
local childQuota = tonumber(ARGV[4])
local parentQuota = tonumber(ARGV[5])
local expireAtMs = ARGV[6]
local zsetMember = ARGV[7]
local reqTtlSeconds = tonumber(ARGV[8])

if not frozenAmt or frozenAmt < 0 then
    return redis.error_reply('ERR invalid frozenAmt')
end
if (not hasParent) and (not childQuota or childQuota < 0) then
    return redis.error_reply('ERR invalid childQuota')
end
if hasParent and (not parentQuota or parentQuota < 0) then
    return redis.error_reply('ERR invalid parentQuota')
end

-- 辅助函数：一次 HMGET 读取账本的 used 和 frozen（缺失字段按 0 处理）
local function readBalance(balKey)
    local vals = redis.call('HMGET', balKey, 'used', 'frozen')
    local used = tonumber(vals[1] or '0') or 0
    local frozen = tonumber(vals[2] or '0') or 0
    return used, frozen
end

-- 1. 幂等检查（Redis Lua 中 HGET 未命中返回 false 而非 nil）
local existingStatus = redis.call('HGET', reqKey, 'status')
if existingStatus then
    return {'ALREADY_EXISTS', existingStatus}
end

-- 2. 冷启动存在性检查（子/父账本均须已初始化，禁止隐式当 0 累加）
local missingChild = (redis.call('EXISTS', childBalKey) == 0) and 1 or 0
local missingParent = (hasParent and redis.call('EXISTS', parentBalKey) == 0) and 1 or 0

if missingChild == 1 or missingParent == 1 then
    return {'NEED_INIT', missingChild, missingParent}
end

-- 3. 父子只读全校验（零副作用，严禁写操作）
if (not hasParent) or (childQuota and childQuota > 0) then
    local childUsed, childFrozen = readBalance(childBalKey)
    if childUsed + childFrozen + frozenAmt > childQuota then
        return {'REJECT_CHILD_QUOTA', childUsed, childFrozen}
    end
end
if hasParent then
    local parentUsed, parentFrozen = readBalance(parentBalKey)
    if parentUsed + parentFrozen + frozenAmt > parentQuota then
        return {'REJECT_PARENT_QUOTA', parentUsed, parentFrozen}
    end
end

-- 4. 统一原子写入阶段（全部校验通过后才落写）
redis.call('HINCRBY', childBalKey, 'frozen', frozenAmtRaw)
if hasParent then
    redis.call('HINCRBY', parentBalKey, 'frozen', frozenAmtRaw)
end
redis.call('HSET', reqKey, 'status', 'FROZEN', 'akCode', akCode, 'parentAk', parentAk, 'frozenAmt', frozenAmtRaw, 'actualAmt', '0', 'expireAt', expireAtMs)
if reqTtlSeconds and reqTtlSeconds > 0 then
    redis.call('EXPIRE', reqKey, reqTtlSeconds)
end
redis.call('ZADD', zsetKey, expireAtMs, zsetMember)
return {'OK', frozenAmt}
