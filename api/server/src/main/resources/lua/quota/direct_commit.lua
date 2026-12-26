-- 非 Chat 端点统一无冻结原子入账脚本（DIRECT_COMMIT）
-- 适用场景：已切 ENFORCE 的 rootAkCode 下无需前置 FREEZE 的端点，共用同一套 Redis 账本与 Stream
--
-- KEYS:
--   KEYS[1]: childBalKey
--   KEYS[2]: reqKey
--   KEYS[3]: streamKey
--   KEYS[4]: parentBalKey（可选，仅当 parentAk ~= '' 时传入，防 Cluster CROSSSLOT）
--
-- ARGV:
--   ARGV[1]: requestId
--   ARGV[2]: akCode
--   ARGV[3]: parentAk（独立 AK 传空串 ''）
--   ARGV[4]: month（yyyy-MM）
--   ARGV[5]: actualAmt（微厘，非负整数字符串）
--   ARGV[6]: billingSource
--   ARGV[7]: isShadow（'1' = 影子模式不写 Stream，'0' = 正式写入 Stream）
--   ARGV[8]: reqTtlSeconds（凭证 TTL，默认 2h = 7200）
--   ARGV[9]: endpoint（可选，默认空串 ''）
--   ARGV[10]: model（可选，默认空串 ''）
--   ARGV[11]: channelCode（可选，默认空串 ''）
--
-- 返回值 (MULTI):
--   {'OK', 'IDEMPOTENT'}
--   {'NEED_INIT', missingChildFlag, missingParentFlag}
--   {'OK', 'DIRECT_NO_FREEZE', actualAmt}

local childBalKey = KEYS[1]
local reqKey = KEYS[2]
local streamKey = KEYS[3]

local requestId = ARGV[1]
local akCode = ARGV[2]
local parentAk = ARGV[3]
local hasParent = (parentAk ~= nil and parentAk ~= '')
local parentBalKey = hasParent and KEYS[4] or nil

local month = ARGV[4]
local actualAmtRaw = ARGV[5]
local actualAmt = tonumber(actualAmtRaw)
local billingSource = ARGV[6]
local isShadow = ARGV[7]
local reqTtlSeconds = tonumber(ARGV[8])
local endpoint = ARGV[9] or ''
local model = ARGV[10] or ''
local channelCode = ARGV[11] or ''

if not actualAmt or actualAmt < 0 then
    return redis.error_reply('ERR invalid actualAmt')
end

-- 1. 幂等检查
local status = redis.call('HGET', reqKey, 'status')
if status == 'COMMITTED' then
    return {'OK', 'IDEMPOTENT'}
end

-- 2. 冷启动存在性检查（子/父账本必须已初始化，禁止隐式当 0 累加）
local childExists = redis.call('EXISTS', childBalKey)
local parentExists = (not hasParent) and 1 or redis.call('EXISTS', parentBalKey)
if childExists == 0 or parentExists == 0 then
    local missingChild = (childExists == 0) and 1 or 0
    local missingParent = (parentExists == 0) and 1 or 0
    return {'NEED_INIT', missingChild, missingParent}
end

-- 3. 原子累加父子 used + 回写终态凭证 + 非影子模式 XADD
redis.call('HINCRBY', childBalKey, 'used', actualAmtRaw)
if hasParent then
    redis.call('HINCRBY', parentBalKey, 'used', actualAmtRaw)
end

redis.call('HSET', reqKey,
    'status', 'COMMITTED',
    'akCode', akCode,
    'parentAk', parentAk,
    'frozenAmt', '0',
    'actualAmt', actualAmtRaw,
    'billingSource', billingSource)

if reqTtlSeconds and reqTtlSeconds > 0 then
    redis.call('EXPIRE', reqKey, reqTtlSeconds)
end

if isShadow ~= '1' then
    redis.call('XADD', streamKey, '*',
        'requestId', requestId,
        'akCode', akCode,
        'parentAk', parentAk,
        'month', month,
        'frozenAmt', '0',
        'actualAmt', actualAmtRaw,
        'commitType', 'DIRECT_NO_FREEZE',
        'billingSource', billingSource,
        'endpoint', endpoint,
        'model', model,
        'channelCode', channelCode)
end

return {'OK', 'DIRECT_NO_FREEZE', actualAmt}
