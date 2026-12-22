-- 幂等初始化 AK 月账本 Hash（冷启动回源专用，严禁覆盖已存在账本）
--
-- KEYS:
--   KEYS[1]: balKey ([shadow:]quota:{q:N}:{yyyy-MM}:bal:{akCode})
--
-- ARGV:
--   ARGV[1]: dbUsedMicroCents（来自 MySQL apikey_month_cost，单位：微厘，非负整数字符串）
--   ARGV[2]: ttlSeconds（账本 TTL 秒数，默认 40d = 3456000）
--
-- 返回值 (MULTI):
--   {'ALREADY_EXISTS'}  账本已存在，未做任何覆盖
--   {'INITIALIZED'}     首次初始化成功（used = dbUsedMicroCents, frozen = 0）

local balKey = KEYS[1]
local dbUsedRaw = ARGV[1]
local dbUsed = tonumber(dbUsedRaw)
local ttlSeconds = tonumber(ARGV[2])

if not dbUsed or dbUsed < 0 then
    return redis.error_reply('ERR invalid dbUsedMicroCents')
end

if redis.call('EXISTS', balKey) == 1 then
    return {'ALREADY_EXISTS'}
end

-- 双重保护：即使极端竞争下存在字段，HSETNX 也绝不会用旧 dbUsed 覆写新 used
-- 直接传原始十进制字符串 ARGV[1]，避免 Lua 5.1 tostring() 在 >= 1e14 时转为科学计数法
redis.call('HSETNX', balKey, 'used', dbUsedRaw)
redis.call('HSETNX', balKey, 'frozen', '0')

if ttlSeconds and ttlSeconds > 0 then
    redis.call('EXPIRE', balKey, ttlSeconds)
end

return {'INITIALIZED'}
