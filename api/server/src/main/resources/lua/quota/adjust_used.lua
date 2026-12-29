-- 在线对账安全增量纠偏 / 幂等补账同步脚本（仅在账本 Key 存在时执行 HINCRBY，严禁隐式建脏 Key 或 HSET 覆写）
--
-- KEYS:
--   KEYS[1]: balKey ([shadow:]quota:{q:N}:{yyyy-MM}:bal:{akCode})
--
-- ARGV:
--   ARGV[1]: deltaMicroCents（有符号十进制整数字符串，单位：微厘）
--
-- 返回值 (MULTI):
--   {'MISSING'}                          账本不存在，未做任何写入
--   {'NOOP', curUsed}                    增量为 0，未做修改
--   {'ADJUSTED', appliedDelta, newUsed}  实际施加的增量与更新后的 used 值

local balKey = KEYS[1]
local delta = tonumber(ARGV[1])

if not delta then
    return redis.error_reply('ERR invalid deltaMicroCents')
end

if redis.call('EXISTS', balKey) == 0 then
    return {'MISSING'}
end

local curUsed = tonumber(redis.call('HGET', balKey, 'used') or '0') or 0

if delta == 0 then
    return {'NOOP', curUsed}
end

if delta > 0 then
    local newUsed = redis.call('HINCRBY', balKey, 'used', delta)
    return {'ADJUSTED', delta, newUsed}
end

-- 负差额修正：全程仅使用 HINCRBY 并做下限钳位到 0，绝不使用 HSET 覆写
if curUsed + delta >= 0 then
    local newUsed = redis.call('HINCRBY', balKey, 'used', delta)
    return {'ADJUSTED', delta, newUsed}
end

local appliedDelta = -curUsed
local newUsed = curUsed
if appliedDelta ~= 0 then
    newUsed = redis.call('HINCRBY', balKey, 'used', appliedDelta)
end
return {'ADJUSTED', appliedDelta, newUsed}
