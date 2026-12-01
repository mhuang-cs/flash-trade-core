-- KEYS[1]: hct:idem:{idemToken}
-- KEYS[2]: hct:stock:{skuId}
-- KEYS[3]: hct:deduct_rec:{orderNo}
-- ARGV[1]: orderNo
-- ARGV[2]: quantity
-- ARGV[3]: idemTtlSeconds
-- 返回值格式: {code, payload}
-- code = 2  : 幂等命中（重复请求），payload 为已有 orderNo
-- code = 1  : 预扣成功，payload 为剩余库存
-- code = 0  : 库存不足
-- code = -1 : SKU 未预热到 Redis

local existingOrder = redis.call('GET', KEYS[1])
if existingOrder then
    return {2, existingOrder}
end

local stockStr = redis.call('GET', KEYS[2])
if not stockStr then
    return {-1, 'SKU_NOT_WARMED'}
end

local stock = tonumber(stockStr)
local qty = tonumber(ARGV[2])
if stock < qty then
    return {0, tostring(stock)}
end

local remain = redis.call('DECRBY', KEYS[2], qty)
redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[3]))
-- 扣减凭证保留 24 小时，确保后续异常回滚与超时关单的库存回补严格幂等
redis.call('SET', KEYS[3], tostring(qty), 'EX', 86400)
return {1, tostring(remain)}