-- KEYS[1]: hct:deduct_rec:{orderNo}
-- KEYS[2]: hct:stock:{skuId}
-- KEYS[3]: hct:idem:{idemToken} (可选，仅下单落库前异常回滚时清理)
-- ARGV[1]: quantity
-- ARGV[2]: releaseIdem ("1" 表示清理幂等 Token，"0" 表示超时关单保留幂等防重放)
-- 返回值: 1=成功回补, 0=已回补过或无扣减记录(幂等忽略)

local deleted = redis.call('DEL', KEYS[1])
if deleted == 0 then
    return 0
end

local qty = tonumber(ARGV[1])
redis.call('INCRBY', KEYS[2], qty)

if ARGV[2] == '1' and KEYS[3] ~= '' then
    redis.call('DEL', KEYS[3])
end
return 1