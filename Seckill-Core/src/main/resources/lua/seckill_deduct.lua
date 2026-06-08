-- KEYS[1] = seckill:stock:{productId}
-- 原子检查并扣减 Redis 中的秒杀库存
-- 返回值: 扣减后的剩余库存(>=0)，-1 表示库存不足，-2 表示库存 key 不存在

local key = KEYS[1]
local exists = redis.call('EXISTS', key)

if exists == 0 then
    return -2
end

local stock = tonumber(redis.call('GET', key))

if stock <= 0 then
    return -1
end

return redis.call('DECR', key)
