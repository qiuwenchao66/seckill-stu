# v2 — Redis 缓存 + Lua 原子扣减

## 一、背景

v1 暴露了两个核心问题：
1. **性能瓶颈**：UPDATE 行锁让所有请求串行化，QPS ~400
2. **缓存穿透**：每次查询商品都直连 DB

v2 引入 Redis 解决这两个问题。

---

## 二、架构

```
Client → Controller → Service → Redis Lua 原子扣减 → MySQL 同步落单
                         ↓
                    Redis 缓存商品详情（防穿透 + 防击穿）
```

### 2.1 Redis 数据结构设计

| Key | 类型 | 值 | 说明 |
|-----|------|-----|------|
| `seckill:stock:{productId}` | String | 库存数字 | Lua 原子扣减 |
| `seckill:product:{productId}` | String(JSON) | 商品对象 | 缓存商品详情，TTL 10min |
| `seckill:product:{不存在ID}` | String | `__NULL__` | 空值占位，TTL 1min（防穿透） |

---

## 三、核心原理

### 3.1 Lua 脚本原子性

**问题**：如果分两步操作 Redis：
```java
String stock = redis.get("seckill:stock:1");  // 步骤1
if (Integer.parseInt(stock) > 0) {
    redis.decr("seckill:stock:1");              // 步骤2
}
```

在步骤 1 和 2 之间，另一个线程可能也读到了 stock > 0，两个线程都执行 DECR，导致：
- stock 从 1 → -1（超卖）

**解决**：Lua 脚本在 Redis 服务端执行，执行期间不会被其他命令插入。

```lua
local key = KEYS[1]
local exists = redis.call('EXISTS', key)
if exists == 0 then return -2 end       -- key 不存在（未预热）

local stock = tonumber(redis.call('GET', key))
if stock <= 0 then return -1 end        -- 库存不足

return redis.call('DECR', key)           -- 原子扣减，返回剩余库存
```

**Redis 执行模型**：
- Redis 是单线程事件循环
- Lua 脚本作为一个整体提交执行
- 脚本执行期间，其他客户端的命令排队等待
- 脚本执行完才处理下一个命令

### 3.2 缓存策略：Cache-Aside + 空值防穿透

```
读商品详情：
  1. GET seckill:product:{id}
  2. 命中 → 直接返回
  3. 未命中 → SELECT FROM DB
  4. DB 有数据 → SET seckill:product:{id} = JSON, TTL 10min
  5. DB 也是 null → SET seckill:product:{id} = "__NULL__", TTL 1min
```

**空值缓存的作用**：
```
恶意请求: GET /api/products/99999（不存在）
无防护:  每次穿透到 DB → SELECT * WHERE id=99999 → 空
         100 万次请求 = 100 万次 DB 查询

有空值:  第一次穿透 → DB 返回空 → 缓存 "__NULL__" 1 分钟
         后续 1 分钟内 → 直接从 Redis 返回空，不查 DB
```

### 3.3 启动预热

```java
@Component
public class ProductCachePreloader implements ApplicationRunner {
    @Override
    public void run(ApplicationArguments args) {
        // 加载所有商品库存到 Redis
        for (Product p : productMapper.selectList(null)) {
            redis.set("seckill:stock:" + p.getId(), p.getStock());
        }
    }
}
```

**为什么需要预热？**
- 如果不预热，第一个请求到达时 Redis key 不存在
- Lua 脚本返回 -2 → 抛异常
- 且第一个请求还要穿透到 DB 加载数据
- 预热让所有库存在应用启动时就 Ready

---

## 四、缓存三大问题详解

### 4.1 缓存穿透

**定义**：查询一个**不存在**的数据，缓存中查不到，每次都穿透到 DB。

**v2 的防护**：空值缓存 `__NULL__`。

```
正常请求 id=1:  Redis Miss → DB Hit → 缓存 Product → 后续命中
恶意请求 id=-1: Redis Miss → DB Miss → 缓存 __NULL__ → 后续命中空值
```

### 4.2 缓存击穿

**定义**：一个**热点 key** 在过期的瞬间，大量请求同时穿透到 DB。

**v2 的防护手段**：预热让 key 在请求流量到来前已存在；合理设置 TTL（10min 足够覆盖秒杀窗口）；生产环境需加互斥锁（`SET NX` 只让一个线程回源 DB）。

### 4.3 缓存雪崩

**定义**：大量缓存 key **同时过期**，所有请求集中打到 DB。

**v2 的防护**：不同商品预热时间本就分散；TTL 可加随机偏移；Redis 哨兵/集群保证高可用。

---

## 五、v2 下单流程

```java
@Transactional
public Order createSeckillOrderV2(Long userId, Long productId) {
    // 1. Redis Lua 原子扣减
    Long result = stringRedisTemplate.execute(seckillDeductScript, List.of(stockKey));
    if (result == -1) throw new BusinessException("库存不足");

    // 2. 查商品（走 Redis 缓存）
    Product product = productMapper.selectById(productId);

    // 3. 同步写 DB：扣库存 + 创建订单
    productMapper.deductStock(productId);
    orderMapper.insert(order);
    return order;
}
```

---

## 六、v1 vs v2 对比

| 维度 | v1 | v2 | 提升 |
|------|-----|-----|------|
| 库存扣减 | UPDATE + 行锁 | Lua DECR | 去锁化 |
| 库存并发 | 串行（行锁排队） | 并行（Redis 单线程无锁） | **5-10x** |
| 商品查询 | 每次查 DB | Cache-Aside | **100x** |
| 缓存穿透 | 无防护 | 空值缓存 | 恶意请求也防 |
| 预期秒杀 QPS | ~400 | ~3000-5000 | **10x** |

---

## 七、遗留问题

| 问题 | 说明 | 后续 |
|------|------|------|
| Redis/DB 一致 | Redis 扣了但 DB 事务回滚，库存数据不一致 | v3 MQ 最终一致 |
| 同步阻塞 | 请求线程等 DB INSERT 完成才返回 | v3 Kafka 异步 |
| 重复下单 | 无用户维度幂等 | v4 Redisson |
| 热点 key | 单商品 stock key 在 Redis 单节点 | v4+ 分桶/本地缓存 |

---

## 八、面试要点摘要

**Q: 为什么用 Lua 而不是 Redis 事务（MULTI/EXEC）？**
> Redis 事务不支持条件判断（不能 IF stock > 0 THEN DECR）。Lua 脚本可以写逻辑 + 保证原子性。

**Q: 缓存穿透、击穿、雪崩的区别？**
> 穿透：查不到 → 每次穿透。击穿：热点过期 → 瞬时集中穿透。雪崩：大批过期 → DB 被打垮。

**Q: Cache-Aside 的读写顺序？**
> 读：先缓存后 DB。写：先 DB 后删缓存（或更新）。避免并发下的脏数据。
