# v4 — Redisson 分布式锁 + 一人一单

## 一、背景

v3 实现了异步削峰，但有两个遗留问题：
1. **重复下单**：同一用户可以无限次抢购同一商品
2. **消息重复消费**：Kafka 重试会创建重复订单

v4 用三重保障解决。

---

## 二、架构

```
Client → Controller
           ↓
    [第一重] Redis SET NX — 一人一单快速拦截（99% 重复止于此）
           ↓
    [第二重] Redisson 分布式锁 — 跨 JVM 互斥，串行化核心流程
           ↓
    Redis Lua 原子扣减库存
           ↓
    Kafka Producer 发送消息
           ↓
    释放锁，立即返回
           ↓ (异步)
    Kafka Consumer
           ↓
    [第三重] DB UNIQUE INDEX — 最后防线
           ↓
    MySQL 扣库存 + 创建订单
```

---

## 三、分布式锁核心原理

### 3.1 Redisson 锁结构

```
Redis Key: lock:seckill:{userId}:{productId}
            ↓
    一个 Hash 结构:
      field = 线程ID (UUID:ThreadId)
      value = 重入次数 (1)
```

### 3.2 加锁过程（tryLock）

```
1. Lua 脚本: EXISTS lock:seckill:1:100 → 0（不存在）→ 加锁成功
2. HSET lock:seckill:1:100 {uuid:1} 1
3. PEXPIRE lock:seckill:1:100 30000  （30 秒过期）
4. 启动看门狗（Watchdog），每 10 秒续期一次
```

### 3.3 看门狗机制（Watchdog）

```java
RLock lock = redissonClient.getLock(lockKey);
lock.tryLock(3, 5, TimeUnit.SECONDS);  // wait=3s, hold=5s
```

| 参数 | 值 | 含义 |
|------|-----|------|
| waitTime | 3s | 最多等 3 秒获取锁 |
| holdTime | 5s | 锁最多持有 5 秒（业务执行完前会自动续期） |
| 看门狗 | 每 10s | 如果业务还在执行，自动续期，防止锁提前释放 |

**看门狗保证了什么？**
```
不用看门狗：
  业务执行 15 秒 → 锁 5 秒过期 → 其他线程获取到锁 → 并发问题

用看门狗：
  业务执行 15 秒 → 锁每 10 秒续期 → 直到业务执行完 unlock → 安全
```

### 3.4 锁粒度设计

```
方案A（错误）: lock:seckill:{productId}
  100 个用户抢 iPhone → 全部互斥 → 性能退化回 v1

方案B（正确）: lock:seckill:{userId}:{productId}
  100 个用户抢 iPhone → 各锁各的 → 互不干扰
```

**锁粒度 = userId + productId**，只保证同一用户对同一商品的请求串行，不同用户之间完全并行。

---

## 四、一人一单三重保障

### 第一重：Redis SET NX（快速拦截）

```java
Boolean first = redis.setIfAbsent("seckill:user_order:1:100", "1", Duration.ofHours(1));
if (!first) throw new BusinessException("您已参与过该商品的抢购");
```

- **SET NX** = SET if Not eXists，Redis 原子指令
- 99% 的重复请求在这一步被拦截
- 放在锁外面：不获取锁直接拒绝，性能最高
- TTL 1 小时：秒杀结束自动释放

### 第二重：Redisson 分布式锁（并发控制）

```java
RLock lock = redissonClient.getLock("lock:seckill:1:100");
boolean locked = lock.tryLock(3, 5, TimeUnit.SECONDS);
if (!locked) {
    redis.delete("seckill:user_order:1:100");  // 回滚 SET NX 标记
    throw new BusinessException("系统繁忙");
}
try {
    // 原子扣库存 + 发 Kafka
} finally {
    if (lock.isHeldByCurrentThread()) lock.unlock();
}
```

### 第三重：DB 唯一索引（最后兜底）

```sql
ALTER TABLE t_order ADD UNIQUE INDEX uk_user_product (user_id, product_id);
```

```java
try {
    orderMapper.insert(order);
} catch (DuplicateKeyException e) {
    log.warn("重复订单已忽略");
}
```

即使 Redis SET NX 和 Redisson 锁同时失效（极端情况），DB 唯一索引也能拦住。

### 失败回滚策略

```
SET NX 成功 → tryLock 失败 → 删除 SET NX（让用户可重试）
SET NX 成功 → tryLock 成功 → Lua 失败 → 删除 SET NX
SET NX 成功 → tryLock 成功 → Kafka 成功 → 保留 SET NX（下单成功）
```

只有 Kafka 消息成功发出才算真正成功，之前任何步骤失败都要回滚 SET NX 标记。

---

## 五、五种分布式锁方案对比

| 方案 | 实现 | 优点 | 缺点 |
|------|------|------|------|
| DB 乐观锁 | `UPDATE ... WHERE version = ?` | 简单 | 性能差，ABA 问题 |
| DB 悲观锁 | `SELECT ... FOR UPDATE` | 严格 | 死锁风险，性能最差 |
| Redis SETNX | `SET key value NX EX 30` | 高性能 | 无看门狗，过期风险 |
| Redisson | RLock + Watchdog | 自动续期、可重入 | 依赖 Redis |
| ZooKeeper | 临时顺序节点 | CP 强一致 | 性能低于 Redis |

**Redisson 是最佳实践**：兼顾性能（Redis）和可靠性（看门狗）。

---

## 六、Kafka Consumer 幂等处理

```java
@Transactional
public void onMessage(String messageJson) {
    // ... DB 扣库存 ...

    try {
        orderMapper.insert(order);
    } catch (DuplicateKeyException e) {
        log.warn("Duplicate order ignored: userId={}, productId={}", userId, productId);
        // 不抛异常，让 Kafka 正常 commit offset，避免无限重试
    }
}
```

---

## 七、v3 vs v4 对比

| 维度 | v3 | v4 |
|------|-----|-----|
| 一人一单 | 无 | SET NX + 锁 + 唯一索引 |
| 分布式锁 | 无 | Redisson 看门狗 |
| 防消息重复 | 无 | DB DuplicateKeyException |
| DB 索引 | 普通 INDEX | UNIQUE INDEX |
| 锁粒度 | 无 | userId+productId |

---

## 八、面试要点摘要

**Q: Redis 分布式锁过期了怎么办？**
> Redisson 的 WatchDog 会每 10 秒自动续期，只要业务没执行完就不会过期。进程崩溃了锁最多 30 秒自动释放，不会死锁。

**Q: 为什么要在锁外面加 SET NX？**
> SET NX 是 O(1) 的 Redis 操作，不需要等锁。99% 的重复请求在 SET NX 就被拦截了，进不了锁，大幅减少锁竞争。

**Q: 为什么锁粒度是 userId+productId 而不是 productId？**
> productId 粒度会让所有抢同一商品的用户互斥，退化成串行。userId+productId 只锁自己，不同用户并行。
