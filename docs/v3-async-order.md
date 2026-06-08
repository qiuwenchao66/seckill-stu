# v3 — Kafka 异步下单 + 削峰填谷

## 一、背景

v2 虽然用 Redis Lua 解决了性能瓶颈，但请求线程仍要**同步等待 DB 写入完成**。假设 DB 写一条订单需要 20ms，1000 QPS 就需要 20 个 DB 连接同时工作，对数据库压力还是大。

v3 引入 Kafka 消息队列，实现**异步削峰**。

---

## 二、架构

```
Client → Controller → Redis Lua 扣减 → Kafka Producer → 立即返回"已受理"
                                                          ↓
                                              Kafka Topic (seckill-order, 3 分区)
                                                          ↓
                                            Kafka Consumer (3 线程并发)
                                                          ↓
                                                  MySQL 扣库存 + 创建订单
```

### 2.1 关键设计决策

| 决策 | 选择 | 理由 |
|------|------|------|
| 分区 key | `productId` | 同一商品进同一分区，顺序消费，避免同商品并发写 DB |
| 分区数 | 3 | 学习项目够用；分区多 = 消费并行度高 |
| 消费线程数 | 3 (concurrency=3) | 与分区数对齐，每个线程消费 1 个分区 |
| 返回方式 | 立即返回 | 不等 DB 落单，前端轮询查结果 |

---

## 三、核心原理

### 3.1 削峰填谷

```
请求 QPS
  ╱╲
 ╱  ╲╱╲      ← 秒杀 0.1 秒内涌入 10000 请求
╱      ╲
        ╲───────────────────────────  ← Kafka 缓冲，前端立即返回
                  ↓ ↓ ↓ ↓ ↓ ↓        ← Consumer 匀速消费 (如每秒 500)
──────────────────────────────────      DB 平稳写入，无压力尖峰
```

**Kafka 的角色**：
- **蓄水池**：大量请求瞬间入 Kafka，Kafka 顺序写磁盘极快
- **调节阀**：Consumer 按自己的能力匀速拉取消费
- **解耦器**：请求线程和 DB 操作线程分离

### 3.2 分区策略：productId 作为 Key

```java
kafkaTemplate.send("seckill-order", String.valueOf(productId), json);
```

**为什么用 productId？**

```
假设 3 个分区：

Product 1 (iPhone):   → Partition 0 → 同一商品的消息有序消费
Product 2 (MacBook):  → Partition 1 → 与 Product 1 互不干扰
Product 3 (AirPods):  → Partition 2 → 与 Product 1、2 互不干扰
```

好处：
- 同一商品的扣减和创建订单**有序**，避免并发写同一行
- 不同商品**并行**消费，互不影响

### 3.3 Consumer 幂等性（v3 的局限）

```java
@KafkaListener(topics = "seckill-order", groupId = "seckill-group", concurrency = "3")
@Transactional
public void onMessage(String messageJson) {
    // 反序列化 → DB 扣库存 → 创建订单
}
```

Kafka 默认 `enable.auto.commit` 可能重复消费。如果 Consumer 处理完消息后、提交 offset 前崩溃，重启后会重复消费同一条消息。

**v3 的防护**：无。重复消费会创建重复订单。这是 v4 要解决的问题。

### 3.4 最终一致性

```
正常流程:
  Redis stock -1 ✓ → Kafka send ✓ → Consumer 消费 ✓ → DB stock -1 + order ✓

异常：Consumer 消费失败：
  Redis stock -1 ✓ → Kafka send ✓ → Consumer ❌ → DB 未扣未创建
  结果：Redis 少 1，DB 没变 — 数据不一致！
```

**v3 不做补偿**，仅靠 `@Transactional` 保证 DB 内操作原子性。生产环境中需要死信队列 + 补偿任务。

---

## 四、核心代码

### 4.1 Producer

```java
public void send(SeckillMessage message) {
    String json = objectMapper.writeValueAsString(message);
    kafkaTemplate.send("seckill-order", String.valueOf(message.getProductId()), json);
}
```

### 4.2 Consumer

```java
@KafkaListener(topics = "seckill-order", groupId = "seckill-group", concurrency = "3")
@Transactional
public void onMessage(String messageJson) {
    SeckillMessage msg = objectMapper.readValue(messageJson, SeckillMessage.class);
    productMapper.deductStock(msg.getProductId());
    Product product = productMapper.selectById(msg.getProductId());
    // ... 创建订单
}
```

### 4.3 v3 下单入口

```java
public void createSeckillOrderV3(Long userId, Long productId) {
    // 1. Redis Lua 扣库存（与 v2 相同）
    Long result = stringRedisTemplate.execute(seckillDeductScript, List.of(stockKey));
    if (result == -1) throw new BusinessException("库存不足");

    // 2. 发 Kafka 消息，立即返回
    kafkaProducerService.send(new SeckillMessage(userId, productId));
    // 不等待 DB 写入！
}
```

---

## 五、v2 vs v3 对比

| 维度 | v2（同步） | v3（异步） | 变化 |
|------|----------|----------|------|
| Redis 扣减 | Lua | Lua | 不变 |
| DB 写入 | 请求线程同步写 | Consumer 异步写 | **去同步化** |
| 响应内容 | 订单详情 | "已受理，请稍后查询" | 用户体验降低 |
| 响应时间 | ~10-50ms (DB耗时) | ~1-5ms (Kafka耗时) | **10x** |
| 流量整形 | 无 | Kafka 削峰 | **质的提升** |
| 一致性 | 强一致（事务） | 最终一致 | 存在窗口期 |
| 预期 QPS | ~3000 | ~8000+ | **2-3x** |

---

## 六、遗留问题

| 问题 | 严重程度 | 后续 |
|------|----------|------|
| 重复消费 | 🔴 | v4 DB 唯一索引兜底 |
| 最终一致性 | 🟡 | v4+ 死信队列 + 补偿 |
| 用户无法查询结果 | 🟡 | 需补充轮询接口 |
| 一人一单 | 🟡 | v4 SET NX + 分布式锁 |

---

## 七、面试要点摘要

**Q: Kafka 怎么保证消息不丢？**
> Producer: acks=all + retries。Broker: 多副本 ISR。Consumer: 手动提交 offset，处理完再 commit。

**Q: partition key 的作用？**
> 相同 key 的消息进入同一分区，保证顺序消费。productId 作 key 保证同一商品的 DB 操作有序。

**Q: 削峰填谷的原理？**
> 请求入 Kafka（快）→ 前端立即返回 → Consumer 匀速消费（慢）。Kafka 把"峰值请求"变成了"平稳流速"。
