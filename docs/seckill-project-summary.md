# 秒杀系统 — 项目业务整理笔记 & 面试题库

## 一、项目概述

一个**渐进式高并发秒杀系统**，从最简单的数据库直连开始，逐版本引入 Redis、Kafka、Redisson、Resilience4j，每一步解决一个真实的高并发痛点。

- **技术栈**：Spring Boot 3.5 + MyBatis-Plus + MySQL + Redis + Kafka + Redisson + Resilience4j
- **项目结构**：单 Module Maven 多模块 + 前后端分离（API 驱动）
- **核心理念**：渐进迭代，每个版本独立可运行，对比性能差异

---

## 二、业务全景

### 2.1 业务实体

```
t_product（商品表）
  id, name, description, price, stock, create_time, update_time

t_order（订单表）
  id, user_id, product_id, quantity, total_price, status(0待支付/1已支付/2已取消), create_time
  UNIQUE INDEX uk_user_product(user_id, product_id)  ← v4 新增，防重复下单
```

### 2.2 核心接口

| 接口 | 方法 | 版本 | 说明 |
|------|------|------|------|
| `/api/products` | GET | v1 | 商品列表（直接查 DB） |
| `/api/products/{id}` | GET | v1-v5 | 商品详情（v2 起加 Redis 缓存） |
| `/api/seckill/{id}` | POST | v1 | 纯 DB 行锁秒杀 |
| `/api/seckill/v2/{id}` | POST | v2 | Redis Lua + 同步落库 |
| `/api/seckill/v3/{id}` | POST | v3 | Redis Lua + Kafka 异步 |
| `/api/seckill/v4/{id}` | POST | v4 | v3 + 一人一单 + Redisson 锁 |
| `/api/seckill/v5/{id}` | POST | v5 | v4 + 限流 + 熔断降级 |

### 2.3 完整秒杀流程（v5 最终版）

```
1. 用户请求 POST /api/seckill/v5/{productId}?userId=1
2. [限流拦截器] Redis 滑动窗口检查 → 超限返回 429
3. [Controller] 接收请求
4. [Service - 第一重] Redis SET NX seckill:user_order:1:{productId} → 已存在抛异常
5. [Service - 第二重] Redisson tryLock(3s, 5s) lock:seckill:1:{productId} → 失败回滚 SET NX
6. [Service] Redis Lua DECR seckill:stock:{productId} → 库存不足抛异常
7. [Service] Kafka send SeckillMessage → 失败抛异常
8. [Service] unlock → 返回 "已受理"
9. --- 异步分隔线 ---
10. [Consumer] Kafka 消费 → DB deductStock → insert order (DuplicateKeyException 兜底)
```

---

## 三、架构演进全景

```
v1:  Client → Controller → MySQL                         QPS ~400
v2:  Client → Controller → Redis Lua → MySQL              QPS ~3000
v3:  Client → Controller → Redis Lua → Kafka → MySQL      QPS ~8000
v4:  Client → [SET NX] → [Redisson锁] → Redis Lua → Kafka → [UNIQUE INDEX] → MySQL
v5:  Client → [限流] → v4 → [CircuitBreaker] → 稳定输出
```

### 各版本解决的核心问题

| 版本 | 核心问题 | 解决方案 | 关键技术点 |
|------|----------|----------|------------|
| v1 | 建立基线 | 数据库直接扣库存 | InnoDB 行锁、当前读 |
| v2 | 性能瓶颈、缓存穿透 | Redis Lua + 缓存 | Lua 原子性、Cache-Aside、空值缓存 |
| v3 | 削峰填谷、响应速度 | Kafka 异步下单 | 分区策略、最终一致性 |
| v4 | 重复下单、并发控制 | 一人一单 + 分布式锁 | SET NX、Redisson 看门狗、DB 唯一索引 |
| v5 | 流量冲击、雪崩 | 限流 + 熔断降级 | 滑动窗口、CircuitBreaker 三态 |

### 数据流变化

```
v1: 请求线程 → SELECT → UPDATE → INSERT → COMMIT → 返回（全程等 DB）

v5: 请求线程 → Redis Lua(1ms) → Kafka(1ms) → 返回
                   ↓ (异步)
             Consumer → DB(50ms)
```

---

## 四、Redis Key 设计

| Key 模式 | 类型 | 值 | TTL | 用途 | 版本 |
|----------|------|-----|-----|------|------|
| `seckill:stock:{pid}` | String | 库存数 | - | Lua 原子扣减 | v2 |
| `seckill:product:{pid}` | String | 商品 JSON | 10min | 商品缓存 | v2 |
| `seckill:product:{不存在pid}` | String | `__NULL__` | 1min | 防穿透空值 | v2 |
| `seckill:user_order:{uid}:{pid}` | String | `1` | 1h | 一人一单标记 | v4 |
| `lock:seckill:{uid}:{pid}` | Hash | 线程ID | 30s | Redisson 分布式锁 | v4 |
| `rate_limit:{uid}:{apiPath}` | Sorted Set | 时间戳 | 窗口+1s | 滑动窗口限流 | v5 |

---

## 五、并发控制演进

```
v1: DB 行锁 (X-Lock)
  └── 同一商品的所有 UPDATE 串行 → QPS 最高 ~500

v2: Redis 单线程模型
  └── Lua 脚本原子执行 → 无锁竞争 → QPS ~3000

v4: Redis SET NX + Redisson 分布式锁
  └── 锁粒度为 userId+productId → 不同用户互不阻塞 → QPS ~8000

v5: 滑动窗口限流 + 熔断
  └── 从"能扛多大流量"变成"超过阈值就拒绝，绝不死"
```

---

## 六、项目包结构

```
com.qwc.seckillcore
├── common/                  # 通用层 — 不依赖任何业务模块
│   ├── annotation/RateLimit
│   ├── constant/CommonConstants
│   ├── controller/BaseController
│   ├── exception/BusinessException
│   ├── handler/GlobalExceptionHandler
│   ├── interceptor/RateLimitInterceptor
│   └── result/{ApiResponse, ResultCode}
├── config/                  # 框架配置 — Redis, Security, WebMvc
│   ├── RedisConfig
│   ├── SecurityConfig
│   └── WebMvcConfig
├── infrastructure/          # 基础设施 — MQ, 缓存, 监控
│   └── mq/{SeckillMessage, KafkaProducerService, KafkaConsumerService}
└── module/                  # 业务模块
    ├── order/{controller, entity, mapper, service}
    └── product/{cache, controller, entity, mapper, service}
```

---

## 七、面试题库

### 基础篇

**Q1: 秒杀系统的核心难点是什么？**

> 三个核心问题：
> 1. **高并发读写** — 瞬时 QPS 可达数十万，DB 扛不住
> 2. **库存超卖** — 并发扣减时不能出现负数
> 3. **数据库压力** — 不能把峰值流量直接打到 DB
>
> 对应的解决方案：Redis 缓存扛读、Lua 原子扣减防超卖、Kafka 削峰保护 DB。

---

**Q2: 你的项目怎么防止超卖的？**

> 三层防护：
> - **Redis Lua 原子扣减**（v2）：`GET + 判断 + DECR` 包装在一个 Lua 脚本里，利用 Redis 单线程特性保证原子性
> - **数据库行锁兜底**：`UPDATE ... WHERE stock > 0`，即使 Redis 失效，MySQL InnoDB 行锁也能拦住
> - **DB UNIQUE INDEX**（v4）：防止重复下单导致的变相超卖

---

**Q3: Redis 为什么用 Lua 脚本而不是 Redis 事务？**

> Redis 的事务（MULTI/EXEC）不支持条件判断。你不能在事务里写 `IF stock > 0 THEN DECR`。Lua 脚本可以在 Redis 服务端执行完整的条件逻辑，且脚本执行期间不会被其他命令打断，天然原子。

---

**Q4: 缓存穿透、缓存击穿、缓存雪崩的区别？怎么解决？**

| 问题 | 原因 | 本项目解决方案 |
|------|------|---------------|
| **穿透** | 查不存在的数据，缓存没有，每次穿透到 DB | 空值缓存 `__NULL__`，TTL 1min |
| **击穿** | 热点 key 过期瞬间，大量请求打到 DB | 预热 + 合理 TTL（10min 覆盖秒杀窗口），生产环境加互斥锁 |
| **雪崩** | 大量 key 同时过期，集中打 DB | 预热自然分散 + TTL 加随机偏移 + Redis 高可用 |

---

**Q5: Kafka 在你的项目里起了什么作用？为什么不直接用线程池？**

> Kafka 的作用是**削峰填谷**：
> - 秒杀瞬间 10000 请求/秒，DB 只能处理 500 TPS
> - 请求先入 Kafka（顺序写磁盘，极快），Consumer 按 500/秒 匀速消费
> - Kafka 把"尖峰流量"变成了"平稳水流"
>
> 线程池的问题：
> - 线程池是无界/有界队列，内存存储，JVM 挂了数据全丢
> - Kafka 是磁盘持久化，消息不丢
> - 线程池不能跨 JVM（多实例部署时各管各的）
> - Kafka 天然支持多消费者组、重试、死信

---

**Q6: 为什么选择 Redisson 而不是自己用 SETNX 实现分布式锁？**

> - **看门狗（Watchdog）**：业务执行超过锁过期时间，自动续期，不会出现"锁过期了业务还没完"的问题
> - **可重入**：同一线程可以多次获取同一把锁
> - **自动释放**：进程崩溃，锁最多 30 秒过期，不会死锁
> - 自己写 SETNX 需要处理续期、重入、释放时机，容易出 bug

---

### 进阶篇

**Q7: 你的分布式锁粒度为什么是 userId + productId 而不是只用 productId？**

> 锁粒度直接影响并发度：
> - `productId` 粒度：100 个用户抢 iPhone → 全部互斥 → QPS 退化到 v1 水平
> - `userId + productId` 粒度：只锁同一用户对同一商品的请求，不同用户之间完全并行
>
> 锁应该是**保护共享资源的最小范围**，多锁一个维度就是多余的性能损失。

---

**Q8: 异步下单后用户怎么知道结果？如果失败了怎么办？**

> 当前项目（学习阶段）返回"已受理，请稍后查询"，需要用户主动轮询。生产环境中：
> - 前端轮询 `/api/orders/query?userId=1&productId=1` 查订单状态
> - Consumer 写完订单后，可以发 WebSocket/SSE 推送通知
> - 失败补偿：Consumer 捕获异常 → 发到死信队列 → 定时任务重试 → N 次后人工介入
> - 已消费但漏创建：定时对账任务对比 Redis 和 DB 的数据差异

---

**Q9: Redis 挂了怎么办？**

> 分层降级：
> 1. **熔断器自动打开**（v5），所有请求快速返回"系统繁忙"，不堆积线程
> 2. **Redis 哨兵/集群**：自动故障转移，从节点升主
> 3. **降级到 DB**：熔断打开后可以配置降级策略——直接查 DB（虽然慢，但至少能用）
> 4. **Redis 恢复**：熔断器 HALF_OPEN → 自动感知恢复 → CLOSED

---

**Q10: 滑动窗口限流和令牌桶/漏桶的区别？**

| 算法 | 原理 | 适用场景 |
|------|------|----------|
| **固定窗口** | 固定时间段计数 | 简单但边界有漏洞 |
| **滑动窗口** | 最近 N 秒的精确计数（本项目使用） | API 限流，精确控制 |
| **令牌桶** | 固定速率放令牌，请求取令牌 | 允许突发，适合网关 |
| **漏桶** | 固定速率处理，超过则排队/丢弃 | 流量整形，绝对平滑 |

本项目选择 Redis Sorted Set 滑动窗口，因为实现简单、精确、无边界 bug。

---

**Q11: Kafka 消息积压了怎么处理？**

> 1. **增加分区数** + 增加消费者实例（Kafka 天然支持水平扩展）
> 2. **批量消费**：一次拉取多条消息，减少网络往返
> 3. **跳过非关键处理**：临时关掉日志、监控等非核心逻辑
> 4. **监控告警**：Consumer Lag 超过阈值就告警
> 5. 本项目 `concurrency = 3` 可以调大或增加实例

---

**Q12: 项目中 `@Transactional` 加在哪些地方？为什么？**

> - `OrderService.createSeckillOrder`（v1/v2）：包裹整个 SELECT → UPDATE → INSERT，任一失败全部回滚
> - `KafkaConsumerService.onMessage`（v3+）：包裹 DB 扣库存 + 创建订单，保证 DB 操作的原子性
> - v3/v4/v5 的入口方法**不加** `@Transactional`：因为 Kafka 发送在事务外，Redis Lua 也已经在 Redis 端完成，不需要 Spring 事务

---

**Q13: 你的项目如何保证系统高可用？**

> | 层面 | 手段 |
> |------|------|
> | 应用层 | 无状态设计，水平扩展（多实例） |
> | 数据层 | Redis 哨兵/集群，MySQL 主从 |
> | 流量层 | 限流（滑动窗口）+ 削峰（Kafka） |
> | 韧性层 | 熔断降级（Resilience4j），快速失败 |
> | 业务层 | 分布式锁 + 幂等（SET NX + DB 唯一索引） |

---

**Q14: 如果要支持 100 万 QPS 的秒杀，你的系统还需要做什么？**

> 1. **多级缓存**：Nginx 本地缓存 → Redis 集群 → DB（热点商品直接缓存在 Nginx 内存）
> 2. **分库分表**：订单表按 user_id 分表，突破单库性能瓶颈
> 3. **库存分桶**：把 `stock:100` 拆成 10 个桶各 10，分散到不同 Redis 节点，减少热点 key
> 4. **网关层限流**：Nginx + Lua / Sentinel 在请求入口就拦截无效流量
> 5. **CDN 静态化**：商品详情页静态化推到 CDN
> 6. **异步全部链路**：用户 → 网关 → Redis → Kafka → 消费者集群 → 分库分表
> 7. **全链路压测**：用真实流量模拟验证每一层的承载能力

---

**Q15: 你做这个项目最大的收获是什么？**

> 不是学会了几个框架的用法，而是建立了一套**逐步解耦**的思维方式：
> - v1 → v2：从 DB 解耦出 Redis，读和扣减都不依赖数据库行锁
> - v2 → v3：从同步解耦出异步，写操作不再阻塞请求线程
> - v3 → v4：从业务逻辑解耦出并发控制，重复下单有了多层防护
> - v4 → v5：从功能开发解耦出稳定性保障，限流熔断是独立的韧性层
>
> 每一层解耦都让系统更灵活、更可扩展，这就是高并发系统设计的核心心法。
