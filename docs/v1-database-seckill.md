# v1 — 纯数据库秒杀

## 一、背景与目标

实现一个能跑通的秒杀接口，不引入任何中间件，直接操作 MySQL。

**核心目的：暴露问题，建立性能基线。**

---

## 二、架构

```
Client → Controller → Service → MySQL（直接读写）
```

### 2.1 数据表

```sql
t_product: id, name, price, stock, create_time, update_time
t_order:   id, user_id, product_id, quantity, total_price, status, create_time
```

### 2.2 接口

| 接口 | 方法 | 功能 |
|------|------|------|
| `/api/products` | GET | 商品列表 |
| `/api/products/{id}` | GET | 商品详情 |
| `/api/seckill/{productId}?userId=1` | POST | 秒杀下单 |

### 2.3 下单流程

```
1. SELECT * FROM t_product WHERE id = ?        -- 查询商品
2. if (product.stock <= 0) 抛异常               -- 内存校验
3. UPDATE t_product SET stock = stock - 1       -- 数据库扣库存
   WHERE id = ? AND stock > 0
4. if (affectedRows == 0) 抛异常               -- 校验扣减结果
5. INSERT INTO t_order                          -- 创建订单
6. COMMIT
```

---

## 三、核心原理分析

### 3.1 InnoDB 行锁机制

```sql
UPDATE t_product SET stock = stock - 1 WHERE id = 1 AND stock > 0
```

这条 SQL 的执行过程：

1. InnoDB 对 `id=1` 的行加 **排他锁（X-Lock）**
2. 在锁保护下读取 stock 当前值
3. 检查 `stock > 0` 条件
4. 满足 → `stock = stock - 1` 写回
5. 不满足 → 跳过此行，`affectedRows = 0`
6. 事务提交时释放锁

**关键结论**：`UPDATE ... WHERE stock > 0` 配合 InnoDB 行锁，**可以防止库存扣成负数**。因为：
- UPDATE 语句对行加 X-Lock
- 多个 UPDATE 对同一行的操作是串行的
- 第二个 UPDATE 等待第一个释放锁，执行时看到的是最新 stock 值

### 3.2 为什么没出现超卖？—— 事务隔离级别的影响

MySQL 默认 `REPEATABLE READ`，但 UPDATE 不走快照读：

```
线程A: BEGIN → SELECT stock=1(快照) → UPDATE(当前读，等锁) → stock-1 → COMMIT
线程B: BEGIN → SELECT stock=1(快照) → UPDATE(当前读，等A释放锁) → stock=0 → WHERE不满足 → 回滚
```

**UPDATE 始终是"当前读"**，不受 RR 快照限制。这就是为什么 v1 仍能防超卖。

### 3.3 真正的瓶颈：行锁排队

```
10 个并发请求抢同一商品：
请求1 ████████░░ (执行 UPDATE，获取行锁)
请求2 ░░░░░░████ (等待行锁...)
请求3 ░░░░░░████ (等待...)
...
请求10░░░░░░░░░░████████████ (排队到最后)
```

**所有请求在数据库行锁上串行化**。MySQL 单行 UPDATE 的极限 TPS 约 1000-5000（取决于硬件），这是秒杀场景的巨大瓶颈。

---

## 四、安全配置

```java
@Configuration
@EnableWebSecurity
public class SecurityConfig {
    @Bean
    public SecurityFilterChain securityFilterChain(HttpSecurity http) {
        http.csrf(AbstractHttpConfigurer::disable)
            .authorizeHttpRequests(auth -> auth.requestMatchers("/api/**").permitAll());
        return http.build();
    }
}
```

v1 关闭认证是为了先聚焦秒杀核心逻辑，后续版本会加上 JWT 鉴权。

---

## 五、压测结果

| 指标 | 值 |
|------|-----|
| 测试工具 | JMeter, 100 线程 × 10 次循环 |
| 秒杀下单 QPS | **~427/秒** |
| 平均响应时间 | ~7ms |
| 最大响应时间 | ~255ms |
| 错误率 | 0% |
| 超卖 | 否（行锁保护） |

---

## 六、问题清单

| 问题 | 严重程度 | 表现 | 后续版本 |
|------|----------|------|----------|
| 性能瓶颈 | 🔴 严重 | 所有请求串行等行锁，QPS < 500 | v2 Redis |
| 缓存穿透 | 🟡 中等 | 商品查询每次都走 DB | v2 Redis |
| 重复下单 | 🟡 中等 | 同一用户可无限抢购同一商品 | v4 |
| 流量冲击 | 🔴 严重 | 峰值流量直接打到 DB，无缓冲 | v3 Kafka |

---

## 七、面试要点摘要

**Q: `UPDATE ... WHERE stock > 0` 为什么能防超卖？**
> UPDATE 是当前读 + 行级排他锁。多个 UPDATE 对同一行串行执行，WHERE 条件在锁内判断，不会读到过期数据。

**Q: 为什么不直接用 `SELECT ... FOR UPDATE`？**
> FOR UPDATE 需要 2 次 SQL（先锁再更新），多一次网络往返。`UPDATE ... WHERE stock > 0` 一步到位，性能更好。

**Q: v1 的 QPS 为什么这么低？**
> 所有请求对同一商品 ID 的 UPDATE 都在同一行上排队等 X-Lock。瓶颈是行锁，不是 CPU 也不是磁盘。
