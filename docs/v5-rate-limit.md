# v5 — 接口限流 + 熔断降级

## 一、背景

v4 解决了业务层面的重复下单，但**系统韧性**仍然不足：

- **没有限流**：一个用户 0.1 秒内发 1000 个请求，全部打到 Redis/Kafka
- **没有熔断**：Redis 挂了 → 所有请求 500 → 线程池满 → 雪崩
- **没有降级**：故障时用户看到的是错误堆栈而不是友好提示

v5 增加**限流**和**熔断降级**两道防线。

---

## 二、架构

```
Client → [限流拦截器] RateLimitInterceptor（Redis 滑动窗口）
              ↓ 通过
         Controller (@RateLimit 注解)
              ↓
         [熔断器] Resilience4j CircuitBreaker
              ↓ CLOSED（正常）
         OrderService → Redis Lua → Kafka → 返回
              ↓ OPEN（熔断中）
         Fallback 降级方法 → 返回"系统繁忙"
```

---

## 三、限流：Redis 滑动窗口

### 3.1 固定窗口 vs 滑动窗口

**固定窗口问题**：
```
窗口: [0s — 1s) 限流 10 次

第 0.5s:  10 个请求 → 通过（第 1 个窗口）
第 0.9s:  10 个请求 → 通过（第 1 个窗口仍开着！）
结果：0.4 秒内通过了 20 个请求，限流失效！
```

**滑动窗口解决**：
```
第 0.5s: 10 个请求 → ZSET 记录时间戳
第 0.9s: 10 个请求 → ZCOUNT(0.9-1, 0.9) = 10 → 已达上限，拒绝！
```

### 3.2 Redis 数据结构

```
Key: rate_limit:{userId}:/api/seckill/v5/1
Type: Sorted Set
Value: timestamp
Score: timestamp

示例：
Member              Score
"1700000000001"     1700000000001
"1700000000015"     1700000000015
"1700000000030"     1700000000030
```

### 3.3 执行流程

```lua
-- RateLimitInterceptor 每次请求执行（Java 代码，非 Lua）
1. ZREMRANGEBYSCORE key 0 (now - window_seconds * 1000)  -- 清理过期
2. ZCOUNT key (now - window) now                         -- 统计窗口内请求数
3. if count >= limit → 抛异常(429, "请求过于频繁")
4. ZADD key now now
5. EXPIRE key (window + 1)秒                             -- 防止僵尸 Key
```

### 3.4 注解使用

```java
@RateLimit(limit = 10, windowSeconds = 1, message = "抢购太火爆了，请稍后再试")
@PostMapping("/v5/{productId}")
public ApiResponse<String> seckillV5(@PathVariable Long productId, @RequestParam Long userId) {
    ...
}
```

**参数说明**：

| 参数 | 默认 | 含义 |
|------|------|------|
| limit | 10 | 窗口内最大请求数 |
| windowSeconds | 1 | 滑动窗口大小（秒） |
| message | - | 超限时的提示信息 |

---

## 四、熔断：Resilience4j CircuitBreaker

### 4.1 熔断器三态

```
CLOSED（正常）
  │
  │ 失败率 >= 50% 且 最近 10 次中 ≥ 5 次失败
  ▼
OPEN（熔断打开）
  │ 所有请求直接走 Fallback，不执行正常逻辑
  │
  │ 等待 10 秒
  ▼
HALF_OPEN（半开探测）
  │ 放行 3 个试探请求
  │
  ├── 试探成功 → CLOSED（恢复）
  └── 试探失败 → OPEN（继续熔断）
```

### 4.2 配置参数

```yaml
resilience4j:
  circuitbreaker:
    instances:
      seckill:
        sliding-window-type: COUNT_BASED
        sliding-window-size: 10          # 基于最近 10 次调用
        minimum-number-of-calls: 5       # 至少 5 次才判熔断
        failure-rate-threshold: 50       # 失败率 > 50% 触发
        wait-duration-in-open-state: 10s # 熔断后 10 秒半开
        permitted-calls-in-half-open: 3  # 半开时放 3 个试探
        slow-call-duration-threshold: 2s # 超过 2 秒视为慢调用
        slow-call-rate-threshold: 50     # 慢调用 > 50% 也触发
```

### 4.3 降级方法

```java
@CircuitBreaker(name = "seckill", fallbackMethod = "seckillFallback")
public void createSeckillOrderV5(Long userId, Long productId) {
    doCreateSeckillOrderV4(userId, productId);
}

private void seckillFallback(Long userId, Long productId, Throwable t) {
    if (t instanceof BusinessException) throw (BusinessException) t; // 业务异常直接抛
    throw new BusinessException("秒杀系统繁忙，请稍后再试");
}
```

**降级原则**：
- 业务异常（库存不足、已下单）：仍然返回具体原因
- 系统异常（Redis 超时、Kafka 故障）：统一返回"系统繁忙"

### 4.4 熔断的价值

```
没有熔断：
  Redis 挂了 → 每个请求等 3 秒超时 → 100 个并发占满 Tomcat 线程
  → 无法处理任何新请求 → 整个应用不可用（雪崩）

有熔断：
  Redis 挂了 → 10 次失败 → 熔断器 OPEN
  → 后续请求直接返回"系统繁忙"（1ms）
  → 线程池不会被占满 → 其他接口正常
  → 10 秒后 Redis 恢复 → 半开试探成功 → CLOSED
```

---

## 五、防刷体系全貌（v1 → v5 全景）

```
                    ┌─────────────────────────────┐
                    │     Nginx / API Gateway      │  (未来)
                    │     全局限流 + 黑名单         │
                    └─────────────┬───────────────┘
                                  │
                    ┌─────────────▼───────────────┐
                    │   RateLimitInterceptor       │  v5
                    │   Redis 滑动窗口限流         │
                    │   10 req/s/user              │
                    └─────────────┬───────────────┘
                                  │
                    ┌─────────────▼───────────────┐
                    │   Redis SET NX               │  v4
                    │   一人一单快速拦截            │
                    └─────────────┬───────────────┘
                                  │
                    ┌─────────────▼───────────────┐
                    │   Redisson 分布式锁           │  v4
                    │   跨 JVM 并发控制             │
                    └─────────────┬───────────────┘
                                  │
                    ┌─────────────▼───────────────┐
                    │   Redis Lua 原子扣减          │  v2
                    │   防超卖                      │
                    └─────────────┬───────────────┘
                                  │
                    ┌─────────────▼───────────────┐
                    │   Resilience4j 熔断器         │  v5
                    │   下游故障快速失败            │
                    └─────────────┬───────────────┘
                                  │
                    ┌─────────────▼───────────────┐
                    │   Kafka 异步消费              │  v3
                    │   DB UNIQUE INDEX 最后兜底    │  v4
                    └─────────────────────────────┘
```

| 层级 | 机制 | 版本 | 防什么 | 怎么防 |
|------|------|------|--------|--------|
| 入口层 | 滑动窗口限流 | v5 | 流量过载 | Redis Sorted Set 精确计数 |
| 业务层 | SET NX | v4 | 重复下单 | 原子占位，TTL 自动过期 |
| 业务层 | Redisson 锁 | v4 | 并发竞态 | Watchdog 看门狗 |
| 数据层 | Lua 原子扣减 | v2 | 超卖 | Redis 单线程执行 |
| 数据层 | DB UNIQUE INDEX | v4 | 兜底 | 数据库约束 |
| 韧性层 | 熔断降级 | v5 | 雪崩 | 快速失败 + 半开恢复 |

---

## 六、监控

```bash
# 查看熔断器状态
curl http://localhost:8080/actuator/circuitbreakers

# 返回示例
{
  "circuitBreakers": {
    "seckill": {
      "state": "CLOSED",       # CLOSED | OPEN | HALF_OPEN
      "failureRate": "20.0%",
      "slowCallRate": "0.0%",
      "numberOfFailedCalls": 2
    }
  }
}
```

---

## 七、v4 vs v5 对比

| 维度 | v4 | v5 |
|------|-----|-----|
| 限流 | 无 | Redis 滑动窗口 |
| 熔断 | 无 | Resilience4j |
| 降级 | 500 错误 | "系统繁忙" |
| 监控 | 无 | Actuator 端点 |
| 防雪崩 | 无 | 熔断快速失败 |
| QPS | ~8000 | ~8000（限流影响）（但系统更稳） |

---

## 八、面试要点摘要

**Q: 滑动窗口和固定窗口的区别？**
> 固定窗口有"边界突变"问题——窗口边界时可以通过 2 倍流量。滑动窗口用 ZSET 精确计算"最近 N 秒"的请求数，没有边界漏洞。

**Q: 熔断器 OPEN → HALF_OPEN → CLOSED 的转换条件？**
> OPEN 持续 waitDuration 后自动进入 HALF_OPEN；HALF_OPEN 放少量试探请求，成功率达标则 CLOSED，失败则回到 OPEN。

**Q: 为什么限流要限到用户级别？**
> 不限用户 → 一个 IP 占满所有配额 → 其他用户无法使用。限用户 → 公平分配。

**Q: 熔断和降级的区别？**
> 熔断是"自动停止调用故障服务"，降级是"故障时提供备选方案"。熔断触发后执行降级逻辑。
