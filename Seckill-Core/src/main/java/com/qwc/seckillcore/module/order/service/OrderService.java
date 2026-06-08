package com.qwc.seckillcore.module.order.service;

import com.qwc.seckillcore.common.exception.BusinessException;
import com.qwc.seckillcore.module.order.entity.Order;
import com.qwc.seckillcore.module.order.mapper.OrderMapper;
import com.qwc.seckillcore.infrastructure.mq.KafkaProducerService;
import com.qwc.seckillcore.infrastructure.mq.SeckillMessage;
import com.qwc.seckillcore.module.product.entity.Product;
import com.qwc.seckillcore.module.product.mapper.ProductMapper;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);

    private static final String STOCK_KEY_PREFIX = "seckill:stock:";
    private static final String USER_ORDER_KEY_PREFIX = "seckill:user_order:";
    private static final String LOCK_KEY_PREFIX = "lock:seckill:";

    /** 用户订单标记过期时间：秒杀结束后自动释放，允许用户再次购买（不同场次） */
    private static final Duration USER_ORDER_TTL = Duration.ofHours(1);

    /** 分布式锁等待超时 */
    private static final long LOCK_WAIT_SECONDS = 3;
    /** 分布式锁持有超时（防止死锁） */
    private static final long LOCK_HOLD_SECONDS = 5;

    private final OrderMapper orderMapper;
    private final ProductMapper productMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final DefaultRedisScript<Long> seckillDeductScript;
    private final KafkaProducerService kafkaProducerService;
    private final RedissonClient redissonClient;

    public OrderService(OrderMapper orderMapper,
                        ProductMapper productMapper,
                        StringRedisTemplate stringRedisTemplate,
                        DefaultRedisScript<Long> seckillDeductScript,
                        KafkaProducerService kafkaProducerService,
                        RedissonClient redissonClient) {
        this.orderMapper = orderMapper;
        this.productMapper = productMapper;
        this.stringRedisTemplate = stringRedisTemplate;
        this.seckillDeductScript = seckillDeductScript;
        this.kafkaProducerService = kafkaProducerService;
        this.redissonClient = redissonClient;
    }

    /**
     * v1 秒杀下单：数据库直接扣库存 + 创建订单（保留作对比基线）。
     */
    @Transactional
    public Order createSeckillOrder(Long userId, Long productId) {
        Product product = productMapper.selectById(productId);
        if (product == null) {
            throw new BusinessException("商品不存在");
        }
        if (product.getStock() <= 0) {
            throw new BusinessException("库存不足");
        }

        int affected = productMapper.deductStock(productId);
        if (affected == 0) {
            throw new BusinessException("抢购失败，库存不足");
        }

        Order order = new Order();
        order.setUserId(userId);
        order.setProductId(productId);
        order.setQuantity(1);
        order.setTotalPrice(product.getPrice());
        order.setStatus(0);
        order.setCreateTime(LocalDateTime.now());
        orderMapper.insert(order);

        return order;
    }

    /**
     * v2 秒杀下单：Redis Lua 原子扣减库存 → 数据库落单。
     * Lua 脚本在 Redis 单线程模型中执行，无锁竞争，性能远高于数据库行锁。
     */
    @Transactional
    public Order createSeckillOrderV2(Long userId, Long productId) {
        // 1. Redis Lua 原子扣减
        String stockKey = STOCK_KEY_PREFIX + productId;
        Long result = stringRedisTemplate.execute(seckillDeductScript, List.of(stockKey));

        if (result == null || result == -2) {
            throw new BusinessException("商品未上架或未预热");
        }
        if (result == -1) {
            throw new BusinessException("库存不足");
        }
        // result >= 0: 扣减成功，result 为剩余库存

        // 2. 查询商品信息（优先走 Redis 缓存）
        Product product = productMapper.selectById(productId);
        if (product == null) {
            throw new BusinessException("商品不存在");
        }

        // 3. 数据库创建订单 + 同步扣库存（保证最终一致性）
        int affected = productMapper.deductStock(productId);
        if (affected == 0) {
            log.error("Redis 扣减成功但 DB 扣库存失败, productId={}, userId={}", productId, userId);
            throw new BusinessException("抢购失败");
        }

        Order order = new Order();
        order.setUserId(userId);
        order.setProductId(productId);
        order.setQuantity(1);
        order.setTotalPrice(product.getPrice());
        order.setStatus(0);
        order.setCreateTime(LocalDateTime.now());
        orderMapper.insert(order);

        log.info("v2 seckill success: userId={}, productId={}, remainingStock={}", userId, productId, result);
        return order;
    }

    /**
     * v3 秒杀下单：Redis Lua 原子扣减 → 发 Kafka 消息 → 立即返回。
     * DB 落单由 KafkaConsumer 异步完成，实现削峰填谷。
     * 用户请求不阻塞在 DB 写入上，接口响应速度大幅提升。
     */
    public void createSeckillOrderV3(Long userId, Long productId) {
        // 1. Redis Lua 原子扣减（与 v2 相同）
        String stockKey = STOCK_KEY_PREFIX + productId;
        Long result = stringRedisTemplate.execute(seckillDeductScript, List.of(stockKey));

        if (result == null || result == -2) {
            throw new BusinessException("商品未上架或未预热");
        }
        if (result == -1) {
            throw new BusinessException("库存不足");
        }

        // 2. 发 Kafka 消息，削峰填谷（不直接写 DB）
        SeckillMessage message = new SeckillMessage(userId, productId);
        kafkaProducerService.send(message);

        log.info("v3 seckill accepted: userId={}, productId={}, remainingStock={}", userId, productId, result);
    }

    /**
     * v4 秒杀下单：在 v3 基础上增加 一人一单 + Redisson 分布式锁。
     *
     * 三重保障防止重复下单：
     * 1. Redis SET NX（快速路径）— 同一用户同一商品只允许一个下单标记
     * 2. Redisson 分布式锁（并发控制）— 跨 JVM 的互斥锁，保护整个下单流程
     * 3. DB unique index uk_user_product（最后兜底）— Consumer 端插入重复订单时 DB 报错
     */
    public void createSeckillOrderV4(Long userId, Long productId) {
        doCreateSeckillOrderV4(userId, productId);
    }

    /**
     * v5 秒杀下单：v4 全部能力 + Resilience4j 熔断降级。
     * 当下游（Redis/Kafka/DB）持续异常时，熔断器打开，快速失败，防止雪崩。
     */
    @CircuitBreaker(name = "seckill", fallbackMethod = "seckillFallback")
    public void createSeckillOrderV5(Long userId, Long productId) {
        doCreateSeckillOrderV4(userId, productId);
    }

    /** 熔断降级：返回友好提示，不抛异常 */
    private void seckillFallback(Long userId, Long productId, Throwable t) {
        log.warn("Circuit breaker fallback: userId={}, productId={}, error={}", userId, productId, t.getMessage());
        if (t instanceof BusinessException) {
            throw (BusinessException) t;
        }
        throw new BusinessException("秒杀系统繁忙，请稍后再试");
    }

    /** v4 核心逻辑，v4 和 v5 共用 */
    private void doCreateSeckillOrderV4(Long userId, Long productId) {
        String userOrderKey = USER_ORDER_KEY_PREFIX + userId + ":" + productId;
        String lockKey = LOCK_KEY_PREFIX + userId + ":" + productId;

        // 第一重：Redis SET NX 快速检查，已下单直接拒绝
        Boolean firstOrder = stringRedisTemplate.opsForValue()
                .setIfAbsent(userOrderKey, "1", USER_ORDER_TTL);
        if (Boolean.FALSE.equals(firstOrder)) {
            throw new BusinessException("您已参与过该商品的抢购，请勿重复下单");
        }

        RLock lock = redissonClient.getLock(lockKey);
        try {
            // 第二重：Redisson 分布式锁，尝试获取锁（最多等 3 秒，锁最多持有 5 秒）
            boolean locked = lock.tryLock(LOCK_WAIT_SECONDS, LOCK_HOLD_SECONDS, TimeUnit.SECONDS);
            if (!locked) {
                // 获取锁失败，删除已设置的订单标记，让用户可以重试
                stringRedisTemplate.delete(userOrderKey);
                throw new BusinessException("系统繁忙，请稍后重试");
            }

            // 1. Redis Lua 原子扣减库存
            String stockKey = STOCK_KEY_PREFIX + productId;
            Long result = stringRedisTemplate.execute(seckillDeductScript, List.of(stockKey));

            if (result == null || result == -2) {
                stringRedisTemplate.delete(userOrderKey);
                throw new BusinessException("商品未上架或未预热");
            }
            if (result == -1) {
                stringRedisTemplate.delete(userOrderKey);
                throw new BusinessException("库存不足");
            }

            // 2. 发 Kafka 消息，异步落单
            SeckillMessage message = new SeckillMessage(userId, productId);
            kafkaProducerService.send(message);

            log.info("v4 seckill success: userId={}, productId={}, remainingStock={}", userId, productId, result);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            stringRedisTemplate.delete(userOrderKey);
            throw new BusinessException("系统异常，请稍后重试");
        } finally {
            // 释放锁（仅当当前线程持有锁时）
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }
}
