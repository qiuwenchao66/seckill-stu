package com.qwc.seckillcore.module.order.controller;

import com.qwc.seckillcore.common.annotation.RateLimit;
import com.qwc.seckillcore.common.controller.BaseController;
import com.qwc.seckillcore.common.result.ApiResponse;
import com.qwc.seckillcore.module.order.entity.Order;
import com.qwc.seckillcore.module.order.service.OrderService;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/seckill")
public class OrderController extends BaseController {

    private final OrderService orderService;

    public OrderController(OrderService orderService) {
        this.orderService = orderService;
    }

    /** v1 秒杀接口：同步扣库存 + 创建订单（数据库行锁） */
    @RateLimit(limit = 10, windowSeconds = 1, message = "抢购太火爆了，请稍后再试")
    @PostMapping("/{productId}")
    public ApiResponse<Order> seckill(@PathVariable Long productId, @RequestParam Long userId) {
        Order order = orderService.createSeckillOrder(userId, productId);
        return success(order);
    }

    /** v2 秒杀接口：Redis Lua 原子扣减 + 数据库落单 */
    @RateLimit(limit = 10, windowSeconds = 1)
    @PostMapping("/v2/{productId}")
    public ApiResponse<Order> seckillV2(@PathVariable Long productId, @RequestParam Long userId) {
        Order order = orderService.createSeckillOrderV2(userId, productId);
        return success(order);
    }

    /** v3 秒杀接口：Redis Lua 原子扣减 + Kafka 异步落单 */
    @RateLimit(limit = 10, windowSeconds = 1)
    @PostMapping("/v3/{productId}")
    public ApiResponse<String> seckillV3(@PathVariable Long productId, @RequestParam Long userId) {
        orderService.createSeckillOrderV3(userId, productId);
        return success("抢购请求已受理，请稍后查询订单");
    }

    /** v4 秒杀接口：Redis Lua + Kafka 异步 + Redisson 分布式锁 + 一人一单 */
    @RateLimit(limit = 10, windowSeconds = 1)
    @PostMapping("/v4/{productId}")
    public ApiResponse<String> seckillV4(@PathVariable Long productId, @RequestParam Long userId) {
        orderService.createSeckillOrderV4(userId, productId);
        return success("抢购请求已受理，请稍后查询订单");
    }

    /** v5 秒杀接口：v4 全部能力 + Resilience4j 熔断降级 */
    @RateLimit(limit = 10, windowSeconds = 1)
    @PostMapping("/v5/{productId}")
    public ApiResponse<String> seckillV5(@PathVariable Long productId, @RequestParam Long userId) {
        orderService.createSeckillOrderV5(userId, productId);
        return success("抢购请求已受理，请稍后查询订单");
    }
}
