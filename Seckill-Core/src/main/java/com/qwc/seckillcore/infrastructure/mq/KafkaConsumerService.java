package com.qwc.seckillcore.infrastructure.mq;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qwc.seckillcore.module.order.entity.Order;
import com.qwc.seckillcore.module.order.mapper.OrderMapper;
import com.qwc.seckillcore.module.product.entity.Product;
import com.qwc.seckillcore.module.product.mapper.ProductMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;

/**
 * 异步消费秒杀消息：DB 扣库存 + 创建订单。
 * 削峰填谷：消息在 Kafka 中排队，消费者按自己的处理能力匀速消费，不会被瞬时流量打垮。
 */
@Component
public class KafkaConsumerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);

    private final ObjectMapper objectMapper;
    private final ProductMapper productMapper;
    private final OrderMapper orderMapper;

    public KafkaConsumerService(ObjectMapper objectMapper,
                                ProductMapper productMapper,
                                OrderMapper orderMapper) {
        this.objectMapper = objectMapper;
        this.productMapper = productMapper;
        this.orderMapper = orderMapper;
    }

    @KafkaListener(topics = "seckill-order", groupId = "seckill-group", concurrency = "3")
    @Transactional
    public void onMessage(String messageJson) {
        SeckillMessage message;
        try {
            message = objectMapper.readValue(messageJson, SeckillMessage.class);
        } catch (JsonProcessingException e) {
            log.error("Failed to deserialize message: {}", messageJson, e);
            return;
        }

        log.info("Processing seckill message: {}", message);

        Long productId = message.getProductId();
        Long userId = message.getUserId();

        // DB 扣库存
        int affected = productMapper.deductStock(productId);
        if (affected == 0) {
            log.error("DB stock deduction failed for productId={}, userId={}", productId, userId);
            return;
        }

        Product product = productMapper.selectById(productId);

        // 创建订单（第三重兜底：DB 唯一索引防止重复插入）
        try {
            Order order = new Order();
            order.setUserId(userId);
            order.setProductId(productId);
            order.setQuantity(1);
            order.setTotalPrice(product != null ? product.getPrice() : null);
            order.setStatus(0);
            order.setCreateTime(LocalDateTime.now());
            orderMapper.insert(order);
            log.info("Order created: orderId={}, userId={}, productId={}", order.getId(), userId, productId);
        } catch (DuplicateKeyException e) {
            log.warn("Duplicate order ignored: userId={}, productId={}", userId, productId);
        }
    }
}
