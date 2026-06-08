package com.qwc.seckillcore.infrastructure.mq;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);

    private static final String TOPIC = "seckill-order";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public KafkaProducerService(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    /** 发送秒杀消息到 Kafka，productId 作为 key 保证同一商品的消息进入同一分区、顺序消费 */
    public void send(SeckillMessage message) {
        try {
            String json = objectMapper.writeValueAsString(message);
            String key = String.valueOf(message.getProductId());
            kafkaTemplate.send(TOPIC, key, json);
            log.info("Sent seckill message: {}", message);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize seckill message", e);
            throw new RuntimeException("消息序列化失败", e);
        }
    }
}
