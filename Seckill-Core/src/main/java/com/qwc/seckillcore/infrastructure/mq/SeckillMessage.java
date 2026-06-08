package com.qwc.seckillcore.infrastructure.mq;

import java.time.LocalDateTime;

public class SeckillMessage {

    private Long userId;
    private Long productId;
    private String timestamp;

    public SeckillMessage() {
    }

    public SeckillMessage(Long userId, Long productId) {
        this.userId = userId;
        this.productId = productId;
        this.timestamp = LocalDateTime.now().toString();
    }

    public Long getUserId() {
        return userId;
    }

    public void setUserId(Long userId) {
        this.userId = userId;
    }

    public Long getProductId() {
        return productId;
    }

    public void setProductId(Long productId) {
        this.productId = productId;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public String toString() {
        return "SeckillMessage{userId=" + userId + ", productId=" + productId + ", timestamp=" + timestamp + '}';
    }
}
