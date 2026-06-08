package com.qwc.seckillcore.module.product.service;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qwc.seckillcore.module.product.entity.Product;
import com.qwc.seckillcore.module.product.mapper.ProductMapper;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;

@Service
public class ProductService {

    private static final String CACHE_KEY_PREFIX = "seckill:product:";
    private static final Duration CACHE_TTL = Duration.ofMinutes(10);
    /** 防止缓存穿透的空值占位 */
    private static final String NULL_PLACEHOLDER = "__NULL__";
    private static final Duration NULL_TTL = Duration.ofMinutes(1);

    private final ProductMapper productMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final ObjectMapper objectMapper;

    public ProductService(ProductMapper productMapper,
                          StringRedisTemplate stringRedisTemplate,
                          ObjectMapper objectMapper) {
        this.productMapper = productMapper;
        this.stringRedisTemplate = stringRedisTemplate;
        this.objectMapper = objectMapper;
    }

    public List<Product> list() {
        return productMapper.selectList(new LambdaQueryWrapper<>());
    }

    /**
     * v2: Redis 缓存商品详情。
     * 先查缓存 → 缓存命中返回 → 未命中查 DB → 写缓存。
     * 对不存在的 ID 缓存空值，防止缓存穿透。
     */
    public Product getById(Long id) {
        String key = CACHE_KEY_PREFIX + id;

        String cached = stringRedisTemplate.opsForValue().get(key);
        if (cached != null) {
            if (NULL_PLACEHOLDER.equals(cached)) {
                return null;
            }
            try {
                return objectMapper.readValue(cached, Product.class);
            } catch (Exception e) {
                // JSON 反序列化失败，走 DB 兜底
            }
        }

        Product product = productMapper.selectById(id);
        if (product != null) {
            try {
                stringRedisTemplate.opsForValue().set(key, objectMapper.writeValueAsString(product), CACHE_TTL);
            } catch (Exception ignored) {
            }
        } else {
            // 缓存空值，防止缓存穿透
            stringRedisTemplate.opsForValue().set(key, NULL_PLACEHOLDER, NULL_TTL);
        }
        return product;
    }
}
