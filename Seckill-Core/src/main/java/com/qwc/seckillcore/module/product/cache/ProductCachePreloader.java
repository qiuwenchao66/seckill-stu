package com.qwc.seckillcore.module.product.cache;

import com.qwc.seckillcore.module.product.entity.Product;
import com.qwc.seckillcore.module.product.mapper.ProductMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 启动时预热：将商品库存加载到 Redis，防止首次请求缓存穿透。
 */
@Component
public class ProductCachePreloader implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(ProductCachePreloader.class);

    private static final String STOCK_KEY_PREFIX = "seckill:stock:";

    private final ProductMapper productMapper;
    private final StringRedisTemplate stringRedisTemplate;

    public ProductCachePreloader(ProductMapper productMapper, StringRedisTemplate stringRedisTemplate) {
        this.productMapper = productMapper;
        this.stringRedisTemplate = stringRedisTemplate;
    }

    @Override
    public void run(ApplicationArguments args) {
        List<Product> products = productMapper.selectList(null);
        for (Product product : products) {
            String key = STOCK_KEY_PREFIX + product.getId();
            stringRedisTemplate.opsForValue().set(key, String.valueOf(product.getStock()));
            log.info("Preloaded {} = {}", key, product.getStock());
        }
        log.info("Product stock preload completed, {} products loaded", products.size());
    }
}
