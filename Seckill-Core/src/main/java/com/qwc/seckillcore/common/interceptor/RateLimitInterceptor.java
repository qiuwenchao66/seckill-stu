package com.qwc.seckillcore.common.interceptor;

import com.qwc.seckillcore.common.annotation.RateLimit;
import com.qwc.seckillcore.common.exception.BusinessException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.method.HandlerMethod;
import org.springframework.web.servlet.HandlerInterceptor;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

/**
 * Redis 滑动窗口限流拦截器。
 *
 * 原理：用 Redis Sorted Set 存储每个请求的时间戳，
 * 每次请求时移除窗口外的旧记录，统计窗口内的请求数，超过限制则拒绝。
 *
 * Key 格式: rate_limit:{userId}:{apiPath}
 */
@Component
public class RateLimitInterceptor implements HandlerInterceptor {

    private static final Logger log = LoggerFactory.getLogger(RateLimitInterceptor.class);

    private static final String KEY_PREFIX = "rate_limit:";

    private final StringRedisTemplate stringRedisTemplate;

    public RateLimitInterceptor(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        if (!(handler instanceof HandlerMethod handlerMethod)) {
            return true;
        }

        RateLimit rateLimit = handlerMethod.getMethodAnnotation(RateLimit.class);
        if (rateLimit == null) {
            return true;
        }

        String userId = request.getParameter("userId");
        if (userId == null) {
            userId = "anonymous";
        }

        String key = KEY_PREFIX + userId + ":" + request.getRequestURI();
        long now = Instant.now().toEpochMilli();
        long windowStart = now - rateLimit.windowSeconds() * 1000L;

        // 滑动窗口：移除过期的记录
        stringRedisTemplate.opsForZSet().removeRangeByScore(key, 0, (double) windowStart);

        // 统计窗口内的请求数
        Long count = stringRedisTemplate.opsForZSet().count(key, (double) windowStart, (double) now);
        long currentCount = count != null ? count : 0;

        if (currentCount >= rateLimit.limit()) {
            log.warn("Rate limit exceeded: userId={}, uri={}, count={}, limit={}",
                    userId, request.getRequestURI(), currentCount, rateLimit.limit());
            throw new BusinessException(429, rateLimit.message());
        }

        // 记录本次请求，score 为当前时间戳，member 为时间戳+随机数保证唯一
        stringRedisTemplate.opsForZSet().add(key, String.valueOf(now), (double) now);
        // 设置 key 过期时间 = 窗口时间 + 1 秒，防止僵尸 key
        stringRedisTemplate.expire(key, rateLimit.windowSeconds() + 1, TimeUnit.SECONDS);

        return true;
    }
}
