package com.qwc.seckillcore.common.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 接口限流注解。
 * 基于 Redis 滑动窗口实现，对标注的方法进行请求频率限制。
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface RateLimit {

    /** 时间窗口内允许的最大请求数，默认 10 */
    int limit() default 10;

    /** 时间窗口（秒），默认 1 秒 */
    int windowSeconds() default 1;

    /** 限流提示信息 */
    String message() default "请求过于频繁，请稍后再试";
}
