package com.qwc.seckillcore.module.product.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.qwc.seckillcore.module.product.entity.Product;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface ProductMapper extends BaseMapper<Product> {

    /** v1: 数据库直接扣减库存，WHERE stock > 0 防止超卖（但不保证完全防止） */
    @Update("UPDATE t_product SET stock = stock - 1 WHERE id = #{productId} AND stock > 0")
    int deductStock(@Param("productId") Long productId);
}
