package com.qwc.seckillcore.module.product.controller;

import com.qwc.seckillcore.common.controller.BaseController;
import com.qwc.seckillcore.common.result.ApiResponse;
import com.qwc.seckillcore.module.product.entity.Product;
import com.qwc.seckillcore.module.product.service.ProductService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/products")
public class ProductController extends BaseController {

    private final ProductService productService;

    public ProductController(ProductService productService) {
        this.productService = productService;
    }

    @GetMapping
    public ApiResponse<List<Product>> list() {
        return success(productService.list());
    }

    @GetMapping("/{id}")
    public ApiResponse<Product> detail(@PathVariable Long id) {
        return success(productService.getById(id));
    }
}
