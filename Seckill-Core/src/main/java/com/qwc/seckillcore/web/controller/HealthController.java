package com.qwc.seckillcore.web.controller;

import com.qwc.seckillcore.common.controller.BaseController;
import com.qwc.seckillcore.common.result.ApiResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/health")
public class HealthController extends BaseController {

    @GetMapping
    public ApiResponse<Map<String, String>> health() {
        return success(Map.of("status", "ok"));
    }
}
