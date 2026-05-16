package com.qwc.seckillcore.common.controller;

import com.qwc.seckillcore.common.result.ApiResponse;

public abstract class BaseController {

    protected <T> ApiResponse<T> success(T data) {
        return ApiResponse.success(data);
    }

    protected ApiResponse<Void> success() {
        return ApiResponse.success();
    }
}
