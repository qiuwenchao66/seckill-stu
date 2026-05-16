package com.qwc.seckillcore.common.result;

public class ApiResponse<T> {

    private final Integer code;
    private final String message;
    private final T data;

    private ApiResponse(Integer code, String message, T data) {
        this.code = code;
        this.message = message;
        this.data = data;
    }

    public static <T> ApiResponse<T> success() {
        return success(null);
    }

    public static <T> ApiResponse<T> success(T data) {
        return new ApiResponse<>(ResultCode.SUCCESS.getCode(), ResultCode.SUCCESS.getMessage(), data);
    }

    public static <T> ApiResponse<T> fail(ResultCode resultCode) {
        return fail(resultCode, null);
    }

    public static <T> ApiResponse<T> fail(ResultCode resultCode, T data) {
        return new ApiResponse<>(resultCode.getCode(), resultCode.getMessage(), data);
    }

    public static <T> ApiResponse<T> fail(Integer code, String message) {
        return fail(code, message, null);
    }

    public static <T> ApiResponse<T> fail(Integer code, String message, T data) {
        return new ApiResponse<>(code, message, data);
    }

    public Integer getCode() {
        return code;
    }

    public String getMessage() {
        return message;
    }

    public T getData() {
        return data;
    }
}
