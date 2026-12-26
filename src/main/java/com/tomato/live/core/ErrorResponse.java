package com.tomato.live.core;

import com.fasterxml.jackson.annotation.JsonProperty;

public record ErrorResponse(ErrorBody error) {
    public record ErrorBody(
            String code,
            String message,
            Object details,
            @JsonProperty("request_id") String requestId
    ) {}

    public static ErrorResponse of(String code, String message, Object details, String requestId) {
        return new ErrorResponse(new ErrorBody(code, message, details, requestId));
    }
}
