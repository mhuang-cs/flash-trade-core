package com.mhuang.hct.web.dto;

public record OrderCreateResponse(String orderNo, String status, boolean idempotentHit) {}