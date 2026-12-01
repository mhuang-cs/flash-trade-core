package com.mhuang.hct.web.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public record OrderCreateRequest(
        @NotNull Long userId,
        @NotNull Long skuId,
        @Min(1) int quantity,
        @Min(1) long amountCent,
        @NotBlank String idemToken
) {}