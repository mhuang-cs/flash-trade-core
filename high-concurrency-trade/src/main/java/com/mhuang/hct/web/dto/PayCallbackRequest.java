package com.mhuang.hct.web.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record PayCallbackRequest(
        @NotBlank String orderNo,
        @NotBlank String payTxNo,
        @Min(1) long paidAmountCent
) {}