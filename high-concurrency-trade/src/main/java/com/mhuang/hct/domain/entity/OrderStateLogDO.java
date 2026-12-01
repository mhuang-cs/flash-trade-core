package com.mhuang.hct.domain.entity;

import java.time.LocalDateTime;

public record OrderStateLogDO(
        String orderNo,
        String fromState,
        String toState,
        String event,
        String operator,
        String traceId,
        String extJson
) {}