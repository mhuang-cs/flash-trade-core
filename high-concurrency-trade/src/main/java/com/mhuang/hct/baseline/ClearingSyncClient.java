package com.mhuang.hct.baseline;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.concurrent.ThreadLocalRandom;

/**
 * 模拟下游同步清结算 RPC 客户端（压测对照用）。
 * 在基线方案中被直接放在数据库 @Transactional 事务内同步调用，用于放大长事务与连接池耗尽问题。
 */
@Component
public class ClearingSyncClient {

    private static final Logger log = LoggerFactory.getLogger(ClearingSyncClient.class);

    /**
     * 模拟下游清结算基础耗时（毫秒），可在 application.yml 中覆盖。
     */
    @Value("${hct.baseline.clearing.base-delay-ms:120}")
    private long baseDelayMs;

    /**
     * 模拟网络抖动上限（毫秒）。
     */
    @Value("${hct.baseline.clearing.jitter-ms:30}")
    private long jitterMs;

    /**
     * 模拟下游偶发超时/失败比例（0.0 ~ 1.0），默认 0 不主动报错。
     */
    @Value("${hct.baseline.clearing.fail-rate:0.0}")
    private double failRate;

    public String syncClear(Long orderId, Long userId, Long skuId, Integer quantity, String traceId) {
        long jitter = jitterMs > 0 ? ThreadLocalRandom.current().nextLong(jitterMs + 1) : 0L;
        long totalDelay = Math.max(0L, baseDelayMs + jitter);

        try {
            if (totalDelay > 0) {
                Thread.sleep(totalDelay);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Clearing RPC interrupted, traceId=" + traceId, e);
        }

        if (failRate > 0.0 && ThreadLocalRandom.current().nextDouble() < failRate) {
            log.warn("Simulated clearing RPC timeout, orderId={}, traceId={}", orderId, traceId);
            throw new IllegalStateException("Clearing RPC timeout for orderId=" + orderId);
        }

        String receiptNo = "CLR-" + orderId;
        log.debug("Clearing sync success: orderId={}, userId={}, skuId={}, qty={}, delay={}ms, receipt={}, traceId={}",
                orderId, userId, skuId, quantity, totalDelay, receiptNo, traceId);
        return receiptNo;
    }
}