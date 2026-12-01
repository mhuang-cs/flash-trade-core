package com.mhuang.hct.infra.redis;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class RedisStockGateway {

    private static final String IDEM_PREFIX = "hct:idem:";
    private static final String STOCK_PREFIX = "hct:stock:";
    private static final String DEDUCT_REC_PREFIX = "hct:deduct_rec:";

    private final StringRedisTemplate redisTemplate;
    private final DefaultRedisScript<List> preDeductScript;
    private final DefaultRedisScript<Long> compensateScript;
    private final long idemTtlSeconds;

    public RedisStockGateway(StringRedisTemplate redisTemplate,
                             @Value("${hct.trade.idempotency-ttl-seconds:1800}") long idemTtlSeconds) {
        this.redisTemplate = redisTemplate;
        this.idemTtlSeconds = idemTtlSeconds;

        this.preDeductScript = new DefaultRedisScript<>();
        this.preDeductScript.setLocation(new ClassPathResource("lua/pre_deduct_stock.lua"));
        this.preDeductScript.setResultType(List.class);

        this.compensateScript = new DefaultRedisScript<>();
        this.compensateScript.setLocation(new ClassPathResource("lua/compensate_stock.lua"));
        this.compensateScript.setResultType(Long.class);
    }

    public PreDeductResult preDeduct(String idemToken, Long skuId, String candidateOrderNo, int quantity) {
        List<String> keys = List.of(
                IDEM_PREFIX + idemToken,
                STOCK_PREFIX + skuId,
                DEDUCT_REC_PREFIX + candidateOrderNo
        );
        List<?> raw = redisTemplate.execute(
                preDeductScript,
                keys,
                candidateOrderNo,
                String.valueOf(quantity),
                String.valueOf(idemTtlSeconds)
        );
        if (raw == null || raw.size() < 2) {
            throw new IllegalStateException("Unexpected null response from Redis pre_deduct_stock.lua");
        }
        int code = ((Number) raw.get(0)).intValue();
        String payload = String.valueOf(raw.get(1));
        return switch (code) {
            case 2 -> new PreDeductResult(PreDeductStatus.IDEMPOTENT_HIT, payload, -1);
            case 1 -> new PreDeductResult(PreDeductStatus.SUCCESS, candidateOrderNo, Long.parseLong(payload));
            case 0 -> new PreDeductResult(PreDeductStatus.INSUFFICIENT_STOCK, null, Long.parseLong(payload));
            default -> new PreDeductResult(PreDeductStatus.SKU_NOT_WARMED, null, -1);
        };
    }

    /**
     * 安全回补库存（基于 hct:deduct_rec:{orderNo} 原子 DEL 保证严格幂等）
     * @param releaseIdemToken 下单落库失败回滚时传 true；超时关单传 false（防止旧请求重放）
     */
    public boolean compensateStock(String orderNo, Long skuId, int quantity, String idemToken, boolean releaseIdemToken) {
        List<String> keys = List.of(
                DEDUCT_REC_PREFIX + orderNo,
                STOCK_PREFIX + skuId,
                releaseIdemToken && idemToken != null ? IDEM_PREFIX + idemToken : ""
        );
        Long res = redisTemplate.execute(
                compensateScript,
                keys,
                String.valueOf(quantity),
                releaseIdemToken ? "1" : "0"
        );
        return res != null && res == 1L;
    }

    public enum PreDeductStatus {
        SUCCESS, IDEMPOTENT_HIT, INSUFFICIENT_STOCK, SKU_NOT_WARMED
    }

    public record PreDeductResult(PreDeductStatus status, String orderNo, long remainingStock) {}
}