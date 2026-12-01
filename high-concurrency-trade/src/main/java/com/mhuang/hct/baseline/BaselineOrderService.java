package com.mhuang.hct.baseline;

import com.mhuang.hct.domain.entity.OrderDO;
import com.mhuang.hct.domain.exception.TradeExceptions.InsufficientStockException;
import com.mhuang.hct.infra.mapper.OrderMapper;
import com.mhuang.hct.infra.mapper.SkuStockMapper;
import com.mhuang.hct.web.dto.OrderCreateRequest;
import com.mhuang.hct.web.dto.OrderCreateResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 优化前基线方案（故障对照实现）：
 * 1. 无 Redis 门控，15% 重复请求与所有抢购流量直接穿透至 MySQL 500 万底表；
 * 2. 在 @Transactional 事务内同步调用 ClearingSyncClient，事务提交前全程占用 JDBC 连接与行锁；
 * 3. 高并发下会迅速打满 HikariCP 连接池并引发锁等待超时。
 */
@Service
public class BaselineOrderService {

    private static final Logger log = LoggerFactory.getLogger(BaselineOrderService.class);

    private final SkuStockMapper skuStockMapper;
    private final OrderMapper orderMapper;
    private final ClearingSyncClient clearingSyncClient;

    public BaselineOrderService(SkuStockMapper skuStockMapper,
                                OrderMapper orderMapper,
                                ClearingSyncClient clearingSyncClient) {
        this.skuStockMapper = skuStockMapper;
        this.orderMapper = orderMapper;
        this.clearingSyncClient = clearingSyncClient;
    }

    @Transactional(rollbackFor = Exception.class)
    public OrderCreateResponse createOrderBaseline(OrderCreateRequest request, String traceId) {
        // 1. 缺陷一：无 Redis 前置防重，重复请求直接穿透查询 500 万底表二级索引
        OrderDO existing = orderMapper.selectByIdemToken(request.idemToken());
        if (existing != null) {
            return new OrderCreateResponse(existing.getOrderNo(), existing.getStatus(), true);
        }

        // 2. 直接在 MySQL 中扣减库存（立即获取热点 SKU 的排他行锁）
        int updated = skuStockMapper.freezeStockConditionally(request.skuId(), request.quantity());
        if (updated == 0) {
            throw new InsufficientStockException(request.skuId());
        }

        // 3. 写入订单记录
        long orderId = generateFallbackOrderId();
        String orderNo = "BASE-" + orderId;
        LocalDateTime now = LocalDateTime.now();

        OrderDO order = new OrderDO();
        order.setOrderNo(orderNo);
        order.setUserId(request.userId());
        order.setSkuId(request.skuId());
        order.setQuantity(request.quantity());
        order.setAmountCent(request.amountCent());
        order.setStatus("CREATED");
        order.setVersion(0);
        order.setIdemToken(request.idemToken());
        order.setExpireTime(now.plusMinutes(15));
        order.setCreatedAt(now);
        order.setUpdatedAt(now);
        orderMapper.insert(order);

        // 4. 缺陷二：事务尚未提交就同步发起外部 RPC，连接和热点行锁全程被挂起
        String receiptNo = clearingSyncClient.syncClear(
                orderId,
                request.userId(),
                request.skuId(),
                request.quantity(),
                traceId
        );

        log.debug("Baseline order created: orderNo={}, receiptNo={}, traceId={}", orderNo, receiptNo, traceId);
        return new OrderCreateResponse(orderNo, "CREATED", false);
    }

    private long generateFallbackOrderId() {
        return System.currentTimeMillis() * 1000L + ThreadLocalRandom.current().nextInt(1000);
    }
}