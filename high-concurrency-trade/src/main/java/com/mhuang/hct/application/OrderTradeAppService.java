package com.mhuang.hct.application;

import com.mhuang.hct.acl.event.DomainEventEnvelope;
import com.mhuang.hct.domain.entity.LocalTxLogDO;
import com.mhuang.hct.domain.entity.OrderDO;
import com.mhuang.hct.domain.entity.OrderStateLogDO;
import com.mhuang.hct.domain.exception.TradeExceptions.InsufficientStockException;
import com.mhuang.hct.domain.exception.TradeExceptions.OptimisticLockConflictException;
import com.mhuang.hct.infra.mapper.LocalTxLogMapper;
import com.mhuang.hct.infra.mapper.OrderMapper;
import com.mhuang.hct.infra.mapper.OrderStateLogMapper;
import com.mhuang.hct.infra.mapper.SkuStockMapper;
import com.mhuang.hct.infra.mq.TradeRocketMqGateway;
import com.mhuang.hct.infra.redis.RedisStockGateway;
import com.mhuang.hct.infra.redis.RedisStockGateway.PreDeductResult;
import com.mhuang.hct.web.dto.OrderCreateRequest;
import com.mhuang.hct.web.dto.OrderCreateResponse;
import com.mhuang.hct.web.dto.PayCallbackRequest;
import com.mhuang.osm.core.TransitionResult;
import com.mhuang.osm.core.TransitionStatus;
import com.mhuang.osm.order.OrderContext;
import com.mhuang.osm.order.OrderEvent;
import com.mhuang.osm.order.OrderState;
import com.mhuang.osm.order.OrderStateMachineConfig;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.rocketmq.client.apis.producer.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class OrderTradeAppService {

    private static final Logger log = LoggerFactory.getLogger(OrderTradeAppService.class);

    private final RedisStockGateway redisStockGateway;
    private final OrderMapper orderMapper;
    private final SkuStockMapper skuStockMapper;
    private final OrderStateLogMapper stateLogMapper;
    private final LocalTxLogMapper localTxLogMapper;
    private final TradeRocketMqGateway rocketMqGateway;
    private final TransactionTemplate transactionTemplate;
    private final long orderTimeoutSeconds;
    private final Counter idempotentIgnoredCounter;
    private final Counter guardRejectedCounter;

    public OrderTradeAppService(RedisStockGateway redisStockGateway,
                                OrderMapper orderMapper,
                                SkuStockMapper skuStockMapper,
                                OrderStateLogMapper stateLogMapper,
                                LocalTxLogMapper localTxLogMapper,
                                TradeRocketMqGateway rocketMqGateway,
                                TransactionTemplate transactionTemplate,
                                MeterRegistry meterRegistry,
                                @Value("${hct.trade.order-timeout-seconds:900}") long orderTimeoutSeconds) {
        this.redisStockGateway = redisStockGateway;
        this.orderMapper = orderMapper;
        this.skuStockMapper = skuStockMapper;
        this.stateLogMapper = stateLogMapper;
        this.localTxLogMapper = localTxLogMapper;
        this.rocketMqGateway = rocketMqGateway;
        this.transactionTemplate = transactionTemplate;
        this.orderTimeoutSeconds = orderTimeoutSeconds;
        this.idempotentIgnoredCounter = meterRegistry.counter("hct.osm.transition", "result", "idempotent_ignored");
        this.guardRejectedCounter = meterRegistry.counter("hct.osm.transition", "result", "guard_rejected");
    }

    /**
     * 核心下单接口：严格收敛 DB 事务边界
     * 非 DB 操作（Redis 预扣、Half Message 发送）全部移出事务外
     */
    public OrderCreateResponse createOrder(OrderCreateRequest req, String traceId) {
        String candidateOrderNo = generateOrderNo();

        // 1. Redis + Lua 原子防重与预扣（完全在 DB 事务外）
        PreDeductResult preDeduct = redisStockGateway.preDeduct(
                req.idemToken(), req.skuId(), candidateOrderNo, req.quantity());

        switch (preDeduct.status()) {
            case IDEMPOTENT_HIT -> {
                return new OrderCreateResponse(preDeduct.orderNo(), OrderState.CREATED.name(), true);
            }
            case INSUFFICIENT_STOCK, SKU_NOT_WARMED -> throw new InsufficientStockException(req.skuId());
            case SUCCESS -> { /* 继续主流程 */ }
        }

        // 2. 订单创建初始态直接为 CREATED（对应状态图 [*] --> CREATED）
        OrderState initialState = OrderState.CREATED;

        // 3. 事务外构建版本化 ACL 领域事件并发送 RocketMQ 5.x Half Message
        String txId = "TX_CREATE_" + candidateOrderNo;
        DomainEventEnvelope envelope = buildEnvelope(
                "ORDER_CREATED", candidateOrderNo, traceId, List.of("ORDER_CREATED:" + candidateOrderNo),
                Map.of(
                        "orderNo", candidateOrderNo,
                        "userId", req.userId(),
                        "skuId", req.skuId(),
                        "quantity", req.quantity(),
                        "amountCent", req.amountCent(),
                        "state", initialState.name()
                )
        );
        String payloadJson = rocketMqGateway.serializeEnvelope(envelope);
        Transaction mqTx = rocketMqGateway.sendHalfDomainEvent(txId, envelope);

        // 4. 极窄 DB 本地事务：仅包含 4 条短 SQL
        try {
            transactionTemplate.executeWithoutResult(status -> {
                // 4.1 热点库存无版本号条件扣减
                int stockRows = skuStockMapper.freezeStockConditionally(req.skuId(), req.quantity());
                if (stockRows == 0) {
                    throw new InsufficientStockException(req.skuId());
                }
                // 4.2 写入订单主表
                OrderDO order = new OrderDO();
                order.setOrderNo(candidateOrderNo);
                order.setUserId(req.userId());
                order.setSkuId(req.skuId());
                order.setQuantity(req.quantity());
                order.setAmountCent(req.amountCent());
                order.setStatus(initialState.name());
                order.setIdemToken(req.idemToken());
                order.setExpireTime(LocalDateTime.now().plusSeconds(orderTimeoutSeconds));
                orderMapper.insert(order);

                // 4.3 落库状态机审计日志
                stateLogMapper.insert(new OrderStateLogDO(
                        candidateOrderNo, "INIT", initialState.name(),
                        "CREATE_ORDER", "USER:" + req.userId(), traceId, null
                ));

                // 4.4 写入本地事务凭证（供 RocketMQ 回查）
                localTxLogMapper.insert(new LocalTxLogDO(
                        txId, candidateOrderNo, "ORDER_CREATED", LocalTxLogDO.STATUS_COMMITTED, payloadJson
                ));
            });
        } catch (RuntimeException ex) {
            rollbackMqSafely(mqTx, txId);
            redisStockGateway.compensateStock(candidateOrderNo, req.skuId(), req.quantity(), req.idemToken(), true);
            throw ex;
        }

        // 5. 提交 Half Message
        commitMqSafely(mqTx, txId);

        // 6. 异步投递 15 分钟任意时间延迟关单消息
        rocketMqGateway.sendOrderTimeoutDelayAsync(candidateOrderNo, orderTimeoutSeconds);

        return new OrderCreateResponse(candidateOrderNo, initialState.name(), false);
    }

    /**
     * 支付成功回调：
     * - CREATED + PAY_SUCCESS -> PAID（正常支付核销）
     * - CLOSED  + PAY_SUCCESS -> REFUNDING（关单后延迟到账自动触发原路退款补偿）
     * - PAID / REFUNDING 重复回调 -> IDEMPOTENT_IGNORED（静默 ACK，零错误日志）
     */
    public boolean handlePaymentCallback(PayCallbackRequest req, String traceId) {
        OrderDO order = orderMapper.selectByOrderNo(req.orderNo());
        if (order == null) {
            log.warn("Payment callback ignored: order not found, orderNo={}", req.orderNo());
            return false;
        }

        OrderState sourceState = OrderState.valueOf(order.getStatus());
        OrderContext ctx = new OrderContext(
                order.getOrderNo(),
                traceId,
                BigDecimal.valueOf(order.getAmountCent(), 2)
        ).withPaidAmount(BigDecimal.valueOf(req.paidAmountCent(), 2));

        TransitionResult<OrderState, OrderEvent> result = OrderStateMachineConfig.getOrBuild()
                .fireEvent(sourceState, OrderEvent.PAY_SUCCESS, ctx);

        return switch (result.status()) {
            case IDEMPOTENT_IGNORED -> {
                idempotentIgnoredCounter.increment();
                yield true;
            }
            case GUARD_REJECTED, TRANSITION_NOT_FOUND -> {
                guardRejectedCounter.increment();
                log.warn("Payment callback rejected by state machine: orderNo={}, source={}, status={}, reason={}",
                        order.getOrderNo(), sourceState, result.status(), result.message());
                yield false;
            }
            case ACCEPTED -> {
                boolean isLatePaymentCompensation = (sourceState == OrderState.CLOSED
                        && result.targetState() == OrderState.REFUNDING);
                String eventType = isLatePaymentCompensation ? "ORDER_REFUND_REQUIRED" : "ORDER_PAID";
                String txId = "TX_" + eventType + "_" + order.getOrderNo() + "_" + req.payTxNo();

                DomainEventEnvelope envelope = buildEnvelope(
                        eventType, order.getOrderNo(), traceId, ctx.getEmittedDomainEvents(),
                        Map.of(
                                "orderNo", order.getOrderNo(),
                                "payTxNo", req.payTxNo(),
                                "amountCent", req.paidAmountCent(),
                                "fromState", sourceState.name(),
                                "toState", result.targetState().name(),
                                "autoRefund", isLatePaymentCompensation
                        )
                );
                String payloadJson = rocketMqGateway.serializeEnvelope(envelope);
                Transaction mqTx = rocketMqGateway.sendHalfDomainEvent(txId, envelope);

                try {
                    transactionTemplate.executeWithoutResult(status -> {
                        int updated = orderMapper.updateStatusWithOptimisticLock(
                                order.getOrderNo(), sourceState.name(),
                                result.targetState().name(), order.getVersion(), req.payTxNo()
                        );
                        if (updated == 0) {
                            throw new OptimisticLockConflictException(
                                    order.getOrderNo(), sourceState.name(), order.getVersion());
                        }
                        if (!isLatePaymentCompensation) {
                            skuStockMapper.confirmDeductFrozenStock(order.getSkuId(), order.getQuantity());
                        }
                        stateLogMapper.insert(new OrderStateLogDO(
                                order.getOrderNo(), sourceState.name(), result.targetState().name(),
                                OrderEvent.PAY_SUCCESS.name(), "PAY_CALLBACK", traceId, null
                        ));
                        localTxLogMapper.insert(new LocalTxLogDO(
                                txId, order.getOrderNo(), eventType, LocalTxLogDO.STATUS_COMMITTED, payloadJson
                        ));
                    });
                } catch (RuntimeException ex) {
                    rollbackMqSafely(mqTx, txId);
                    throw ex;
                }
                commitMqSafely(mqTx, txId);
                yield true;
            }
        };
    }

    /**
     * 超时未支付自动关单（由 RocketMQ 5.x 延迟消息触发）：
     * CREATED + TIMEOUT_CLOSE -> CLOSED，释放 DB 冻结库存并异步幂等回补 Redis 可用库存
     */
    public void handleTimeoutClose(String orderNo, String traceId) {
        OrderDO order = orderMapper.selectByOrderNo(orderNo);
        if (order == null) {
            return;
        }
        OrderState sourceState = OrderState.valueOf(order.getStatus());
        OrderContext ctx = new OrderContext(
                orderNo,
                traceId,
                BigDecimal.valueOf(order.getAmountCent(), 2)
        );

        TransitionResult<OrderState, OrderEvent> result = OrderStateMachineConfig.getOrBuild()
                .fireEvent(sourceState, OrderEvent.TIMEOUT_CLOSE, ctx);

        switch (result.status()) {
            case IDEMPOTENT_IGNORED -> {
                idempotentIgnoredCounter.increment();
                return;
            }
            case GUARD_REJECTED, TRANSITION_NOT_FOUND -> {
                log.info("Skip timeout close for orderNo={}, currentState={}, status={}",
                        orderNo, sourceState, result.status());
                return;
            }
            case ACCEPTED -> {
                transactionTemplate.executeWithoutResult(status -> {
                    int updated = orderMapper.updateStatusWithOptimisticLock(
                            orderNo, OrderState.CREATED.name(), OrderState.CLOSED.name(),
                            order.getVersion(), null
                    );
                    if (updated == 0) {
                        throw new OptimisticLockConflictException(
                                orderNo, OrderState.CREATED.name(), order.getVersion());
                    }
                    skuStockMapper.releaseFrozenStock(order.getSkuId(), order.getQuantity());
                    stateLogMapper.insert(new OrderStateLogDO(
                            orderNo, sourceState.name(), OrderState.CLOSED.name(),
                            OrderEvent.TIMEOUT_CLOSE.name(), "TIMEOUT_CONSUMER", traceId, null
                    ));
                });
                redisStockGateway.compensateStock(orderNo, order.getSkuId(), order.getQuantity(), null, false);
            }
        }
    }

    private DomainEventEnvelope buildEnvelope(String eventType, String orderNo, String traceId,
                                              List<?> emittedEvents, Map<String, Object> payload) {
        String eventId = UUID.randomUUID().toString();
        return new DomainEventEnvelope(
                eventId, eventType, DomainEventEnvelope.SCHEMA_V1,
                orderNo, Instant.now(), traceId, payload
        );
    }

    private void commitMqSafely(Transaction mqTx, String txId) {
        try {
            mqTx.commit();
        } catch (Exception e) {
            log.warn("MQ commit ack failed for txId={}, awaiting broker checkback", txId, e);
        }
    }

    private void rollbackMqSafely(Transaction mqTx, String txId) {
        try {
            mqTx.rollback();
        } catch (Exception e) {
            log.warn("MQ rollback ack failed for txId={}, awaiting broker checkback", txId, e);
        }
    }

    private String generateOrderNo() {
        return "ORD" + System.currentTimeMillis() + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
    }
}