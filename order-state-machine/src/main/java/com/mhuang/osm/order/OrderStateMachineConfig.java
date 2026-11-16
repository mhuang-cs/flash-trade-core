package com.mhuang.osm.order;

import com.mhuang.osm.builder.StateMachineBuilder;
import com.mhuang.osm.core.Guard;
import com.mhuang.osm.core.StateMachine;
import com.mhuang.osm.core.StateMachineFactory;

/**
 * 电商订单生命周期标准状态机装配入口，供上游 high-concurrency-trade 按 machineId 获取单例。
 */
public final class OrderStateMachineConfig {

    public static final String ORDER_MACHINE_ID = "flash-trade-order-sm";

    private OrderStateMachineConfig() {}

    public static StateMachine<OrderState, OrderEvent, OrderContext> getOrBuild() {
        if (StateMachineFactory.contains(ORDER_MACHINE_ID)) {
            return StateMachineFactory.get(ORDER_MACHINE_ID);
        }
        synchronized (OrderStateMachineConfig.class) {
            if (StateMachineFactory.contains(ORDER_MACHINE_ID)) {
                return StateMachineFactory.get(ORDER_MACHINE_ID);
            }
            Guard<OrderContext> paymentAmountGuard = new Guard<>() {
                @Override
                public boolean test(OrderContext ctx) {
                    return ctx != null
                            && ctx.getPaidAmount() != null
                            && ctx.getExpectedAmount() != null
                            && ctx.getPaidAmount().compareTo(ctx.getExpectedAmount()) == 0;
                }

                @Override
                public String rejectReason(OrderContext ctx) {
                    return "Payment amount mismatch: expected="
                            + (ctx == null ? "null" : ctx.getExpectedAmount())
                            + ", paid=" + (ctx == null ? "null" : ctx.getPaidAmount());
                }
            };

            return StateMachineBuilder.<OrderState, OrderEvent, OrderContext>create()
                    // 1. 正常支付流转：CREATED -> PAID
                    .externalTransition()
                    .from(OrderState.CREATED).to(OrderState.PAID).on(OrderEvent.PAY_SUCCESS)
                    .when(paymentAmountGuard)
                    .perform((from, to, event, ctx) -> {
                        if (ctx.isForceActionFailure()) {
                            throw new IllegalStateException("Simulated downstream preparation failure");
                        }
                        ctx.emitDomainEvent("ORDER_PAID:" + ctx.getOrderId() + ":" + ctx.getTraceId());
                    })
                    // 2. 超时未支付关单：CREATED -> CLOSED
                    .externalTransition()
                    .from(OrderState.CREATED).to(OrderState.CLOSED).on(OrderEvent.TIMEOUT_CLOSE)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_CLOSED_TIMEOUT:" + ctx.getOrderId()))
                    // 3. 重复回调幂等边：已支付再收支付成功 / 已关闭再收超时关单 -> IDEMPOTENT_IGNORED
                    .idempotentTransition().within(OrderState.PAID).on(OrderEvent.PAY_SUCCESS)
                    .idempotentTransition().within(OrderState.CLOSED).on(OrderEvent.TIMEOUT_CLOSE)
                    // 4. 异常补偿边：关单后延迟收到扣款成功回调 -> 自动转入 REFUNDING 触发原路退款
                    .externalTransition()
                    .from(OrderState.CLOSED).to(OrderState.REFUNDING).on(OrderEvent.PAY_SUCCESS)
                    .when(paymentAmountGuard)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_LATE_PAY_AUTO_REFUND:" + ctx.getOrderId() + ":" + ctx.getTraceId()))
                    // 5. 异步清结算流转：PAID -> SETTLING -> COMPLETED
                    .externalTransition()
                    .from(OrderState.PAID).to(OrderState.SETTLING).on(OrderEvent.START_SETTLE)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_SETTLE_STARTED:" + ctx.getOrderId()))
                    .externalTransition()
                    .from(OrderState.SETTLING).to(OrderState.COMPLETED).on(OrderEvent.SETTLE_SUCCESS)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_COMPLETED:" + ctx.getOrderId()))
                    // 6. 多源逆向退款流转：PAID / SETTLING / COMPLETED -> REFUNDING -> REFUNDED
                    .externalTransitions()
                    .fromAmong(OrderState.PAID, OrderState.SETTLING, OrderState.COMPLETED)
                    .to(OrderState.REFUNDING).on(OrderEvent.APPLY_REFUND)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_REFUND_APPLIED:" + ctx.getOrderId() + ":from=" + from))
                    .externalTransition()
                    .from(OrderState.REFUNDING).to(OrderState.REFUNDED).on(OrderEvent.REFUND_SUCCESS)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_REFUNDED:" + ctx.getOrderId()))
                    // 7. 内部流转：CREATED 状态下追加风控审计标记，主状态不变
                    .internalTransition()
                    .within(OrderState.CREATED).on(OrderEvent.AUDIT_MARK)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_AUDIT_MARKED:" + ctx.getOrderId()))
                    .build(ORDER_MACHINE_ID);
        }
    }
}