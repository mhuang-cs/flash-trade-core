package com.mhuang.osm.benchmark;

import com.mhuang.osm.core.TransitionResult;
import com.mhuang.osm.order.OrderContext;
import com.mhuang.osm.order.OrderEvent;
import com.mhuang.osm.order.OrderState;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 缺陷对照基线：模拟池化/复用型有状态状态机。
 * 1. 通过 ReentrantLock 串行借还；
 * 2. 正常路径结束时重置扩展状态，但若 Action 中途抛异常退出，未清理的 currentState / extendedState 会污染下一笔订单。
 */
public final class LegacyPooledOrderMachine {

    private final ReentrantLock lock = new ReentrantLock();
    private OrderState currentState = OrderState.CREATED;
    private final Map<String, Object> extendedState = new HashMap<>(16);

    public TransitionResult<OrderState, OrderEvent> fireEvent(
            OrderState dbState, OrderEvent event, OrderContext ctx) {
        lock.lock();
        try {
            // 仅在上一笔正常清理完时重置状态；若上次异常残留脏标记，则直接暴露跨订单脏状态泄漏
            if (!extendedState.containsKey("activeOrderId")) {
                this.currentState = dbState;
            }
            this.extendedState.put("activeOrderId", ctx.getOrderId());
            this.extendedState.put("traceId", ctx.getTraceId());

            if (this.currentState == OrderState.CREATED && event == OrderEvent.PAY_SUCCESS) {
                if (ctx.getPaidAmount() == null || ctx.getPaidAmount().compareTo(ctx.getExpectedAmount()) != 0) {
                    resetState();
                    return TransitionResult.guardRejected(this.currentState, event, "Payment amount mismatch");
                }
                // 先变更内存有状态字段再执行 Action，模拟有状态框架在 Action 异常后的脏状态残留
                this.currentState = OrderState.PAID;
                if (ctx.isForceActionFailure()) {
                    throw new IllegalStateException("Simulated downstream preparation failure");
                }
                ctx.emitDomainEvent("ORDER_PAID:" + ctx.getOrderId() + ":" + ctx.getTraceId());
                resetState();
                return TransitionResult.accepted(dbState, OrderState.PAID, event);
            }

            if (this.currentState == OrderState.CREATED && event == OrderEvent.TIMEOUT_CLOSE) {
                this.currentState = OrderState.CLOSED;
                ctx.emitDomainEvent("ORDER_CLOSED_TIMEOUT:" + ctx.getOrderId());
                resetState();
                return TransitionResult.accepted(dbState, OrderState.CLOSED, event);
            }

            OrderState observed = this.currentState;
            resetState();
            return TransitionResult.notFound(observed, event);
        } finally {
            lock.unlock();
        }
    }

    private void resetState() {
        this.extendedState.clear();
        this.currentState = OrderState.CREATED;
    }
}