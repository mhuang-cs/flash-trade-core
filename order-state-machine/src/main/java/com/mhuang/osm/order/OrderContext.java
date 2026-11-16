package com.mhuang.osm.order;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * 请求级隔离的订单流转上下文：仅在内存方法栈内透传，不跨请求复用。
 */
public final class OrderContext {
    private final String orderId;
    private final String traceId;
    private final BigDecimal expectedAmount;
    private BigDecimal paidAmount;
    private boolean forceActionFailure;
    private final List<String> emittedDomainEvents = new ArrayList<>(4);

    public OrderContext(String orderId, String traceId, BigDecimal expectedAmount) {
        this.orderId = orderId;
        this.traceId = traceId;
        this.expectedAmount = expectedAmount;
    }

    public String getOrderId() { return orderId; }
    public String getTraceId() { return traceId; }
    public BigDecimal getExpectedAmount() { return expectedAmount; }
    public BigDecimal getPaidAmount() { return paidAmount; }
    public OrderContext withPaidAmount(BigDecimal paidAmount) { this.paidAmount = paidAmount; return this; }
    public boolean isForceActionFailure() { return forceActionFailure; }
    public OrderContext withForceActionFailure(boolean flag) { this.forceActionFailure = flag; return this; }
    public List<String> getEmittedDomainEvents() { return emittedDomainEvents; }
    public void emitDomainEvent(String eventPayload) { this.emittedDomainEvents.add(eventPayload); }
}