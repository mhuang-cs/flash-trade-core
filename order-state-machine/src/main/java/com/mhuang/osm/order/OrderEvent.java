package com.mhuang.osm.order;

public enum OrderEvent {
    PAY_SUCCESS,
    TIMEOUT_CLOSE,
    START_SETTLE,
    SETTLE_SUCCESS,
    APPLY_REFUND,
    REFUND_SUCCESS,
    AUDIT_MARK
}