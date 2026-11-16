package com.mhuang.osm.order;

public enum OrderState {
    CREATED,    // 待支付
    PAID,       // 已支付
    SETTLING,   // 清算中
    COMPLETED,  // 已完成
    CLOSED,     // 超时关闭
    REFUNDING,  // 退款中（含关单后延迟到账自动退款补偿）
    REFUNDED    // 已退款
}