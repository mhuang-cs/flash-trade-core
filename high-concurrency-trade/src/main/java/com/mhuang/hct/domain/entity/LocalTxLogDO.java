package com.mhuang.hct.domain.entity;

import java.time.LocalDateTime;

public class LocalTxLogDO {
    public static final int STATUS_COMMITTED = 1;
    public static final int STATUS_ROLLBACK = 2;

    private String txId;
    private String orderNo;
    private String bizType;
    private Integer txStatus;
    private String payloadJson;
    private LocalDateTime createdAt;

    public LocalTxLogDO() {}

    public LocalTxLogDO(String txId, String orderNo, String bizType, Integer txStatus, String payloadJson) {
        this.txId = txId;
        this.orderNo = orderNo;
        this.bizType = bizType;
        this.txStatus = txStatus;
        this.payloadJson = payloadJson;
    }

    public String getTxId() { return txId; }
    public void setTxId(String txId) { this.txId = txId; }
    public String getOrderNo() { return orderNo; }
    public void setOrderNo(String orderNo) { this.orderNo = orderNo; }
    public String getBizType() { return bizType; }
    public void setBizType(String bizType) { this.bizType = bizType; }
    public Integer getTxStatus() { return txStatus; }
    public void setTxStatus(Integer txStatus) { this.txStatus = txStatus; }
    public String getPayloadJson() { return payloadJson; }
    public void setPayloadJson(String payloadJson) { this.payloadJson = payloadJson; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}