package com.mhuang.hct.acl.event;

import java.time.Instant;
import java.util.Map;

/**
 * 跨限界上下文标准化领域事件信封（ACL 契约）。
 * 严禁与下游 clearing-reconciliation 共享业务实体 JAR，统一通过 schemaVersion 控制演进兼容。
 */
public record DomainEventEnvelope(
        String eventId,
        String eventType,
        String schemaVersion,
        String aggregateId,
        Instant occurredAt,
        String traceId,
        Map<String, Object> payload
) {
    public static final String SCHEMA_V1 = "1.0";
}