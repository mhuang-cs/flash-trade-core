package com.mhuang.osm.core;

/**
 * 不可变状态跃迁结果快照（Java 21 Record）。
 * 既供调用方决策 ACK/重试/补偿，也可直接映射至上游 t_order_state_log 审计日志表。
 */
public record TransitionResult<S, E>(
        TransitionStatus status,
        S fromState,
        S targetState,
        E event,
        String message
) {
    public boolean isAccepted() {
        return status == TransitionStatus.ACCEPTED;
    }

    public boolean isIdempotent() {
        return status == TransitionStatus.IDEMPOTENT_IGNORED;
    }

    public static <S, E> TransitionResult<S, E> accepted(S fromState, S targetState, E event) {
        return new TransitionResult<>(TransitionStatus.ACCEPTED, fromState, targetState, event, "OK");
    }

    public static <S, E> TransitionResult<S, E> idempotent(S currentState, E event) {
        return new TransitionResult<>(
                TransitionStatus.IDEMPOTENT_IGNORED, currentState, currentState, event,
                "Idempotent event ignored for state=" + currentState + ", event=" + event
        );
    }

    public static <S, E> TransitionResult<S, E> notFound(S fromState, E event) {
        return new TransitionResult<>(
                TransitionStatus.TRANSITION_NOT_FOUND, fromState, fromState, event,
                "No transition defined for state=" + fromState + ", event=" + event
        );
    }

    public static <S, E> TransitionResult<S, E> guardRejected(S fromState, E event, String reason) {
        return new TransitionResult<>(
                TransitionStatus.GUARD_REJECTED, fromState, fromState, event,
                reason != null ? reason : "Guard rejected for state=" + fromState + ", event=" + event
        );
    }
}