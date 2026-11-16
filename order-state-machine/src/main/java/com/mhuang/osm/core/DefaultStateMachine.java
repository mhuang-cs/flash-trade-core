package com.mhuang.osm.core;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 基于不可变双层 Map 的无状态状态机内核：
 * 构建期完成拓扑冻结与冲突校验，运行期零锁、纯只读 O(1) 路由。
 */
public final class DefaultStateMachine<S, E, C> implements StateMachine<S, E, C> {

    private final String machineId;
    private final Map<S, Map<E, List<Transition<S, E, C>>>> transitionMatrix;

    public DefaultStateMachine(String machineId, Map<S, Map<E, List<Transition<S, E, C>>>> transitionMatrix) {
        this.machineId = Objects.requireNonNull(machineId, "machineId must not be null");
        this.transitionMatrix = Objects.requireNonNull(transitionMatrix, "transitionMatrix must not be null");
    }

    @Override
    public String getMachineId() {
        return machineId;
    }

    @Override
    public TransitionResult<S, E> fireEvent(S sourceState, E event, C context) {
        Objects.requireNonNull(sourceState, "sourceState must not be null");
        Objects.requireNonNull(event, "event must not be null");

        Map<E, List<Transition<S, E, C>>> eventMap = transitionMatrix.get(sourceState);
        if (eventMap == null) {
            return TransitionResult.notFound(sourceState, event);
        }
        List<Transition<S, E, C>> candidates = eventMap.get(event);
        if (candidates == null || candidates.isEmpty()) {
            return TransitionResult.notFound(sourceState, event);
        }

        TransitionResult<S, E> lastRejection = null;
        for (int i = 0, size = candidates.size(); i < size; i++) {
            Transition<S, E, C> transition = candidates.get(i);
            if (transition.guard() == null || transition.guard().test(context)) {
                if (transition.action() != null) {
                    transition.action().execute(transition.source(), transition.target(), event, context);
                }
                if (transition.type() == TransitionType.IDEMPOTENT) {
                    return TransitionResult.idempotent(sourceState, event);
                }
                return TransitionResult.accepted(sourceState, transition.target(), event);
            }
            lastRejection = TransitionResult.guardRejected(
                    sourceState, event, transition.guard().rejectReason(context)
            );
        }
        return lastRejection != null ? lastRejection : TransitionResult.notFound(sourceState, event);
    }

    @Override
    public String toMermaid() {
        StringBuilder sb = new StringBuilder("stateDiagram-v2\n");
        // Map.copyOf() 迭代顺序在每次 JVM 启动时会随机化，此处按名称显式排序以保证确定性输出
        transitionMatrix.entrySet().stream()
                .sorted(Comparator.comparing(e -> String.valueOf(e.getKey())))
                .forEach(sourceEntry -> sourceEntry.getValue().entrySet().stream()
                        .sorted(Comparator.comparing(e -> String.valueOf(e.getKey())))
                        .forEach(eventEntry -> {
                            for (Transition<S, E, C> t : eventEntry.getValue()) {
                                sb.append("    ")
                                        .append(t.source())
                                        .append(" --> ")
                                        .append(t.target())
                                        .append(" : ")
                                        .append(t.event());
                                if (t.type() == TransitionType.IDEMPOTENT) {
                                    sb.append(" (IDEMPOTENT)");
                                } else if (t.type() == TransitionType.INTERNAL) {
                                    sb.append(" (INTERNAL)");
                                }
                                if (t.guard() != null) {
                                    sb.append(" [Guard]");
                                }
                                sb.append('\n');
                            }
                        })
                );
        return sb.toString();
    }
}