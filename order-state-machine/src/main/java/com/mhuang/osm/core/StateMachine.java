package com.mhuang.osm.core;

public interface StateMachine<S, E, C> {
    String getMachineId();

    /**
     * 无状态事件触发：不持有任何订单实例状态，所有业务状态经由方法栈与 Context 隔离透传。
     */
    TransitionResult<S, E> fireEvent(S sourceState, E event, C context);

    /**
     * 将已冻结的状态转移拓扑确定性导出为 Mermaid stateDiagram-v2 文本，保证架构文档与代码零漂移。
     */
    String toMermaid();
}