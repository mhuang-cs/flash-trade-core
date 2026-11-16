package com.mhuang.osm.core;

@FunctionalInterface
public interface Action<S, E, C> {
    /**
     * 轻量内存动作：仅建议用于组装领域事件或审计载荷，严禁在 Action 内直接发起同步 RPC/普通 MQ 投递。
     * 若抛出 RuntimeException，引擎不吞异常且不污染自身状态，交由上游事务边界统一回滚。
     */
    void execute(S from, S to, E event, C context);
}