package com.mhuang.osm.core;

/**
 * 状态跃迁执行结果状态枚举：
 * 显式区分正常流转、重复回调幂等跳过、路径不存在与前置守卫拦截。
 */
public enum TransitionStatus {
    ACCEPTED,
    IDEMPOTENT_IGNORED,
    TRANSITION_NOT_FOUND,
    GUARD_REJECTED
}