package com.mhuang.osm.core;

import java.util.concurrent.ConcurrentHashMap;

/**
 * 无状态状态机注册工厂：按唯一 machineId 维护全局单例。
 */
public final class StateMachineFactory {

    private static final ConcurrentHashMap<String, StateMachine<?, ?, ?>> REGISTRY = new ConcurrentHashMap<>();

    private StateMachineFactory() {}

    public static <S, E, C> void register(StateMachine<S, E, C> machine) {
        StateMachine<?, ?, ?> existing = REGISTRY.putIfAbsent(machine.getMachineId(), machine);
        if (existing != null) {
            throw new IllegalStateException("Duplicate StateMachine registration for id=" + machine.getMachineId());
        }
    }

    @SuppressWarnings("unchecked")
    public static <S, E, C> StateMachine<S, E, C> get(String machineId) {
        StateMachine<?, ?, ?> machine = REGISTRY.get(machineId);
        if (machine == null) {
            throw new IllegalArgumentException("StateMachine not found for id=" + machineId);
        }
        return (StateMachine<S, E, C>) machine;
    }

    public static boolean contains(String machineId) {
        return REGISTRY.containsKey(machineId);
    }

    public static void unregister(String machineId) {
        REGISTRY.remove(machineId);
    }
}