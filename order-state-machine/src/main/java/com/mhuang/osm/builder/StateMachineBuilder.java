package com.mhuang.osm.builder;

import com.mhuang.osm.core.*;

import java.util.*;

/**
 * 流式 DSL 编排器：
 * 支持单源外部流转、多源外部流转、内部流转、幂等边声明，并在 build 阶段执行 Fail-Fast 拓扑静态校验。
 */
public final class StateMachineBuilder<S, E, C> {

    private final Map<S, Map<E, List<Transition<S, E, C>>>> mutableMatrix = new LinkedHashMap<>();

    public static <S, E, C> StateMachineBuilder<S, E, C> create() {
        return new StateMachineBuilder<>();
    }

    public ExternalTransitionBuilder externalTransition() {
        return new ExternalTransitionBuilder();
    }

    public ExternalTransitionsBuilder externalTransitions() {
        return new ExternalTransitionsBuilder();
    }

    public InternalTransitionBuilder internalTransition() {
        return new InternalTransitionBuilder();
    }

    public IdempotentTransitionBuilder idempotentTransition() {
        return new IdempotentTransitionBuilder();
    }

    public StateMachine<S, E, C> build(String machineId) {
        if (mutableMatrix.isEmpty()) {
            throw new IllegalStateException("Cannot build an empty StateMachine: " + machineId);
        }
        Map<S, Map<E, List<Transition<S, E, C>>>> frozenOuter = new HashMap<>(mutableMatrix.size());
        for (var entry : mutableMatrix.entrySet()) {
            S source = entry.getKey();
            Map<E, List<Transition<S, E, C>>> frozenInner = new HashMap<>(entry.getValue().size());
            for (var innerEntry : entry.getValue().entrySet()) {
                E event = innerEntry.getKey();
                List<Transition<S, E, C>> candidates = innerEntry.getValue();
                validateCandidates(source, event, candidates);
                frozenInner.put(event, List.copyOf(candidates));
            }
            frozenOuter.put(source, Map.copyOf(frozenInner));
        }
        StateMachine<S, E, C> machine = new DefaultStateMachine<>(machineId, Map.copyOf(frozenOuter));
        StateMachineFactory.register(machine);
        return machine;
    }

    /**
     * 启动期 Fail-Fast 校验：
     * 1. 同一 (source, event) 下不允许存在多条无 Guard 的默认转移边（歧义路由）；
     * 2. 无 Guard 的默认兜底边必须位于候选列表末尾，禁止其遮蔽后续带 Guard 的条件边（死代码拦截）。
     */
    private void validateCandidates(S source, E event, List<Transition<S, E, C>> candidates) {
        int unguardedIndex = -1;
        for (int i = 0; i < candidates.size(); i++) {
            if (candidates.get(i).guard() == null) {
                if (unguardedIndex != -1) {
                    throw new IllegalStateException(
                            "Ambiguous unguarded transitions detected for source=" + source + ", event=" + event
                    );
                }
                unguardedIndex = i;
            }
        }
        if (unguardedIndex != -1 && unguardedIndex < candidates.size() - 1) {
            throw new IllegalStateException(
                    "Unguarded fallback transition shadows subsequent guarded transitions for source="
                            + source + ", event=" + event
            );
        }
    }

    private void addTransition(Transition<S, E, C> transition) {
        mutableMatrix
                .computeIfAbsent(transition.source(), k -> new LinkedHashMap<>())
                .computeIfAbsent(transition.event(), k -> new ArrayList<>(2))
                .add(transition);
    }

    public final class ExternalTransitionBuilder {
        private S source;
        private S target;
        private E event;
        private Guard<C> guard;

        public ExternalTransitionBuilder from(S source) { this.source = source; return this; }
        public ExternalTransitionBuilder to(S target) { this.target = target; return this; }
        public ExternalTransitionBuilder on(E event) { this.event = event; return this; }
        public ExternalTransitionBuilder when(Guard<C> guard) { this.guard = guard; return this; }

        public StateMachineBuilder<S, E, C> perform(Action<S, E, C> action) {
            addTransition(new Transition<>(
                    Objects.requireNonNull(source), Objects.requireNonNull(target),
                    Objects.requireNonNull(event), TransitionType.EXTERNAL, guard, action
            ));
            return StateMachineBuilder.this;
        }
    }

    public final class ExternalTransitionsBuilder {
        private List<S> sources;
        private S target;
        private E event;
        private Guard<C> guard;

        @SafeVarargs
        public final ExternalTransitionsBuilder fromAmong(S... sources) {
            this.sources = Arrays.asList(sources);
            return this;
        }

        public ExternalTransitionsBuilder to(S target) { this.target = target; return this; }
        public ExternalTransitionsBuilder on(E event) { this.event = event; return this; }
        public ExternalTransitionsBuilder when(Guard<C> guard) { this.guard = guard; return this; }

        public StateMachineBuilder<S, E, C> perform(Action<S, E, C> action) {
            Objects.requireNonNull(sources, "sources must not be null");
            for (S src : sources) {
                addTransition(new Transition<>(
                        Objects.requireNonNull(src), Objects.requireNonNull(target),
                        Objects.requireNonNull(event), TransitionType.EXTERNAL, guard, action
                ));
            }
            return StateMachineBuilder.this;
        }
    }

    public final class InternalTransitionBuilder {
        private S state;
        private E event;
        private Guard<C> guard;

        public InternalTransitionBuilder within(S state) { this.state = state; return this; }
        public InternalTransitionBuilder on(E event) { this.event = event; return this; }
        public InternalTransitionBuilder when(Guard<C> guard) { this.guard = guard; return this; }

        public StateMachineBuilder<S, E, C> perform(Action<S, E, C> action) {
            Objects.requireNonNull(state);
            addTransition(new Transition<>(
                    state, state, Objects.requireNonNull(event),
                    TransitionType.INTERNAL, guard, action
            ));
            return StateMachineBuilder.this;
        }
    }

    public final class IdempotentTransitionBuilder {
        private S state;
        private E event;

        public IdempotentTransitionBuilder within(S state) { this.state = state; return this; }

        public StateMachineBuilder<S, E, C> on(E event) {
            Objects.requireNonNull(state);
            addTransition(new Transition<>(
                    state, state, Objects.requireNonNull(event),
                    TransitionType.IDEMPOTENT, null, null
            ));
            return StateMachineBuilder.this;
        }
    }
}