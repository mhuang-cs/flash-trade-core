package com.mhuang.osm.core;

public record Transition<S, E, C>(
        S source,
        S target,
        E event,
        TransitionType type,
        Guard<C> guard,
        Action<S, E, C> action
) {
}