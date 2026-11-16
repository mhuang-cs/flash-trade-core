package com.mhuang.osm.core;

@FunctionalInterface
public interface Guard<C> {
    boolean test(C context);

    default String rejectReason(C context) {
        return "Guard predicate evaluated to false";
    }
}