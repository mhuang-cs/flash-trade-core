package com.mhuang.hct.domain.exception;

public final class TradeExceptions {
    private TradeExceptions() {}

    public static class TradeBizException extends RuntimeException {
        private final String code;
        public TradeBizException(String code, String message) {
            super(message);
            this.code = code;
        }
        public String getCode() { return code; }
    }

    public static class InsufficientStockException extends TradeBizException {
        public InsufficientStockException(Long skuId) {
            super("INSUFFICIENT_STOCK", "SKU stock insufficient: " + skuId);
        }
    }

    public static class OptimisticLockConflictException extends TradeBizException {
        public OptimisticLockConflictException(String orderNo, String expectedState, int expectedVersion) {
            super("OPTIMISTIC_LOCK_CONFLICT",
                    "Concurrent state conflict on orderNo=" + orderNo +
                            ", expectedState=" + expectedState + ", expectedVersion=" + expectedVersion);
        }
    }

    public static class StateTransitionRejectedException extends TradeBizException {
        public StateTransitionRejectedException(String code, String message) {
            super(code, message);
        }
    }
}