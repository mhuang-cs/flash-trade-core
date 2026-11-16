package com.mhuang.osm;

import com.mhuang.osm.benchmark.LegacyPooledOrderMachine;
import com.mhuang.osm.builder.StateMachineBuilder;
import com.mhuang.osm.core.StateMachine;
import com.mhuang.osm.core.TransitionResult;
import com.mhuang.osm.core.TransitionStatus;
import com.mhuang.osm.order.*;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

class OrderStateMachineTest {

    private static StateMachine<OrderState, OrderEvent, OrderContext> machine;

    @BeforeAll
    static void init() {
        machine = OrderStateMachineConfig.getOrBuild();
    }

    @Test
    void shouldCompleteFullForwardAndReverseLifecycle() {
        OrderContext ctx = new OrderContext("ORD-1001", "tr-001", new BigDecimal("199.00"))
                .withPaidAmount(new BigDecimal("199.00"));

        var auditRes = machine.fireEvent(OrderState.CREATED, OrderEvent.AUDIT_MARK, ctx);
        assertTrue(auditRes.isAccepted());
        assertEquals(OrderState.CREATED, auditRes.targetState());

        var payRes = machine.fireEvent(OrderState.CREATED, OrderEvent.PAY_SUCCESS, ctx);
        assertEquals(OrderState.PAID, payRes.targetState());

        var settleStart = machine.fireEvent(payRes.targetState(), OrderEvent.START_SETTLE, ctx);
        assertEquals(OrderState.SETTLING, settleStart.targetState());

        var completeRes = machine.fireEvent(settleStart.targetState(), OrderEvent.SETTLE_SUCCESS, ctx);
        assertEquals(OrderState.COMPLETED, completeRes.targetState());

        var refundApply = machine.fireEvent(completeRes.targetState(), OrderEvent.APPLY_REFUND, ctx);
        assertEquals(OrderState.REFUNDING, refundApply.targetState());

        var refundDone = machine.fireEvent(refundApply.targetState(), OrderEvent.REFUND_SUCCESS, ctx);
        assertEquals(OrderState.REFUNDED, refundDone.targetState());
        assertEquals(6, ctx.getEmittedDomainEvents().size());
    }

    @Test
    void shouldHandleIdempotencyLatePayCompensationAndRejection() {
        OrderContext ctx = new OrderContext("ORD-1002", "tr-002", new BigDecimal("99.00"))
                .withPaidAmount(new BigDecimal("99.00"));

        // 1. 渠道重复支付回调 -> 幂等忽略（非错误）
        TransitionResult<OrderState, OrderEvent> dupPay =
                machine.fireEvent(OrderState.PAID, OrderEvent.PAY_SUCCESS, ctx);
        assertTrue(dupPay.isIdempotent());
        assertEquals(TransitionStatus.IDEMPOTENT_IGNORED, dupPay.status());

        // 2. 关单后收到延迟扣款成功回调 -> 自动转入 REFUNDING 触发原路退款补偿
        TransitionResult<OrderState, OrderEvent> latePay =
                machine.fireEvent(OrderState.CLOSED, OrderEvent.PAY_SUCCESS, ctx);
        assertTrue(latePay.isAccepted());
        assertEquals(OrderState.REFUNDING, latePay.targetState());
        assertTrue(ctx.getEmittedDomainEvents().getFirst().startsWith("ORDER_LATE_PAY_AUTO_REFUND:"));

        // 3. 已支付订单收到延迟关单 -> 非法流转（TRANSITION_NOT_FOUND）
        TransitionResult<OrderState, OrderEvent> closeAfterPay =
                machine.fireEvent(OrderState.PAID, OrderEvent.TIMEOUT_CLOSE, ctx);
        assertEquals(TransitionStatus.TRANSITION_NOT_FOUND, closeAfterPay.status());

        // 4. 实付金额不符 -> 守卫拒绝（GUARD_REJECTED）
        OrderContext badAmountCtx = new OrderContext("ORD-1003", "tr-003", new BigDecimal("99.00"))
                .withPaidAmount(new BigDecimal("1.00"));
        TransitionResult<OrderState, OrderEvent> guardFail =
                machine.fireEvent(OrderState.CREATED, OrderEvent.PAY_SUCCESS, badAmountCtx);
        assertEquals(TransitionStatus.GUARD_REJECTED, guardFail.status());
        assertTrue(guardFail.message().contains("Payment amount mismatch"));
    }

    @Test
    void shouldFailFastOnAmbiguousOrShadowedTopologyAndExportDeterministicMermaid() {
        // 1. 多条无 Guard 边 -> 启动期抛异常
        var ambiguousBuilder = StateMachineBuilder.<OrderState, OrderEvent, OrderContext>create()
                .externalTransition().from(OrderState.CREATED).to(OrderState.PAID).on(OrderEvent.PAY_SUCCESS).perform(null)
                .externalTransition().from(OrderState.CREATED).to(OrderState.CLOSED).on(OrderEvent.PAY_SUCCESS).perform(null);
        assertThrows(IllegalStateException.class, () -> ambiguousBuilder.build("ambiguous-sm"));

        // 2. 无 Guard 边排在带 Guard 边之前（遮蔽死代码） -> 启动期抛异常
        var shadowedBuilder = StateMachineBuilder.<OrderState, OrderEvent, OrderContext>create()
                .externalTransition().from(OrderState.CREATED).to(OrderState.CLOSED).on(OrderEvent.PAY_SUCCESS).perform(null)
                .externalTransition().from(OrderState.CREATED).to(OrderState.PAID).on(OrderEvent.PAY_SUCCESS)
                .when(ctx -> true).perform(null);
        assertThrows(IllegalStateException.class, () -> shadowedBuilder.build("shadowed-sm"));

        // 3. 确定性 Mermaid 输出校验
        String mermaid1 = machine.toMermaid();
        String mermaid2 = machine.toMermaid();
        assertEquals(mermaid1, mermaid2);
        assertTrue(mermaid1.startsWith("stateDiagram-v2"));
        assertTrue(mermaid1.contains("CLOSED --> REFUNDING : PAY_SUCCESS [Guard]"));
    }

    @Test
    void shouldReproduceDirtyStateLeakInLegacyBaselineAndProveOsmIsolation() {
        // 对照组：旧池化状态机在订单 A 抛出 Action 异常后，脏状态 PAID 泄漏给紧随其后的订单 B
        LegacyPooledOrderMachine legacy = new LegacyPooledOrderMachine();
        OrderContext legacyOrderA = new OrderContext("ORD-LEGACY-A", "tr-a", new BigDecimal("50.00"))
                .withPaidAmount(new BigDecimal("50.00"))
                .withForceActionFailure(true);
        assertThrows(IllegalStateException.class,
                () -> legacy.fireEvent(OrderState.CREATED, OrderEvent.PAY_SUCCESS, legacyOrderA));

        OrderContext legacyOrderB = new OrderContext("ORD-LEGACY-B", "tr-b", new BigDecimal("50.00"));
        var pollutedRes = legacy.fireEvent(OrderState.CREATED, OrderEvent.TIMEOUT_CLOSE, legacyOrderB);
        assertEquals(TransitionStatus.TRANSITION_NOT_FOUND, pollutedRes.status());
        assertEquals(OrderState.PAID, pollutedRes.fromState(), "Legacy pool leaked Order A's PAID state into Order B");

        // 实验组：order-state-machine 无状态单例在相同异常后对后续订单零污染
        OrderContext osmOrderA = new OrderContext("ORD-OSM-A", "tr-a", new BigDecimal("50.00"))
                .withPaidAmount(new BigDecimal("50.00"))
                .withForceActionFailure(true);
        assertThrows(IllegalStateException.class,
                () -> machine.fireEvent(OrderState.CREATED, OrderEvent.PAY_SUCCESS, osmOrderA));
        assertTrue(osmOrderA.getEmittedDomainEvents().isEmpty());

        OrderContext osmOrderB = new OrderContext("ORD-OSM-B", "tr-b", new BigDecimal("50.00"));
        var cleanRes = machine.fireEvent(OrderState.CREATED, OrderEvent.TIMEOUT_CLOSE, osmOrderB);
        assertTrue(cleanRes.isAccepted());
        assertEquals(OrderState.CLOSED, cleanRes.targetState());
        assertEquals(List.of("ORDER_CLOSED_TIMEOUT:ORD-OSM-B"), osmOrderB.getEmittedDomainEvents());
    }

    @Test
    void shouldGuaranteeZeroCrossOrderCrosstalkUnder64ConcurrentThreads() throws Exception {
        int threads = 64;
        int iterationsPerThread = 20_000;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>(threads);

        try {
            for (int t = 0; t < threads; t++) {
                final int workerId = t;
                futures.add(pool.submit(() -> {
                    startGate.await();
                    for (int i = 0; i < iterationsPerThread; i++) {
                        String orderId = "ORD-W" + workerId + "-" + i;
                        String traceId = "TR-" + workerId + "-" + i;
                        OrderContext ctx = new OrderContext(orderId, traceId, BigDecimal.TEN)
                                .withPaidAmount(BigDecimal.TEN);
                        boolean isPay = (i & 1) == 0;
                        OrderEvent event = isPay ? OrderEvent.PAY_SUCCESS : OrderEvent.TIMEOUT_CLOSE;

                        var res = machine.fireEvent(OrderState.CREATED, event, ctx);
                        assertTrue(res.isAccepted());
                        assertEquals(isPay ? OrderState.PAID : OrderState.CLOSED, res.targetState());
                        assertEquals(1, ctx.getEmittedDomainEvents().size());
                        assertTrue(ctx.getEmittedDomainEvents().getFirst().contains(orderId),
                                "Cross-order context crosstalk detected for " + orderId);
                    }
                    return null;
                }));
            }

            startGate.countDown();
            for (Future<?> f : futures) {
                f.get(30, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
    }
}