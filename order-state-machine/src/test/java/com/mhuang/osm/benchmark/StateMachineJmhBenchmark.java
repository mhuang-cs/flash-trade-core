package com.mhuang.osm.benchmark;

import com.mhuang.osm.core.StateMachine;
import com.mhuang.osm.core.TransitionResult;
import com.mhuang.osm.order.*;
import org.openjdk.jmh.annotations.*;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@BenchmarkMode({Mode.AverageTime, Mode.SampleTime})
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 3)
@Fork(1) // 本地快速验证采用 1 次 Fork；如需更高统计置信度可调整为 @Fork(2) 或 @Fork(3)
@State(Scope.Benchmark)
public class StateMachineJmhBenchmark {

    private StateMachine<OrderState, OrderEvent, OrderContext> statelessMachine;
    private LegacyPooledOrderMachine pooledMachine;

    @Setup(Level.Trial)
    public void setup() {
        statelessMachine = OrderStateMachineConfig.getOrBuild();
        pooledMachine = new LegacyPooledOrderMachine();
    }

    /**
     * 对照组 1：每请求动态构建订单状态转移图与扩展状态容器 + 等价金额校验与事件组装
     */
    @Benchmark
    @Threads(16)
    public TransitionResult<OrderState, OrderEvent> baselineRebuildPerRequest() {
        OrderContext ctx = new OrderContext("ORD-BENCH", "TR-BENCH", BigDecimal.TEN)
                .withPaidAmount(BigDecimal.TEN);

        Map<OrderState, Map<OrderEvent, OrderState>> localGraph = new HashMap<>(8);
        localGraph.put(OrderState.CREATED, Map.of(
                OrderEvent.PAY_SUCCESS, OrderState.PAID,
                OrderEvent.TIMEOUT_CLOSE, OrderState.CLOSED,
                OrderEvent.AUDIT_MARK, OrderState.CREATED
        ));
        localGraph.put(OrderState.PAID, Map.of(
                OrderEvent.START_SETTLE, OrderState.SETTLING,
                OrderEvent.APPLY_REFUND, OrderState.REFUNDING
        ));
        localGraph.put(OrderState.SETTLING, Map.of(
                OrderEvent.SETTLE_SUCCESS, OrderState.COMPLETED,
                OrderEvent.APPLY_REFUND, OrderState.REFUNDING
        ));
        localGraph.put(OrderState.CLOSED, Map.of(
                OrderEvent.PAY_SUCCESS, OrderState.REFUNDING
        ));
        localGraph.put(OrderState.REFUNDING, Map.of(
                OrderEvent.REFUND_SUCCESS, OrderState.REFUNDED
        ));

        Map<String, Object> extendedState = new HashMap<>(16);
        extendedState.put("activeOrderId", ctx.getOrderId());
        extendedState.put("traceId", ctx.getTraceId());

        if (ctx.getPaidAmount().compareTo(ctx.getExpectedAmount()) != 0) {
            return TransitionResult.guardRejected(OrderState.CREATED, OrderEvent.PAY_SUCCESS, "Payment amount mismatch");
        }
        OrderState target = localGraph.get(OrderState.CREATED).get(OrderEvent.PAY_SUCCESS);
        ctx.emitDomainEvent("ORDER_PAID:" + ctx.getOrderId() + ":" + ctx.getTraceId());
        return TransitionResult.accepted(OrderState.CREATED, target, OrderEvent.PAY_SUCCESS);
    }

    /**
     * 对照组 2：有状态实例加锁复用（LegacyPooledOrderMachine）+ 等价金额校验与事件组装
     */
    @Benchmark
    @Threads(16)
    public TransitionResult<OrderState, OrderEvent> baselinePooledWithLock() {
        OrderContext ctx = new OrderContext("ORD-BENCH", "TR-BENCH", BigDecimal.TEN)
                .withPaidAmount(BigDecimal.TEN);
        return pooledMachine.fireEvent(OrderState.CREATED, OrderEvent.PAY_SUCCESS, ctx);
    }

    /**
     * 实验组：order-state-machine 无状态单例内核（零锁只读不可变矩阵）+ 等价金额校验与事件组装
     */
    @Benchmark
    @Threads(16)
    public TransitionResult<OrderState, OrderEvent> osmStatelessSingleton() {
        OrderContext ctx = new OrderContext("ORD-BENCH", "TR-BENCH", BigDecimal.TEN)
                .withPaidAmount(BigDecimal.TEN);
        return statelessMachine.fireEvent(OrderState.CREATED, OrderEvent.PAY_SUCCESS, ctx);
    }
}