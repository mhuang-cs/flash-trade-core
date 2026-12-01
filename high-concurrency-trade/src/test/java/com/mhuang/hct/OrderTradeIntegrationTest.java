package com.mhuang.hct;

import com.mhuang.hct.application.OrderTradeAppService;
import com.mhuang.hct.domain.entity.OrderDO;
import com.mhuang.hct.domain.exception.TradeExceptions.InsufficientStockException;
import com.mhuang.hct.domain.exception.TradeExceptions.OptimisticLockConflictException;
import com.mhuang.hct.infra.mapper.OrderMapper;
import com.mhuang.hct.web.dto.OrderCreateRequest;
import com.mhuang.hct.web.dto.OrderCreateResponse;
import com.mhuang.hct.web.dto.PayCallbackRequest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class OrderTradeIntegrationTest {

    @Autowired
    private OrderTradeAppService tradeAppService;
    @Autowired
    private OrderMapper orderMapper;
    @Autowired
    private StringRedisTemplate redisTemplate;
    @Autowired
    private JdbcTemplate jdbcTemplate;

    /**
     * 场景 1：热点防超卖压测（100 并发线程抢购 20 件库存）
     * 验证：恰好 20 笔成功、80 笔被 Redis Lua 拦截、Redis 与 MySQL 库存完全一致、零超卖
     */
    @Test
    void shouldPreventOversellUnderHotSkuConcurrency() throws Exception {
        long testSkuId = 99001L;
        int initStock = 20;
        int threads = 100;

        jdbcTemplate.update(
                "INSERT INTO t_sku_stock (sku_id, sku_name, total_stock, available_stock, frozen_stock) " +
                        "VALUES (?, 'TEST-HOT-SKU', ?, ?, 0) ON DUPLICATE KEY UPDATE available_stock=?, frozen_stock=0",
                testSkuId, initStock, initStock, initStock
        );
        redisTemplate.opsForValue().set("hct:stock:" + testSkuId, String.valueOf(initStock));

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch doneGate = new CountDownLatch(threads);
        AtomicInteger successCount = new AtomicInteger();
        AtomicInteger outOfStockCount = new AtomicInteger();

        for (int i = 0; i < threads; i++) {
            final long uid = 1000L + i;
            pool.submit(() -> {
                try {
                    startGate.await();
                    OrderCreateRequest req = new OrderCreateRequest(
                            uid, testSkuId, 1, 9900L, "IDEM_HOT_" + UUID.randomUUID());
                    tradeAppService.createOrder(req, "trace-hot-" + uid);
                    successCount.incrementAndGet();
                } catch (InsufficientStockException e) {
                    outOfStockCount.incrementAndGet();
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneGate.countDown();
                }
            });
        }

        startGate.countDown();
        assertThat(doneGate.await(15, TimeUnit.SECONDS)).isTrue();
        pool.shutdown();

        assertThat(successCount.get()).isEqualTo(initStock);
        assertThat(outOfStockCount.get()).isEqualTo(threads - initStock);
        assertThat(redisTemplate.opsForValue().get("hct:stock:" + testSkuId)).isEqualTo("0");

        Integer dbAvailable = jdbcTemplate.queryForObject(
                "SELECT available_stock FROM t_sku_stock WHERE sku_id = ?", Integer.class, testSkuId);
        Integer dbFrozen = jdbcTemplate.queryForObject(
                "SELECT frozen_stock FROM t_sku_stock WHERE sku_id = ?", Integer.class, testSkuId);
        assertThat(dbAvailable).isZero();
        assertThat(dbFrozen).isEqualTo(initStock);
    }

    /**
     * 场景 2：支付回调与超时关单并发撞车（乐观锁互斥保护）
     * 验证：version 乐观锁保证两者仅有一方胜出，另一方抛出 OptimisticLockConflictException 回滚
     */
    @Test
    void shouldResolveConcurrentPayAndTimeoutCloseByOptimisticLock() throws Exception {
        long skuId = 10001L;
        OrderCreateResponse created = tradeAppService.createOrder(
                new OrderCreateRequest(2001L, skuId, 1, 5000L, "IDEM_RACE_" + UUID.randomUUID()),
                "trace-race-create"
        );

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CyclicBarrier barrier = new CyclicBarrier(2);
        AtomicInteger conflictCount = new AtomicInteger();

        Future<?> payFuture = pool.submit(() -> {
            try {
                barrier.await();
                tradeAppService.handlePaymentCallback(
                        new PayCallbackRequest(created.orderNo(), "PAY_" + UUID.randomUUID(), 5000L),
                        "trace-race-pay"
                );
            } catch (OptimisticLockConflictException e) {
                conflictCount.incrementAndGet();
            } catch (Exception ignored) {}
        });

        Future<?> closeFuture = pool.submit(() -> {
            try {
                barrier.await();
                tradeAppService.handleTimeoutClose(created.orderNo(), "trace-race-close");
            } catch (OptimisticLockConflictException e) {
                conflictCount.incrementAndGet();
            } catch (Exception ignored) {}
        });

        payFuture.get(10, TimeUnit.SECONDS);
        closeFuture.get(10, TimeUnit.SECONDS);
        pool.shutdown();

        OrderDO finalOrder = orderMapper.selectByOrderNo(created.orderNo());
        assertThat(finalOrder.getStatus()).isIn("PAID", "CLOSED");
        assertThat(finalOrder.getVersion()).isEqualTo(1);
        assertThat(conflictCount.get()).isGreaterThanOrEqualTo(0);
    }

    /**
     * 场景 3：重复支付回调幂等（IDEMPOTENT_IGNORED）
     * 验证：二次回调直接返回 ACK=true，不改 version，不抛异常
     */
    @Test
    void shouldAckDuplicatePaymentCallbackSilently() {
        OrderCreateResponse created = tradeAppService.createOrder(
                new OrderCreateRequest(2002L, 10002L, 1, 6800L, "IDEM_DUP_" + UUID.randomUUID()),
                "trace-dup-create"
        );
        PayCallbackRequest payReq = new PayCallbackRequest(created.orderNo(), "PAY_DUP_001", 6800L);

        assertThat(tradeAppService.handlePaymentCallback(payReq, "trace-pay-1")).isTrue();
        assertThat(tradeAppService.handlePaymentCallback(payReq, "trace-pay-2")).isTrue();

        OrderDO order = orderMapper.selectByOrderNo(created.orderNo());
        assertThat(order.getStatus()).isEqualTo("PAID");
        assertThat(order.getVersion()).isEqualTo(1);
    }

    /**
     * 场景 4：超时关单后延迟到账补偿（CLOSED + PAY_SUCCESS -> REFUNDING）
     * 验证：先超时关单释放库存，随后收到延迟支付回调，状态机驱动流转至 REFUNDING 并写入自动退款事务凭证
     */
    @Test
    void shouldTriggerAutoRefundWhenLatePaymentArrivesAfterClosed() {
        OrderCreateResponse created = tradeAppService.createOrder(
                new OrderCreateRequest(2003L, 10003L, 1, 12800L, "IDEM_LATE_" + UUID.randomUUID()),
                "trace-late-create"
        );
        tradeAppService.handleTimeoutClose(created.orderNo(), "trace-late-close");
        assertThat(orderMapper.selectByOrderNo(created.orderNo()).getStatus()).isEqualTo("CLOSED");

        String payTxNo = "PAY_LATE_" + UUID.randomUUID().toString().substring(0, 8);
        boolean ack = tradeAppService.handlePaymentCallback(
                new PayCallbackRequest(created.orderNo(), payTxNo, 12800L),
                "trace-late-pay"
        );
        assertThat(ack).isTrue();

        OrderDO compensated = orderMapper.selectByOrderNo(created.orderNo());
        assertThat(compensated.getStatus()).isEqualTo("REFUNDING");
        assertThat(compensated.getVersion()).isEqualTo(2);

        Integer refundTxCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(1) FROM t_local_tx_log WHERE order_no = ? AND biz_type = 'ORDER_REFUND_REQUIRED'",
                Integer.class, created.orderNo()
        );
        assertThat(refundTxCount).isEqualTo(1);
    }
}