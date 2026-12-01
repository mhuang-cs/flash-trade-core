USE flash_trade;

-- 1. 初始化 10,000 个商品库存（10001~10020 为热点压测商品，预置 500 万可用库存保证 15 分钟持续施压不提前售罄）
DELIMITER $$
CREATE PROCEDURE sp_seed_sku_and_orders()
BEGIN
    DECLARE i INT DEFAULT 1;
    DECLARE batch INT DEFAULT 0;

    -- 插入 10,000 个 SKU
START TRANSACTION;
WHILE i <= 10000 DO
        INSERT INTO t_sku_stock (sku_id, sku_name, total_stock, available_stock, frozen_stock)
        VALUES (
            10000 + i,
            CONCAT(IF(i <= 20, 'HOT-SKU-', 'NORMAL-SKU-'), 10000 + i),
            IF(i <= 20, 5000000, 100000),
            IF(i <= 20, 5000000, 100000),
            0
        ) ON DUPLICATE KEY UPDATE available_stock = VALUES(available_stock), frozen_stock = 0;
SET i = i + 1;
END WHILE;
COMMIT;

-- 基于 CTE 每次批量写入 50,000 行，循环 100 批 = 5,000,000 历史订单
SET SESSION cte_max_recursion_depth = 50000;
WHILE batch < 100 DO
        INSERT INTO t_order (order_no, user_id, sku_id, quantity, amount_cent, status, version, idem_token, expire_time)
        WITH RECURSIVE seq(n) AS (
            SELECT 1
            UNION ALL
            SELECT n + 1 FROM seq WHERE n < 50000
        )
SELECT
    CONCAT('HIST', LPAD(batch * 50000 + n, 12, '0')),
    100000 + MOD(n, 500000),
    10001 + MOD(n, 10000),
    1,
    9900,
    'PAID',
    1,
    CONCAT('IDEM_HIST_', batch * 50000 + n),
    NOW()
FROM seq;
SET batch = batch + 1;
END WHILE;
END$$
DELIMITER ;

-- 造数前临时调优加速，结束后立刻恢复双 1
SET GLOBAL innodb_flush_log_at_trx_commit = 2;
SET GLOBAL sync_binlog = 0;
CALL sp_seed_sku_and_orders();
SET GLOBAL innodb_flush_log_at_trx_commit = 1;
SET GLOBAL sync_binlog = 1;
ANALYZE TABLE t_order, t_sku_stock;