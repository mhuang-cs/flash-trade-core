USE flash_trade;

-- 仅在当前造数会话临时关闭 Binlog，避免写入 500 万底表产生数 GB 无效日志；
-- 全程不修改 GLOBAL 级双 1 参数（仅 101 次事务提交，fsync 开销极低），即使中途 Ctrl+C 也不会破坏 ACID 配置。
SET SESSION sql_log_bin = 0;
SET SESSION cte_max_recursion_depth = 50000;

DROP PROCEDURE IF EXISTS sp_seed_sku_and_orders;

DELIMITER $$
CREATE PROCEDURE sp_seed_sku_and_orders()
BEGIN
    DECLARE i INT DEFAULT 1;
    DECLARE batch INT DEFAULT 0;
    DECLARE v_last_exists INT DEFAULT 0;

    SET SESSION cte_max_recursion_depth = 50000;

    -- 1. 幂等初始化 / 重置 10,000 个商品库存
    --    10001~10020 为大促热点压测商品（500 万库存），10021~20000 为普通商品（10 万库存）
    --    采用 MySQL 8.4 推荐的行别名语法 (AS new_vals)，替代已废弃的 VALUES()
    START TRANSACTION;
    WHILE i <= 10000 DO
        INSERT INTO t_sku_stock (sku_id, sku_name, total_stock, available_stock, frozen_stock)
        VALUES (
            10000 + i,
            CONCAT(IF(i <= 20, 'HOT-SKU-', 'NORMAL-SKU-'), 10000 + i),
            IF(i <= 20, 5000000, 100000),
            IF(i <= 20, 5000000, 100000),
            0
        ) AS new_vals
        ON DUPLICATE KEY UPDATE
            sku_name        = new_vals.sku_name,
            total_stock     = new_vals.total_stock,
            available_stock = new_vals.available_stock,
            frozen_stock    = 0,
            version         = 0;
        SET i = i + 1;
    END WHILE;
    COMMIT;

    -- 2. 幂等校验：通过唯一索引 uk_order_no O(1) 探测第 500 万条历史订单是否已存在
    SELECT COUNT(1) INTO v_last_exists
    FROM t_order
    WHERE order_no = 'HIST000005000000';

    IF v_last_exists = 0 THEN
        -- 基于递归 CTE 每次批量写入 50,000 行，循环 100 批 = 5,000,000 历史订单
        -- 使用 INSERT IGNORE 保证中途中断后支持幂等续跑
        WHILE batch < 100 DO
            INSERT IGNORE INTO t_order (
                order_no, user_id, sku_id, quantity, amount_cent,
                status, version, idem_token, expire_time, created_at
            )
            WITH RECURSIVE seq(n) AS (
                SELECT 1
                UNION ALL
                SELECT n + 1 FROM seq WHERE n < 50000
            )
            SELECT
                CONCAT('HIST', LPAD(batch * 50000 + n, 12, '0')),
                100000 + MOD(batch * 50000 + n - 1, 500000),
                10001  + MOD(batch * 50000 + n - 1, 10000),
                1,
                9900,
                'PAID',
                1,
                CONCAT('IDEM_HIST_', batch * 50000 + n),
                DATE_ADD(DATE_SUB(NOW(3), INTERVAL MOD(batch * 50000 + n, 2592000) SECOND), INTERVAL 15 MINUTE),
                DATE_SUB(NOW(3), INTERVAL MOD(batch * 50000 + n, 2592000) SECOND)
            FROM seq;

            SET batch = batch + 1;
        END WHILE;
    END IF;
END$$
DELIMITER ;

CALL sp_seed_sku_and_orders();

-- 清理临时存储过程并恢复会话 Binlog 开关
DROP PROCEDURE IF EXISTS sp_seed_sku_and_orders;
SET SESSION sql_log_bin = 1;

-- 刷新统计信息，确保优化器读取最新索引基数
ANALYZE TABLE t_order, t_sku_stock;
