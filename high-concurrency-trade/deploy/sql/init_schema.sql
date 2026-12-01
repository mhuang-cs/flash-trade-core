CREATE DATABASE IF NOT EXISTS flash_trade DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
USE flash_trade;

-- 1. 核心订单表（500万底表基准；单笔订单低竞争，保留 version 乐观锁）
CREATE TABLE IF NOT EXISTS t_order (
                                       id           BIGINT       NOT NULL AUTO_INCREMENT COMMENT '物理自增主键(保证InnoDB聚簇索引顺序写入)',
                                       order_no     VARCHAR(64)  NOT NULL COMMENT '业务订单号(雪花/规则ID)',
    user_id      BIGINT       NOT NULL COMMENT '下单用户ID',
    sku_id       BIGINT       NOT NULL COMMENT '商品SKU ID',
    quantity     INT          NOT NULL COMMENT '购买数量',
    amount_cent  BIGINT       NOT NULL COMMENT '订单总金额(分)',
    status       VARCHAR(32)  NOT NULL COMMENT '订单状态(与order-state-machine严格对齐)',
    version      INT          NOT NULL DEFAULT 0 COMMENT '单笔订单状态机流转乐观锁版本号',
    idem_token   VARCHAR(64)  NOT NULL COMMENT '入口幂等Token',
    pay_tx_no    VARCHAR(64)  DEFAULT NULL COMMENT '三方支付流水号',
    expire_time  DATETIME(3)  NOT NULL COMMENT '支付超时截止时间',
    created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_order_no (order_no),
    UNIQUE KEY uk_idem_token (idem_token),
    KEY idx_user_created (user_id, created_at),
    KEY idx_status_expire (status, expire_time)
    ) ENGINE=InnoDB COMMENT='核心交易订单表';

-- 2. SKU 库存表（热点高竞争：重构后放弃 version CAS，改用无版本号条件扣减）
CREATE TABLE IF NOT EXISTS t_sku_stock (
                                           sku_id          BIGINT       NOT NULL COMMENT '商品SKU ID',
                                           sku_name        VARCHAR(128) NOT NULL COMMENT '商品名称',
    total_stock     INT          NOT NULL COMMENT '总库存',
    available_stock INT          NOT NULL COMMENT '可用库存',
    frozen_stock    INT          NOT NULL DEFAULT 0 COMMENT '下单冻结库存(待支付)',
    version         INT          NOT NULL DEFAULT 0 COMMENT '仅基线反例压测用，重构路径不依赖此字段',
    updated_at      DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (sku_id)
    ) ENGINE=InnoDB COMMENT='商品库存表';

-- 3. 订单状态机流转审计表
CREATE TABLE IF NOT EXISTS t_order_state_log (
                                                 id          BIGINT       NOT NULL AUTO_INCREMENT,
                                                 order_no    VARCHAR(64)  NOT NULL,
    from_state  VARCHAR(32)  NOT NULL,
    to_state    VARCHAR(32)  NOT NULL,
    event       VARCHAR(32)  NOT NULL,
    operator    VARCHAR(64)  NOT NULL COMMENT '触发源(USER/PAY_CALLBACK/TIMEOUT_CONSUMER)',
    trace_id    VARCHAR(64)  DEFAULT NULL,
    ext_json    JSON         DEFAULT NULL,
    created_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    KEY idx_order_created (order_no, created_at)
    ) ENGINE=InnoDB COMMENT='订单状态变更审计日志';

-- 4. 本地事务记录表（供 RocketMQ 5.x TransactionChecker 精准回查）
CREATE TABLE IF NOT EXISTS t_local_tx_log (
                                              tx_id        VARCHAR(64)  NOT NULL COMMENT 'RocketMQ 事务消息唯一业务事务ID',
    order_no     VARCHAR(64)  NOT NULL,
    biz_type     VARCHAR(32)  NOT NULL COMMENT 'ORDER_CREATED / ORDER_PAID / ORDER_REFUND_REQUIRED',
    tx_status    TINYINT      NOT NULL COMMENT '1=COMMITTED, 2=ROLLBACK',
    payload_json JSON         NOT NULL COMMENT '已发出的版本化领域事件快照',
    created_at   DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (tx_id),
    KEY idx_order_biz (order_no, biz_type)
    ) ENGINE=InnoDB COMMENT='本地事务与MQ回查凭证表';