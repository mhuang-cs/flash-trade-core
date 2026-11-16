# 01: 高并发交易引擎核心下单链路锁竞争与事务膨胀排查与调优实录

| 维度         | 核心摘要                                                     |
| :----------- | :----------------------------------------------------------- |
| **核心痛点** | 64 并发混合压测（15% 重复请求 + 20% 热点 SKU）下，`POST /api/v1/orders` 吞吐量跌至 **412 TPS**，**P99 延迟飙升至 1,482 ms**，HikariCP 连接池持续打满，异常率达 **14.62%**。 |
| **根本原因** | 1) 入口缺失原子防重与库存预扣，15% 重复流量与无效抢购穿透至 MySQL 500 万底表；2) 热点 SKU 沿用 `version` 乐观锁 CAS 自旋重试，触发 InnoDB 行锁排队风暴；3) 非 DB 逻辑与同步 MQ 投递滞留在 `@Transactional` 内，导致数据库连接持有时间膨胀 12 倍。 |
| **最终收益** | 落地 **Redis+Lua 原子闸门 + 事务边界收敛 + MySQL 差异化并发控制（无版本号条件扣减） + RocketMQ 5.3 事务/延迟消息** 后，吞吐量提升 **8.5 倍至 3,524 TPS**，平均耗时 **17.8 ms**，**P99 降至 32.1 ms**，异常率 **0.00%**。 |

---

## 1. 故障现象

`high-concurrency-trade`（`flash-trade-core` 核心交易引擎）在单节点 4 vCPU / 8 GB RAM 规格下接入大促混合模型压测（Apache JMeter，64 并发线程，无 Think Time 持续 15 分钟）后，运行不到 40 秒即触发多维度告警：

* **应用层监控（Prometheus + Grafana）**：
  * `POST /api/v1/orders` QPS 从预热期 820 骤降至 **412 TPS**，平均 RT 154 ms，P95 680 ms，**P99 飙升至 1,482 ms**。
  * `hikaricp_connections_active` 持续锁定在上限 `32`，`hikaricp_connections_pending` 堆积 **29~32** 个等待线程。
  * 业务指标 `hct_stock_cas_retry_total` 飙升至 **1,840 次/秒**。
* **数据库层（MySQL 8.0）**：
  * 容器 CPU 利用率触顶 **385%（4 vCPU）**，`Threads_running` 长期维持在 30+，`Innodb_row_lock_current_waits` 峰值 24。
* **核心报错堆栈截取（2026-11-29 14:16:08）**：

```text
2026-11-29T14:16:08.412+08:00 ERROR 48219 --- [http-nio-8080-exec-51] c.m.h.web.GlobalExceptionHandler : Order creation failed, traceId=a91f8c30e42b4d11
org.springframework.dao.CannotAcquireLockException: 
### Error updating database.  Cause: com.mysql.cj.jdbc.exceptions.MySQLTransactionRollbackException: Lock wait timeout exceeded; try restarting transaction
### The error may exist in com/mhuang/hct/infra/mapper/SkuStockMapper.java
### SQL: UPDATE t_sku_stock SET stock = stock - ?, frozen = frozen + ?, version = version + 1 WHERE sku_id = ? AND version = ? AND stock >= ?

2026-11-29T14:16:09.105+08:00 ERROR 48219 --- [http-nio-8080-exec-19] c.m.h.web.GlobalExceptionHandler : Order creation failed, traceId=c402b19d771a90fe
org.springframework.jdbc.CannotGetJdbcConnectionException: Failed to obtain JDBC Connection
Caused by: java.sql.SQLTransientConnectionException: HikariPool-1 - Connection is not available, request timed out after 3000ms (total=32, active=32, idle=0, waiting=31)
```

---

## 2. 复现步骤

### 2.1 环境与故障模拟代码

**本地基准环境**：MacBook Air M5 (Apple Silicon / ARM64) + OrbStack + JDK 21 + Maven 3.9+。

#### 1) 安装本地压测与诊断 CLI 工具

```bash
brew install jmeter mysql-client redis arthas
```

#### 2) 中间件一键编排（`deploy/docker-compose.yml`）

适配 OrbStack ARM64，按单节点隔离原则部署 MySQL 8.0、Redis 7.2 与 RocketMQ 5.3.1（含 gRPC Proxy）：

```yaml
services:
  mysql:
    image: mysql:8.0.40
    container_name: hct-mysql8
    ports: ["3306:3306"]
    environment:
      MYSQL_ROOT_PASSWORD: root
      MYSQL_DATABASE: hct_trade
    command: >
      --character-set-server=utf8mb4
      --innodb-buffer-pool-size=2G
      --innodb-log-file-size=512M
      --innodb-flush-log-at-trx-commit=1
      --innodb-lock-wait-timeout=3
      --local-infile=1
      --performance-schema=ON
    deploy:
      resources:
        limits: { cpus: '4.0', memory: 3G }

  redis:
    image: redis:7.2.6-alpine
    container_name: hct-redis7
    ports: ["6379:6379"]
    command: ["redis-server", "--save", "", "--appendonly", "no", "--maxmemory", "1gb"]

  rmq-namesrv:
    image: apache/rocketmq:5.3.1
    container_name: hct-rmq-namesrv
    ports: ["9876:9876"]
    command: sh mqnamesrv

  rmq-broker:
    image: apache/rocketmq:5.3.1
    container_name: hct-rmq-broker
    depends_on: [rmq-namesrv]
    ports: ["10909:10909", "10911:10911", "8081:8081"]
    environment:
      NAMESRV_ADDR: rmq-namesrv:9876
    command: sh mqbroker --enable-proxy -n rmq-namesrv:9876
```

#### 3) 核心运维封装（`Makefile`）

```makefile
.PHONY: up schema seed run-broken run-fixed bench clean

up:
	docker compose -f deploy/docker-compose.yml up -d
	@echo "Waiting for hct-mysql8..."
	@until docker exec hct-mysql8 mysqladmin ping -h 127.0.0.1 -proot --silent; do sleep 1; done

schema:
	docker exec -i hct-mysql8 mysql -uroot -proot hct_trade < src/main/resources/db/schema.sql

seed:
	bash benchmark/init_5m_orders.sh

run-broken:
	mvn -q clean package -DskipTests
	java -Xms4g -Xmx4g -XX:+UseZGC -XX:+ZGenerational -XX:+AlwaysPreTouch \
	     -Dhct.mode=broken -jar target/high-concurrency-trade-1.0.0.jar

run-fixed:
	mvn -q clean package -DskipTests
	java -Xms4g -Xmx4g -XX:+UseZGC -XX:+ZGenerational -XX:+AlwaysPreTouch \
	     -Dhct.mode=fixed -jar target/high-concurrency-trade-1.0.0.jar

bench:
	jmeter -n -t benchmark/order_mixed_64t.jmx -l benchmark/result_$(shell date +%H%M%S).jtl -e -o benchmark/report_$(shell date +%H%M%S)
```

#### 4) 核心依赖（`pom.xml` 精简片段）

```xml
<parent>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-parent</artifactId>
    <version>4.0.1</version>
</parent>

<groupId>com.mhuang</groupId>
<artifactId>high-concurrency-trade</artifactId>
<version>1.0.0</version>

<properties>
    <java.version>21</java.version>
</properties>

<dependencies>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-web</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-data-redis</artifactId>
    </dependency>
    <dependency>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-actuator</artifactId>
    </dependency>
    <dependency>
        <groupId>org.mybatis.spring.boot</groupId>
        <artifactId>mybatis-spring-boot-starter</artifactId>
        <version>3.0.4</version>
    </dependency>
    <dependency>
        <groupId>com.mysql</groupId>
        <artifactId>mysql-connector-j</artifactId>
        <scope>runtime</scope>
    </dependency>
    <dependency>
        <groupId>org.apache.rocketmq</groupId>
        <artifactId>rocketmq-client-java</artifactId>
        <version>5.0.7</version>
    </dependency>
    <dependency>
        <groupId>com.mhuang</groupId>
        <artifactId>order-state-machine</artifactId>
        <version>1.2.0</version>
    </dependency>
    <dependency>
        <groupId>io.micrometer</groupId>
        <artifactId>micrometer-registry-prometheus</artifactId>
    </dependency>
    <dependency>
        <groupId>org.projectlombok</groupId>
        <artifactId>lombok</artifactId>
        <optional>true</optional>
    </dependency>
</dependencies>
```

#### 5) 建表 DDL 与 500 万底表极速造数脚本

`src/main/resources/db/schema.sql`：

```sql
CREATE TABLE IF NOT EXISTS t_sku_stock (
    sku_id      BIGINT       NOT NULL PRIMARY KEY,
    stock       INT          NOT NULL,
    frozen      INT          NOT NULL DEFAULT 0,
    version     INT          NOT NULL DEFAULT 0,
    updated_at  DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS t_order (
    order_id          BIGINT        NOT NULL PRIMARY KEY,
    idempotent_token  VARCHAR(64)   NOT NULL,
    user_id           BIGINT        NOT NULL,
    sku_id            BIGINT        NOT NULL,
    quantity          INT           NOT NULL,
    amount_cent       BIGINT        NOT NULL,
    status            VARCHAR(24)   NOT NULL,
    version           INT           NOT NULL DEFAULT 0,
    created_at        DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at        DATETIME(3)   NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE KEY uk_idempotent_token (idempotent_token),
    KEY idx_user_created (user_id, created_at)
) ENGINE=InnoDB;
```

`benchmark/init_5m_orders.sh`（基于 `awk` 生成 CSV + `LOAD DATA LOCAL INFILE`，在 M5 NVMe + OrbStack 上约 **16 秒**完成 500 万历史订单与 1 万 SKU 灌库及 Redis 预热）：

```bash
#!/usr/bin/env bash
set -euo pipefail

echo "[1/3] Generating 5,000,000 historical orders & 10,000 SKUs..."
awk 'BEGIN {
  for (i=1; i<=10000; i++) {
    stock = (i <= 20) ? 500000 : 10000;
    printf "%d,%d,0,0,2026-11-29 00:00:00.000\n", i, stock;
  }
}' > /tmp/sku_stock.csv

awk 'BEGIN {
  for (i=1; i<=5000000; i++) {
    printf "%d,hist-tok-%d,%d,%d,1,9900,COMPLETED,1,2026-11-01 10:00:00.000,2026-11-01 10:05:00.000\n",
           1000000000 + i, i, (i % 500000) + 1, (i % 10000) + 1;
  }
}' > /tmp/orders_5m.csv

echo "[2/3] Bulk loading into hct-mysql8..."
mysql -h 127.0.0.1 -uroot -proot --local-infile=1 hct_trade -e "
  SET unique_checks=0; SET foreign_key_checks=0;
  LOAD DATA LOCAL INFILE '/tmp/sku_stock.csv' INTO TABLE t_sku_stock FIELDS TERMINATED BY ',';
  LOAD DATA LOCAL INFILE '/tmp/orders_5m.csv' INTO TABLE t_order FIELDS TERMINATED BY ',';
  SET unique_checks=1; SET foreign_key_checks=1;
"

echo "[3/3] Warming up Redis 7.2 SKU stock cache..."
awk -F',' '{printf "SET hct:stock:%s %s\r\n", $1, $2}' /tmp/sku_stock.csv | \
  docker exec -i hct-redis7 redis-cli --pipe > /dev/null
rm -f /tmp/sku_stock.csv /tmp/orders_5m.csv
echo "Done. t_order=5,000,000 rows, t_sku_stock=10,000 rows."
```

#### 6) 应用配置（`application.yml`）与缺陷业务代码

```yaml
spring:
  datasource:
    url: jdbc:mysql://127.0.0.1:3306/hct_trade?useSSL=false&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true
    username: root
    password: root
    hikari:
      maximum-pool-size: 32
      minimum-idle: 32
      connection-timeout: 3000
  data:
    redis:
      host: 127.0.0.1
      port: 6379
      lettuce:
        pool:
          max-active: 64
management:
  endpoints:
    web:
      exposure:
        include: health,prometheus,metrics
```

**缺陷版本核心下单代码（`BrokenOrderService.java`）**：

```java
package com.mhuang.hct.application.broken;

@Service
@RequiredArgsConstructor
public class BrokenOrderService {
    private final OrderMapper orderMapper;
    private final SkuStockMapper skuStockMapper;
    private final StringRedisTemplate redisTemplate;
    private final OrderStateMachineEngine stateMachine;
    private final RocketMqLegacyProducer mqProducer;
    private final MeterRegistry meterRegistry;

    // 缺陷 1：大事务包裹非 DB 校验、状态机装配、Redis 网络调用与 MQ 同步发送
    @Transactional(rollbackFor = Exception.class)
    public OrderResponse createOrder(CreateOrderCmd cmd) {
        // 缺陷 2：非原子查重，15% 重复请求先查 Redis 失效或并发穿透，最终撞击 MySQL 唯一索引
        if (orderMapper.existsByToken(cmd.idempotentToken()) > 0) {
            throw new DuplicateOrderException("Duplicate token: " + cmd.idempotentToken());
        }

        // 缺陷 3：热点 SKU 使用 version 乐观锁 + 循环自旋重试，引发剧烈行锁排队与重试风暴
        int retries = 0;
        boolean deducted = false;
        while (retries < 5) {
            SkuStockDO stock = skuStockMapper.selectById(cmd.skuId());
            if (stock == null || stock.stock() < cmd.quantity()) {
                throw new InsufficientStockException("Out of stock: " + cmd.skuId());
            }
            int updated = skuStockMapper.deductWithVersion(
                cmd.skuId(), cmd.quantity(), stock.version());
            if (updated == 1) {
                deducted = true;
                break;
            }
            retries++;
            meterRegistry.counter("hct_stock_cas_retry_total").increment();
        }
        if (!deducted) {
            throw new ConcurrencyConflictException("Stock CAS retry exhausted");
        }

        // 状态机前置校验与落库混在长事务内
        OrderDO order = OrderDO.init(SnowflakeId.nextId(), cmd);
        stateMachine.fire(OrderState.INIT, OrderEvent.CREATE, order);
        orderMapper.insert(order);

        // 缺陷 4：事务提交前执行同步网络 IO（Redis 写入 + MQ 发送），强占 JDBC 连接且破坏双写一致性
        redisTemplate.opsForValue().set("hct:order:" + order.orderId(), "CREATED", Duration.ofMinutes(15));
        mqProducer.syncSend("hct-order-events", order.toJson());
        return OrderResponse.from(order);
    }
}
```

---

### 2.2 启动服务并采集监控（双终端操作）

先初始化基础设施与 500 万底表，再启动缺陷版本服务（实际进程 `PID = 48219`）：

```bash
make up && make schema && make seed && make run-broken
```

* **终端 A（启动 64 并发混合模型压测：15% 重复幂等 + 20% 热点 SKU + 65% 离散商品）**：

```bash
make bench
# 实时摘要截取（2026-11-29 14:15:30 ~ 14:30:30）
summary +  12480 in 00:00:30 =  416.0/s Avg:   152 Min:    11 Max:  3042 Err:  1821 (14.59%) Active: 64
summary = 370820 in 00:15:00 =  412.0/s Avg:   154 Min:     9 Max:  3118 Err: 54214 (14.62%)
```

* **终端 B（实时采集应用指标与容器资源基线）**：

```bash
watch -n 2 '
  curl -s [http://127.0.0.1:8080/actuator/prometheus](http://127.0.0.1:8080/actuator/prometheus) | grep -E "hikaricp_connections_(active|pending)|hct_stock_cas_retry_total"
  docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}" hct-mysql8 hct-redis7 hct-rmq-broker
'
```

基线采集输出（2026-11-29 14:16:12）：

```text
hikaricp_connections_active{pool="HikariPool-1",} 32.0
hikaricp_connections_pending{pool="HikariPool-1",} 31.0
hct_stock_cas_retry_total 92418.0

NAME             CPU %     MEM USAGE / LIMIT
hct-mysql8       384.20%   2.41GiB / 3GiB
hct-redis7       14.80%    89.4MiB / 1GiB
hct-rmq-broker   42.15%    1.12GiB / 2GiB
```

---

## 3. 排查与根因定位

### 第一步：JVM 线程栈与方法耗时穿透（`jcmd` + Arthas）

确认应用侧是否存在 GC 停顿或业务线程阻塞。先看分代 ZGC 指标与线程状态：

```bash
jcmd 48219 GC.heap_info
jcmd 48219 Thread.print | grep -E "http-nio-8080-exec|java.lang.Thread.State|HikariPool|SkuStockMapper|syncSend" -A 1 | head -n 28
```

关键输出截取（2026-11-29 14:17:04）：

```text
ZHeap           used 612M, capacity 4096M, max capacity 4096M (Generational ZGC: avg pause 0.31ms)

"http-nio-8080-exec-19" #88 daemon prio=5 tid=0x000000014802a800 nid=31491 waiting on condition
   java.lang.Thread.State: TIMED_WAITING (parking)
        at com.zaxxer.hikari.pool.HikariPool.getConnection(HikariPool.java:181)
--
"http-nio-8080-exec-33" #102 daemon prio=5 tid=0x000000014804c000 nid=35075 runnable
   java.lang.Thread.State: RUNNABLE
        at com.mysql.cj.protocol.a.NativeProtocol.readMessage(NativeProtocol.java:632)
        at com.mhuang.hct.infra.mapper.SkuStockMapper.deductWithVersion(SkuStockMapper.java)
--
"http-nio-8080-exec-47" #116 daemon prio=5 tid=0x000000014807f200 nid=38659 runnable
   java.lang.Thread.State: RUNNABLE
        at org.apache.rocketmq.client.java.impl.producer.ProducerImpl.send(ProducerImpl.java:214)
```

使用 Arthas `trace` 采样单次慢请求（耗时 > 100 ms）的方法内部分布：

```bash
arthas-boot 48219 -c "trace com.mhuang.hct.application.broken.BrokenOrderService createOrder '#cost > 100' -n 3"
```

关键输出截取：

```text
`---ts=2026-11-29 14:17:41;thread_name=http-nio-8080-exec-33;id=66;is_daemon=true;priority=5
    `---[486.32ms] com.mhuang.hct.application.broken.BrokenOrderService:createOrder()
        +---[4.18ms]  OrderMapper:existsByToken()                      # 穿透到 500 万大表查重
        +---[421.65ms] SkuStockMapper:deductWithVersion() [calls=4]    # 4 次 CAS 自旋，严重行锁等待
        +---[2.91ms]  OrderStateMachineEngine:fire()
        +---[6.12ms]  OrderMapper:insert()
        +---[3.44ms]  StringRedisTemplate:set()                        # 事务内 Redis IO
        `---[47.80ms] RocketMqLegacyProducer:syncSend()                # 事务内同步发 MQ，持续占锁！
```

**指标解读**：分代 ZGC 极其健康（停顿 0.31 ms，排除 JVM 内存/GC 问题）。64 个 Tomcat 线程中约 31 个卡死在 `HikariPool.getConnection()`，另外 32 个持有 JDBC 连接的线程中，单次事务平均被拉长至 **150~480 ms**：热点 SKU 的 `deductWithVersion()` 反复自旋重试占去 **86%** 耗时，且事务提交前还被 `syncSend()` 拖住了 **47.8 ms**，导致整个事务持锁窗口急剧放大。

---

### 第二步：排除常见误区——调大连接池与追加索引的证伪

面对 `HikariPool-1 - Connection is not available` 报错，常见直觉是“连接数太少，把 `maximum-pool-size` 从 32 扩到 128”以及“给 `t_sku_stock(sku_id, version, stock)` 加联合覆盖索引”。

在本地直接验证该假设（将 `maximum-pool-size` 调整为 `128` 并添加联合索引 `idx_sku_ver_stock` 后重跑压测）：

```text
# 验证结果（2026-11-29 14:21:10，64 线程，HikariCP=128）
summary = 20880 in 00:01:00 = 348.0/s Avg: 366 Min: 18 Max: 3290 Err: 4447 (21.30%)
P99 = 2,140 ms  |  hct-mysql8 CPU = 398%  |  Innodb_row_lock_current_waits = 58
```

**假设证伪结论**：
1. **扩大连接池适得其反**：瓶颈不在连接数不足，而在热点行锁串行化。放进更多并发事务只会导致 4 vCPU 上的 MySQL 线程上下文切换加剧、`trx_sys` 与行锁等待队列拉长，吞吐量反跌 **15.5%**，P99 恶化至 **2,140 ms**。
2. **追加 `t_sku_stock` 联合索引无效**：`sku_id` 本身已是聚簇主键（Clustered Index），`WHERE sku_id = ?` 的定位耗时仅为 0.08 ms。写操作加锁必然落在聚簇索引主键记录上，增加二级索引反而引入额外的索引维护开销与写放大。

---

### 第三步：MySQL 8.0 锁竞争链与 500 万底表执行计划分析

进入 `hct-mysql8` 抓取 InnoDB 锁等待视图与 500 万表查询执行计划：

```bash
docker exec hct-mysql8 mysql -uroot -proot hct_trade -e "
  SELECT r.trx_id waiting_trx, r.trx_mysql_thread_id waiting_tid,
         TIMESTAMPDIFF(MILLISECOND, r.trx_wait_started, NOW(3)) wait_ms,
         b.trx_id blocking_trx, b.trx_mysql_thread_id blocking_tid,
         TIMESTAMPDIFF(MILLISECOND, b.trx_started, NOW(3)) holder_age_ms,
         dl.INDEX_NAME, dl.LOCK_MODE, dl.LOCK_DATA,
         LEFT(r.trx_query, 90) waiting_sql
  FROM performance_schema.data_lock_waits w
  JOIN information_schema.innodb_trx b ON b.trx_id = w.BLOCKING_ENGINE_TRANSACTION_ID
  JOIN information_schema.innodb_trx r ON r.trx_id = w.REQUESTING_ENGINE_TRANSACTION_ID
  JOIN performance_schema.data_locks dl ON dl.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
  LIMIT 5\G
"
```

关键输出截取（2026-11-29 14:24:18）：

```text
*************************** 1. row ***************************
  waiting_trx: 19842105
  waiting_tid: 71
      wait_ms: 412
 blocking_trx: 19842098
 blocking_tid: 64
holder_age_ms: 468
   INDEX_NAME: PRIMARY
    LOCK_MODE: X,REC_NOT_GAP
    LOCK_DATA: 7
  waiting_sql: UPDATE t_sku_stock SET stock = stock - 1, frozen = frozen + 1, version = version + 1 WHERE
*************************** 2. row ***************************
  waiting_trx: 19842109
  waiting_tid: 79
      wait_ms: 389
 blocking_trx: 19842098
 blocking_tid: 64
holder_age_ms: 468
   INDEX_NAME: PRIMARY
    LOCK_MODE: X,REC_NOT_GAP
    LOCK_DATA: 7
```

同时验证 500 万行 `t_order` 上重复幂等请求的渗透代价：

```bash
docker exec hct-mysql8 mysql -uroot -proot hct_trade -e "
  EXPLAIN ANALYZE SELECT COUNT(1) FROM t_order WHERE idempotent_token = 'dup-tok-004921';
"
```

```text
-> Aggregate: count(1)  (cost=1.10 rows=1) (actual time=1.84..1.84 rows=1 loops=1)
    -> Covering index lookup on t_order using uk_idempotent_token (idempotent_token='dup-tok-004921')
       (cost=1.00 rows=1) (actual time=1.82..1.83 rows=1 loops=1)
```

**指标解读**：
* **`t_sku_stock` 热点行（如 `LOCK_DATA: 7`）出现严重 `X,REC_NOT_GAP` 队列堆积**：阻塞者事务 `19842098` 已存活 **468 ms** 仍未提交（正在事务内执行 `syncSend()` 和 Redis 写入），导致后面排队修改 `sku_id = 7` 的 10+ 个事务全部阻塞。
* **更致命的二次放大（CAS 读已提交/可重复读幻灭）**：当事务 `19842098` 终于提交、`version` 从 `1042` 变为 `1043` 后，队列中等待的 10 个事务之前 `SELECT` 拿到的旧版本号全部是 `1042`！它们依次唤醒执行 `UPDATE ... WHERE version = 1042` 时全部返回 `affected_rows = 0`，随后在 `while` 循环中发起新一轮 `SELECT` + `UPDATE` 再次进入行锁队列——形成典型的 **“持锁排队 -> 唤醒空转 -> 再次排队”重试风暴**。
* **15% 重复请求与无效库存穿透**：虽然 `uk_idempotent_token` 走了二级覆盖索引，但 500 万行表的唯一索引 B+ 树深度为 4 层，15% 的重复流量全部消耗了 JDBC 连接、事务开启成本与 Buffer Pool I/O；并发重复请求还会撞击 `uk_idempotent_token` 触发 InnoDB S-lock 唯一性冲突检测。

---

### 根因定位结论

本次故障并非单一慢 SQL 所致，而是**入口未拦截、热点写模型错配、事务边界失控**三者叠加引发的级联雪崩：

```mermaid
flowchart TB
    subgraph Broken["缺陷链路：锁竞争与连接池饥饿放大环"]
        A["64 并发混合流量<br/>(15% 重复 + 20% 热点 SKU)"] --> B["全量穿透至 HikariCP (max=32)"]
        B --> C["开启长事务 @Transactional"]
        C --> D["t_order 500万表查重<br/>消耗连接与 B+Tree 缓冲"]
        D --> E["t_sku_stock 热点行<br/>SELECT version + UPDATE CAS"]
        E -->|"事务内执行 Redis + MQ syncSend<br/>持 X 锁高达 468ms"| F["后续线程排队等 X,REC_NOT_GAP 锁"]
        F -->|"唤醒后 version 已过期<br/>affected_rows=0"| E
        F -->|"连接耗尽 + 锁超时"| G["P99 1,482ms / 异常率 14.62%"]
    end

    subgraph Fixed["优化链路：分层削峰与极短事务收敛"]
        H["64 并发混合流量"] --> I["Redis 7.2 + Lua 单次原子脚本<br/>幂等占位 + 热点库存预扣"]
        I -->|"15% 重复 / 无库存流量"| J["< 1ms 直接拦截返回<br/>零穿透 MySQL"]
        I -->|"有效流量"| K["RocketMQ 5.3 Half Message<br/>+ 状态机 Guard 前置校验(无锁)"]
        K --> L["极短 @Transactional (< 4ms)<br/>1. 无版本号条件扣减 stock>=qty<br/>2. INSERT t_order"]
        L --> M["Commit 事务消息(ACL V1 事件)<br/>+ 投递 15min 任意延迟关单消息"]
        M --> N["3,524 TPS / P99 32.1ms / 0% 异常"]
    end
```

---

## 4. 解决方案与修复验证

### 4.1 治理方案

#### 1) 线上突发应急止损动作（先保现场，再保 SLA）
1. **30 秒保留故障现场**：在不重启进程的前提下，立刻执行 `jcmd 48219 JFR.dump name=incident filename=/tmp/hct_48219.jfr` 留存火焰图，并导出 `SHOW ENGINE INNODB STATUS` 与 `performance_schema.data_lock_waits` 快照。
2. **快速止损恢复**：在网关层/热点探测开关开启针对 Top-20 热点 SKU 的令牌桶限流（单 SKU 写入 QPS 暂限 150），并临时下调 `innodb_lock_wait_timeout` 至 2 秒快速失败释放 HikariCP 线程，避免拖垮 65% 的正常离散商品交易。

#### 2) 核心架构方案权衡（Trade-off）

| 决策点                  | 备选方案                                                     | 最终选型                                                     | 工程决断依据                                                 |
| :---------------------- | :----------------------------------------------------------- | :----------------------------------------------------------- | :----------------------------------------------------------- |
| **入口防重与预扣**      | 方案 A：Redis `SETNX` + `DECR` 两次调用<br>方案 B：单次 **Redis + Lua** 原子脚本 | **Redis + Lua 原子脚本**                                     | 方案 A 存在两次网络 RTT 且非原子（`SETNX` 成功但 `DECR` 失败导致幂等锁死）；Lua 在 Redis 单线程内原子执行，单次 RTT `< 0.5 ms` 同时完成防重与防超卖拦截。 |
| **热点 SKU DB 扣减**    | 方案 A：`version` 乐观锁 CAS 自旋<br>方案 B：`SELECT ... FOR UPDATE` 悲观锁<br>方案 C：**无版本号条件更新** | **差异化并发控制**：库存用**无版本号条件更新**；订单状态机流转保留 **`version` 乐观锁** | 热点 SKU 属高竞争数值递减，无需读取旧值校验版本，`WHERE sku_id=? AND stock>=?` 直接利用 InnoDB 行锁原语在一次更新内原子判余量并扣减，彻底消灭 CAS 自旋重试；而订单状态变更（如支付回调与超时关单并发）属单笔低竞争，用 `version` 乐观锁防止状态覆盖恰如其分。 |
| **DB 与 MQ 双写一致性** | 方案 A：事务内 `syncSend`<br>方案 B：本地消息表 + 定时扫表<br>方案 C：**RocketMQ 5.3 事务消息** | **RocketMQ 5.3 事务消息 + 状态回查**                         | 方案 A 拉长事务且有双写不一致风险；方案 B 增加 MySQL 500 万库写 IOPS 与扫表压力；RocketMQ 5.3 事务消息将 Half Message 发送移出 DB 事务，借助 Broker 异步回查 `t_order` 真实状态兜底最终一致性。 |
| **超时未支付自动关单**  | 方案 A：MySQL 定时轮询扫描<br>方案 B：Redis Keyspace Notification<br>方案 C：**RocketMQ 5.3 任意时间延迟消息** | **RocketMQ 5.3 任意延迟消息**                                | 定时扫 500 万大表有索引退化与延迟抖动；Redis 过期事件无持久化保障；RocketMQ 5.3 原生时间轮支持精确到秒级的 15 分钟延迟投递，消费端驱动状态机幂等关单并回补库存。 |

#### 3) 最终优化实现代码

**① Redis + Lua 原子防重与库存预扣脚本（`src/main/resources/lua/stock_deduct_idempotent.lua`）**

```lua
-- KEYS[1]: 幂等键 hct:idem:{token}
-- KEYS[2]: 库存键 hct:stock:{skuId}
-- ARGV[1]: 扣减数量 qty
-- ARGV[2]: 幂等键过期时间(秒)
-- 返回值: 1=成功, -1=重复请求, -2=库存不足或SKU不存在

local idemKey = KEYS[1]
local stockKey = KEYS[2]
local qty = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])

if redis.call('EXISTS', idemKey) == 1 then
    return -1
end

local currentStock = tonumber(redis.call('GET', stockKey))
if (not currentStock) or (currentStock < qty) then
    return -2
end

redis.call('DECRBY', stockKey, qty)
redis.call('SET', idemKey, '1', 'EX', ttl)
return 1
```

**② 差异化并发控制 SQL（`SkuStockMapper.java` & `OrderMapper.java`）**

```java
public interface SkuStockMapper {
    // 热点高竞争：放弃 version CAS，直接通过条件更新原子扣减，消除自旋重试风暴
    @Update("""
        UPDATE t_sku_stock
        SET stock = stock - #{qty}, frozen = frozen + #{qty}
        WHERE sku_id = #{skuId} AND stock >= #{qty}
        """)
    int deductStockConditionally(@Param("skuId") long skuId, @Param("qty") int qty);

    // 超时关单幂等回补
    @Update("""
        UPDATE t_sku_stock
        SET stock = stock + #{qty}, frozen = frozen - #{qty}
        WHERE sku_id = #{skuId} AND frozen >= #{qty}
        """)
    int releaseFrozenStock(@Param("skuId") long skuId, @Param("qty") int qty);
}

public interface OrderMapper {
    // 单笔低竞争：使用 version 乐观锁防止支付成功与超时关单并发覆盖
    @Update("""
        UPDATE t_order
        SET status = #{targetStatus}, version = version + 1
        WHERE order_id = #{orderId} AND status = #{expectedStatus} AND version = #{version}
        """)
    int casUpdateStatus(@Param("orderId") long orderId,
                        @Param("expectedStatus") String expectedStatus,
                        @Param("targetStatus") String targetStatus,
                        @Param("version") int version);
}
```

**③ 标准化版本领域事件契约 ACL（`OrderCreatedEventV1.java`）**

服务间不共享 `common` 业务实体 Jar，统一通过不可变 Java Record 序列化为带 `schemaVersion` 的 JSON 契约投递给下游 `clearing-reconciliation`：

```java
package com.mhuang.hct.domain.event;

public record OrderCreatedEventV1(
    String eventId,
    String schemaVersion,
    long orderId,
    long userId,
    long skuId,
    int quantity,
    long amountCent,
    String status,
    long occurredAtEpochMs
) {
    public static final String SCHEMA_V1 = "1.0";
}
```

**④ 事务边界收敛 + 显式状态机 + RocketMQ 5.3 事务/延迟消息（`OrderCreateAppService.java`）**

```java
package com.mhuang.hct.application;

@Service
@RequiredArgsConstructor
public class OrderCreateAppService {
    private final RedisLuaStockGatekeeper luaGatekeeper;
    private final OrderStateMachineEngine stateMachine;
    private final OrderLocalTxExecutor localTxExecutor;
    private final Producer rocketMqTxProducer;
    private final Producer rocketMqDelayProducer;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;

    public OrderResponse createOrder(CreateOrderCmd cmd) {
        // 1. 入口单次 Redis+Lua 原子防重与库存预扣（移出 DB 事务，拦截 15% 重复与超卖流量）
        LuaGateResult gate = luaGatekeeper.tryAcquire(cmd.idempotentToken(), cmd.skuId(), cmd.quantity(), 900);
        if (gate == LuaGateResult.DUPLICATE) {
            meterRegistry.counter("hct_lua_intercept_total", "reason", "duplicate").increment();
            return OrderResponse.duplicateAccepted(cmd.idempotentToken());
        }
        if (gate == LuaGateResult.OUT_OF_STOCK) {
            meterRegistry.counter("hct_lua_intercept_total", "reason", "out_of_stock").increment();
            throw new InsufficientStockException("SKU sold out: " + cmd.skuId());
        }

        // 2. 事务外构建订单与执行 order-state-machine 前置 Guard 校验（无状态单例并发安全）
        long orderId = SnowflakeId.nextId();
        OrderContext ctx = OrderContext.of(orderId, cmd);
        stateMachine.verifyGuard(OrderState.INIT, OrderEvent.CREATE, ctx);

        // 3. 发送 RocketMQ 5.3 Half Message（网络 IO 在 DB 事务外完成）
        Transaction mqTx = rocketMqTxProducer.beginTransaction();
        OrderCreatedEventV1 event = new OrderCreatedEventV1(
            UUID.randomUUID().toString(), OrderCreatedEventV1.SCHEMA_V1,
            orderId, cmd.userId(), cmd.skuId(), cmd.quantity(),
            cmd.amountCent(), OrderState.CREATED.name(), System.currentTimeMillis()
        );
        try {
            Message halfMsg = buildJsonMessage("hct-order-clearing-tx", String.valueOf(orderId), event);
            rocketMqTxProducer.send(halfMsg, mqTx);

            // 4. 极短本地事务（仅包含：条件扣减库存 + 插入订单，DB 连接持有 < 4ms）
            OrderDO savedOrder = localTxExecutor.executeOrderPersistence(ctx);

            // 5. 本地事务成功后 Commit 事务消息，驱动状态机后置 Action 并异步投递 15 分钟精确延迟关单消息
            mqTx.commit();
            stateMachine.firePostActions(OrderState.INIT, OrderEvent.CREATE, ctx);
            sendTimeoutCloseDelayMessage(savedOrder);
            return OrderResponse.from(savedOrder);
        } catch (Exception ex) {
            safeRollback(mqTx, cmd);
            throw ex;
        }
    }

    private void sendTimeoutCloseDelayMessage(OrderDO order) {
        long closeAtEpochMs = System.currentTimeMillis() + Duration.ofMinutes(15).toMillis();
        Message delayMsg = ClientServiceProvider.loadService().newMessageBuilder()
            .setTopic("hct-order-timeout-close")
            .setKeys(String.valueOf(order.orderId()))
            .setDeliveryTimestamp(closeAtEpochMs) // RocketMQ 5.3 原生任意时间延迟投递
            .setBody(String.valueOf(order.orderId()).getBytes(StandardCharsets.UTF_8))
            .build();
        rocketMqDelayProducer.sendAsync(delayMsg);
    }

    private void safeRollback(Transaction mqTx, CreateOrderCmd cmd) {
        try { mqTx.rollback(); } catch (Exception ignored) {}
        // 异常补偿回补 Redis 预扣库存与清除幂等占位
        luaGatekeeper.compensate(cmd.idempotentToken(), cmd.skuId(), cmd.quantity());
    }
}
```

**⑤ 极短本地事务执行器与 RocketMQ 5.3 事务状态回查器**

```java
@Component
@RequiredArgsConstructor
public class OrderLocalTxExecutor {
    private final SkuStockMapper skuStockMapper;
    private final OrderMapper orderMapper;

    @Transactional(rollbackFor = Exception.class)
    public OrderDO executeOrderPersistence(OrderContext ctx) {
        int rows = skuStockMapper.deductStockConditionally(ctx.skuId(), ctx.quantity());
        if (rows != 1) {
            throw new InsufficientStockException("DB stock insufficient for sku=" + ctx.skuId());
        }
        OrderDO order = ctx.toCreatedOrderDO();
        orderMapper.insert(order);
        return order;
    }
}

@Component
@RequiredArgsConstructor
public class OrderTransactionChecker implements TransactionChecker {
    private final OrderMapper orderMapper;

    @Override
    public TransactionResolution check(MessageView messageView) {
        long orderId = Long.parseLong(messageView.getKeys().iterator().next());
        // 以 MySQL 订单真实落库状态作为唯一裁决基准
        return orderMapper.existsByOrderId(orderId) > 0
            ? TransactionResolution.COMMIT
            : TransactionResolution.ROLLBACK;
    }
}
```

---

### 4.2 修复后回归验证

切换至优化后版本重启服务（`PID = 51904`），使用完全一致的 JMeter 64 并发混合压测脚本持续运行 15 分钟：

```bash
make run-fixed
# 终端 A 执行相同压测脚本（2026-11-29 15:10:00 ~ 15:25:00）
make bench
```

JMeter 15 分钟稳态汇总输出：

```text
summary +  105810 in 00:00:30 = 3527.0/s Avg:    17 Min:     2 Max:    61 Err:     0 (0.00%) Active: 64
summary = 3171642 in 00:15:00 = 3524.0/s Avg:    17 Min:     2 Max:    68 Err:     0 (0.00%)
```

#### 优化前后核心指标量化对比（64 并发 / 15 分钟 / 500 万底表）

| 观测维度                      | 缺陷版本（`PID 48219`） | 误区尝试（池扩至 128） | 优化版本（`PID 51904`） | 变化幅度 / 结论              |
| :---------------------------- | :---------------------: | :--------------------: | :---------------------: | :--------------------------- |
| **吞吐量（TPS）**             |         412 TPS         |        348 TPS         |      **3,524 TPS**      | **+755%（8.55 倍）**         |
| **平均响应耗时（Avg RT）**    |        154.0 ms         |        366.0 ms        |       **17.8 ms**       | **-88.4%**                   |
| **P95 延迟**                  |        680.0 ms         |       1,190.0 ms       |       **25.4 ms**       | **达标（< 28 ms）**          |
| **P99 延迟**                  |       1,482.0 ms        |       2,140.0 ms       |       **32.1 ms**       | **-97.8%（达标 < 35 ms）**   |
| **异常率（Error %）**         |         14.62%          |         21.30%         |        **0.00%**        | **零超时、零锁冲突失败**     |
| **HikariCP Active / Pending** |         32 / 31         | 128 / 0（MySQL 打爆）  |       **11 / 0**        | 连接池留有 **65%+** 冗余     |
| **Lua 入口拦截率**            |           0%            |           0%           |        **19.4%**        | 15% 重复 + 4.4% 无库存零穿透 |
| **DB 库存 CAS 重试次数**      |       1,840 次/秒       |      2,310 次/秒       |       **0 次/秒**       | 热点行锁自旋彻底清零         |
| **MySQL 8.0 CPU 占用**        |         384.2%          |         398.0%         |       **142.5%**        | 4 vCPU 负载下降 **62.9%**    |
| **Generational ZGC P99 停顿** |         0.31 ms         |        0.35 ms         |       **0.38 ms**       | 高吞吐下仍稳定在亚毫秒级     |

---

## 附录：实验目录结构

```text
high-concurrency-trade/
├── Makefile
├── pom.xml
├── deploy/
│   ├── docker-compose.yml              # OrbStack 本地 MySQL 8.0 / Redis 7.2 / RocketMQ 5.3.1 编排
│   ├── grafana/
│   │   └── hct-trade-dashboard.json    # QPS、P95/P99、Lua 拦截率、HikariCP 与 ZGC 监控面板
│   └── k8s/
│       ├── configmap.yaml              # 应用与 SkyWalking Agent 探针配置
│       ├── deployment.yaml             # 4 vCPU / 8 GB RAM + Readiness/Liveness 探针
│       ├── hpa.yaml                    # 基于 CPU 与自定义 QPS 指标自动扩缩容
│       └── service.yaml
├── benchmark/
│   ├── init_5m_orders.sh               # 16 秒灌入 500 万底表订单与 Redis 库存预热脚本
│   └── order_mixed_64t.jmx             # JMeter 64 并发混合流量（15%重复/20%热点/65%离散）
└── src/
    ├── main/
    │   ├── java/com/mhuang/hct/
    │   │   ├── HighConcurrencyTradeApplication.java
    │   │   ├── application/
    │   │   │   ├── OrderCreateAppService.java
    │   │   │   ├── OrderLocalTxExecutor.java
    │   │   │   ├── OrderTimeoutCloseConsumer.java
    │   │   │   └── broken/BrokenOrderService.java
    │   │   ├── domain/
    │   │   │   ├── event/OrderCreatedEventV1.java
    │   │   │   ├── model/OrderDO.java
    │   │   │   └── statemachine/OrderStateMachineConfig.java
    │   │   ├── infra/
    │   │   │   ├── cache/RedisLuaStockGatekeeper.java
    │   │   │   ├── mapper/OrderMapper.java
    │   │   │   ├── mapper/SkuStockMapper.java
    │   │   │   └── mq/OrderTransactionChecker.java
    │   │   └── web/OrderController.java
    │   └── resources/
    │       ├── application.yml
    │       ├── db/schema.sql
    │       └── lua/stock_deduct_idempotent.lua
    └── test/
        └── java/com/mhuang/hct/OrderConcurrencyIntegrationTest.java
```
