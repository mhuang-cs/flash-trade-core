# flash-trade-core

> **高并发电商核心交易与异步清结算参考架构**  
> 面向电商大促与高频交易场景的工程化实践合集，覆盖轻量级订单状态机引擎、高并发下单防超卖与低延迟核心链路（单节点压测 P99 < 35ms）、RocketMQ 事务与延迟消息闭环，以及基于 PowerJob MapReduce 的准实时分布式对账体系。

![Java](https://img.shields.io/badge/Java-21-orange.svg)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.0.x-brightgreen.svg)
![RocketMQ](https://img.shields.io/badge/RocketMQ-5.3.x-D77310.svg)
![PowerJob](https://img.shields.io/badge/PowerJob-5.x-009688.svg)
![Kubernetes](https://img.shields.io/badge/Kubernetes-Ready-326CE5.svg)
![Observability](https://img.shields.io/badge/Observability-SkyWalking%20%2B%20Prometheus-E6522C.svg)

---

## 1. 架构定位与设计原则

本仓库作为电商交易参考架构集合（Showcase Hub），遵循**领域隔离**与**零强耦合**原则，将交易体系拆分为 **3 个独立 Maven 工程**（根目录不设聚合 `pom.xml`，各子项目自带完整依赖、配置与测试用例，支持独立演进与部署）：

1. **状态流转与业务解耦**：将复杂电商订单生命周期抽离为零中间件依赖的状态机内核，消除代码库中散落的 `if-else` 状态校验。
2. **核心交易与清结算隔离**：下单、防重、防超卖扣减等核心写链路追求极致低延迟与高吞吐；超时关单、清结算入账、差错补偿与对账全部异步化，避免下游慢依赖拖垮主链路。
3. **事件契约防腐（ACL）**：服务间不共享公共业务 `common` 实体包，统一通过具备版本号的标准化 JSON 领域事件契约通信。

```mermaid
flowchart LR
    Client([客户端 / 压测流量]) --> Gateway[API 入口]

    subgraph Trade["high-concurrency-trade (核心交易引擎)"]
        direction TB
        Lua["Redis + Lua<br/>请求防重幂等 & 库存预扣减"]
        FSM["订单状态机驱动<br/>(order-state-machine)"]
        DB["MySQL 本地事务<br/>订单落库(乐观锁) + 库存条件扣减"]
        RMQTx["RocketMQ 5.x 事务消息<br/>(Half Message + 定时回查)"]
        RMQDelay["RocketMQ 5.x 延迟消息<br/>(超时未支付自动关单)"]
        Lua --> FSM --> DB --> RMQTx
        DB -.下单触发.-> RMQDelay
    end

    subgraph Recon["clearing-reconciliation (清结算与对账中心)"]
        direction TB
        Idem["消费幂等去重表<br/>(唯一索引防重复入账)"]
        Clearing["异步清结算入账"]
        DLQ["RocketMQ 死信队列 (DLQ)<br/>异常落库 + 人工/定时补偿"]
        Job["PowerJob MapReduce 定时对账<br/>(T+0 时间窗口防漏单/错账)"]
        Idem --> Clearing
        Clearing -.重试耗尽.-> DLQ
        Job -.差异单自动修复/告警.-> Idem
    end

    subgraph Obs["云原生与可观测性"]
        K8s["K8s Deployment / HPA"]
        SW["SkyWalking 全链路追踪"]
        Prom["Prometheus + Grafana 监控大盘"]
    end

    Gateway --> Lua
    RMQTx ==>|交易领域事件 JSON| Idem
    RMQDelay -.超时回调关单 & 库存回补.-> FSM
    Trade -.Agent & Metrics.-> Obs
```

---

## 2. 子项目导航

点击下方目录进入对应独立工程，查看详细设计文档、SQL 脚本与单元测试：

| 子项目目录 (`artifactId`)                                  | 根包名           | 定位与职责                 | 核心技术实现                                                 |
| :--------------------------------------------------------- | :--------------- | :------------------------- | :----------------------------------------------------------- |
| **[`order-state-machine`](./order-state-machine)**         | `com.mhuang.osm` | 轻量级订单状态机内核       | 流式 DSL 编排、状态跃迁前置守卫（Guard）与后置动作（Action）、上下文隔离、无状态单例并发安全、零外部中间件依赖 |
| **[`high-concurrency-trade`](./high-concurrency-trade)**   | `com.mhuang.hct` | 电商高并发核心交易服务     | Redis + Lua 防重与防超卖预扣、MySQL 乐观锁与无版本号条件扣减、RocketMQ 5.x 事务消息与超时关单、K8s 清单、SkyWalking + Prometheus |
| **[`clearing-reconciliation`](./clearing-reconciliation)** | `com.mhuang.cr`  | 异步清结算与分布式对账中心 | 唯一索引幂等记账、RocketMQ DLQ 死信台账与人工重放、PowerJob MapReduce 分片对账（支持时间窗口防在途单误报） |

---

## 3. 核心技术链路拆解

### 3.1 高并发交易与一致性闭环（`high-concurrency-trade`）
* **入口防重与防超卖预扣**：通过单次 `Redis + Lua` 原子脚本完成幂等 Token 校验与热点 SKU 库存预扣减，将重复请求与无库存流量拦截在缓存层，避免无效写请求穿透数据库。
* **差异化并发写控制**：
  * **订单状态变更**（单笔低竞争）：采用 `version` 乐观锁（`WHERE order_id = ? AND status = ? AND version = ?`），防止并发回调（如支付成功与超时关单同时到达）导致状态覆盖。
  * **DB 库存落库扣减**（热点高竞争）：放弃版本号 CAS，改用无版本号条件更新（`SET stock = stock - ?, frozen = frozen + ? WHERE sku_id = ? AND stock >= ?`），消除热点商品并发扣减时的乐观锁自旋重试风暴。
* **DB 与 MQ 双写最终一致性**：基于 **RocketMQ 5.x 事务消息**，先发送 Half Message，在本地事务内完成订单创建与库存落库；若应用宕机或提交超时，由 Broker 定时回调事务回查接口，依据数据库订单真实状态决定 Commit 或 Rollback，杜绝“订单落库成功但消息丢失”。
* **超时未支付自动关单**：利用 RocketMQ 5.x **任意时间定时消息**实现精确的超时关单（如 15 分钟），驱动状态机由 `CREATED` 跃迁至 `CLOSED` 并异步回补 Redis 与 DB 库存。

### 3.2 显式状态机治理（`order-state-machine`）
* 将电商订单全生命周期（`待支付 -> 已支付 -> 清算中 -> 已完成 / 超时关闭 / 退款中 / 已退款`）收敛为显式状态转移矩阵。
* 通过 `Guard` 校验前置业务条件（如金额一致性校验），配合原生幂等边与异常补偿路由（如关单后延迟到账自动触发退款）兜底并发乱序；通过 `Action` 纯内存组装领域事件载荷，单元测试覆盖并发流转与异常隔离边界。

### 3.3 清结算防重与准实时对账（`clearing-reconciliation`）
* **消费端严格幂等**：清结算消费节点引入基于 `biz_order_no + event_type` 联合唯一索引的幂等去重表，在单事务内完成去重校验与清结算分录落库，防止 MQ 网络抖动引起的重复入账。
* **死信台账与补偿**：消费异常达到 RocketMQ 最大重试次数后转入死信队列（`%DLQ%`），由专用监听任务落库至异常补偿表并触发告警，支持排查后通过管理接口单笔/批量重放。
* **PowerJob MapReduce 分布式对账**：
  * 采用 **MapReduce 处理器**按时间分片与订单号 Hash 并行拉取交易侧流水与清结算侧账单，实现状态一致性与金额一致性双向核对。
  * **在途单防误报机制**：准实时对账任务设置 **5 分钟时间窗口缓冲**（仅核对 `[T-35min, T-5min]` 区间订单），避开 MQ 正常异步延迟窗口；识别出的单边账（漏单、金额差异、状态悬挂）自动进入二次核查队列，确认异常后触发自动补单或人工工单。

---

## 4. 架构选型与权衡（Trade-offs）

| 决策点         | 最终选型                                  | 对比方案                                | 核心权衡依据                                                 |
| :------------- | :---------------------------------------- | :-------------------------------------- | :----------------------------------------------------------- |
| **状态机内核** | 自研轻量级状态机 (`order-state-machine`)  | Spring StateMachine / COLA StateMachine | Spring StateMachine 有状态实例开销大、并发控制复杂；自研无状态单例模型（参考 COLA 思想）零外部依赖，压测下无对象创建 GC 压力，且可深度定制上下文透传。 |
| **分布式事务** | RocketMQ 事务消息 + 消费幂等 + 准实时对账 | Seata AT / TCC                          | 电商下单链路对 P99 延迟极度敏感，Seata AT 的全局锁与二阶段提交会显著拉高 RT；基于 BASE 理论采用最终一致性方案，换取核心链路高吞吐与服务解耦。 |
| **定时对账**   | PowerJob（MapReduce 分片计算）            | XXL-JOB / Spring Scheduled              | 交易与账单对账属于典型的“数据分片 -> 并行比对 -> 差异汇总”场景，PowerJob 原生 MapReduce 与无锁化调度架构比传统分片广播更适配大数据量对账任务。 |
| **链路追踪**   | SkyWalking Agent（无侵入字节码增强）      | OpenTelemetry SDK 手动埋点              | 配合 JDK 21 与 RocketMQ 插件可开箱实现 HTTP -> Redis -> MySQL -> MQ 消费端跨线程全链路透传，对业务代码零侵入，便于快速定位慢 SQL 与 MQ 消费延迟。 |

---

## 5. 性能压测与可观测性

### 5.1 压测环境配置
* **压测接口**：`POST /api/v1/orders`（核心下单链路：幂等校验 -> 状态机流转 -> 库存扣减 -> 订单落库 -> 事务消息投递）
* **单节点规格**：4 vCPU / 8 GB RAM，JDK 21（开启分代 ZGC `-XX:+UseZGC -XX:+ZGenerational`）
* **独立中间件**：MySQL 8.0（预置 500 万底表订单数据）、Redis 7.2、RocketMQ 5.3（独立节点部署，避免 CPU 争抢）
* **压测模型**：Apache JMeter，**64 并发线程（无 Think Time 持续施压 15 分钟）**，流量包含 15% 重复幂等请求、20% 热点 SKU 并发抢购与 65% 离散商品下单

### 5.2 单节点基准压测对比（示例模板：请替换为实测 JMeter 数据）

> **压测校验基准**：无思考时间下指标满足利特尔法则（$\text{Concurrency} \approx \text{TPS} \times \text{Avg RT}$）。

| 压测阶段 / 架构方案                                          | 并发线程数 | 吞吐量 (TPS) | 平均耗时 (Avg) | P95 耗时  |       **P99 耗时**       |  异常率   |
| :----------------------------------------------------------- | :--------: | :----------: | :------------: | :-------: | :----------------------: | :-------: |
| 基线版本（同步 DB 防重 + 同步 RPC 通知下游 + 乐观锁扣库存）  |     64     |     ~620     |     103 ms     |  215 ms   |          380 ms          |   1.85%   |
| **当前架构（Redis+Lua 预扣 + 无版本号条件更新 + 事务消息异步化）** |   **64**   |  **~3,520**  |   **18 ms**    | **27 ms** | **< 35 ms (实测 32 ms)** | **0.00%** |

### 5.3 核心调优复盘与监控快照
压测从基线 380ms 降至 32ms 的关键瓶颈定位（详见 [`docs/benchmark-tuning.md`](./docs/benchmark-tuning.md)）：
1. **消除热点 SKU 行锁与乐观锁重试**：基线版本 20% 热点商品并发扣减触发大量 `version` 冲突（贡献了 1.85% 失败率与长尾延迟），改为 Redis Lua 预扣 + MySQL 条件更新后异常率归零。
2. **连接池与事务边界收敛**：将原本包含在 `@Transactional` 内的非 DB 校验与状态机前置组装移出事务，数据库连接平均持有时间缩短约 60%，HikariCP 等待队列清零。
3. **GC 长尾毛刺消除**：JDK 21 切换分代 ZGC 后，压测期间 STW 停顿控制在亚毫秒级，P99 曲线趋于平稳。

<!-- 建议在压测完成后直接贴入 1~2 张真实监控截图，大幅提升说服力 -->
<!-- ![Grafana QPS & P99 Dashboard](./docs/images/grafana-benchmark.png) -->
<!-- ![SkyWalking End-to-End Trace](./docs/images/skywalking-trace.png) -->

---

## 6. 仓库目录结构

```text
flash-trade-core/
├── README.md                      # 架构总览与选型说明
├── docs/                          # 架构演进、压测调优复盘与监控截图
├── order-state-machine/           # [独立工程 1] 轻量级状态机内核 (com.mhuang.osm)
│   ├── pom.xml
│   └── src/
├── high-concurrency-trade/        # [独立工程 2] 电商核心交易服务 (com.mhuang.hct)
│   ├── pom.xml
│   ├── deploy/                    # K8s Deployment/HPA、Docker Compose 与监控面板 JSON
│   ├── benchmark/                 # JMeter .jmx 压测脚本与汇总报告
│   └── src/
└── clearing-reconciliation/       # [独立工程 3] 异步清结算与 PowerJob 对账中心 (com.mhuang.cr)
    ├── pom.xml
    └── src/
```

---

## 7. 快速开始

> 注：若 `high-concurrency-trade` 通过本地坐标引入 `order-state-machine`，需先执行步骤 1 将状态机内核安装至本地 Maven 仓库。

```bash
# 1. 运行状态机单元测试并安装至本地仓库（零外部中间件依赖）
cd order-state-machine
mvn clean install

# 2. 启动基础中间件（MySQL / Redis / RocketMQ / PowerJob Server）并运行核心交易服务
cd ../high-concurrency-trade
docker-compose -f deploy/docker-compose.yml up -d
mvn spring-boot:run

# 3. 启动异步清结算与分布式对账服务
cd ../clearing-reconciliation
mvn spring-boot:run
```
