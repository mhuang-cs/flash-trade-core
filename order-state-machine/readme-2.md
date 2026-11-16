# 01: 高并发订单状态机内核（order-state-machine）GC 抖动、跨单串扰排查与无状态重构实录

> **项目定位**：本文档为 `flash-trade-core` 仿生产电商交易参考架构的独立子工程 1（`com.mhuang.osm`），基于 **Java 21 / Maven 3.9+** 构建，聚焦**纯内存无状态状态机内核**的架构设计与 JMH 微基准验证。全链路 64 并发下单压测（`P99 < 35 ms`）与同订单数据库乐观锁并发控制由上游 [`high-concurrency-trade`](../high-concurrency-trade) 承接，异步入账与单边账兜底由 [`clearing-reconciliation`](../clearing-reconciliation) 承接。

| 维度 | 摘要 |
| :--- | :--- |
| **核心痛点** | 高并发交易压测与复现实验中，传统有状态状态机（每请求新建实例图）导致高频对象分配与 Young GC 停顿毛刺；引入对象池复用后，又引发锁竞争阻塞及 `Action` 异常未清理导致的**跨订单脏状态串扰**（订单 A 状态泄漏至订单 B）。 |
| **根本原因** | 将“静态不变的状态转移拓扑”与“动态瞬态的订单实例状态”强耦合在有状态对象实例中；同时缺乏显式的幂等语义与延迟到账补偿边，导致上游交易服务难以区分“重复回调幂等跳过”与“非法状态跃迁”。 |
| **最终收益** | 重构为零外部运行时依赖、不可变转移矩阵的纯 Java 21 无状态单例内核 `order-state-machine`：运行期纯只读无锁 $O(1)$ 路由，支持启动期拓扑 Fail-Fast 校验（歧义边与遮蔽边拦截）、确定性 Mermaid 状态图导出、幂等与关单后延迟到账补偿语义；16 线程 JMH 实测平均耗时 **`223.4 ns/op`**（较池化加锁提速 **8.3×**、P99 尾延迟降低 **99.3%**），单次堆分配 **`200.0 B/op`**（较每请求重建降低 **81.3%**），彻底消除跨单状态串扰并可与上游 MySQL 乐观锁无缝协同。 |

---

## 1. 架构职责边界（与总仓库协同视图）

为避免“用纯内存状态机解决分布式并发写冲突”的架构误区，`flash-trade-core` 将订单流转的一致性拆解为三层协同：

| 工程模块 | 职责边界 | 解决的核心问题 |
| :--- | :--- | :--- |
| **`order-state-machine`（本工程）** | 纯内存规则校验、转移矩阵编排、上下文隔离、返回不可变流转结果快照 | 消除引擎层 GC 分配风暴、消除池化锁竞争与**跨订单脏状态泄漏**、统一区分**合法流转 / 幂等忽略 / 守卫拒绝 / 路径非法** |
| **`high-concurrency-trade`** | 入口 Redis+Lua 防重预扣、MySQL `version` 乐观锁更新、状态审计表落库、RocketMQ 5.x 事务消息与超时关单 | 解决**同一笔订单**支付回调与超时关单并发到达的分布式写覆盖问题；保障 DB 落库与 MQ 事件双写一致；承接 64 并发全链路 JMeter 压测 |
| **`clearing-reconciliation`** | 唯一索引幂等清结算、`%DLQ%` 死信补偿、PowerJob MapReduce 准实时时间窗口对账 | 兜底极端网络异常引发的单边账（如已扣款但关单未及时退款），实现财务级最终一致性 |

```mermaid
flowchart LR
    subgraph HCT["high-concurrency-trade (核心交易服务)"]
        direction TB
        Req["支付回调 / 超时关单请求"] --> Load["查 DB 当前订单状态与 version"]
        Load --> CallOSM["调用 order-state-machine 无状态单例"]
        CallOSM --> Switch{"判断 TransitionStatus"}
        Switch -->|"ACCEPTED"| DB["MySQL 乐观锁更新 + 写审计日志表<br/>WHERE order_id=? AND status=? AND version=?"]
        Switch -->|"IDEMPOTENT_IGNORED"| Ack["幂等直接返回 ACK（不报异常告警）"]
        Switch -->|"GUARD_REJECTED / TRANSITION_NOT_FOUND"| Reject["记录风控/拒绝日志并按业务策略处理"]
        DB -->|"affectedRows == 0"| Conflict["同订单并发冲突：回滚并重试或走补偿"]
        DB -->|"affectedRows == 1"| RMQ["RocketMQ 5.x 事务消息提交领域事件"]
    end

    subgraph OSM["order-state-machine (本工程：零中间件依赖)"]
        direction TB
        Matrix["不可变只读转移矩阵<br/>(启动期 Fail-Fast 校验)"] --> Guard["Guard 前置守卫"]
        Guard --> Action["纯内存 Action（组装领域事件载荷）"]
        Action --> Result["不可变 TransitionResult 快照"]
    end

    CallOSM -.->|"传入(sourceState, event, OrderContext)"| Matrix
    Result -.->|"零共享状态返回"| Switch
```

---

## 2. 问题背景与快速运行

### 2.1 真实电商常见踩坑原型

1. **每请求构建有状态机实例**：每次订单状态流转都需实例化状态图、扩展状态容器（`ExtendedState`）、拦截器与监听器链，高并发下持续产生大量短生命周期对象，显著拉高 TLAB 分配速率与 Young GC 停顿毛刺。
2. **引入对象池（Pool）或 `ThreadLocal` 复用实例**：
   - 池槽位受限时触发激烈锁竞争，拉长 P99 尾延迟；
   - 一旦某笔订单的 `Action` 在执行中途抛出异常、未能彻底清理 `currentState` 与 `extendedState` 就归还池中（或残留在线程变量中），下一笔**完全不同的订单**复用该实例时便会读到脏状态，引发**跨订单状态串扰**；
   - 在 Java 21 虚拟线程（Virtual Threads）场景下，依赖 `ThreadLocal` 缓存重型状态机实例更会造成严重的内存膨胀。

### 2.2 构建与基准验证命令

核心运行时严格保持**零外部依赖**（纯 Java 21），仅在 `test` 作用域引入 JUnit 5 与 JMH 1.37（详见 [`pom.xml`](./pom.xml) 与 [`Makefile`](./Makefile)）：

```bash
# 1. 运行全量单元测试并安装至本地 Maven 仓库（含 64 并发跨单零串扰 & 异常脏状态对照验证）
mvn clean install

# 2. 运行 JMH 16 线程并发微基准并挂载 GC 分配剖析器（-prof gc）
make jmh
```

---

## 3. 核心架构设计与关键实现

### 3.1 技术选型 Trade-off 对比

本工程沿**范式维度（有状态 vs. 无状态）**与**实现维度（开源 COLA vs. 交易域定制内核）**逐层收敛决策：

| 评估维度 | Spring StateMachine（每请求新建） | 对象池化有状态机（池化复用） | 阿里 COLA StateMachine（开源无状态） | 自研 `order-state-machine`（最终选型） |
| :--- | :--- | :--- | :--- | :--- |
| **并发模型与内存结构** | 有状态实例，每请求构建状态图与拦截器链，高频短命对象分配 | 固定池 + 锁串行化借还，高并发下锁排队拉长尾延迟 | 无状态单例（基于 `ConcurrentHashMap` / `HashMap`），线程安全、高并发友好 | **无状态单例 + `Map.copyOf`/`List.copyOf` 深度冻结只读矩阵，满足 JMM 安全发布、纯无锁** |
| **外部依赖** | 重度绑定 Spring 容器与 Reactor | 依赖对象池组件及生命周期管理 | 轻量无 Spring 绑定，但需引入三方组件依赖与版本 BOM 对齐 | **零外部运行时依赖（纯 Java 21），核心链路 100% 源码可控** |
| **跨订单状态隔离** | 依赖每次新建实例隔离，TLAB 分配速率高、触发 Young GC 毛刺 | 异常未清理极易导致上一笔订单残留状态污染下一笔订单 | 状态外置，上下文经方法栈透传，无跨单串扰 | **状态外置，请求级栈隔离上下文透传，天然零串扰** |
| **返回值与电商边界语义** | 偏重通用工作流，状态判别与异常映射需二次封装 | 需手动处理状态重置与异常回滚 | `fireEvent` 仅返回目标状态 `S`；未命中或条件不满足默认调用 `FailCallback` 并静默返回原态，无原生幂等边 | **返回不可变 `TransitionResult` 快照，原生区分 `ACCEPTED` / `IDEMPOTENT_IGNORED` / `GUARD_REJECTED`（含拒绝原因）/ `TRANSITION_NOT_FOUND`，内置延迟到账补偿边** |
| **启动期静态校验** | 配置繁琐，多路径冲突往往在运行期暴露 | 缺乏静态拓扑校验 | 仅拦截“完全相同转移动作”重复注册；按插入顺序线性匹配，无法拦截“无 Guard 边遮蔽后续条件边” | **启动期 Fail-Fast 静态校验：拦截多条无 Guard 歧义边与无 Guard 边遮蔽后续条件边的死代码** |
| **可视化与可观测性** | 图形导出配置复杂，文档与代码易脱节 | 缺乏原生图导出能力 | 支持导出 PlantUML（迭代顺序受哈希分布影响） | **按名称显式排序的确定性 Mermaid 导出，可直接嵌入 Markdown 且 Git Diff 零抖动** |

#### 架构边界与显式取舍（Explicit Non-Goals）

为守住核心资金交易链路的确定性与资损底线，本引擎刻意定位为“静态平面状态机”，明确**不支持**以下特性：

1. **不支持配置中心动态热更新拓扑**：订单状态变更强耦合 DB 字段、对账口径与下游事件消费，热改连线易导致在途订单沦为“孤儿单”；资金主链路必须严格走 Git 版本管理与灰度发布（若需多版本共存，可在 `StateMachineFactory` 外层按 `machineId + version` 做整图原子替换）。
2. **不支持嵌套子状态（Hierarchical）与并行分支（Parallel）**：上游乐观锁依赖单状态标量（`WHERE order_id=? AND status=? AND version=?`）。面对支付后并行推进发货、开票、售后等诉求，应按限界上下文拆分为多个独立的平面状态机（各自注册不同 `machineId`），通过 RocketMQ 5.x 领域事件异步解耦。

### 3.2 电商订单生命周期状态图（含幂等与延迟到账补偿）

内建参考拓扑显式覆盖两类高频交易异常边界：

1. **重复回调幂等（`IDEMPOTENT`）**：已支付（`PAID`）再收 `PAY_SUCCESS` 或已关闭（`CLOSED`）再收 `TIMEOUT_CLOSE`，短路返回 `IDEMPOTENT_IGNORED`，消除误告警风暴。
2. **关单后延迟到账补偿（`CLOSED -> REFUNDING`）**：订单刚超时关闭，第三方支付渠道延迟回调扣款成功且金额校验通过时，自动流转至 `REFUNDING` 驱动上游发起原路退款，防止单边账资损。

```mermaid
stateDiagram-v2
    [*] --> CREATED : 下单创建
    CREATED --> CREATED : AUDIT_MARK (内部流转)
    CREATED --> PAID : PAY_SUCCESS [Guard 金额校验]
    CREATED --> CLOSED : TIMEOUT_CLOSE (超时关单)
    PAID --> PAID : PAY_SUCCESS (幂等忽略)
    CLOSED --> CLOSED : TIMEOUT_CLOSE (幂等忽略)
    CLOSED --> REFUNDING : PAY_SUCCESS [Guard 金额校验 / 关单后延迟到账自动退款补偿]
    PAID --> SETTLING : START_SETTLE
    SETTLING --> COMPLETED : SETTLE_SUCCESS
    PAID --> REFUNDING : APPLY_REFUND
    SETTLING --> REFUNDING : APPLY_REFUND
    COMPLETED --> REFUNDING : APPLY_REFUND
    REFUNDING --> REFUNDED : REFUND_SUCCESS
    REFUNDED --> [*]
```

### 3.3 核心设计片段

#### 1. 无状态只读路由与幂等短路（[`DefaultStateMachine.java`](./src/main/java/com/mhuang/osm/core/DefaultStateMachine.java)）

```java
@Override
public TransitionResult<S, E> fireEvent(S sourceState, E event, C context) {
    Map<E, List<Transition<S, E, C>>> eventMap = transitionMatrix.get(sourceState);
    List<Transition<S, E, C>> candidates = (eventMap == null) ? null : eventMap.get(event);
    if (candidates == null || candidates.isEmpty()) {
        return TransitionResult.notFound(sourceState, event);
    }

    TransitionResult<S, E> lastRejection = null;
    for (Transition<S, E, C> transition : candidates) {
        if (transition.guard() == null || transition.guard().test(context)) {
            if (transition.type() == TransitionType.IDEMPOTENT) {
                return TransitionResult.idempotent(sourceState, event); // 幂等边短路跳过 Action
            }
            if (transition.action() != null) {
                // 纯内存载荷组装，不吞没 RuntimeException，交由上游事务统一回滚且自身零脏状态
                transition.action().execute(transition.source(), transition.target(), event, context);
            }
            return TransitionResult.accepted(sourceState, transition.target(), event);
        }
        lastRejection = TransitionResult.guardRejected(sourceState, event, transition.guard().rejectReason(context));
    }
    return lastRejection != null ? lastRejection : TransitionResult.notFound(sourceState, event);
}
```

#### 2. 启动期拓扑 Fail-Fast 静态校验（[`StateMachineBuilder.java`](./src/main/java/com/mhuang/osm/builder/StateMachineBuilder.java)）

```java
private void validateCandidates(S source, E event, List<Transition<S, E, C>> candidates) {
    int unguardedIndex = -1;
    for (int i = 0; i < candidates.size(); i++) {
        if (candidates.get(i).guard() == null) {
            if (unguardedIndex != -1) {
                throw new IllegalStateException("Ambiguous unguarded transitions for source=" + source + ", event=" + event);
            }
            unguardedIndex = i;
        }
    }
    // 禁止无 Guard 默认兜底边排在带 Guard 条件边之前，防止后续条件边沦为无法触达的死代码
    if (unguardedIndex != -1 && unguardedIndex < candidates.size() - 1) {
        throw new IllegalStateException("Unguarded fallback shadows guarded transitions for source=" + source + ", event=" + event);
    }
}
```

#### 3. 流式 DSL 编排示例（[`OrderStateMachineConfig.java`](./src/main/java/com/mhuang/osm/order/OrderStateMachineConfig.java)）

```java
StateMachineBuilder.<OrderState, OrderEvent, OrderContext>create()
        // 1. 正常支付流转（带实付金额防篡改 Guard）
        .externalTransition().from(OrderState.CREATED).to(OrderState.PAID).on(OrderEvent.PAY_SUCCESS)
        .when(paymentAmountGuard)
        .perform((from, to, event, ctx) -> ctx.emitDomainEvent("ORDER_PAID:" + ctx.getOrderId()))
        // 2. 重复回调原生幂等边 -> 命中即返回 IDEMPOTENT_IGNORED
        .idempotentTransition().within(OrderState.PAID).on(OrderEvent.PAY_SUCCESS)
        .idempotentTransition().within(OrderState.CLOSED).on(OrderEvent.TIMEOUT_CLOSE)
        // 3. 异常补偿边：关单后延迟收到扣款成功回调 -> 自动流转 REFUNDING 触发原路退款
        .externalTransition().from(OrderState.CLOSED).to(OrderState.REFUNDING).on(OrderEvent.PAY_SUCCESS)
        .when(paymentAmountGuard)
        .perform((from, to, event, ctx) -> ctx.emitDomainEvent("ORDER_LATE_PAY_AUTO_REFUND:" + ctx.getOrderId()))
        .build(ORDER_MACHINE_ID);
```

### 3.4 上游交易服务集成范式（与 MySQL 乐观锁协同）

上游 `high-concurrency-trade` 先完成纯内存状态机路由与领域事件载荷组装（不占用 DB 事务连接），仅在 `ACCEPTED` 时发起 RocketMQ 5.x Half Message，并在本地事务回调内原子执行乐观锁更新与审计落库：

```java
TransitionResult<OrderState, OrderEvent> res =
        OrderStateMachineConfig.getOrBuild().fireEvent(order.getStatus(), OrderEvent.PAY_SUCCESS, ctx);

switch (res.status()) {
    case ACCEPTED -> rocketMQProducer.sendMessageInTransaction(ctx.getEmittedDomainEvents(), () -> {
        int rows = orderMapper.updateStatusWithVersion(orderId, res.fromState(), res.targetState(), order.getVersion());
        if (rows == 0) {
            throw new OptimisticLockConflictException("Concurrent order mutation: " + orderId);
        }
        stateLogMapper.insertAuditLog(orderId, res);
        return LocalTransactionState.COMMIT;
    });
    case IDEMPOTENT_IGNORED -> log.info("Duplicate callback ignored: {}", res.message()); // 直接返回渠道 ACK
    case GUARD_REJECTED, TRANSITION_NOT_FOUND -> log.warn("Transition rejected: {}", res.message());
}
```

---

## 4. 测试验证与 JMH 微基准剖析

### 4.1 单元测试与跨单脏状态隔离验证（[`OrderStateMachineTest.java`](./src/test/java/com/mhuang/osm/OrderStateMachineTest.java)）

测试套件覆盖 5 大核心边界，并通过对照基线 [`LegacyPooledOrderMachine.java`](./src/test/java/com/mhuang/osm/benchmark/LegacyPooledOrderMachine.java) 真实复现了“池化有状态机在 `Action` 抛异常后将脏状态 `PAID` 泄漏至下一笔订单”的线上故障，同时验证本内核在同等异常及 **64 线程 × 20,000 次迭代（共 128 万次并发流转）** 下的零串扰特性：

- 正向/逆向完整生命周期与内部流转（`AUDIT_MARK`）
- 幂等忽略（`IDEMPOTENT_IGNORED`）、关单后延迟到账补偿（`CLOSED -> REFUNDING`）、金额守卫拒绝（`GUARD_REJECTED`）
- 启动期歧义边/遮蔽边 Fail-Fast 拦截与确定性 `toMermaid()` 导出校验
- 旧池化基线跨单脏状态泄漏复现 vs. 本内核异常零污染对照
- 64 并发线程高强度跨订单零状态串扰压测

<!-- 建议补充 mvn test 或 IDEA 单测全绿截图，放入 assets/ 后取消注释 -->
<!-- ![mvn test 单元测试全绿截图](assets/mvn-test-passed.png) -->

### 4.2 JMH 纯引擎等价工作负载微基准（[`StateMachineJmhBenchmark.java`](./src/test/java/com/mhuang/osm/benchmark/StateMachineJmhBenchmark.java)）

三个 `@Benchmark` 方法执行**完全等价的业务负载**（构造 `OrderContext`、`BigDecimal.compareTo` 金额校验、组装领域事件并返回 `TransitionResult`），在 **MacBook Air / Zulu OpenJDK 21.0.13 LTS / 16 线程 / JMH 1.37 / `-prof gc`** 下实测结果如下：

> **统计口径**：本表仅衡量**纯状态机引擎自身**的路由延迟与堆分配开销（无 DB/网络 I/O）；全链路 64 并发压测指标（基线 `~380 ms` 降至 `32 ms`）见上游 [`high-concurrency-trade`](../high-concurrency-trade)。

| JMH 评测方案（16 线程并发 / JMH 1.37） | 平均耗时 `avgt` (`ns/op`) | P50 耗时 `sample` (`ns/op`) | P99 耗时 `sample` (`ns/op`) | 单次调用堆分配 `gc.alloc.rate.norm` (`B/op`) | 线程锁竞争与跨单风险 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| 对照组 1：每请求重建状态图与扩展容器 | `1,134.55 ± 260.75` | `375.0` | `1,374.0` | `1,071.48 ± 0.78` | 无锁，但产生 5.36× 堆分配（随拓扑线性放大），引发高频 Young GC |
| 对照组 2：有状态实例加锁复用（Pool 模式） | `1,860.76 ± 68.18` | `83.0` | **`159,232.0`** *(159.2 µs)* | `264.31 ± 0.03` | 严重锁排队毛刺；`Action` 异常未清理即发生跨订单脏状态泄漏 |
| **实验组：`order-state-machine` 无状态单例** | **`223.40 ± 49.47`** | **`125.0`** | **`1,082.0`** *(1.08 µs)* | **`200.00 ± 0.004`** | **零锁、零共享状态、跨订单零串扰** |

#### 核心性能收益与 GC 指标防误读说明

1. **延迟与尾延迟表现**：16 线程并发下无状态单例平均耗时 **`223.4 ns/op`**，较“每请求重建”提速 **5.08×（延迟降低 80.3%）**，较“池化加锁”提速 **8.33×（延迟降低 88.0%）**；池化方案在锁争抢下 P99 恶化至 **`159.2 µs`**，无状态单例 P99 稳定在 **`1.08 µs`**，**尾延迟直降 99.3%（相差约 147 倍）**。
2. **引擎路由零额外堆分配**：单次调用恒定分配 **`200.0 B/op`**（全数来自等价业务对象 `OrderContext`、事件 `String` 与 `TransitionResult`），较“每请求重建（`1,071.5 B/op`）”**降低 81.3%**。
3. **为何截图中无状态单例的累计 `gc.count`（335 次）略高于每请求重建（298 次）？**
   - JMH 在固定时长（15s）内全力跑满吞吐，无状态单例总执行次数是重建组的 **5.08 倍**，单位时间总分配速率相近（`13.69 GB/s` vs. `14.45 GB/s`）；线上系统 QPS 由外部流量决定，评估真实 GC 压力应看**等 QPS 下的归一化指标 `gc.alloc.rate.norm`（`B/op`）**——以 10 万 QPS 为例，无状态单例每秒仅分配 `20 MB`，而重建方案高达 `107 MB`。

![本地 make jmh 实测输出截图](assets/image-20261201132925967.png)
*图 4-1：本地执行 `make jmh`（Zulu OpenJDK 21.0.13 + `-prof gc`）输出实测记录（`avgt` 行统计平均耗时与归一化堆分配，`sample` 行统计 P50/P99 分位尾延迟）*

---

## 5. 附录：工程目录结构

```text
order-state-machine/
├── assets/                                                 # JMH 与单测实测截图
├── Makefile                                                # 一键构建与 JMH + GC Profiler 脚本
├── README.md
├── pom.xml                                                 # 独立 Maven 配置（Java 21，运行时零外部依赖）
└── src/
    ├── main/java/com/mhuang/osm/
    │   ├── builder/
    │   │   └── StateMachineBuilder.java                    # 流式 DSL、幂等边声明、Fail-Fast 静态校验与矩阵冻结
    │   ├── core/
    │   │   ├── Action.java                                 # 纯内存后置动作契约与异常透传边界
    │   │   ├── DefaultStateMachine.java                    # 无状态只读 O(1) 状态机内核 + 确定性 Mermaid 导出
    │   │   ├── Guard.java                                  # 前置守卫契约
    │   │   ├── StateMachine.java                           # 状态机核心抽象接口
    │   │   ├── StateMachineFactory.java                    # 按 machineId 管理的全局单例注册工厂
    │   │   ├── Transition.java                             # 不可变状态跃迁 Record 定义
    │   │   ├── TransitionResult.java                       # 不可变流转快照 Record（可供上游审计落库）
    │   │   ├── TransitionStatus.java                       # ACCEPTED / IDEMPOTENT_IGNORED / GUARD_REJECTED / TRANSITION_NOT_FOUND
    │   │   └── TransitionType.java                         # EXTERNAL / INTERNAL / IDEMPOTENT
    │   └── order/
    │       ├── OrderContext.java                           # 请求级隔离的订单透传上下文
    │       ├── OrderEvent.java                             # 电商订单事件枚举
    │       ├── OrderState.java                             # 电商订单生命周期状态枚举
    │       └── OrderStateMachineConfig.java                # 电商订单参考状态机装配入口（含幂等与延迟到账补偿边）
    └── test/java/com/mhuang/osm/
        ├── OrderStateMachineTest.java                      # 生命周期/幂等/延迟退款补偿/Fail-Fast/脏状态对照/64并发单测
        └── benchmark/
            ├── LegacyPooledOrderMachine.java               # 池化有状态机锁竞争与异常脏状态泄漏对照基线
            └── StateMachineJmhBenchmark.java               # JMH + GC Profiler 等价负载微基准测试
```