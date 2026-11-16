# 01: 高并发订单状态机内核（order-state-machine）GC 抖动、跨单串扰排查与无状态重构实录

> **项目定位**：本文档为 `flash-trade-core` 仿生产电商交易参考架构的独立子工程 1（`com.mhuang.osm`），聚焦**纯内存无状态状态机内核**的架构设计与 JMH 微基准验证。全链路 64 并发下单压测（`P99 < 35 ms`）与同订单数据库乐观锁并发控制由上游 [`high-concurrency-trade`](../high-concurrency-trade) 承接，异步入账与单边账兜底由 [`clearing-reconciliation`](../clearing-reconciliation) 承接。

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
        Switch -->|"GUARD_REJECTED / NOT_FOUND"| Reject["记录风控/拒绝日志并按业务策略处理"]
        DB -->|"affectedRows == 0"| Conflict["同订单并发冲突：回滚并重试或走补偿"]
        DB -->|"affectedRows == 1"| RMQ["RocketMQ 5.x 事务消息投递领域事件"]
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

## 2. 问题背景与故障复现

### 2.1 真实电商常见踩坑原型

在 Java 电商订单系统演进中，引入有状态状态机框架（如早期直接按请求构建 Spring StateMachine 实例）常面临两难困境：

1. **每请求构建有状态机实例**：每次订单状态流转都需实例化状态图、扩展状态容器（`ExtendedState`）、拦截器与监听器链，高并发下持续产生大量短生命周期对象，显著拉高 TLAB 分配速率与 Young GC 停顿毛刺。
2. **引入对象池（Pool）或 `ThreadLocal` 复用实例**：
   - 池槽位受限时触发激烈锁竞争，拉长 P99 尾延迟；
   - 一旦某笔订单的 `Action` 在执行中途抛出异常、未能彻底清理 `currentState` 与 `extendedState` 就归还池中（或残留在线程变量中），下一笔**完全不同的订单**复用该实例时便会读到脏状态，引发**跨订单状态串扰**；
   - 在 Java 21 虚拟线程（Virtual Threads）场景下，依赖 `ThreadLocal` 缓存重型状态机实例更会造成严重的内存膨胀。

### 2.2 本地复现环境与独立 `pom.xml`

`order-state-machine` 的运行时严格保持**零外部依赖**（纯 Java 21）。仅在 `test` 作用域引入 JUnit 5 与 JMH（Java Microbenchmark Harness），确保打包产出的核心 JAR 极致轻量，同时提供 100% 可复现的引擎微基准与 GC 分配剖析能力。

#### 本地 CLI 检查

```bash
java -version   # 确认输出 openjdk version "21.x"
mvn -version    # 确认输出 Apache Maven 3.9.x
```

#### `pom.xml`（运行时零依赖 + 测试域 JMH 微基准）

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.mhuang</groupId>
    <artifactId>order-state-machine</artifactId>
    <version>1.0.0-SNAPSHOT</version>
    <packaging>jar</packaging>

    <properties>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <junit.version>5.11.3</junit.version>
        <jmh.version>1.37</jmh.version>
    </properties>

    <dependencies>
        <!-- 核心运行时零外部依赖；以下依赖仅限于 test 作用域 -->
        <dependency>
            <groupId>org.junit.jupiter</groupId>
            <artifactId>junit-jupiter</artifactId>
            <version>${junit.version}</version>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.openjdk.jmh</groupId>
            <artifactId>jmh-core</artifactId>
            <version>${jmh.version}</version>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.openjdk.jmh</groupId>
            <artifactId>jmh-generator-annprocess</artifactId>
            <version>${jmh.version}</version>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-compiler-plugin</artifactId>
                <version>3.13.0</version>
                <configuration>
                    <release>21</release>
                </configuration>
            </plugin>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-surefire-plugin</artifactId>
                <version>3.5.2</version>
            </plugin>
        </plugins>
    </build>
</project>
```

#### `Makefile`（单测验收与 JMH + GC Profiler 微基准）

```makefile
.PHONY: install test jmh

install:
	mvn clean install

test:
	mvn clean test

# 运行 JMH 微基准并挂载 GC 分配剖析器（适用于 macOS / Linux；输出 ns/op 平均耗时、P99 采样与 B/op 内存分配）
jmh:
	mvn test-compile
	java -cp "$$(mvn dependency:build-classpath -Dmdep.outputFile=/dev/stdout -q -DincludeScope=test):target/classes:target/test-classes" \
		org.openjdk.jmh.Main com.mhuang.osm.benchmark.StateMachineJmhBenchmark -prof gc
```

---

## 3. 核心架构设计与代码实现

### 3.1 技术选型 Trade-off 对比

本工程的选型论证沿**四步架构决策漏斗**逐层收敛，覆盖两个正交评估维度：

1. **范式维度（有状态 vs. 无状态）**：保留 `Spring StateMachine`（每请求新建）与 `对象池化有状态机`（池化复用）两列基线，完整还原工程演进中“每请求新建（GC 风暴）→ 打补丁上对象池（锁竞争 + 异常脏状态跨单串扰）”的真实排障轨迹，直接呼应第 2.1 节故障根因与第 4 节对照实验，从根本上证伪有状态模型在高并发交易链路中的可行性。
2. **实现维度（通用开源无状态组件 vs. 交易域定制内核）**：引入业内最具代表性的轻量级无状态组件 **阿里 COLA StateMachine** 同台对比，在承认其无状态并发性能的前提下，从结果契约粒度、幂等一等语义、启动期拓扑防呆与供应链纯净度四个层面，论证核心资金交易链路自研极简内核的必要性。

| 评估维度 | Spring StateMachine（每请求新建） | 对象池化有状态机（池化复用） | 阿里 COLA StateMachine（开源无状态） | 自研 `order-state-machine`（最终选型） |
| :--- | :--- | :--- | :--- | :--- |
| **并发模型与内存结构** | 有状态实例，每请求构建状态图与拦截器链，高频短命对象分配 | 固定池 + 锁串行化借还，高并发下锁排队拉长尾延迟 | 无状态单例（基于 `ConcurrentHashMap` / `HashMap`），线程安全、高并发友好 | **无状态单例 + `Map.copyOf`/`List.copyOf` 深度冻结只读矩阵，满足 JMM 安全发布、纯无锁** |
| **外部依赖** | 重度绑定 Spring 容器与 Reactor | 依赖对象池组件及生命周期管理 | 轻量无 Spring 绑定，但需引入三方组件依赖与版本 BOM 对齐 | **零外部运行时依赖（纯 Java 21），核心链路 100% 源码可控** |
| **跨订单状态隔离** | 依赖每次新建实例隔离，TLAB 分配速率高、触发 Young GC 毛刺 | 异常未清理极易导致上一笔订单残留状态污染下一笔订单 | 状态外置，上下文经方法栈透传，无跨单串扰 | **状态外置，请求级栈隔离上下文透传，天然零串扰** |
| **返回值与电商边界语义** | 偏重通用工作流，状态判别与异常映射需二次封装 | 需手动处理状态重置与异常回滚 | `fireEvent` 仅返回目标状态 `S`；未命中或条件不满足默认调用 `FailCallback` 并静默返回原态（需侵入 `Context` 或抛异常区分原因），无原生幂等边 | **返回不可变 `TransitionResult` 快照，原生区分 `ACCEPTED` / `IDEMPOTENT_IGNORED` / `GUARD_REJECTED`（含拒绝原因）/ `NOT_FOUND`，内置延迟到账补偿边** |
| **启动期静态校验** | 配置繁琐，多路径冲突往往在运行期暴露 | 缺乏静态拓扑校验 | 仅拦截“完全相同转移动作”重复注册；按插入顺序线性匹配，无法拦截“无 Guard 边遮蔽后续条件边” | **启动期 Fail-Fast 静态校验：拦截多条无 Guard 歧义边与无 Guard 边遮蔽后续条件边的死代码** |
| **可视化与可观测性** | 图形导出配置复杂，文档与代码易脱节 | 缺乏原生图导出能力 | 支持导出 PlantUML（依赖外部渲染工具，且迭代顺序受哈希分布影响） | **按名称显式排序的确定性 Mermaid 导出，可直接嵌入 Markdown 且 Git Diff 零抖动** |

#### 深度解析：借鉴 COLA 无状态 DSL 后，为何仍选择自研内核？

`order-state-machine` 在流式 DSL 语法风格（`externalTransition`、`fromAmong`、`internalTransition`、`StateMachineFactory`）上吸收了阿里 COLA StateMachine 的优秀抽象。COLA 已经很好地解决了“有状态机并发锁竞争与 GC 抖动”问题，但在高并发资金交易核心链路中，直接引入 COLA 仍存在四处架构契合度缺口：

1. **结果契约粒度不足（不可变 `TransitionResult` vs. 裸返回 `S`）**
   - COLA 的 `fireEvent(S sourceState, E event, C ctx)` 直接返回目标状态 `S`。当转移路径不存在或 `Condition.isSatisfied(ctx)` 返回 `false` 时，COLA 默认触发 `FailCallback` 并静默返回原状态 `sourceState`。
   - 在支付回调与超时关单并发博弈场景下，上游 `high-concurrency-trade` 必须对不同结果执行严格差异化的事务动作：`ACCEPTED` 需开启 DB 乐观锁更新与 RocketMQ 事务消息投递；`IDEMPOTENT_IGNORED` 需直接返回渠道 `ACK` 且不触发告警；`GUARD_REJECTED`（如实付金额篡改）需记录风控拦截日志；`TRANSITION_NOT_FOUND` 需按非法乱序处理。本内核通过 Java 21 `record` 返回不可变 `TransitionResult`，直接驱动上游决策与审计日志落库。
2. **原生幂等语义一等支持（`IDEMPOTENT` vs. 混用 `INTERNAL`）**
   - COLA 仅抽象了 `EXTERNAL`（外部状态流转）与 `INTERNAL`（状态不变、执行内部动作）两类转移。若复用 `internalTransition` 处理重复支付回调，既会在语义上与真正的内部业务动作（如风控审计打标 `AUDIT_MARK`）混淆，也无法在拓扑图中清晰表达幂等边界。
   - 本内核将 `idempotentTransition()` 提升为一等语法（`TransitionType.IDEMPOTENT`），命中后短路跳过 `Action` 执行并显式返回 `IDEMPOTENT_IGNORED`，从源头消除重复回调引发的告警风暴。
3. **启动期拓扑静态防呆（歧义边与遮蔽边 Fail-Fast）**
   - COLA 在构建期仅拦截完全重复的转移边，运行期按注册顺序遍历候选边并命中第一条满足 `Condition` 的转移。若误将一条无 `Guard` 的兜底边注册在带 `Guard` 的条件边之前，后续条件边将永远成为无法触达的“死代码”。
   - 本内核在 `StateMachineBuilder.build()` 阶段强制执行 `validateCandidates()` 静态校验，一旦发现同 `(source, event)` 下存在多条无 `Guard` 歧义边，或无 `Guard` 默认边排在条件边之前形成遮蔽，立即抛出 `IllegalStateException` 阻断应用启动。
4. **供应链零依赖与确定性文档同步**
   - 核心内核仅两百余行纯 Java 21 代码，运行期不引入任何第三方 Jar 包，避免交易核心工程的传递依赖冲突与漏洞治理成本；同时 `toMermaid()` 对状态与事件按字典序显式排序，克服了 `Map.copyOf()` 随机迭代顺序导致的输出抖动，确保生成的架构图与源码 100% 同步。

#### 架构边界与显式取舍（Explicit Non-Goals）

在核心电商交易场景下，本引擎刻意保持“静态平面状态机”的极简定位，明确**不实现**以下两类常见扩展特性，以避免内核复杂度膨胀并守住资损底线：

1. **不支持配置中心动态热更新状态拓扑**
   - **交易变更强耦合，脱离发版无意义**：订单新增或调整状态必然伴随数据库字段约束、对账口径、新 `Guard` 校验逻辑及下游领域事件消费的联动改动，仅在配置中心热改连线会导致代码与拓扑撕裂。
   - **在途订单一致性与合规审计红线**：跨天在途订单若遭遇状态边热改，极易演变为无法推进的“孤儿单”；同时资金主链路状态流转属于高危路径，必须严格遵循 Git 版本管理、Code Review、单元测试与灰度发布流程。
   - **守住零依赖与启动期 Fail-Fast 优势**：动态拓扑通常需要引入配置客户端及 SpEL/Groovy 等表达式引擎，会破坏本工程“纯 Java 21 零外部运行时依赖”的核心收益。若未来需复用于多租户工单等高频变更非资金场景，可在 `StateMachineFactory` 外层按 `machineId + version` 维护多版本不可变实例，以整图原子替换的方式实现无锁切换。
2. **不支持嵌套子状态（Hierarchical）与并行分支（Parallel / Orthogonal）**
   - **维持上游乐观锁的极简契约**：上游 `high-concurrency-trade` 依赖单状态标量执行原子条件更新（`WHERE order_id=? AND status=? AND version=?`）。一旦引入并行状态，订单当前态将从单一枚举膨胀为状态集合，显著抬高持久化、审计日志与并发冲突控制的复杂度。
   - **推荐解法（按领域正交拆分）**：面对支付后同时推进发货、开票、售后等并行诉求，应按限界上下文拆分为多个独立的平面状态机（如订单主状态机、履约状态机、开票状态机），各自以不同 `machineId` 注册于 `StateMachineFactory`，并通过 RocketMQ 5.x 领域事件实现异步解耦协同。

### 3.2 电商订单生命周期状态图（含幂等与延迟到账补偿）

相较于理想化的教学模型，本引擎内置的订单参考状态机显式覆盖了电商真实交易中的两类高频异常边界：

1. **重复回调幂等（`IDEMPOTENT`）**：渠道重复推送 `PAY_SUCCESS` 至已支付（`PAID`）订单，或重复推送 `TIMEOUT_CLOSE` 至已关闭（`CLOSED`）订单时，直接返回 `IDEMPOTENT_IGNORED`，避免将其误判为非法异常触发告警风暴。
2. **关单后延迟到账补偿（`CLOSED -> REFUNDING`）**：订单刚被 RocketMQ 延迟消息超时关闭（`CLOSED`），几毫秒后第三方支付渠道回调扣款成功（`PAY_SUCCESS` 且实付金额校验通过）。由于用户资金已真实扣除，不能简单拒绝丢弃，引擎通过补偿转移边将其流转至 `REFUNDING`，驱动上游 `high-concurrency-trade` 发起自动原路退款。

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

---

### 3.3 核心引擎源码（`src/main/java/com/mhuang/osm/`）

#### 1. 核心契约与不可变流转快照（`core/`）

```java
package com.mhuang.osm.core;

/**
 * 状态跃迁执行结果状态枚举：
 * 显式区分正常流转、重复回调幂等跳过、路径不存在与前置守卫拦截。
 */
public enum TransitionStatus {
    ACCEPTED,
    IDEMPOTENT_IGNORED,
    TRANSITION_NOT_FOUND,
    GUARD_REJECTED
}
```

```java
package com.mhuang.osm.core;

/**
 * 不可变状态跃迁结果快照（Java 21 Record）。
 * 既供调用方决策 ACK/重试/补偿，也可直接映射至上游 t_order_state_log 审计日志表。
 */
public record TransitionResult<S, E>(
        TransitionStatus status,
        S fromState,
        S targetState,
        E event,
        String message
) {
    public boolean isAccepted() {
        return status == TransitionStatus.ACCEPTED;
    }

    public boolean isIdempotent() {
        return status == TransitionStatus.IDEMPOTENT_IGNORED;
    }

    public static <S, E> TransitionResult<S, E> accepted(S fromState, S targetState, E event) {
        return new TransitionResult<>(TransitionStatus.ACCEPTED, fromState, targetState, event, "OK");
    }

    public static <S, E> TransitionResult<S, E> idempotent(S currentState, E event) {
        return new TransitionResult<>(
                TransitionStatus.IDEMPOTENT_IGNORED, currentState, currentState, event,
                "Idempotent event ignored for state=" + currentState + ", event=" + event
        );
    }

    public static <S, E> TransitionResult<S, E> notFound(S fromState, E event) {
        return new TransitionResult<>(
                TransitionStatus.TRANSITION_NOT_FOUND, fromState, fromState, event,
                "No transition defined for state=" + fromState + ", event=" + event
        );
    }

    public static <S, E> TransitionResult<S, E> guardRejected(S fromState, E event, String reason) {
        return new TransitionResult<>(
                TransitionStatus.GUARD_REJECTED, fromState, fromState, event,
                reason != null ? reason : "Guard rejected for state=" + fromState + ", event=" + event
        );
    }
}
```

```java
package com.mhuang.osm.core;

@FunctionalInterface
public interface Guard<C> {
    boolean test(C context);

    default String rejectReason(C context) {
        return "Guard predicate evaluated to false";
    }
}
```

```java
package com.mhuang.osm.core;

@FunctionalInterface
public interface Action<S, E, C> {
    /**
     * 轻量内存动作：仅建议用于组装领域事件或审计载荷，严禁在 Action 内直接发起同步 RPC/普通 MQ 投递。
     * 若抛出 RuntimeException，引擎不吞异常且不污染自身状态，交由上游事务边界统一回滚。
     */
    void execute(S from, S to, E event, C context);
}
```

```java
package com.mhuang.osm.core;

public enum TransitionType {
    EXTERNAL,
    INTERNAL,
    IDEMPOTENT
}
```

```java
package com.mhuang.osm.core;

public record Transition<S, E, C>(
        S source,
        S target,
        E event,
        TransitionType type,
        Guard<C> guard,
        Action<S, E, C> action
) {
}
```

```java
package com.mhuang.osm.core;

public interface StateMachine<S, E, C> {
    String getMachineId();

    /**
     * 无状态事件触发：不持有任何订单实例状态，所有业务状态经由方法栈与 Context 隔离透传。
     */
    TransitionResult<S, E> fireEvent(S sourceState, E event, C context);

    /**
     * 将已冻结的状态转移拓扑确定性导出为 Mermaid stateDiagram-v2 文本，保证架构文档与代码零漂移。
     */
    String toMermaid();
}
```

#### 2. 无状态只读引擎、Fail-Fast 构建器与单例工厂（`core/` & `builder/`）

```java
package com.mhuang.osm.core;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 基于不可变双层 Map 的无状态状态机内核：
 * 构建期完成拓扑冻结与冲突校验，运行期零锁、纯只读 O(1) 路由。
 */
public final class DefaultStateMachine<S, E, C> implements StateMachine<S, E, C> {

    private final String machineId;
    private final Map<S, Map<E, List<Transition<S, E, C>>>> transitionMatrix;

    public DefaultStateMachine(String machineId, Map<S, Map<E, List<Transition<S, E, C>>>> transitionMatrix) {
        this.machineId = Objects.requireNonNull(machineId, "machineId must not be null");
        this.transitionMatrix = Objects.requireNonNull(transitionMatrix, "transitionMatrix must not be null");
    }

    @Override
    public String getMachineId() {
        return machineId;
    }

    @Override
    public TransitionResult<S, E> fireEvent(S sourceState, E event, C context) {
        Objects.requireNonNull(sourceState, "sourceState must not be null");
        Objects.requireNonNull(event, "event must not be null");

        Map<E, List<Transition<S, E, C>>> eventMap = transitionMatrix.get(sourceState);
        if (eventMap == null) {
            return TransitionResult.notFound(sourceState, event);
        }
        List<Transition<S, E, C>> candidates = eventMap.get(event);
        if (candidates == null || candidates.isEmpty()) {
            return TransitionResult.notFound(sourceState, event);
        }

        TransitionResult<S, E> lastRejection = null;
        for (int i = 0, size = candidates.size(); i < size; i++) {
            Transition<S, E, C> transition = candidates.get(i);
            if (transition.guard() == null || transition.guard().test(context)) {
                if (transition.action() != null) {
                    transition.action().execute(transition.source(), transition.target(), event, context);
                }
                if (transition.type() == TransitionType.IDEMPOTENT) {
                    return TransitionResult.idempotent(sourceState, event);
                }
                return TransitionResult.accepted(sourceState, transition.target(), event);
            }
            lastRejection = TransitionResult.guardRejected(
                    sourceState, event, transition.guard().rejectReason(context)
            );
        }
        return lastRejection != null ? lastRejection : TransitionResult.notFound(sourceState, event);
    }

    @Override
    public String toMermaid() {
        StringBuilder sb = new StringBuilder("stateDiagram-v2\n");
        // Map.copyOf() 迭代顺序在每次 JVM 启动时会随机化，此处按名称显式排序以保证确定性输出
        transitionMatrix.entrySet().stream()
                .sorted(Comparator.comparing(e -> String.valueOf(e.getKey())))
                .forEach(sourceEntry -> sourceEntry.getValue().entrySet().stream()
                        .sorted(Comparator.comparing(e -> String.valueOf(e.getKey())))
                        .forEach(eventEntry -> {
                            for (Transition<S, E, C> t : eventEntry.getValue()) {
                                sb.append("    ")
                                        .append(t.source())
                                        .append(" --> ")
                                        .append(t.target())
                                        .append(" : ")
                                        .append(t.event());
                                if (t.type() == TransitionType.IDEMPOTENT) {
                                    sb.append(" (IDEMPOTENT)");
                                } else if (t.type() == TransitionType.INTERNAL) {
                                    sb.append(" (INTERNAL)");
                                }
                                if (t.guard() != null) {
                                    sb.append(" [Guard]");
                                }
                                sb.append('\n');
                            }
                        })
                );
        return sb.toString();
    }
}
```

```java
package com.mhuang.osm.builder;

import com.mhuang.osm.core.*;

import java.util.*;

/**
 * 流式 DSL 编排器：
 * 支持单源外部流转、多源外部流转、内部流转、幂等边声明，并在 build 阶段执行 Fail-Fast 拓扑静态校验。
 */
public final class StateMachineBuilder<S, E, C> {

    private final Map<S, Map<E, List<Transition<S, E, C>>>> mutableMatrix = new LinkedHashMap<>();

    public static <S, E, C> StateMachineBuilder<S, E, C> create() {
        return new StateMachineBuilder<>();
    }

    public ExternalTransitionBuilder externalTransition() {
        return new ExternalTransitionBuilder();
    }

    public ExternalTransitionsBuilder externalTransitions() {
        return new ExternalTransitionsBuilder();
    }

    public InternalTransitionBuilder internalTransition() {
        return new InternalTransitionBuilder();
    }

    public IdempotentTransitionBuilder idempotentTransition() {
        return new IdempotentTransitionBuilder();
    }

    public StateMachine<S, E, C> build(String machineId) {
        if (mutableMatrix.isEmpty()) {
            throw new IllegalStateException("Cannot build an empty StateMachine: " + machineId);
        }
        Map<S, Map<E, List<Transition<S, E, C>>>> frozenOuter = new HashMap<>(mutableMatrix.size());
        for (var entry : mutableMatrix.entrySet()) {
            S source = entry.getKey();
            Map<E, List<Transition<S, E, C>>> frozenInner = new HashMap<>(entry.getValue().size());
            for (var innerEntry : entry.getValue().entrySet()) {
                E event = innerEntry.getKey();
                List<Transition<S, E, C>> candidates = innerEntry.getValue();
                validateCandidates(source, event, candidates);
                frozenInner.put(event, List.copyOf(candidates));
            }
            frozenOuter.put(source, Map.copyOf(frozenInner));
        }
        StateMachine<S, E, C> machine = new DefaultStateMachine<>(machineId, Map.copyOf(frozenOuter));
        StateMachineFactory.register(machine);
        return machine;
    }

    /**
     * 启动期 Fail-Fast 校验：
     * 1. 同一 (source, event) 下不允许存在多条无 Guard 的默认转移边（歧义路由）；
     * 2. 无 Guard 的默认兜底边必须位于候选列表末尾，禁止其遮蔽后续带 Guard 的条件边（死代码拦截）。
     */
    private void validateCandidates(S source, E event, List<Transition<S, E, C>> candidates) {
        int unguardedIndex = -1;
        for (int i = 0; i < candidates.size(); i++) {
            if (candidates.get(i).guard() == null) {
                if (unguardedIndex != -1) {
                    throw new IllegalStateException(
                            "Ambiguous unguarded transitions detected for source=" + source + ", event=" + event
                    );
                }
                unguardedIndex = i;
            }
        }
        if (unguardedIndex != -1 && unguardedIndex < candidates.size() - 1) {
            throw new IllegalStateException(
                    "Unguarded fallback transition shadows subsequent guarded transitions for source="
                            + source + ", event=" + event
            );
        }
    }

    private void addTransition(Transition<S, E, C> transition) {
        mutableMatrix
                .computeIfAbsent(transition.source(), k -> new LinkedHashMap<>())
                .computeIfAbsent(transition.event(), k -> new ArrayList<>(2))
                .add(transition);
    }

    public final class ExternalTransitionBuilder {
        private S source;
        private S target;
        private E event;
        private Guard<C> guard;

        public ExternalTransitionBuilder from(S source) { this.source = source; return this; }
        public ExternalTransitionBuilder to(S target) { this.target = target; return this; }
        public ExternalTransitionBuilder on(E event) { this.event = event; return this; }
        public ExternalTransitionBuilder when(Guard<C> guard) { this.guard = guard; return this; }

        public StateMachineBuilder<S, E, C> perform(Action<S, E, C> action) {
            addTransition(new Transition<>(
                    Objects.requireNonNull(source), Objects.requireNonNull(target),
                    Objects.requireNonNull(event), TransitionType.EXTERNAL, guard, action
            ));
            return StateMachineBuilder.this;
        }
    }

    public final class ExternalTransitionsBuilder {
        private List<S> sources;
        private S target;
        private E event;
        private Guard<C> guard;

        @SafeVarargs
        public final ExternalTransitionsBuilder fromAmong(S... sources) {
            this.sources = Arrays.asList(sources);
            return this;
        }

        public ExternalTransitionsBuilder to(S target) { this.target = target; return this; }
        public ExternalTransitionsBuilder on(E event) { this.event = event; return this; }
        public ExternalTransitionsBuilder when(Guard<C> guard) { this.guard = guard; return this; }

        public StateMachineBuilder<S, E, C> perform(Action<S, E, C> action) {
            Objects.requireNonNull(sources, "sources must not be null");
            for (S src : sources) {
                addTransition(new Transition<>(
                        Objects.requireNonNull(src), Objects.requireNonNull(target),
                        Objects.requireNonNull(event), TransitionType.EXTERNAL, guard, action
                ));
            }
            return StateMachineBuilder.this;
        }
    }

    public final class InternalTransitionBuilder {
        private S state;
        private E event;
        private Guard<C> guard;

        public InternalTransitionBuilder within(S state) { this.state = state; return this; }
        public InternalTransitionBuilder on(E event) { this.event = event; return this; }
        public InternalTransitionBuilder when(Guard<C> guard) { this.guard = guard; return this; }

        public StateMachineBuilder<S, E, C> perform(Action<S, E, C> action) {
            Objects.requireNonNull(state);
            addTransition(new Transition<>(
                    state, state, Objects.requireNonNull(event),
                    TransitionType.INTERNAL, guard, action
            ));
            return StateMachineBuilder.this;
        }
    }

    public final class IdempotentTransitionBuilder {
        private S state;
        private E event;

        public IdempotentTransitionBuilder within(S state) { this.state = state; return this; }

        public StateMachineBuilder<S, E, C> on(E event) {
            Objects.requireNonNull(state);
            addTransition(new Transition<>(
                    state, state, Objects.requireNonNull(event),
                    TransitionType.IDEMPOTENT, null, null
            ));
            return StateMachineBuilder.this;
        }
    }
}
```

```java
package com.mhuang.osm.core;

import java.util.concurrent.ConcurrentHashMap;

/**
 * 无状态状态机注册工厂：按唯一 machineId 维护全局单例。
 */
public final class StateMachineFactory {

    private static final ConcurrentHashMap<String, StateMachine<?, ?, ?>> REGISTRY = new ConcurrentHashMap<>();

    private StateMachineFactory() {}

    public static <S, E, C> void register(StateMachine<S, E, C> machine) {
        StateMachine<?, ?, ?> existing = REGISTRY.putIfAbsent(machine.getMachineId(), machine);
        if (existing != null) {
            throw new IllegalStateException("Duplicate StateMachine registration for id=" + machine.getMachineId());
        }
    }

    @SuppressWarnings("unchecked")
    public static <S, E, C> StateMachine<S, E, C> get(String machineId) {
        StateMachine<?, ?, ?> machine = REGISTRY.get(machineId);
        if (machine == null) {
            throw new IllegalArgumentException("StateMachine not found for id=" + machineId);
        }
        return (StateMachine<S, E, C>) machine;
    }

    public static boolean contains(String machineId) {
        return REGISTRY.containsKey(machineId);
    }

    public static void unregister(String machineId) {
        REGISTRY.remove(machineId);
    }
}
```

#### 3. 电商订单生命周期参考模型（`order/`）

```java
package com.mhuang.osm.order;

public enum OrderState {
    CREATED,    // 待支付
    PAID,       // 已支付
    SETTLING,   // 清算中
    COMPLETED,  // 已完成
    CLOSED,     // 超时关闭
    REFUNDING,  // 退款中（含关单后延迟到账自动退款补偿）
    REFUNDED    // 已退款
}
```

```java
package com.mhuang.osm.order;

public enum OrderEvent {
    PAY_SUCCESS,
    TIMEOUT_CLOSE,
    START_SETTLE,
    SETTLE_SUCCESS,
    APPLY_REFUND,
    REFUND_SUCCESS,
    AUDIT_MARK
}
```

```java
package com.mhuang.osm.order;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * 请求级隔离的订单流转上下文：仅在内存方法栈内透传，不跨请求复用。
 */
public final class OrderContext {
    private final String orderId;
    private final String traceId;
    private final BigDecimal expectedAmount;
    private BigDecimal paidAmount;
    private boolean forceActionFailure;
    private final List<String> emittedDomainEvents = new ArrayList<>(4);

    public OrderContext(String orderId, String traceId, BigDecimal expectedAmount) {
        this.orderId = orderId;
        this.traceId = traceId;
        this.expectedAmount = expectedAmount;
    }

    public String getOrderId() { return orderId; }
    public String getTraceId() { return traceId; }
    public BigDecimal getExpectedAmount() { return expectedAmount; }
    public BigDecimal getPaidAmount() { return paidAmount; }
    public OrderContext withPaidAmount(BigDecimal paidAmount) { this.paidAmount = paidAmount; return this; }
    public boolean isForceActionFailure() { return forceActionFailure; }
    public OrderContext withForceActionFailure(boolean flag) { this.forceActionFailure = flag; return this; }
    public List<String> getEmittedDomainEvents() { return emittedDomainEvents; }
    public void emitDomainEvent(String eventPayload) { this.emittedDomainEvents.add(eventPayload); }
}
```

```java
package com.mhuang.osm.order;

import com.mhuang.osm.builder.StateMachineBuilder;
import com.mhuang.osm.core.Guard;
import com.mhuang.osm.core.StateMachine;
import com.mhuang.osm.core.StateMachineFactory;

/**
 * 电商订单生命周期标准状态机装配入口，供上游 high-concurrency-trade 按 machineId 获取单例。
 */
public final class OrderStateMachineConfig {

    public static final String ORDER_MACHINE_ID = "flash-trade-order-sm";

    private OrderStateMachineConfig() {}

    public static StateMachine<OrderState, OrderEvent, OrderContext> getOrBuild() {
        if (StateMachineFactory.contains(ORDER_MACHINE_ID)) {
            return StateMachineFactory.get(ORDER_MACHINE_ID);
        }
        synchronized (OrderStateMachineConfig.class) {
            if (StateMachineFactory.contains(ORDER_MACHINE_ID)) {
                return StateMachineFactory.get(ORDER_MACHINE_ID);
            }
            Guard<OrderContext> paymentAmountGuard = new Guard<>() {
                @Override
                public boolean test(OrderContext ctx) {
                    return ctx != null
                            && ctx.getPaidAmount() != null
                            && ctx.getExpectedAmount() != null
                            && ctx.getPaidAmount().compareTo(ctx.getExpectedAmount()) == 0;
                }

                @Override
                public String rejectReason(OrderContext ctx) {
                    return "Payment amount mismatch: expected="
                            + (ctx == null ? "null" : ctx.getExpectedAmount())
                            + ", paid=" + (ctx == null ? "null" : ctx.getPaidAmount());
                }
            };

            return StateMachineBuilder.<OrderState, OrderEvent, OrderContext>create()
                    // 1. 正常支付流转：CREATED -> PAID
                    .externalTransition()
                    .from(OrderState.CREATED).to(OrderState.PAID).on(OrderEvent.PAY_SUCCESS)
                    .when(paymentAmountGuard)
                    .perform((from, to, event, ctx) -> {
                        if (ctx.isForceActionFailure()) {
                            throw new IllegalStateException("Simulated downstream preparation failure");
                        }
                        ctx.emitDomainEvent("ORDER_PAID:" + ctx.getOrderId() + ":" + ctx.getTraceId());
                    })
                    // 2. 超时未支付关单：CREATED -> CLOSED
                    .externalTransition()
                    .from(OrderState.CREATED).to(OrderState.CLOSED).on(OrderEvent.TIMEOUT_CLOSE)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_CLOSED_TIMEOUT:" + ctx.getOrderId()))
                    // 3. 重复回调幂等边：已支付再收支付成功 / 已关闭再收超时关单 -> IDEMPOTENT_IGNORED
                    .idempotentTransition().within(OrderState.PAID).on(OrderEvent.PAY_SUCCESS)
                    .idempotentTransition().within(OrderState.CLOSED).on(OrderEvent.TIMEOUT_CLOSE)
                    // 4. 异常补偿边：关单后延迟收到扣款成功回调 -> 自动转入 REFUNDING 触发原路退款
                    .externalTransition()
                    .from(OrderState.CLOSED).to(OrderState.REFUNDING).on(OrderEvent.PAY_SUCCESS)
                    .when(paymentAmountGuard)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_LATE_PAY_AUTO_REFUND:" + ctx.getOrderId() + ":" + ctx.getTraceId()))
                    // 5. 异步清结算流转：PAID -> SETTLING -> COMPLETED
                    .externalTransition()
                    .from(OrderState.PAID).to(OrderState.SETTLING).on(OrderEvent.START_SETTLE)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_SETTLE_STARTED:" + ctx.getOrderId()))
                    .externalTransition()
                    .from(OrderState.SETTLING).to(OrderState.COMPLETED).on(OrderEvent.SETTLE_SUCCESS)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_COMPLETED:" + ctx.getOrderId()))
                    // 6. 多源逆向退款流转：PAID / SETTLING / COMPLETED -> REFUNDING -> REFUNDED
                    .externalTransitions()
                    .fromAmong(OrderState.PAID, OrderState.SETTLING, OrderState.COMPLETED)
                    .to(OrderState.REFUNDING).on(OrderEvent.APPLY_REFUND)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_REFUND_APPLIED:" + ctx.getOrderId() + ":from=" + from))
                    .externalTransition()
                    .from(OrderState.REFUNDING).to(OrderState.REFUNDED).on(OrderEvent.REFUND_SUCCESS)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_REFUNDED:" + ctx.getOrderId()))
                    // 7. 内部流转：CREATED 状态下追加风控审计标记，主状态不变
                    .internalTransition()
                    .within(OrderState.CREATED).on(OrderEvent.AUDIT_MARK)
                    .perform((from, to, event, ctx) ->
                            ctx.emitDomainEvent("ORDER_AUDIT_MARKED:" + ctx.getOrderId()))
                    .build(ORDER_MACHINE_ID);
        }
    }
}
```

### 3.4 上游交易服务集成范式（与 MySQL 乐观锁协同）

上游 `high-concurrency-trade` 仅需在业务事务内调用无状态单例，依据返回的 `TransitionResult` 执行差异化落库与消息投递，彻底解耦规则校验与持久化：

```java
// 上游 high-concurrency-trade 支付回调处理示例（伪代码）
OrderEntity order = orderMapper.selectById(orderId);
OrderContext ctx = new OrderContext(orderId, traceId, order.getAmount()).withPaidAmount(paidAmount);

TransitionResult<OrderState, OrderEvent> res =
        OrderStateMachineConfig.getOrBuild().fireEvent(order.getStatus(), OrderEvent.PAY_SUCCESS, ctx);

switch (res.status()) {
    case ACCEPTED -> {
        int rows = orderMapper.updateStatusWithVersion(orderId, res.fromState(), res.targetState(), order.getVersion());
        if (rows == 0) {
            throw new OptimisticLockConflictException("Concurrent order mutation: " + orderId);
        }
        stateLogMapper.insertAuditLog(orderId, res);
        rocketMQProducer.sendTransactionEvents(ctx.getEmittedDomainEvents());
    }
    case IDEMPOTENT_IGNORED -> log.info("Duplicate callback ignored: {}", res.message()); // 直接返回渠道 ACK
    case GUARD_REJECTED, TRANSITION_NOT_FOUND -> log.warn("Transition rejected: {}", res.message());
}
```

---

## 4. 测试验证与 JMH 微基准剖析

### 4.1 跨订单脏状态缺陷对照基线（`src/test/java/com/mhuang/osm/benchmark/LegacyPooledOrderMachine.java`）

为杜绝“稻草人基线”质疑，本对照类不人为填充任何虚假的超大数组，而是真实还原“有状态实例复用 + 锁串行 + `Action` 抛异常时未清理 `currentState` 与 `extendedState`”的经典池化缺陷；同时它也作为 JMH 评测中的池化锁竞争对照组，保证功能缺陷复现与性能测试代码完全一致。

```java
package com.mhuang.osm.benchmark;

import com.mhuang.osm.core.TransitionResult;
import com.mhuang.osm.order.OrderContext;
import com.mhuang.osm.order.OrderEvent;
import com.mhuang.osm.order.OrderState;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 缺陷对照基线：模拟池化/复用型有状态状态机。
 * 1. 通过 ReentrantLock 串行借还；
 * 2. 正常路径结束时重置扩展状态，但若 Action 中途抛异常退出，未清理的 currentState / extendedState 会污染下一笔订单。
 */
public final class LegacyPooledOrderMachine {

    private final ReentrantLock lock = new ReentrantLock();
    private OrderState currentState = OrderState.CREATED;
    private final Map<String, Object> extendedState = new HashMap<>(16);

    public TransitionResult<OrderState, OrderEvent> fireEvent(
            OrderState dbState, OrderEvent event, OrderContext ctx) {
        lock.lock();
        try {
            // 仅在上一笔正常清理完时重置状态；若上次异常残留脏标记，则直接暴露跨订单脏状态泄漏
            if (!extendedState.containsKey("activeOrderId")) {
                this.currentState = dbState;
            }
            this.extendedState.put("activeOrderId", ctx.getOrderId());
            this.extendedState.put("traceId", ctx.getTraceId());

            if (this.currentState == OrderState.CREATED && event == OrderEvent.PAY_SUCCESS) {
                if (ctx.getPaidAmount() == null || ctx.getPaidAmount().compareTo(ctx.getExpectedAmount()) != 0) {
                    resetState();
                    return TransitionResult.guardRejected(this.currentState, event, "Payment amount mismatch");
                }
                // 先变更内存有状态字段再执行 Action，模拟有状态框架在 Action 异常后的脏状态残留
                this.currentState = OrderState.PAID;
                if (ctx.isForceActionFailure()) {
                    throw new IllegalStateException("Simulated downstream preparation failure");
                }
                ctx.emitDomainEvent("ORDER_PAID:" + ctx.getOrderId() + ":" + ctx.getTraceId());
                resetState();
                return TransitionResult.accepted(dbState, OrderState.PAID, event);
            }

            if (this.currentState == OrderState.CREATED && event == OrderEvent.TIMEOUT_CLOSE) {
                this.currentState = OrderState.CLOSED;
                ctx.emitDomainEvent("ORDER_CLOSED_TIMEOUT:" + ctx.getOrderId());
                resetState();
                return TransitionResult.accepted(dbState, OrderState.CLOSED, event);
            }

            OrderState observed = this.currentState;
            resetState();
            return TransitionResult.notFound(observed, event);
        } finally {
            lock.unlock();
        }
    }

    private void resetState() {
        this.extendedState.clear();
        this.currentState = OrderState.CREATED;
    }
}
```

### 4.2 边界、缺陷对照与并发安全单元测试（`src/test/java/com/mhuang/osm/OrderStateMachineTest.java`）

覆盖 6 大核心场景：完整正逆向链路、幂等与延迟到账补偿语义、启动期歧义/遮蔽边 Fail-Fast 与确定性 Mermaid 导出、旧池化基线跨单脏状态泄漏复现 vs 无状态单例零污染验证、以及 64 并发下跨订单零状态串扰。

```java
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
```

---

### 4.3 JMH 纯引擎等价工作负载微基准（`src/test/java/com/mhuang/osm/benchmark/StateMachineJmhBenchmark.java`）

三个 `@Benchmark` 方法执行**完全等价的业务负载**（均构造 `OrderContext`、执行 `BigDecimal.compareTo` 实付金额守卫校验、生成领域事件载荷并返回 `TransitionResult`），仅改变状态机内核形态，以 `ns/op` 与 `-prof gc`（`B/op`）精确隔离对比：

```java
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
```

#### JMH 基准实测对照表（MacBook Air / Zulu OpenJDK 21.0.13 LTS / 16 线程 / `-prof gc`）

> **口径说明**：本表仅衡量**纯状态机引擎自身**在等价业务负载下的并发路由延迟与内存分配开销（无数据库/网络 I/O 模拟）。全链路 64 并发下单端到端指标（基线 `~380 ms` 降至实测 `32 ms`）请查阅上游 [`high-concurrency-trade`](../high-concurrency-trade) 压测报告，两者统计口径严格隔离。

| JMH 评测方案（16 线程并发 / JMH 1.37） | 平均耗时 `avgt` (`ns/op`) | P50 耗时 `sample` (`ns/op`) | P99 耗时 `sample` (`ns/op`) | 单次调用堆分配 `gc.alloc.rate.norm` (`B/op`) | 线程锁竞争与跨单风险 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| 对照组 1：每请求重建状态图与扩展容器 | `1,134.55 ± 260.75` | `375.0` | `1,374.0` | `1,071.48 ± 0.78` | 无锁，但高并发下产生 5.36× 堆分配（随拓扑线性放大），引发高频 Young GC |
| 对照组 2：有状态实例加锁复用（Pool 模式） | `1,860.76 ± 68.18` | `83.0` | **`159,232.0`** *(159.2 µs)* | `264.31 ± 0.03` | 严重锁排队毛刺；`Action` 异常未清理即发生跨订单脏状态泄漏 |
| **实验组：`order-state-machine` 无状态单例** | **`223.40 ± 49.47`** | **`125.0`** | **`1,082.0`** *(1.08 µs)* | **`200.00 ± 0.004`** | **零锁、零共享状态、跨订单零串扰** |

#### 核心性能收益

1. **延迟与并发扩展性（彻底消除锁排队毛刺）**：
   - 在 16 线程并发下，`osmStatelessSingleton` 平均耗时仅 **`223.4 ns/op`**，较“每请求重建（`1,134.5 ns/op`）”提速 **5.08×（延迟降低 80.3%）**，较“池化加锁复用（`1,860.8 ns/op`）”提速 **8.33×（延迟降低 88.0%）**。
   - 池化加锁在无竞争时 P50 虽低（`83 ns/op`），但在 16 线程争抢下 P99 骤增至 **`159.2 µs`**（P99.9 达 `245.2 µs`）；无状态单例 P99 稳定在 **`1.08 µs`**，**尾延迟直降 99.3%（相差约 147 倍）**。
2. **内存分配效率（彻底消除引擎层 GC 分配风暴）**：
   - 无状态单例的归一化单次堆分配恒定为 **`200.0 B/op`**（误差仅 `±0.004 B/op`），该开销全部来自等价业务负载本身（`OrderContext`、领域事件 `String` 与不可变 `TransitionResult` 快照），状态机路由矩阵本身实现**零额外堆分配**。
   - 相比“每请求重建（`1,071.5 B/op`）”，单次调用堆分配**降低 81.3%**（每次少分配 `871.5 B`，且真实业务状态图越复杂，节省比例越高）。

![本地 make jmh 实测输出截图](assets/image-20261201132925967.png)
*图 4-1：本地执行 `make jmh`（Zulu OpenJDK 21.0.13 + `-prof gc`)输出实测记录*

#### 截图原始输出结构与防误读说明

1. **为何同一方法（如 `osmStatelessSingleton`）在输出中出现两次，且附带 `:gc.xxx` 子行？**
   - 测试类同时配置了 `@BenchmarkMode({Mode.AverageTime, Mode.SampleTime})` 与 `-prof gc`：
     - **上半部分 `Mode = avgt`**：纯测平均单次调用耗时与归一化堆分配，无采样开销，**平均耗时与单次堆分配以此处为准**（即 `223.395 ns/op` 与 `200.000 B/op`）。
     - **下半部分 `Mode = sample`**：每笔调用均记录时间戳以生成分位直方图，采样计时本身会引入额外开销且易受个别线程调度长尾（`p1.00 = 92 ms`）拉高算术均值（`2,893.431 ns/op`）；**尾延迟分位点（`p0.50 = 125 ns/op`、`p0.99 = 1,082 ns/op`）以此处为准**。
     - **带冒号的 `:gc.xxx` 子行**：由 `-prof gc` 挂载，依次统计该基准在 5 轮测量迭代内的总分配速率（`MB/sec`）、单次归一化分配（`B/op`）、累计 GC 次数（`counts`）与累计 GC 耗时（`ms`）。
2. **为何无状态单例的累计 `gc.count`（335 次）高于每请求重建（298 次）？**
   - JMH 在**固定时长（5 轮 × 3s = 15s）内全力跑满吞吐**。无状态单例吞吐速率是每请求重建组的 **5.08 倍**，相同时间内执行的总请求数多出 5 倍以上，二者单位时间总分配速率（`13.69 GB/s` vs. `14.45 GB/s`，误差带重叠）接近，叠加 G1 GC 年轻代自适应伸缩差异，累计总次数略高属于正常现象。
   - 线上系统的业务流量（QPS）由外部请求决定，评估真实 GC 压力必须看**等 QPS 下的归一化指标 `gc.alloc.rate.norm`**（`200.0 B/op` vs. `1,071.5 B/op`）：以 10 万 QPS 为例，无状态单例仅分配 `20 MB/s`，重建方案高达 `107 MB/s`，**真实堆分配与 GC 压力下降 81.3%**。
3. **多次运行稳定性说明**：
   - 受 CPU 睿频、OS 线程调度及单次 Fork（`@Fork(1)`）下 JIT 代码布局影响，多次执行 `make jmh` 时 `ns/op` 与 `p0.99` 的绝对数值通常存在 $\pm 5\% \sim 15\%$ 的正常波动；而 `gc.alloc.rate.norm`（`B/op`）在 JIT 逃逸分析稳定后几乎为确定常数，三组方案之间的量级差距与核心结论 **100% 稳定可复现**。

*(提示：如需与完整第三方框架同台对照，可在 `test` 作用域临时引入 `spring-statemachine-core` 或 `cola-component-statemachine` 新增 `@Benchmark` 方法跑 `-prof gc`——其中 COLA 同属无状态架构，引擎路由延迟与本内核同处亚微秒量级——核心 JAR 运行时仍保持零依赖。)*

---

## 5. 附录：工程目录结构

```text
order-state-machine/
├── Makefile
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
    │   │   ├── TransitionStatus.java                       # ACCEPTED / IDEMPOTENT_IGNORED / GUARD_REJECTED / NOT_FOUND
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