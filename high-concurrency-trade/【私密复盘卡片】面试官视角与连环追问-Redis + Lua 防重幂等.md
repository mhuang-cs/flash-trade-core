## 【私密复盘卡片】面试官视角与连环追问-Redis + Lua 防重幂等

### 1. 简历项目描述（STAR 法则精炼版）

- **高并发交易防重与库存一致性治理**：针对大促热点 SKU 下单链路因非原子防重击穿、长事务锁竞争及 RR 快照覆盖写导致的连接池雪崩与账实不平问题，重构为 **Sentinel 热点限流 + Redis Lua 原子防重预扣 + RabbitMQ Quorum Queue 异步削峰 + MySQL CAS 乐观锁与唯一索引双兜底** 架构，单机吞吐从 **422 QPS 提升至 9,850+ QPS（23x）**，TP99 由 **2.41s 降至 14.8ms**，大促零超卖、零重复单、零丢失更新。
- **异步履约死信隔离与资金/库存自愈闭环**：基于 RabbitMQ Publisher Confirms、Manual ACK 与原生 DLX 死信交换机建立异常隔离机制，结合 Redis Lua 幂等回滚脚本与异常工单落库，实现毒丸消息 **100% 隔离** 与预扣库存秒级自动回补，彻底消除异步链路中的“少卖”与消费阻塞隐患。

### 2. 资深级面试连环追问（深水区切入点）

#### 追问一：Redis 主从异步复制下，Lua 脚本刚执行完预扣并返回客户端“排队中”，Master 瞬间宕机且该条指令未同步到 Slave，新主上位后库存回滚了，会导致什么问题？怎么兜底？

- **面试官考察点**：是否盲信 Redis 高可用，是否理解 CAP 下 AP 缓存与 CP 数据库的最终一致性边界。
- **高分答题切入点**：
  1. **直接指出两种资损风险**：一是新主上 `stock:10001` 恢复为旧值，后续请求多预扣导致 **Redis 侧放行超量流量**；二是 `idem` 幂等键丢失，客户端重试可能被再次放行。
  2. **否决错误解法**：不要轻易答“开 Redis `WAIT` 命令强同步”，因为 `WAIT` 会阻塞写线程拉爆延迟，且在极端主从切换中仍无法提供 100% 强一致保证（Redlock 同理，Martin Kleppmann 早就论证过时钟漂移与 GC 停顿问题）。
  3. **给出生产级正确防线（三层兜底）**：
     - **防超卖靠 DB 底线**：Redis 只是**削峰过滤器**而非最终账本，MySQL 消费端的 `WHERE stock >= qty` 保证了即使 Redis 多放了 50 个请求进入 MQ，落库阶段也会精准拦住最后 50 单，绝不产生真实超卖（落库失败走 DLQ 通知用户下单失败即可）。
     - **防重复靠 DB 唯一索引**：`t_order.uk_idem_key` 兜底消费端幂等。
     - **防长期账实漂移靠准实时对账**：通过定时任务或 Canal 监听 `t_inventory` binlog，对比 `DB 剩余库存 + MQ 堆积数` 与 `Redis 缓存值`，发现漂移自动告警并校准。

#### 追问二：如果把这个工程的 Tomcat 线程池切换为 JDK 21 虚拟线程（`spring.threads.virtual.enabled=true`），压测“优化前”的缺陷代码，性能会变好吗？反而可能引入什么隐蔽风险？

- **面试官考察点**：对 JDK 21 Virtual Threads 调度模型、Carrier Thread Pinning（载体线程钉住）以及数据库瓶颈本质的真实理解。
- **高分答题切入点**：
  1. **结论先行**：**性能不会变好，甚至可能触发更严重的雪崩**。
  2. **剖析本质**：虚拟线程解决的是“大量 I/O 阻塞占用 OS 线程内存与上下文切换”的吞吐问题，但本案瓶颈在 **MySQL 单行 X 锁 + 20 个 HikariCP 连接上限**。切到虚拟线程后，应用侧可以瞬间接进上万个并发请求，全部卡在 `HikariPool.getConnection` 排队，导致上游连接队列、堆内存（搭配分代 ZGC 虽无 STW 压力，但分配速率暴涨仍可能触发分配停顿 Allocation Stall）被快速撑爆。
  3. **深水区加分项（JDBC Pinning 陷阱）**：在 JDK 21（JEP 491 落地前的版本）中，老版本 `mysql-connector-j` 内部大量使用了 `synchronized` 锁保护网络 Socket 读写；虚拟线程在 `synchronized` 块内触发 I/O 阻塞时会 **Pin 住底层的平台载体线程（Carrier Thread）**，一旦 8 核（或 M5 10 核）的 `ForkJoinPool` 载体线程全被钉住，整个 JVM 甚至连 Redis/健康检查请求都会彻底假死。治理手段：升级驱动至 9.x（已替换为 `ReentrantLock`）、开启 `-Djdk.tracePinnedThreads=full` 排查，并用 `Semaphore` 对下游稀缺资源（DB/RPC）做并发度显式限流（而非把虚拟线程当无限池用）。

#### 追问三：你的方案用 CAS 乐观锁解决了丢更新，但如果双十一单个爆款 SKU 有 10 万件库存，MQ 消费端 16 个并发线程同时猛砸 `sku_id = 10001` 这一行，CAS 乐观锁冲突率飙升导致大量无用重试甚至打满 MySQL CPU，怎么演进？

- **面试官考察点**：乐观锁的适用边界与 MySQL 8.x 热点行更新的终极演进方案。
- **高分答题切入点**：
  1. **坦诚承认 CAS 乐观锁的短板**：乐观锁适合**读多写少、冲突率低**的场景；当并发消费者对同一行执行 `WHERE version = ?` 时，16 个线程中只有 1 个成功、15 个失败回滚重试，实际有效吞吐随并发度上升呈断崖式下跌（类似无锁自旋的“活锁”效应）。
  2. **给出三层渐进式架构演进**：
     - **第一层（代码级，零架构改造成本）**：对于纯扣库存这种无 ABA 语义的增量更新，若只需防负库存、无需版本态校验，可直接去掉 `version` 改用 **原子无读更新** `UPDATE t_inventory SET stock = stock - ? WHERE sku_id = ? AND stock >= ?`（把“读-改-写”合并为单条当前读，消除应用层 CAS 重试，但依然受限于 InnoDB 单行 X 锁串行上限，单行约 2,000~4,000 TPS）。
     - **第二层（分桶打散 — Inventory Bucketing）**：将 `sku_id = 10001` 的 10 万库存拆分为 10 个子桶（`sku_id = 10001`, `bucket_id = 0..9`，每桶 1 万），Redis Lua 与 MQ 消费者按 `userId % 10`（或轮询非空桶）路由到不同数据库行，将单行锁竞争直接稀释 10 倍，并发写能力线性扩展至 2~3 万 TPS（注意处理尾单跨桶借调逻辑）。
     - **第三层（批量合并写 / 内核级优化）**：MQ 消费端开启批量拉取（`batch-listener`），在内存按 `sku_id` 聚合每 50 条订单的扣减量，将 50 次 `UPDATE` 合并为 **1 次 `UPDATE SET stock = stock - 50`** + 1 次 `INSERT` 批量写入（配合 JDBC `rewriteBatchedStatements=true`）；在阿里/大厂自研内核（如 AliSQL）层面则直接利用 **Inventory Hint（`COMMIT_ON_SUCCESS` + `ROLLBACK_ON_FAIL` + `TARGET_AFFECT_ROW`）** 在 InnoDB 事务层自动排队合并热点行更新，把单行吞吐推到数万级。