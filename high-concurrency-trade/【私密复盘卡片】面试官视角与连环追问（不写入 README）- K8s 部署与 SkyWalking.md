### 【私密复盘卡片】面试官视角与连环追问（不写入 README）- K8s 部署与 SkyWalking 

#### 1. 简历项目描述（STAR 法则精炼版）

- **云原生性能排障与可观测治理**：主导秒杀订单微服务容器化落地与 SkyWalking + Prometheus 全链路监控建设；针对单节点 2C / 2Gi Pod 压测 P99 飙升至 386ms 且每 15s 出现 1.4s 毛刺的线上隐患，结合 `cpu.stat`、JFR 火焰图与 `jcmd` 定位出 Micrometer 高基数标签爆炸（4.98 万条序列驻留 680MB 堆内存）及 SkyWalking 全量采样诱发的 K8s CFS 限流（42.8%）。
- **全链路架构调优成果**：通过收敛低基数指标并落地 `MeterFilter` 熔断护栏、调整 SkyWalking 限流采样、结合 Redis Lua 原子扣减与 RocketMQ 异步回调，并切换 JDK 21 分代 ZGC，在同等单节点 2C / 2Gi 资源下将 **P99 从 386.7ms 压降至 23.8ms（低于 35ms SLA）**，单机吞吐从 **1,842 QPS 提升至 8,960 QPS（+386%）**，GC 最大停顿降至 0.18ms。

#### 2. 三个资深级面试连环追问与高分切入点

1. **追问一（K8s CFS 与 JDK 21 虚拟线程）：你们用了 JDK 21，如果把 Tomcat 切换为虚拟线程（`spring.threads.virtual.enabled=true`），能直接解决这个场景下的 CFS 限流和 P99 飙升吗？什么情况下虚拟线程反而会踩坑？**
   - **高分切入点**：直接给出结论——**不能直接解决，甚至在修复前可能无明显收益**。原因在于本次瓶颈本质是 **CPU 密集型算力耗尽与堆内存分配风暴**（Prometheus 文本拼接 + SkyWalking 字节码序列化占了 64.5% CPU），而非单纯的 I/O 阻塞；虚拟线程擅长的是释放阻塞在同步 I/O（如 JDBC、同步 HTTP、`syncSend`）上的平台线程，无法凭空变出 CPU 时间片。
   - **加分深挖**：补充 JDK 21 虚拟线程的两大经典坑点：① **ThreadLocal 膨胀**（SkyWalking 老版本或某些透传上下文依赖 `ThreadLocal`，若在百万级虚拟线程中缓存大对象/缓冲池会导致 OOM，需确认 Agent 对虚拟线程与 `ScopedValue` 的兼容性）；② **`synchronized` 导致 Carrier Thread Pinning**（老版本 JDBC 驱动或连接池内部在 `synchronized` 块中执行 I/O 会钉死载体线程，需升级驱动或替换为 `ReentrantLock`，并留意 JDK 24 JEP 491 才彻底解除 `synchronized` Pinning）。
2. **追问二（JDK 21 分代 ZGC 原理与容器内存预算）：为什么在 1.5GB 这样不算大的堆上敢用分代 ZGC，而不是继续调优 G1GC？ZGC 在 K8s 容器里最容易引发什么 OOM 事故？**
   - **高分切入点**：分代 ZGC（JEP 439）补齐了非分代 ZGC 必须全堆扫描、在小堆高分配速率下容易发生 Allocation Stall 的短板，同时依托染色指针（Colored Pointers）与读屏障（Load Barrier）实现并发转移，把 STW 压在亚毫秒级，极其契合 `P99 小于 35ms` 的低尾延迟 SLA。
   - **加分深挖（容器踩坑）**：Linux `cgroup` 统计容器内存（RSS / Working Set）时，ZGC 的多视图内存映射（Multi-Mapping）在旧内核或某些监控指标中容易导致 RSS 翻倍误判，更重要的是并发 GC 需要预留足够的 **Heap Headroom（通常预留 20%~30% 堆余量）** 和 **堆外 Native 内存**（Metaspace + Netty DirectBuffer + SkyWalking Buffer + Thread Stack）。本例中 Pod 给了 `2Gi` 内存而 `-Xmx` 严控在 `1536m`（留出 512MB 给堆外与 OS PageCache），正是为了防止触发 K8s `OOMKilled (Exit Code 137)`。
3. **追问三（Redis Lua + RocketMQ 异步化 + MySQL 8.x 最终一致性）：你把 RocketMQ 改成了 `asyncSend`，如果在 Redis 扣减成功后、`asyncSend` 发出前 Pod 被 K8s 突然 Kill，或者消费者落库 MySQL 8.x 时出现重复消费/超卖，怎么兜底？**
   - **高分切入点**：按“**优雅停机防丢失 + 消费端幂等 + 事务对账**”三层回答：
     1. **K8s 优雅停机**：配置 `lifecycle.preStop`（`sleep 10` 等待 Nacos/K8s Endpoint 摘流）+ Spring Boot `server.shutdown=graceful` + `terminationGracePeriodSeconds: 30`，确保在途的 `asyncSend` 回调执行完毕再退出 JVM。
     2. **极端宕机补偿（防少卖/数据不一致）**：Redis Lua 扣减同时将 `(orderNo, skuId, userId, timestamp)` 写入一个轻量级 Redis Hash/ZSet 流水（或本地 WAL）；消费者成功写入 MySQL 订单表后删除该状态。后台对账任务扫描超过 30 秒仍未核销的扣减流水，反查 MySQL 若无记录则自动补发 MQ 或回滚库存。
     3. **MySQL 8.x 消费落库高并发与幂等**：消费端基于业务唯一键 `uk_order_no`（或 `uk_user_sku_activity`）做 `INSERT IGNORE` 幂等落库；在 MySQL 8.x 中注意**避免在二级唯一索引并发冲突时触发 Gap Lock / Next-Key Lock 死锁**，并利用 `innodb_flush_log_at_trx_commit` 权衡与批量消费（`consumeMessageBatchMaxSize`）保护 MySQL 写入 QPS。