# high-concurrency-trade 本地环境启动与验证手册

> **工作目录约定**：本文档中所有命令默认在项目根目录 `high-concurrency-trade/` 下执行。

---

## 一、IDEA 效率工具与可视化运行指南

### 1. 安装官方 `Makefile Language` 插件（图形化运行面板）
* **安装方式**：打开根目录 `Makefile`，点击顶部提示条 **`Install plugins`**；或按 `Cmd + ,` 进入 **Settings → Plugins → Marketplace**，搜索并安装作者为 **JetBrains** 的 **`Makefile Language`**。
* **使用方式**：
  1. **行内运行**：打开 `Makefile`，直接点击任意目标（如 `infra-core:`、`verify:`）左侧行号旁的绿色 `▶` 按钮。
  2. **侧边栏面板**：点击 IDEA 右侧边栏 **`Makefile`** 图标（或按 `Cmd + Shift + A` 输入 `Makefile` 回车），展开可视化命令树双击运行。

### 2. Markdown 文档内直接点击执行命令
* 本手册所有命令均已拆分为**单条独立 `bash` 代码块**。
* 点击编辑器右上角视图图标，切换为 **Editor Only（纯编辑模式，推荐，视野清爽）** 或 **Editor and Preview（分屏模式）**，即可在每个代码块左侧行号旁看到绿色 `▶` 按钮，点击直接发送到 IDEA 底部 `Terminal` 执行。

### 3. 复合命令拆解与单步调试
遇到 `Makefile` 目标报错时，可先空跑展开真实命令（自动替换 `.env` 变量但不执行），再复制单步排查：
```bash
make -n warm-redis
```

---

## 二、前置检查与核心配置约定

### 1. `.env` 统一密码与双保险加载机制
* **加载方式**：`application.yml` 通过 `spring.config.import: optional:file:.env[.properties]` 原生读取根目录 `.env`（覆盖 IDEA 直接点运行和 `mvn test`）；`Makefile` 顶部通过 `include .env` + `export` 注入进程环境变量（系统环境变量优先级更高，无缝兼容生产/K8s）。
* **格式注意**：`.env` 中的密码**不要加单/双引号**（如 `MYSQL_PASS=FtcDev_2026_8kQpLm`），且 `.gitignore` 必须忽略 `.env` 和 `skywalking-agent/`。

确认 `.env` 包含密码配置：
```bash
cat .env
```

确认 `.env` 已被 Git 忽略（预期输出 `!! .env`）：
```bash
git status --ignored -s | grep .env
```

### 2. 16GB 内存设备（MacBook Air）配额与关键避坑约定
* **内存预算**：核心 4 件套（MySQL `2G` / Redis `1G` / RMQ NameSrv `384M` / RMQ Broker `1536M`）+ Java 应用（`-Xms2g -Xmx2g`，ZGC `SoftMaxHeapSize=1536m`）控制在安全红线内；日常跑单测/联调优先用 `make infra-core`，仅在需要看大盘或链路时用 `make infra-up`。
* **超时层级对齐**：`MySQL 锁等待 (2s)` < `MyBatis 语句超时 (5s)` < `JDBC socketTimeout (8s)`，避免客户端提前取消 SQL 掩盖锁等待异常。
* **Docker 命名卷与权限固化**：
  * `rmq_store:/home/rocketmq/store` 左侧为 **Docker 命名数据卷**（由 Docker 托管，不污染项目目录，`make infra-down` 保留数据，`make infra-clean` 清空），右侧为**容器内路径**；而 `./rocketmq/broker.conf:...` 带 `./` 前缀的才是宿主机绑定挂载。
  * `deploy/docker-compose.yml` 中 `rmqbroker` 已显式配置 `user: "0:0"`，彻底解决 `make infra-clean` 重建命名卷后因属主为 `root` 导致的权限拒绝（`Restarting (255)`）问题。
  * **重要操作规范**：修改 `docker-compose.yml`（如变更 `user`、端口或内存限额）后，**必须使用 `up -d` 重建容器**，`docker compose restart` 不会加载新配置。

---

## 三、阶段一：配置与脚本预检（启动前）

### 1. 校验 Docker Compose 语法与 `.env` 注入
```bash
docker compose --env-file .env -f deploy/docker-compose.yml config -q
```
* **验证标准**：命令无任何报错输出（退出码为 `0`），说明 YAML 格式正确且 `MYSQL_PASS` 已成功读取。

### 2. 空跑检查 Makefile 语法与变量展开
```bash
make -n infra-up && make -n verify
```
* **验证标准**：终端正常打印待执行的完整命令，且无 `missing separator` 或 `recipe commences before first target` 报错。

---

## 四、阶段二：按需拉起容器与全链路健康验证

### 方式 A：仅启动 4 个核心中间件（MySQL + Redis + RocketMQ 5.x，日常推荐）
```bash
make infra-core
```

### 方式 B：启动全套服务（含 SkyWalking + Prometheus + Grafana）
```bash
make infra-up
```

### 修改 `docker-compose.yml` 后单独重建 `rmqbroker`（示例）
```bash
docker compose --env-file .env -f deploy/docker-compose.yml up -d rmqbroker
```

### 一键全链路健康与连通性探测
等待约 20~30 秒后执行：
```bash
make verify
```
* **全链路达标验收标准（三个核心指标）**：
  1. **核心容器全部健康**：`hct-mysql`、`hct-redis`、`hct-rmqnamesrv`、`hct-rmqbroker` 的 `STATUS` 列均稳定在 **`Up ... (healthy)`**，无 `Restarting` 循环。
  2. **RocketMQ 5.x 路由与属性对齐**：若提示 `[WARN] RocketMQ 核心 Topic 未创建`，继续执行下一阶段的 `make init-topics`；就绪后 `verify` 显示 `[OK] RocketMQ 核心 Topic (事务/延迟) 已初始化`。
  3. **连通性与监控全绿**：第 2 部分的 5 项中间件探测与第 3 部分的 4 项可观测性接口探测全部输出 **`[OK]`** 与 **`HTTP 200`**。

---

## 五、阶段三：中间件初始化与数据预热

### 1. 创建 RocketMQ 5.x 事务与延迟 Topic（必选）
```bash
make init-topics
```
* **验证标准**：终端输出两条 `create topic to 127.0.0.1:10911 success.`，说明事务消息（`hct_trade_domain_events`，属性 `+message.type=TRANSACTION`）与延迟关单（`hct_order_timeout_delay`，属性 `+message.type=DELAY`）Topic 已就绪。

### 2. 一键灌入 500 万底表数据并预热 Redis 库存（推荐连贯执行）
首次灌数约需 1~2 分钟（属于正常耗时），脚本已做幂等处理，支持重复执行：
```bash
make seed-db && make warm-redis
```
* **验证标准**：`warm-redis` 终端输出 `errors: 0, replies: 10000`，表示 10,000 个 SKU 的库存已全部同步至 Redis。

如需分开单步执行，可分别运行：
```bash
make seed-db
```

```bash
make warm-redis
```

### 3. 核对数据库基数、双 1 参数与 Redis 键数量
核对 500 万订单、50 万独立用户基数及双 1 参数是否完好：
```bash
docker exec hct-mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot flash_trade -e "SELECT COUNT(*) AS total_orders, COUNT(DISTINCT user_id) AS distinct_users FROM t_order; SHOW VARIABLES WHERE Variable_name IN (\"innodb_flush_log_at_trx_commit\", \"sync_binlog\");"'
```
* **验证标准**：`total_orders = 5000000`、`distinct_users = 500000`，且两个双 1 参数值均为 `1`。

核对 Redis 中的已预热键数量：
```bash
docker exec hct-redis redis-cli DBSIZE
```

---

## 六、阶段四：集成测试验收、应用运行与压测

### 1. 运行集成测试验证四大核心并发场景
```bash
mvn test -Dtest=OrderTradeIntegrationTest
```
* **验证标准**：也可直接在 IntelliJ IDEA 中打开 `OrderTradeIntegrationTest` 点击绿色 `▶` 运行，确认以下 **4 个核心场景**全部通过：
  1. **热点防超卖**：100 并发线程抢购 20 件库存，精确扣减、零超卖。
  2. **支付与关单并发冲突**：支付回调与 15 分钟超时关单同时触发时，`version` 乐观锁互斥保护生效。
  3. **重复支付回调幂等**：重复回调静默 ACK，不改版本号、不抛异常。
  4. **关单后延迟到账自动退款**：订单关闭后收到延迟支付回调，状态机驱动流转至 `REFUNDING` 并生成退款事务凭证。

### 2. 应用启动与压测命令速查

| 目标场景 | 执行命令 / 操作 | 说明 |
| :--- | :--- | :--- |
| **启动基线版应用** | `make run-baseline` | 2G 堆 + G1GC + `TRADE_MODE=baseline` |
| **启动重构版应用** | `make run-refactored` | 2G 堆 + 分代 ZGC + `TRADE_MODE=refactored` |
| **带 SkyWalking 启动** | `make run-refactored-sw` | 自动挂载 `./skywalking-agent/skywalking-agent.jar`（每 3 秒采样 10 条，防 H2 OAP 内存溢出） |
| **执行 64 并发压测** | `make bench` | 输出 JTL 与 HTML 报告至 `benchmark/results/`（压测建议关闭 SkyWalking Agent） |

> **IDEA 主类直接调试挂载 SkyWalking Agent**：在 Run Configuration → **VM options** 中粘贴：
> `-Xms2g -Xmx2g -javaagent:skywalking-agent/skywalking-agent.jar -Dskywalking.agent.service_name=high-concurrency-trade -Dskywalking.collector.backend_service=127.0.0.1:11800 -Dskywalking.agent.sample_n_per_3_secs=10`

---

## 七、日常运维与高频故障排查速查

### 1. 停止容器但保留所有持久化数据卷（日常推荐）
```bash
make infra-down
```

### 2. 停止容器并彻底清空所有数据卷（重置脏数据或修改密码时使用）
```bash
make infra-clean
```

### 3. 查看命名数据卷（如 `deploy_rmq_store`）详细信息
```bash
docker volume inspect deploy_rmq_store
```

### 4. 排查宿主机端口占用（如 `8080` / `8081` / `3306` / `6379`）
```bash
lsof -nP -iTCP:8081 -sTCP:LISTEN
```

### 5. 查看核心容器实时日志（定位 `Restarting` 或 `unhealthy`）
```bash
docker logs -f --tail 100 hct-rmqbroker
```

```bash
docker logs -f --tail 100 hct-mysql
```

### 6. 刷新已启动 Grafana 容器的管理员密码
```bash
docker exec hct-grafana grafana cli admin reset-admin-password '你的新密码'
```

> **核心服务端口速查（均绑定 `127.0.0.1`）**：Spring Boot `8080` ｜ MySQL `3306` ｜ Redis `6379` ｜ RMQ NameSrv `9876` ｜ RMQ Proxy(gRPC) `8081` ｜ SkyWalking UI `18080` ｜ Prometheus `9090` ｜ Grafana `3000`