# 自动加载项目根目录 .env 并导出给子命令（注意：include 与 export 严禁使用 Tab 缩进）
ifneq (,$(wildcard .env))
include .env
export
endif

COMPOSE := docker compose --env-file .env -f deploy/docker-compose.yml
JAR_FILE := target/high-concurrency-trade-1.0.0-SNAPSHOT.jar

# 16GB MacBook Air 适配参数（运行命令时可临时覆盖，如 JVM_HEAP=3g make run-refactored）
JVM_HEAP ?= 2g
ZGC_SOFT_HEAP ?= 1536m

# SkyWalking Agent 可选开关（默认 0 关闭以防高并发压测拖垮 H2 OAP；开启方式：SW_ENABLE=1 make run-refactored）
SW_ENABLE ?= 0
SW_SAMPLE_PER_3S ?= 10
SW_AGENT_JAR := $(CURDIR)/skywalking-agent/skywalking-agent.jar

ifeq ($(SW_ENABLE),1)
SW_JVM_OPTS := -javaagent:$(SW_AGENT_JAR) \
  -Dskywalking.agent.service_name=high-concurrency-trade \
  -Dskywalking.collector.backend_service=127.0.0.1:11800 \
  -Dskywalking.agent.sample_n_per_3_secs=$(SW_SAMPLE_PER_3S)
else
SW_JVM_OPTS :=
endif

.PHONY: infra-up infra-core infra-down infra-clean ps verify init-topics seed-db warm-redis run-baseline run-refactored run-baseline-sw run-refactored-sw bench

# 启动全部基础设施（中间件 + 监控链路）
infra-up:
	$(COMPOSE) up -d

# 仅启动跑单测/联调必需的 4 个核心中间件（省内存，推荐日常开发使用）
infra-core:
	$(COMPOSE) up -d mysql redis rmqnamesrv rmqbroker

# 查看容器状态
ps:
	$(COMPOSE) ps

# 停止容器但保留数据卷（保留 MySQL/Redis/RocketMQ Topic/Prometheus/Grafana 数据）
infra-down:
	$(COMPOSE) down

# 彻底停止并清空所有持久化数据卷（重置环境时使用）
infra-clean:
	$(COMPOSE) down -v

# 一键探测全部 8 个中间件/监控容器的健康状态与连通性
verify:
	@printf "=== 1. 容器运行与健康状态 ===\n"
	@$(COMPOSE) ps
	@printf "\n=== 2. 核心中间件连通性探测 ===\n"
	@docker exec hct-mysql sh -c 'MYSQL_PWD="$$MYSQL_ROOT_PASSWORD" mysql -uroot -N -B -e "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE SCHEMA_NAME='\''flash_trade'\'';"' 2>/dev/null | grep -qx flash_trade \
		&& echo "[OK] MySQL 8.4.3 (3306) & 库 flash_trade 已就绪" || echo "[FAIL] MySQL 或 flash_trade 库未就绪"
	@docker exec hct-redis redis-cli ping 2>/dev/null | grep -qx PONG \
		&& echo "[OK] Redis 7.2.6 (6379)" || echo "[FAIL] Redis"
	@nc -z -w 2 127.0.0.1 9876 >/dev/null 2>&1 \
		&& echo "[OK] RocketMQ NameServer (9876)" || echo "[FAIL] RocketMQ NameServer (9876)"
	@[ "$$(docker inspect -f '{{.State.Health.Status}}' hct-rmqbroker 2>/dev/null)" = "healthy" ] \
    		&& echo "[OK] RocketMQ Broker (10911) & gRPC Proxy (8081) [healthy]" || echo "[FAIL] RocketMQ Broker/Proxy 未就绪"
	@topics=$$(docker exec hct-rmqbroker sh mqadmin topicList -n rmqnamesrv:9876 2>/dev/null); \
		if printf "%s\n" "$$topics" | grep -qx hct_trade_domain_events && printf "%s\n" "$$topics" | grep -qx hct_order_timeout_delay; then \
			echo "[OK] RocketMQ 核心 Topic (事务/延迟) 已初始化"; \
		else \
			echo "[WARN] RocketMQ 核心 Topic 未创建，请执行 make init-topics"; \
		fi
	@printf "\n=== 3. 可观测性与监控链路探测 ===\n"
	@nc -z -w 2 127.0.0.1 11800 >/dev/null 2>&1 && nc -z -w 2 127.0.0.1 12800 >/dev/null 2>&1 \
		&& echo "[OK] SkyWalking OAP (Agent:11800 / HTTP:12800)" || echo "[FAIL/未启动] SkyWalking OAP"
	@code=$$(curl -s -m 3 -o /dev/null -w "%{http_code}" http://127.0.0.1:18080); \
		if [ "$$code" = "200" ] || [ "$$code" = "302" ]; then \
			echo "[OK] SkyWalking UI (http://127.0.0.1:18080, HTTP $$code)"; \
		else \
			echo "[FAIL/未启动] SkyWalking UI (HTTP $$code)"; \
		fi
	@code=$$(curl -s -m 3 -o /dev/null -w "%{http_code}" http://127.0.0.1:9090/-/healthy); \
		if [ "$$code" = "200" ]; then \
			echo "[OK] Prometheus (http://127.0.0.1:9090, HTTP $$code)"; \
		else \
			echo "[FAIL/未启动] Prometheus (HTTP $$code)"; \
		fi
	@code=$$(curl -s -m 3 -o /dev/null -w "%{http_code}" http://127.0.0.1:3000/api/health); \
		if [ "$$code" = "200" ]; then \
			echo "[OK] Grafana (http://127.0.0.1:3000, HTTP $$code)"; \
		else \
			echo "[FAIL/未启动] Grafana (HTTP $$code)"; \
		fi

init-topics:
	@printf "等待 hct-rmqbroker 进入 healthy 状态..."
	@for i in $$(seq 1 30); do \
		status=$$(docker inspect -f '{{.State.Health.Status}}' hct-rmqbroker 2>/dev/null); \
		if [ "$$status" = "healthy" ]; then printf " 就绪!\n"; break; fi; \
		printf "."; sleep 2; \
		if [ "$$i" -eq 30 ]; then printf "\n错误: hct-rmqbroker 启动超时，请执行 docker logs hct-rmqbroker 排查\n"; exit 1; fi; \
	done
	docker exec hct-rmqbroker sh mqadmin updateTopic -n rmqnamesrv:9876 -t hct_trade_domain_events -c DefaultCluster -a +message.type=TRANSACTION
	docker exec hct-rmqbroker sh mqadmin updateTopic -n rmqnamesrv:9876 -t hct_order_timeout_delay -c DefaultCluster -a +message.type=DELAY

seed-db:
	@test -n "$(MYSQL_PASS)" || (echo "错误: 请先在根目录 .env 中配置 MYSQL_PASS" && exit 1)
	docker exec -i -e MYSQL_PWD="$(MYSQL_PASS)" hct-mysql \
	  mysql -uroot flash_trade < deploy/sql/seed_5m_orders.sql

warm-redis:
	@test -n "$(MYSQL_PASS)" || (echo "错误: 请先在根目录 .env 中配置 MYSQL_PASS" && exit 1)
	@echo "Warming 10,000 SKUs into Redis 7.2 via pipeline..."
	docker exec -e MYSQL_PWD="$(MYSQL_PASS)" hct-mysql \
	  mysql -uroot -N -B -e "SELECT CONCAT('SET hct:stock:', sku_id, ' ', available_stock) FROM flash_trade.t_sku_stock;" \
	  | awk '{printf "%s\r\n", $$0}' \
	  | docker exec -i hct-redis redis-cli --pipe

run-baseline:
	@if [ "$(SW_ENABLE)" = "1" ] && [ ! -f "$(SW_AGENT_JAR)" ]; then echo "错误: 未找到 $(SW_AGENT_JAR)"; exit 1; fi
	@mkdir -p logs
	mvn clean package -DskipTests
	java -Xms$(JVM_HEAP) -Xmx$(JVM_HEAP) -XX:+UseG1GC -XX:MaxGCPauseMillis=50 \
	  -Xlog:gc*:file=logs/gc-baseline.log:time,uptime,level,tags \
	  $(SW_JVM_OPTS) \
	  -DTRADE_MODE=baseline \
	  -jar $(JAR_FILE)

run-refactored:
	@if [ "$(SW_ENABLE)" = "1" ] && [ ! -f "$(SW_AGENT_JAR)" ]; then echo "错误: 未找到 $(SW_AGENT_JAR)"; exit 1; fi
	@mkdir -p logs
	mvn clean package -DskipTests
	java -Xms$(JVM_HEAP) -Xmx$(JVM_HEAP) -XX:+UseZGC -XX:+ZGenerational -XX:SoftMaxHeapSize=$(ZGC_SOFT_HEAP) \
	  -Xlog:gc*:file=logs/gc-zgc.log:time,uptime,level,tags \
	  $(SW_JVM_OPTS) \
	  -DTRADE_MODE=refactored \
	  -jar $(JAR_FILE)

# IDEA 右侧 Makefile 面板一键带 SkyWalking Agent 启动的快捷目标
run-baseline-sw:
	@$(MAKE) run-baseline SW_ENABLE=1

run-refactored-sw:
	@$(MAKE) run-refactored SW_ENABLE=1

bench:
	@mkdir -p benchmark/results
	@TS=$$(date +%Y%m%d_%H%M%S); \
	jmeter -n -t benchmark/trade_order_64c.jmx \
	  -Jhost=127.0.0.1 -Jport=8080 -Jthreads=64 -Jduration=900 \
	  -l benchmark/results/run_$$TS.jtl \
	  -e -o benchmark/results/report_$$TS