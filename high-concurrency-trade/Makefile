.PHONY: infra-up infra-down seed-db warm-redis init-topics run-baseline run-refactored bench

infra-up:
	docker compose -f deploy/docker-compose.yml up -d

infra-down:
	docker compose -f deploy/docker-compose.yml down -v

init-topics:
	docker exec hct-rmqbroker sh mqadmin updateTopic -n rmqnamesrv:9876 -t hct_trade_domain_events -c DefaultCluster -a +message.type=TRANSACTION
	docker exec hct-rmqbroker sh mqadmin updateTopic -n rmqnamesrv:9876 -t hct_order_timeout_delay -c DefaultCluster -a +message.type=DELAY

seed-db:
	mysql -h127.0.0.1 -P3306 -uroot -pFtcDev_2026_8kQpLm < deploy/sql/seed_5m_orders.sql

warm-redis:
	@echo "Warming 10,000 SKUs into Redis 7.2 via pipeline..."
	mysql -h127.0.0.1 -P3306 -uroot -pFtcDev_2026_8kQpLm -N -B -e \
	  "SELECT CONCAT('SET hct:stock:', sku_id, ' ', available_stock) FROM flash_trade.t_sku_stock;" \
	  | redis-cli -h 127.0.0.1 -p 6379 --pipe

run-baseline:
	mvn clean package -DskipTests
	java -Xms4g -Xmx4g -XX:+UseG1GC -XX:MaxGCPauseMillis=50 \
	  -Xlog:gc*:file=logs/gc-baseline.log:time,uptime,level,tags \
	  -DTRADE_MODE=baseline \
	  -jar target/high-concurrency-trade-1.0.0-SNAPSHOT.jar

run-refactored:
	mvn clean package -DskipTests
	java -Xms4g -Xmx4g -XX:+UseZGC -XX:+ZGenerational -XX:SoftMaxHeapSize=3g \
	  -Xlog:gc*:file=logs/gc-zgc.log:time,uptime,level,tags \
	  -DTRADE_MODE=refactored \
	  -jar target/high-concurrency-trade-1.0.0-SNAPSHOT.jar

bench:
	jmeter -n -t benchmark/trade_order_64c.jmx \
	  -Jhost=127.0.0.1 -Jport=8080 -Jthreads=64 -Jduration=900 \
	  -l benchmark/results/run_$(shell date +%Y%m%d_%H%M%S).jtl \
	  -e -o benchmark/results/report_$(shell date +%Y%m%d_%H%M%S)