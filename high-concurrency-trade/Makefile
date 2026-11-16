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