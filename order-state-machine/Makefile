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