package com.mhuang.hct.infra.mq;

//import com.fasterxml.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectMapper;


import com.mhuang.hct.acl.event.DomainEventEnvelope;
import jakarta.annotation.PreDestroy;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.message.Message;
import org.apache.rocketmq.client.apis.producer.Producer;
import org.apache.rocketmq.client.apis.producer.Transaction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

@Component
public class TradeRocketMqGateway {

    private static final Logger log = LoggerFactory.getLogger(TradeRocketMqGateway.class);

    private final ClientServiceProvider provider;
    private final Producer txProducer;
    private final Producer delayProducer;
    private final ObjectMapper objectMapper;
    private final String tradeEventTopic;
    private final String timeoutDelayTopic;

    public TradeRocketMqGateway(OrderTransactionListener transactionListener,
                                ObjectMapper objectMapper,
                                @Value("${hct.rocketmq.endpoints}") String endpoints,
                                @Value("${hct.rocketmq.topic-trade-events}") String tradeEventTopic,
                                @Value("${hct.rocketmq.topic-order-timeout}") String timeoutDelayTopic) throws ClientException {
        this.objectMapper = objectMapper;
        this.tradeEventTopic = tradeEventTopic;
        this.timeoutDelayTopic = timeoutDelayTopic;
        this.provider = ClientServiceProvider.loadService();

        ClientConfiguration clientConfig = ClientConfiguration.newBuilder()
                .setEndpoints(endpoints)
                .setRequestTimeout(Duration.ofSeconds(3))
                .build();

        this.txProducer = provider.newProducerBuilder()
                .setClientConfiguration(clientConfig)
                .setTopics(tradeEventTopic)
                .setTransactionChecker(transactionListener)
                .build();

        this.delayProducer = provider.newProducerBuilder()
                .setClientConfiguration(clientConfig)
                .setTopics(timeoutDelayTopic)
                .build();
    }

    /**
     * 发送 Half Message 并返回可提交/回滚的 Transaction 句柄
     */
    public Transaction sendHalfDomainEvent(String txId, DomainEventEnvelope envelope) {
        try {
            String json = objectMapper.writeValueAsString(envelope);
            Transaction transaction = txProducer.beginTransaction();
            Message message = provider.newMessageBuilder()
                    .setTopic(tradeEventTopic)
                    .setTag(envelope.eventType())
                    .setKeys(envelope.aggregateId(), txId)
                    .addProperty(OrderTransactionListener.PROP_TX_ID, txId)
                    .addProperty(OrderTransactionListener.PROP_SEND_EPOCH_MS, String.valueOf(System.currentTimeMillis()))
                    .addProperty("schemaVersion", envelope.schemaVersion())
                    .setBody(json.getBytes(StandardCharsets.UTF_8))
                    .build();
            txProducer.send(message, transaction);
            return transaction;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to send RocketMQ 5.x half message for txId=" + txId, e);
        }
    }

    /**
     * 异步投递 RocketMQ 5.x 任意时间延迟消息（默认 15 分钟超时关单）
     */
    public void sendOrderTimeoutDelayAsync(String orderNo, long delaySeconds) {
        long deliverAtMs = System.currentTimeMillis() + delaySeconds * 1000L;
        Message delayMsg = provider.newMessageBuilder()
                .setTopic(timeoutDelayTopic)
                .setTag("ORDER_TIMEOUT_CLOSE")
                .setKeys(orderNo)
                .setDeliveryTimestamp(deliverAtMs)
                .setBody(orderNo.getBytes(StandardCharsets.UTF_8))
                .build();
        delayProducer.sendAsync(delayMsg).whenComplete((receipt, ex) -> {
            if (ex != null) {
                // 延迟消息投递偶发失败由兜底定时扫描 idx_status_expire 补齐，不影响主下单 SLA
                log.error("Async send timeout delay message failed for orderNo={}", orderNo, ex);
            }
        });
    }

    public String serializeEnvelope(DomainEventEnvelope envelope) {
        try {
            return objectMapper.writeValueAsString(envelope);
        } catch (Exception e) {
            throw new IllegalStateException("Serialize DomainEventEnvelope failed", e);
        }
    }

    @PreDestroy
    public void close() {
        try {
            txProducer.close();
            delayProducer.close();
        } catch (Exception e) {
            log.warn("Error closing RocketMQ producers", e);
        }
    }
}