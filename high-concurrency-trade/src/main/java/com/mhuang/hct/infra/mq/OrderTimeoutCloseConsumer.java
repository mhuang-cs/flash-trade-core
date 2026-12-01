package com.mhuang.hct.infra.mq;

import com.mhuang.hct.application.OrderTradeAppService;
import com.mhuang.hct.domain.exception.TradeExceptions.OptimisticLockConflictException;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.rocketmq.client.apis.ClientConfiguration;
import org.apache.rocketmq.client.apis.ClientException;
import org.apache.rocketmq.client.apis.ClientServiceProvider;
import org.apache.rocketmq.client.apis.consumer.ConsumeResult;
import org.apache.rocketmq.client.apis.consumer.FilterExpression;
import org.apache.rocketmq.client.apis.consumer.FilterExpressionType;
import org.apache.rocketmq.client.apis.consumer.PushConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;

@Component
public class OrderTimeoutCloseConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderTimeoutCloseConsumer.class);

    private final OrderTradeAppService tradeAppService;
    private final String endpoints;
    private final String topic;
    private final String consumerGroup;
    private PushConsumer pushConsumer;

    public OrderTimeoutCloseConsumer(OrderTradeAppService tradeAppService,
                                     @Value("${hct.rocketmq.endpoints}") String endpoints,
                                     @Value("${hct.rocketmq.topic-order-timeout}") String topic,
                                     @Value("${hct.rocketmq.consumer-group-timeout}") String consumerGroup) {
        this.tradeAppService = tradeAppService;
        this.endpoints = endpoints;
        this.topic = topic;
        this.consumerGroup = consumerGroup;
    }

    @PostConstruct
    public void start() throws ClientException {
        ClientServiceProvider provider = ClientServiceProvider.loadService();
        ClientConfiguration config = ClientConfiguration.newBuilder()
                .setEndpoints(endpoints)
                .setRequestTimeout(Duration.ofSeconds(3))
                .build();

        FilterExpression filter = new FilterExpression("ORDER_TIMEOUT_CLOSE", FilterExpressionType.TAG);
        this.pushConsumer = provider.newPushConsumerBuilder()
                .setClientConfiguration(config)
                .setConsumerGroup(consumerGroup)
                .setConsumptionThreadCount(16)
                .setSubscriptionExpressions(Collections.singletonMap(topic, filter))
                .setMessageListener(messageView -> {
                    String orderNo = StandardCharsets.UTF_8.decode(messageView.getBody()).toString();
                    try {
                        tradeAppService.handleTimeoutClose(orderNo, messageView.getMessageId().toString());
                        return ConsumeResult.SUCCESS;
                    } catch (OptimisticLockConflictException conflict) {
                        log.info("Timeout close encountered optimistic lock conflict on orderNo={}, retry later", orderNo);
                        return ConsumeResult.FAILURE;
                    } catch (Exception ex) {
                        log.error("Unexpected error closing timeout orderNo={}", orderNo, ex);
                        return ConsumeResult.FAILURE;
                    }
                })
                .build();
    }

    @PreDestroy
    public void shutdown() {
        if (pushConsumer != null) {
            try {
                pushConsumer.close();
            } catch (Exception e) {
                log.warn("Error shutting down OrderTimeoutCloseConsumer", e);
            }
        }
    }
}