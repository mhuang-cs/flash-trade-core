package com.mhuang.hct.infra.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 显式暴露 TransactionTemplate Bean。
 * Spring Boot 的 TransactionAutoConfiguration 会兜底注册，但 IDEA Spring Inspection
 * 对隐式自动装配识别不稳定，容易在 OrderTradeAppService 上误报
 * "Class doesn't contain a matching constructor for autowiring"。
 */
@Configuration
public class TransactionConfig {

    @Bean
    public TransactionTemplate transactionTemplate(PlatformTransactionManager transactionManager) {
        return new TransactionTemplate(transactionManager);
    }
}
