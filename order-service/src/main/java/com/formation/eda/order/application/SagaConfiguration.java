package com.formation.eda.order.application;

import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.order.domain.OrderSagaStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Cablage de la machine a etats de la saga. */
@Configuration(proxyBeanMethods = false)
public class SagaConfiguration {

    @Bean
    AdvanceOrderService advanceOrderService(OrderSagaStore orders, OutboxWriter outbox) {
        return new AdvanceOrderService(orders, outbox);
    }
}
