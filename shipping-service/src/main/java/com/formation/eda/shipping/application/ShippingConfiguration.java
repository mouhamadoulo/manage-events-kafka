package com.formation.eda.shipping.application;

import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.shipping.domain.OrderScopeProjection;
import com.formation.eda.shipping.domain.ReservationLedger;
import com.formation.eda.shipping.domain.ShipmentRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

/** Cablage du metier de l'expedition. */
@Configuration(proxyBeanMethods = false)
public class ShippingConfiguration {

    @Bean
    CreateShipmentService createShipmentService(OrderScopeProjection orders,
                                                ReservationLedger reservations,
                                                ShipmentRegistry shipments,
                                                OutboxWriter outbox) {
        return new CreateShipmentService(orders, reservations, shipments, outbox, Clock.systemUTC());
    }

    @Bean
    RememberOrderScopeService rememberOrderScopeService(OrderScopeProjection orders) {
        return new RememberOrderScopeService(orders);
    }
}
