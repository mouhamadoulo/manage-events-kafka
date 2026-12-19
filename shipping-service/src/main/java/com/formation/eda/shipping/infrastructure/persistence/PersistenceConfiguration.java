package com.formation.eda.shipping.infrastructure.persistence;

import com.formation.eda.kafka.reliability.JdbcProcessedEventStore;
import com.formation.eda.kafka.reliability.ProcessedEventStore;
import com.formation.eda.shipping.domain.OrderScopeProjection;
import com.formation.eda.shipping.domain.ReservationLedger;
import com.formation.eda.shipping.domain.ShipmentRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Les registres de ce service, branches sur la base {@code shipping}.
 *
 * <p>Les cinq tables — {@code processed_event}, {@code outbox}, {@code expected_line},
 * {@code reserved_line}, {@code shipment} — vivent dans la <b>meme</b> base, et ce n'est pas un
 * detail : la marque d'idempotence, la note de reservation, le colis et la ligne d'outbox sont
 * ecrits dans une seule transaction.
 */
@Configuration(proxyBeanMethods = false)
public class PersistenceConfiguration {

    @Bean
    ProcessedEventStore processedEventStore(JdbcClient jdbcClient) {
        return new JdbcProcessedEventStore(jdbcClient);
    }

    @Bean
    OrderScopeProjection orderScopeProjection(JdbcClient jdbcClient) {
        return new JdbcOrderScopeProjection(jdbcClient);
    }

    @Bean
    ReservationLedger reservationLedger(JdbcClient jdbcClient) {
        return new JdbcReservationLedger(jdbcClient);
    }

    @Bean
    ShipmentRegistry shipmentRegistry(JdbcClient jdbcClient) {
        return new JdbcShipmentRegistry(jdbcClient);
    }
}
