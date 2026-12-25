package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.kafka.reliability.JdbcProcessedEventStore;
import com.formation.eda.kafka.reliability.ProcessedEventStore;
import com.formation.eda.order.domain.OrderEventStore;
import com.formation.eda.order.domain.OrderSagaStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Les registres que la saga ajoute a ce service, branches sur la base {@code orders}.
 *
 * <p>WHY ces beans sont declares ici et non dans {@code common-kafka} : le registre d'idempotence
 * depend de la persistance du service, et {@code spring-boot-starter-jdbc} y est {@code optional} —
 * les services sans base ne doivent pas le voir.
 *
 * <p>Les cinq tables — {@code processed_event}, {@code outbox}, {@code orders},
 * {@code order_line}, {@code order_reservation} — vivent dans la <b>meme</b> base, et ce n'est pas
 * un detail : la marque d'idempotence, le changement d'etat, la note de reservation et la ligne
 * d'outbox sont ecrits dans une seule transaction.
 */
@Configuration(proxyBeanMethods = false)
public class SagaPersistenceConfiguration {

    @Bean
    ProcessedEventStore processedEventStore(JdbcClient jdbcClient) {
        return new JdbcProcessedEventStore(jdbcClient);
    }

    @Bean
    OrderSagaStore orderSagaStore(JdbcClient jdbcClient) {
        return new JdbcOrderSagaStore(jdbcClient);
    }

    /**
     * L'event store de la phase 8 (P8-T1).
     *
     * <p>Il vit dans la <b>meme</b> base que les tables ci-dessus, et c'est la condition pour que
     * P8-T2 puisse ecrire l'histoire de l'agregat et sa ligne d'outbox dans une seule transaction.
     * Aucun code ne l'alimente encore : P8-T1 pose le stockage, pas son usage.
     */
    @Bean
    OrderEventStore orderEventStore(JdbcClient jdbcClient) {
        return new JdbcOrderEventStore(jdbcClient);
    }
}
