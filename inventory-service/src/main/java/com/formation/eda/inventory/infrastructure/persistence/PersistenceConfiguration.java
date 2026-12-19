package com.formation.eda.inventory.infrastructure.persistence;

import com.formation.eda.inventory.domain.InventoryLedger;
import com.formation.eda.inventory.domain.OrderLinesProjection;
import com.formation.eda.kafka.reliability.JdbcProcessedEventStore;
import com.formation.eda.kafka.reliability.ProcessedEventStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Les registres de ce service, branches sur la base {@code inventory}.
 *
 * <p>WHY ces beans sont declares ici et non dans {@code common-kafka} : le registre d'idempotence
 * depend de la persistance du service, et {@code spring-boot-starter-jdbc} y est {@code optional}.
 * Une condition {@code @ConditionalOnBean(JdbcClient.class)} ne reglerait rien : dans une
 * configuration utilisateur, elle est evaluee AVANT les auto-configurations, donc toujours fausse.
 *
 * <p>Les quatre tables — {@code processed_event}, {@code outbox}, {@code stock},
 * {@code reservation}, plus la projection {@code order_lines} — vivent dans la <b>meme</b> base, et
 * ce n'est pas un detail : la marque d'idempotence, le mouvement de stock, la decision et la ligne
 * d'outbox sont ecrits dans une seule transaction.
 */
@Configuration(proxyBeanMethods = false)
public class PersistenceConfiguration {

    @Bean
    ProcessedEventStore processedEventStore(JdbcClient jdbcClient) {
        return new JdbcProcessedEventStore(jdbcClient);
    }

    @Bean
    InventoryLedger inventoryLedger(JdbcClient jdbcClient) {
        return new JdbcInventoryLedger(jdbcClient);
    }

    @Bean
    OrderLinesProjection orderLinesProjection(JdbcClient jdbcClient) {
        return new JdbcOrderLinesProjection(jdbcClient);
    }
}
