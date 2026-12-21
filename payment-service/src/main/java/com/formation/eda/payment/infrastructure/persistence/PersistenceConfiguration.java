package com.formation.eda.payment.infrastructure.persistence;

import com.formation.eda.kafka.reliability.JdbcProcessedEventStore;
import com.formation.eda.kafka.reliability.ProcessedEventStore;
import com.formation.eda.payment.domain.PaymentLedger;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Les deux registres de ce service, branches sur la base {@code payments}.
 *
 * <p>WHY ces beans sont declares ici et non dans {@code common-kafka} : le registre d'idempotence
 * depend de la persistance du service, et {@code spring-boot-starter-jdbc} y est
 * {@code optional} — les services sans base ne doivent pas le voir. Une condition
 * {@code @ConditionalOnBean(JdbcClient.class)} ne reglerait rien : dans une configuration
 * utilisateur, elle est evaluee AVANT les auto-configurations, donc toujours fausse.
 *
 * <p>Les deux registres vivent dans la <b>meme base</b>, et ce n'est pas un detail : la marque
 * d'idempotence, la decision de paiement et la ligne d'outbox sont ecrites dans une seule
 * transaction. Les repartir sur deux bases rendrait toute la phase 5 fausse.
 */
@Configuration(proxyBeanMethods = false)
public class PersistenceConfiguration {

    @Bean
    ProcessedEventStore processedEventStore(JdbcClient jdbcClient) {
        return new JdbcProcessedEventStore(jdbcClient);
    }

    @Bean
    PaymentLedger paymentLedger(JdbcClient jdbcClient) {
        return new JdbcPaymentLedger(jdbcClient);
    }
}
