package com.formation.eda.inventory.infrastructure.persistence;

import com.formation.eda.inventory.domain.InventoryLedger;
import com.formation.eda.inventory.domain.OrderLinesProjection;
import com.formation.eda.kafka.reliability.JdbcProcessedEventStore;
import com.formation.eda.kafka.reliability.ProcessedEventStore;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.JdbcTransactionManager;

import javax.sql.DataSource;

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
 * d'outbox sont ecrits dans une seule transaction — ce que le gestionnaire declare ci-dessous est
 * desormais seul a garantir.
 */
@Configuration(proxyBeanMethods = false)
public class PersistenceConfiguration {

    /**
     * Le gestionnaire de transaction de la BASE, declare explicitement et {@code @Primary}.
     *
     * <p><b>WHY il a fallu l'ecrire en P7-T1</b>, alors que Boot le fournissait jusque-la :
     * {@code DataSourceTransactionManagerAutoConfiguration} est
     * {@code @ConditionalOnMissingBean(TransactionManager.class)}. Poser
     * {@code spring.kafka.producer.transaction-id-prefix} fait apparaitre un
     * {@code KafkaTransactionManager}, donc <b>desactive</b> cette auto-configuration : le contexte
     * ne contenait plus qu'un seul gestionnaire, celui de Kafka, et tout {@code @Transactional} non
     * qualifie s'y rattachait. Verifie : {@code context.getBean(PlatformTransactionManager.class)}
     * rendait {@code KafkaTransactionManager}.
     *
     * <p>Effet reel du defaut : chaque instruction SQL de {@code reserve()} serait partie en
     * <b>auto-commit</b> a l'interieur d'une transaction de producteur Kafka. Le mouvement de stock
     * et sa ligne d'outbox ne seraient plus ecrits ensemble — la propriete meme pour laquelle le
     * pattern existe — et les verrous {@code for update} seraient relaches a chaque instruction.
     * Aucune erreur, aucun log : les ecritures reussissent une par une.
     *
     * <p>WHY {@code @Primary} plutot que qualifier chaque {@code @Transactional} : les annotations
     * a proteger ne sont pas toutes ici — {@code OutboxMaintenance}, {@code OutboxQuarantine} et
     * {@code TransactionalOutboxRowPublisher} vivent dans {@code common-kafka}, et un service qui
     * oublierait un qualifieur retomberait dans le meme silence. Le {@code KafkaTransactionManager}
     * reste present et injectable par son nom, pour le conteneur de listeners en P7-T2.
     */
    @Bean
    @Primary
    JdbcTransactionManager transactionManager(DataSource dataSource) {
        return new JdbcTransactionManager(dataSource);
    }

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
