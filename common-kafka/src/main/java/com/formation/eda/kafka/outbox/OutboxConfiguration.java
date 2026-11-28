package com.formation.eda.kafka.outbox;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.ObjectMapper;

/**
 * L'outbox transactionnel, pour les services qui ecrivent un etat en base.
 *
 * <p>WHY une configuration importee et non un scan de composants : ces classes vivent dans
 * {@code common-kafka}, donc hors du scan des services. C'est la meme decision que pour la
 * mecanique de fiabilite de la phase 4, et pour la meme raison — ce qui vient de
 * {@code common-kafka} s'active par une ligne qu'on peut lire. Le deplacement de
 * {@code KafkaEventPublisher} l'a d'ailleurs demontre a nos frais : un {@code @Component} y est
 * invisible, et le contexte echoue au demarrage.
 *
 * <p>Elle importe {@link PublicationConfiguration} : l'outbox n'a de sens que si quelqu'un sait
 * publier.
 *
 * <p>Le service doit fournir une {@link JdbcClient} — donc avoir une base — et poser
 * {@code @EnableScheduling} s'il veut que le publisher tourne. Activer l'ordonnancement est une
 * decision du service, pas de cette bibliotheque.
 */
@Configuration(proxyBeanMethods = false)
@Import(PublicationConfiguration.class)
public class OutboxConfiguration {

    @Bean
    OutboxRepository outboxRepository(JdbcClient jdbcClient) {
        return new JdbcOutboxRepository(jdbcClient);
    }

    @Bean
    OutboxWriter outboxWriter(OutboxRepository outboxRepository, ObjectMapper objectMapper) {
        return new OutboxWriter(outboxRepository, objectMapper);
    }
}
