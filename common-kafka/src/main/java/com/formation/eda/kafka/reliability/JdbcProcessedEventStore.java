package com.formation.eda.kafka.reliability;

import org.springframework.jdbc.core.simple.JdbcClient;

import java.util.UUID;

/**
 * Implementation Postgres de {@link ProcessedEventStore}.
 *
 * <p>WHY {@link JdbcClient} et non JPA : l'operation est un {@code INSERT ... ON CONFLICT DO
 * NOTHING} dont on lit le <b>nombre de lignes affectees</b>. JPA n'exprime pas cela — un
 * {@code persist()} suivi d'un {@code flush()} dans un {@code try/catch} de
 * {@code DataIntegrityViolationException} donnerait le meme resultat en masquant le mecanisme,
 * et en salissant la session Hibernate au passage. Ici, la requete SQL <b>est</b> le pattern.
 *
 * <p>Le resultat ne depend d'aucune lecture prealable : c'est la contrainte d'unicite de la
 * base qui arbitre, donc deux instances concurrentes du meme groupe ne peuvent pas traiter le
 * meme evenement.
 */
public class JdbcProcessedEventStore implements ProcessedEventStore {

    private static final String INSERT = """
            insert into processed_event (event_id, consumer_group, source_topic)
            values (?, ?, ?)
            on conflict (event_id, consumer_group) do nothing
            """;

    private static final String DELETE = """
            delete from processed_event
            where event_id = ? and consumer_group = ?
            """;

    // Purge bornee. Le sous-select sur la cle primaire composite est la seule facon d'appliquer
    // un LIMIT a un DELETE en Postgres.
    //
    // Pas d'index sur processed_at, donc ce balayage est sequentiel. C'est assume : la purge
    // tourne une fois par heure sur un thread dedie, et un index en plus couterait a CHAQUE
    // insert, c'est-a-dire a chaque evenement consomme. L'arbitrage est inverse de celui de
    // l'outbox, ou l'age est lu par une gauge toutes les quelques secondes.
    private static final String PURGE = """
            delete from processed_event
             where (event_id, consumer_group) in (
                 select event_id, consumer_group from processed_event
                  where processed_at < ?
                  limit ?
             )
            """;

    private final JdbcClient jdbcClient;

    public JdbcProcessedEventStore(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public boolean markProcessed(UUID eventId, String consumerGroup, String sourceTopic) {
        // 1 ligne inseree = premier traitement. 0 ligne = la cle existait, donc doublon.
        return jdbcClient.sql(INSERT)
                .param(eventId)
                .param(consumerGroup)
                .param(sourceTopic)
                .update() == 1;
    }

    @Override
    public void forget(UUID eventId, String consumerGroup) {
        jdbcClient.sql(DELETE)
                .param(eventId)
                .param(consumerGroup)
                .update();
    }

    @Override
    public int purgeBefore(java.time.Instant threshold, int limit) {
        return jdbcClient.sql(PURGE)
                .param(java.sql.Timestamp.from(threshold))
                .param(limit)
                .update();
    }
}
