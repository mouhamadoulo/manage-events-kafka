package com.formation.eda.kafka.outbox;

import org.springframework.jdbc.core.simple.JdbcClient;

import java.util.OptionalLong;

/**
 * Implementation Postgres de {@link OutboxRepository}.
 *
 * <p>{@code JdbcClient} et non JPA : voir le javadoc d'{@link OutboxRecord}. Le partage de la
 * transaction avec l'entite JPA ne passe pas par l'ORM mais par la {@code DataSource}, et c'est
 * {@code JpaTransactionManager} qui les relie — point verifie par un test, parce que toute la
 * phase en depend.
 */
public class JdbcOutboxRepository implements OutboxRepository {

    private static final String NEXT_SEQUENCE = """
            select coalesce(max(aggregate_sequence), 0) + 1
            from outbox
            where aggregate_id = ?
            """;

    // ?::jsonb et non ? : un setString sur une colonne jsonb echoue avec
    // « column "payload" is of type jsonb but expression is of type character varying ».
    private static final String INSERT = """
            insert into outbox (aggregate_id, aggregate_sequence, event_type, event_id,
                                correlation_id, partition_key, topic, payload)
            values (?, ?, ?, ?, ?, ?, ?, ?::jsonb)
            returning id
            """;

    private static final String LAST_PUBLISHED = """
            select last_published_sequence
            from outbox_progress
            where aggregate_id = ?
            """;

    private final JdbcClient jdbcClient;

    public JdbcOutboxRepository(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public long nextSequenceFor(String aggregateId) {
        return jdbcClient.sql(NEXT_SEQUENCE).param(aggregateId).query(Long.class).single();
    }

    @Override
    public long insert(OutboxRecord record) {
        return jdbcClient.sql(INSERT)
                .param(record.aggregateId())
                .param(record.aggregateSequence())
                .param(record.eventType())
                .param(record.eventId())
                .param(record.correlationId())
                .param(record.partitionKey())
                .param(record.topic())
                .param(record.payload())
                .query(Long.class)
                .single();
    }

    @Override
    public OptionalLong lastPublishedSequence(String aggregateId) {
        return jdbcClient.sql(LAST_PUBLISHED)
                .param(aggregateId)
                .query(Long.class)
                .optional()
                .map(OptionalLong::of)
                .orElseGet(OptionalLong::empty);
    }
}
