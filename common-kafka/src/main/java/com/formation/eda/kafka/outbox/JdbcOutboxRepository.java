package com.formation.eda.kafka.outbox;

import org.springframework.jdbc.core.simple.JdbcClient;

import java.util.List;
import java.util.Optional;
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
                                correlation_id, partition_key, topic, payload, traceparent)
            values (?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?)
            returning id
            """;

    private static final String LAST_PUBLISHED = """
            select last_published_sequence
            from outbox_progress
            where aggregate_id = ?
            """;

    // Les lignes a publier. Un agregat qui a UNE ligne en quarantaine est exclu en entier :
    // publier ses lignes suivantes casserait son ordre, et c'est ce que toute la phase protege.
    //
    // Tri par (aggregate_id, aggregate_sequence) et NON par id : un bigserial est attribue a
    // l'INSERT, pas au COMMIT. L'index partiel outbox_pending_idx porte exactement ces deux
    // colonnes, donc ce tri est servi sans lecture supplementaire.
    private static final String PENDING_CANDIDATES = """
            select id, aggregate_id, aggregate_sequence, event_type, event_id,
                   correlation_id, partition_key, topic, payload::text, attempts, traceparent
            from outbox o
            where o.published_at is null
              and o.quarantined_at is null
              -- Report d'un echec transitoire (P11-T7) : la ligne reste en attente et reste
              -- comptee comme telle, elle n'est simplement pas reessayee avant son echeance.
              -- clock_timestamp() et non now() : now() rend l'instant du DEBUT de la
              -- transaction, donc un tour de polling long comparerait a une heure perimee.
              and (o.next_attempt_at is null or o.next_attempt_at <= clock_timestamp())
              and not exists (
                  select 1 from outbox q
                  where q.aggregate_id = o.aggregate_id
                    and q.quarantined_at is not null
              )
            order by o.aggregate_id, o.aggregate_sequence
            limit ?
            """;

    // skip locked : une seconde instance ne prend jamais la meme ligne. A appeler DANS une
    // transaction, sinon le verrou est relache aussitot et ne protege rien.
    private static final String LOCK_FOR_PUBLICATION = """
            select id, aggregate_id, aggregate_sequence, event_type, event_id,
                   correlation_id, partition_key, topic, payload::text, attempts, traceparent
            from outbox
            where id = ? and published_at is null and quarantined_at is null
            for update skip locked
            """;

    // clock_timestamp() et non now() : now() est l'heure de DEBUT de transaction. Ici une
    // transaction par ligne rend l'ecart negligeable, mais un diagnostic qui lit cette colonne
    // doit y trouver l'instant de publication, pas celui de l'ouverture de la transaction.
    private static final String MARK_PUBLISHED = """
            update outbox set published_at = clock_timestamp() where id = ?
            """;

    // La borne de contiguite, dans la MEME transaction que le marquage. Marquer sans avancer la
    // borne ferait republier la ligne au tour suivant ; avancer sans marquer la ferait sauter.
    private static final String ADVANCE_PROGRESS = """
            insert into outbox_progress (aggregate_id, last_published_sequence)
            values (?, ?)
            on conflict (aggregate_id) do update
                set last_published_sequence = greatest(outbox_progress.last_published_sequence,
                                                       excluded.last_published_sequence)
            """;

    // Verrou TRANSACTIONNEL : relache au commit comme au rollback. Un pg_advisory_lock de
    // session survivrait au retour de la connexion dans le pool Hikari, et un publisher qui
    // leve laisserait l'outbox bloquee definitivement.
    private static final String TRY_PUBLISHER_LOCK = """
            select pg_try_advisory_xact_lock(?)
            """;

    private static final String RECORD_FAILURE = """
            update outbox
               set attempts = attempts + 1,
                   last_error = ?,
                   next_attempt_at = ?
             where id = ?
            """;

    private static final String QUARANTINE = """
            update outbox
               set attempts = attempts + 1,
                   last_error = ?,
                   quarantined_at = clock_timestamp(),
                   next_attempt_at = null
             where id = ?
            """;

    // Purge bornee : la purge partage le thread du polling, donc une purge longue retarde la
    // publication. L'index partiel outbox_published_idx sert ce where.
    private static final String PURGE_PUBLISHED = """
            delete from outbox
             where id in (
                 select id from outbox
                  where published_at is not null and published_at < ?
                  limit ?
             )
            """;

    // coalesce : une file vide donne 0, pas null — une gauge ne doit pas disparaitre quand tout
    // va bien. L'index partiel outbox_pending_age_idx sert ce min().
    private static final String OLDEST_PENDING_AGE = """
            select coalesce(extract(epoch from (clock_timestamp() - min(created_at))), 0)
              from outbox
             where published_at is null and quarantined_at is null
            """;

    private static final String PENDING_COUNT = """
            select count(*) from outbox where published_at is null and quarantined_at is null
            """;

    private static final String QUARANTINED_COUNT = """
            select count(*) from outbox where quarantined_at is not null
            """;

    /** Cle arbitraire mais STABLE du verrou du publisher. */
    private static final long PUBLISHER_LOCK_KEY = 5_000_001L;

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
                .param(record.traceparent())
                .query(Long.class)
                .single();
    }

    @Override
    public List<OutboxRecord> pendingCandidates(int limit) {
        return jdbcClient.sql(PENDING_CANDIDATES).param(limit).query(OutboxRecordMapper.INSTANCE).list();
    }

    @Override
    public Optional<OutboxRecord> lockForPublication(long id) {
        return jdbcClient.sql(LOCK_FOR_PUBLICATION).param(id)
                .query(OutboxRecordMapper.INSTANCE).optional();
    }

    @Override
    public void markPublished(long id, String aggregateId, long aggregateSequence) {
        jdbcClient.sql(MARK_PUBLISHED).param(id).update();
        jdbcClient.sql(ADVANCE_PROGRESS).param(aggregateId).param(aggregateSequence).update();
    }

    @Override
    public boolean tryAcquirePublisherLock() {
        return Boolean.TRUE.equals(
                jdbcClient.sql(TRY_PUBLISHER_LOCK).param(PUBLISHER_LOCK_KEY)
                        .query(Boolean.class).single());
    }

    @Override
    public void recordFailure(long id, String cause, java.time.Instant nextAttemptAt) {
        jdbcClient.sql(RECORD_FAILURE)
                .param(cause)
                .param(nextAttemptAt == null ? null : java.sql.Timestamp.from(nextAttemptAt))
                .param(id)
                .update();
    }

    @Override
    public void quarantine(long id, String cause) {
        jdbcClient.sql(QUARANTINE).param(cause).param(id).update();
    }

    @Override
    public int purgePublishedBefore(java.time.Instant threshold, int limit) {
        return jdbcClient.sql(PURGE_PUBLISHED)
                .param(java.sql.Timestamp.from(threshold)).param(limit).update();
    }

    @Override
    public double oldestPendingAgeSeconds() {
        return jdbcClient.sql(OLDEST_PENDING_AGE).query(Double.class).single();
    }

    @Override
    public long pendingCount() {
        return jdbcClient.sql(PENDING_COUNT).query(Long.class).single();
    }

    @Override
    public long quarantinedCount() {
        return jdbcClient.sql(QUARANTINED_COUNT).query(Long.class).single();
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
