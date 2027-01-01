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

    // WHY le greatest avec outbox_progress : les deux tables n'ont pas la meme DUREE DE VIE. Les
    // lignes publiees de `outbox` sont effacees — par la purge de P5-T5, par un nettoyage de
    // laboratoire, par le truncate d'un test — alors que la marque de progres, elle, reste. Tirer
    // la sequence du seul max(outbox.aggregate_sequence) la fait donc REDEMARRER sous la marque,
    // et le publisher attend alors une ligne qui ne sera jamais ecrite : l'index unique
    // (aggregate_id, aggregate_sequence) interdit de reecrire celle qui manque.
    //
    // Mesure du 2026-12-31, sur la base de developpement d'inventory-service : progres a 6 pour
    // SKU-9, plus petite ligne en attente a 1, 500 lignes en attente, aucune publiee. 1 843 lignes
    // figees au total, attempts a 0 — jamais tentees, donc aucune erreur, aucun log au-dessus de
    // DEBUG. Le seul symptome etait une saga qui n'avancait plus.
    private static final String NEXT_SEQUENCE = """
            select greatest(
                       coalesce((select max(aggregate_sequence) from outbox
                                  where aggregate_id = ?), 0),
                       coalesce((select last_published_sequence from outbox_progress
                                  where aggregate_id = ?), 0)
                   ) + 1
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
    //
    // Le tri final est (rang, aggregate_id) et non (aggregate_id, aggregate_sequence) : le rang
    // etant le rang de la ligne DANS son agregat, le lot prend donc la premiere ligne de chaque
    // agregat, puis la deuxieme de chaque, et ainsi de suite. WHY : avec un tri par agregat, le
    // lot est BORNE (batch-size) et un agregat bloque qui porte plus de lignes que le lot le
    // remplit entierement, a chaque tour, pour toujours — tous les autres agregats sont affames,
    // y compris ceux dont la sequence est parfaitement contigue. Mesure du 2026-12-31 : 1 843
    // lignes figees alors que trois agregats sur cinq etaient sains, le premier dans l'ordre
    // alphabetique portant a lui seul 500 lignes bloquees.
    //
    // La contiguite n'y perd rien : OutboxPublisher retrie par (agregat, sequence) avant de
    // publier, et un agregat dont le rang 1 n'est pas publiable est de toute facon arrete.
    private static final String PENDING_CANDIDATES = """
            select id, aggregate_id, aggregate_sequence, event_type, event_id,
                   correlation_id, partition_key, topic, payload, attempts, traceparent
            from (
            select id, aggregate_id, aggregate_sequence, event_type, event_id,
                   correlation_id, partition_key, topic, payload::text as payload, attempts,
                   traceparent,
                   row_number() over (partition by aggregate_id
                                      order by aggregate_sequence) as rang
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
            ) candidats
            order by rang, aggregate_id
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

    // `published_at is null` : entre le select des candidats et cette mise a jour, une autre
    // instance a pu publier la ligne — elles se partagent la table, et seul le verrou de
    // lockForPublication protege la publication elle-meme. Condamner une ligne deja partie
    // mettrait son agregat entier de cote (le `not exists` de PENDING_CANDIDATES) pour un
    // evenement qui a pourtant atteint le broker : le pire des deux mondes, un arret complet
    // sans qu'il manque quoi que ce soit. Le where rend l'instruction sans effet dans ce cas.
    // Les trois requetes de la REPRISE (OutboxRequeueService). Le payload est exclu a dessein :
    // ces lignes partent dans une reponse HTTP, et le payload d'un evenement metier porte un
    // client, des articles et un montant.
    private static final String ROW_STATE = """
            select id, aggregate_id, aggregate_sequence, event_type, attempts, last_error,
                   quarantined_at, published_at
            from outbox
            where id = ?
            """;

    private static final String QUARANTINED_ROWS = """
            select id, aggregate_id, aggregate_sequence, event_type, attempts, last_error,
                   quarantined_at, published_at
            from outbox
            where quarantined_at is not null
            order by quarantined_at
            limit ?
            """;

    // Les memes conditions que celles que le service a verifiees : entre sa lecture et cette
    // mise a jour, le publisher a pu publier la ligne ou un autre operateur la reprendre. Sans
    // elles, la reprise annoncerait un succes en n'ayant rien fait — ou rouvrirait une ligne
    // deja partie. Zero ligne touchee est donc une reponse, pas une anomalie.
    private static final String REQUEUE = """
            update outbox
               set quarantined_at = null,
                   last_error = null,
                   attempts = 0,
                   next_attempt_at = null
             where id = ?
               and quarantined_at is not null
               and published_at is null
            """;

    private static final String QUARANTINE = """
            update outbox
               set attempts = attempts + 1,
                   last_error = ?,
                   quarantined_at = clock_timestamp(),
                   next_attempt_at = null
             where id = ?
               and published_at is null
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
        return jdbcClient.sql(NEXT_SEQUENCE)
                .param(aggregateId)
                .param(aggregateId)
                .query(Long.class)
                .single();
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

    // WHY un mapper explicite plutot que query(OutboxRowState.class) : la conversion d'un
    // timestamptz vers Instant par convention ne leve qu'a l'EXECUTION, et seulement sur la
    // premiere ligne lue — donc jamais dans un test qui n'en lit aucune. getTimestamp rend null
    // pour une colonne nulle, et les deux dates le sont dans le cas normal.
    private static final org.springframework.jdbc.core.RowMapper<OutboxRowState> ROW_STATE_MAPPER =
            (rs, numero) -> new OutboxRowState(
                    rs.getLong("id"),
                    rs.getString("aggregate_id"),
                    rs.getLong("aggregate_sequence"),
                    rs.getString("event_type"),
                    rs.getInt("attempts"),
                    rs.getString("last_error"),
                    instant(rs.getTimestamp("quarantined_at")),
                    instant(rs.getTimestamp("published_at")));

    private static java.time.Instant instant(java.sql.Timestamp valeur) {
        return valeur == null ? null : valeur.toInstant();
    }

    @Override
    public java.util.Optional<OutboxRowState> rowState(long id) {
        return jdbcClient.sql(ROW_STATE).param(id).query(ROW_STATE_MAPPER).optional();
    }

    @Override
    public List<OutboxRowState> quarantinedRows(int limit) {
        return jdbcClient.sql(QUARANTINED_ROWS).param(limit).query(ROW_STATE_MAPPER).list();
    }

    @Override
    public boolean requeue(long id) {
        return jdbcClient.sql(REQUEUE).param(id).update() == 1;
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
