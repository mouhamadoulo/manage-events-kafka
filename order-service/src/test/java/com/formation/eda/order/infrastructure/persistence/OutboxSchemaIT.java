package com.formation.eda.order.infrastructure.persistence;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le schéma de l'outbox, contre un vrai Postgres.
 *
 * <p>Trois choses ne se vérifient pas sans la base : qu'un payload non-JSON est refusé par le
 * type `jsonb`, que la contrainte d'unicité `(aggregate_id, aggregate_sequence)` tient — c'est
 * elle qui empêche deux transactions concurrentes d'attribuer la même séquence — et que les
 * index partiels servent bien les requêtes de la phase. Un `explain` est la seule preuve
 * possible pour le dernier point.
 */
class OutboxSchemaIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("orders")
                    .withUsername("eda")
                    .withPassword("eda");

    private static JdbcClient jdbc;

    @BeforeAll
    static void migrate() {
        POSTGRES.start();
        DataSource dataSource = dataSource();
        // Les MEMES emplacements que l'application : si le DDL etait recopie ici, le test
        // validerait un schema que la production n'a pas.
        Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration/shared", "classpath:db/migration/order")
                .load()
                .migrate();
        jdbc = JdbcClient.create(dataSource);
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
    }

    @BeforeEach
    void clean() {
        jdbc.sql("truncate table outbox").update();
        jdbc.sql("truncate table outbox_progress").update();
    }

    @Test
    @DisplayName("la migration partagee cree l'outbox et sa table de progression")
    void theSharedMigrationCreatesTheOutbox() {
        List<String> applied = jdbc.sql("select script from flyway_schema_history order by installed_rank")
                .query(String.class).list();

        assertThat(applied).contains("V1__processed_event.sql", "V2__outbox.sql", "V100__orders.sql");
        assertThat(tableExists("outbox")).isTrue();
        assertThat(tableExists("outbox_progress")).isTrue();
    }

    @Test
    @DisplayName("un payload qui n'est pas du JSON est refuse")
    void aNonJsonPayloadIsRejected() {
        assertThatThrownBy(() -> insert("order-1", 1, "{pas du json"))
                .hasMessageContaining("json");
    }

    @Test
    @DisplayName("deux lignes de meme sequence sur un meme agregat sont refusees")
    void twoRowsWithTheSameAggregateSequenceAreRejected() {
        insert("order-1", 1, "{\"a\":1}");

        // C'est cette contrainte qui arbitre entre deux transactions concurrentes sur le meme
        // agregat : l'une passe, l'autre rejoue. Sans elle, deux lignes porteraient la meme
        // sequence et l'ordre de publication deviendrait arbitraire.
        assertThatThrownBy(() -> insert("order-1", 1, "{\"a\":2}"))
                .hasMessageContaining("outbox_aggregate_sequence_unique");
    }

    @Test
    @DisplayName("la meme sequence sur un autre agregat est acceptee")
    void theSameSequenceOnAnotherAggregateIsAccepted() {
        insert("order-1", 1, "{\"a\":1}");
        insert("order-2", 1, "{\"a\":1}");

        assertThat(count("select count(*) from outbox")).isEqualTo(2);
    }

    @Test
    @DisplayName("les quatre index partiels existent")
    void thefourPartialIndexesExist() {
        List<String> indexes = jdbc.sql("select indexname from pg_indexes where tablename = 'outbox'")
                .query(String.class).list();

        assertThat(indexes).contains(
                "outbox_pending_idx", "outbox_pending_age_idx", "outbox_published_idx",
                // Sert la requete des candidats depuis que le report existe (P11-T7).
                "outbox_next_attempt_idx");
    }

    @Test
    @DisplayName("la requete d'age utilise son index partiel, sans scanner la file")
    void theAgeQueryUsesItsPartialIndex() {
        for (int i = 1; i <= 200; i++) {
            insert("order-" + i, 1, "{\"a\":1}");
        }
        jdbc.sql("analyze outbox").update();

        String plan = String.join(" ", jdbc.sql("""
                        explain select min(created_at) from outbox
                        where published_at is null and quarantined_at is null
                        """)
                .query(String.class).list());

        // Un index partiel sur `id` n'aurait pas servi min(created_at) : chaque scrape de la
        // metrique aurait scanne la file entiere.
        assertThat(plan).contains("outbox_pending_age_idx");
        assertThat(plan).doesNotContain("Seq Scan");
    }

    @Test
    @DisplayName("la table de progression survit a une purge des lignes publiees")
    void theProgressTableSurvivesAPurgeOfPublishedRows() {
        insert("order-1", 1, "{\"a\":1}");
        jdbc.sql("update outbox set published_at = clock_timestamp() where aggregate_id = 'order-1'").update();
        jdbc.sql("""
                insert into outbox_progress (aggregate_id, last_published_sequence)
                values ('order-1', 1)
                on conflict (aggregate_id) do update set last_published_sequence = 1
                """).update();

        // La purge efface l'historique publie. Si la borne de contiguite vivait dans `outbox`,
        // elle disparaitrait avec lui et l'agregat se bloquerait en silence : le publisher
        // attendrait une sequence 1 qu'il ne verrait plus jamais.
        jdbc.sql("delete from outbox where published_at is not null").update();

        assertThat(count("select count(*) from outbox")).isZero();
        assertThat(count("select last_published_sequence from outbox_progress where aggregate_id = 'order-1'"))
                .isEqualTo(1);
    }

    private void insert(String aggregateId, long sequence, String payload) {
        jdbc.sql("""
                insert into outbox (aggregate_id, aggregate_sequence, event_type, event_id,
                                    correlation_id, partition_key, topic, payload)
                values (?, ?, 'OrderPlaced', ?, 'corr-1', ?, 'shop.order.events.v1', ?::jsonb)
                """)
                .param(aggregateId).param(sequence).param(UUID.randomUUID())
                .param(aggregateId).param(payload)
                .update();
    }

    private long count(String sql) {
        return jdbc.sql(sql).query(Long.class).single();
    }

    private boolean tableExists(String name) {
        return jdbc.sql("select count(*) from information_schema.tables where table_name = ?")
                .param(name).query(Long.class).single() == 1L;
    }

    private static DataSource dataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setUrl(POSTGRES.getJdbcUrl());
        dataSource.setUsername(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        return dataSource;
    }
}
