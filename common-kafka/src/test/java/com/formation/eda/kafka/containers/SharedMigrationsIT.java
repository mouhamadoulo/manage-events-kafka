package com.formation.eda.kafka.containers;

import java.util.List;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Les migrations <b>partagees</b> appliquees a un vrai Postgres 18 (P10-T3).
 *
 * <p>Elles vivent dans le jar de {@code common-kafka} et sont appliquees par <b>cinq</b> services.
 * Chacun les teste donc indirectement, par ses propres IT — mais aucun ne les teste
 * <b>depuis ce module</b>, la ou elles sont ecrites, ce qui veut dire qu'une regression s'y
 * decouvrait toujours ailleurs, dans un service qui ne l'avait pas causee.
 *
 * <p>Ce qui est verifie n'est pas « le SQL passe » — Flyway le dirait — mais les deux invariants
 * que le depot a payes :
 *
 * <ul>
 *   <li>la cle primaire de {@code processed_event} est <b>composite</b>
 *       {@code (event_id, consumer_group)}. Avec {@code event_id} seul, le premier service a
 *       traiter un evenement le marquerait pour les quatre autres ;</li>
 *   <li>{@code outbox} n'a qu'<b>une</b> contrainte unique susceptible de servir d'arbitre a un
 *       {@code on conflict}. Une seconde unicite sur la meme table fait <b>lever</b> l'instruction
 *       sous concurrence, et seulement sous concurrence (CLAUDE.md §5).</li>
 * </ul>
 */
@DisplayName("les migrations partagees contre un vrai Postgres")
class SharedMigrationsIT {

    private static JdbcClient jdbc;

    @BeforeAll
    static void migrate() {
        DataSource dataSource = dataSource();

        // WHY Flyway par programme : ce module n'a pas d'application, donc pas d'auto-configuration
        // a declencher. Corollaire a garder en tete — un IT comme celui-ci ne peut PAS attraper
        // l'absence de spring-boot-starter-flyway dans un service (CLAUDE.md §5) : il prouve que
        // les scripts sont justes, pas qu'ils sont joues.
        Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration/shared")
                .load()
                .migrate();

        jdbc = JdbcClient.create(dataSource);
    }

    @Test
    @DisplayName("les trois tables partagees existent")
    void thethreeSharedTablesExist() {
        assertThat(tableNames()).contains("processed_event", "outbox", "outbox_progress");
    }

    @Test
    @DisplayName("la cle primaire de processed_event est COMPOSITE")
    void theprocessedEventPrimaryKeyIsComposite() {
        List<String> columns = jdbc.sql("""
                        select a.attname
                          from pg_index i
                          join pg_attribute a
                            on a.attrelid = i.indrelid and a.attnum = any(i.indkey)
                         where i.indrelid = 'processed_event'::regclass
                           and i.indisprimary
                         order by a.attname
                        """)
                .query(String.class).list();

        // event_id seul ferait qu'un evenement marque par un service serait saute par les quatre
        // autres groupes : chacun perdrait son effet, en silence.
        assertThat(columns).containsExactly("consumer_group", "event_id");
    }

    @Test
    @DisplayName("source_topic est journalise mais HORS de la cle")
    void thesourceTopicIsLoggedButOutsideTheKey() {
        // L'y mettre ferait rejouer l'effet a chaque etage de retry : un record venu de .retry-1
        // est le MEME evenement.
        assertThat(columnsOf("processed_event")).contains("source_topic");

        List<String> keyColumns = jdbc.sql("""
                        select a.attname
                          from pg_index i
                          join pg_attribute a
                            on a.attrelid = i.indrelid and a.attnum = any(i.indkey)
                         where i.indrelid = 'processed_event'::regclass and i.indisprimary
                        """)
                .query(String.class).list();
        assertThat(keyColumns).doesNotContain("source_topic");
    }

    @Test
    @DisplayName("outbox n'a qu'UNE unicite, et c'est (aggregate_id, aggregate_sequence)")
    void theoutboxHasASingleUniqueConstraint() {
        // Le piege de la seconde contrainte unique : « on conflict (x) do nothing » ne designe
        // qu'UN arbitre, et une seconde unicite fait lever l'instruction — sous concurrence
        // seulement, donc jamais dans un test sequentiel.
        List<String> uniques = jdbc.sql("""
                        select indexdef from pg_indexes
                         where tablename = 'outbox' and indexdef like '%UNIQUE%'
                         order by indexname
                        """)
                .query(String.class).list();

        assertThat(uniques)
                .as("les index uniques de outbox, cle primaire comprise")
                .hasSize(2);
        assertThat(uniques).anyMatch(def -> def.contains("aggregate_id")
                && def.contains("aggregate_sequence"));
    }

    @Test
    @DisplayName("la version de Postgres est bien celle du compose")
    void thepostgresVersionIsTheComposeOne() {
        // Postgres 18 place ses donnees dans un sous-dossier nomme par version majeure : tous les
        // exemples anterieurs montent .../data et sont donc faux pour cette image (CLAUDE.md §5).
        // Le verifier ici evite de tester contre une autre version que celle du poste.
        String version = jdbc.sql("show server_version").query(String.class).single();
        assertThat(version).startsWith("18.");
    }

    private static List<String> tableNames() {
        return jdbc.sql("select tablename from pg_tables where schemaname = 'public'")
                .query(String.class).list();
    }

    private static List<String> columnsOf(String table) {
        return jdbc.sql("select column_name from information_schema.columns where table_name = ?")
                .param(table)
                .query(String.class).list();
    }

    private static DataSource dataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setUrl(IntegrationStack.jdbcUrl());
        dataSource.setUsername(IntegrationStack.username());
        dataSource.setPassword(IntegrationStack.password());
        return dataSource;
    }
}
