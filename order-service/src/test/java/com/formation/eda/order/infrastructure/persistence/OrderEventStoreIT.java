package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventStore;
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
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * L'event store de la phase 8, contre un vrai Postgres.
 *
 * <p>Quatre proprietes ne se verifient <b>pas</b> sans la base, et ce sont precisement les quatre
 * qui justifient la table : que la cle primaire composite refuse une seconde ecriture sur la meme
 * sequence, que ce refus se comporte correctement <b>sous concurrence</b> (le cas sequentiel passe
 * meme quand le code est faux — CLAUDE.md §5), que la table n'a qu'<b>un seul</b> arbitre
 * d'unicite, et que le type {@code jsonb} refuse un payload qui n'est pas du JSON.
 *
 * <p>Un test sur une base en memoire validerait un schema que la production n'a pas.
 */
@DisplayName("OrderEventStore, contre un vrai Postgres")
class OrderEventStoreIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("orders")
                    .withUsername("eda")
                    .withPassword("eda");

    private static DataSource dataSource;
    private static JdbcClient jdbc;
    private static OrderEventStore store;

    @BeforeAll
    static void migrate() {
        POSTGRES.start();
        dataSource = dataSource();
        // Les MEMES emplacements que l'application : un DDL recopie ici validerait un schema que
        // la production n'a pas.
        Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration/shared", "classpath:db/migration/order")
                .load()
                .migrate();
        jdbc = JdbcClient.create(dataSource);
        store = new JdbcOrderEventStore(jdbc);
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
    }

    @BeforeEach
    void clean() {
        jdbc.sql("truncate table order_events").update();
    }

    private static DataSource dataSource() {
        DriverManagerDataSource source = new DriverManagerDataSource();
        source.setUrl(POSTGRES.getJdbcUrl());
        source.setUsername(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());
        return source;
    }

    private static OrderEventRecord event(String orderId, long sequence) {
        return new OrderEventRecord(
                orderId, sequence, "OrderPlaced", UUID.randomUUID(),
                Instant.parse("2026-12-25T10:15:30Z"),
                "{\"orderId\":\"" + orderId + "\",\"amount\":120.00}");
    }

    @Test
    @DisplayName("la migration cree la table order_events")
    void theMigrationCreatesTheTable() {
        List<String> applied = jdbc.sql("select script from flyway_schema_history order by installed_rank")
                .query(String.class).list();

        assertThat(applied).anyMatch(s -> s.contains("order_events"));
        assertThat(jdbc.sql("select to_regclass('public.order_events')").query(String.class).single())
                .isEqualTo("order_events");
    }

    @Test
    @DisplayName("un evenement ecrit se relit a l'identique")
    void anAppendedEventIsReadBackUnchanged() {
        OrderEventRecord written = event("order-1", 1);

        assertThat(store.append(written)).isTrue();

        List<OrderEventRecord> read = store.load("order-1");
        assertThat(read).hasSize(1);
        OrderEventRecord back = read.getFirst();
        assertThat(back.aggregateId()).isEqualTo("order-1");
        assertThat(back.sequence()).isEqualTo(1);
        assertThat(back.eventType()).isEqualTo("OrderPlaced");
        assertThat(back.eventId()).isEqualTo(written.eventId());
        assertThat(back.occurredAt()).isEqualTo(written.occurredAt().truncatedTo(ChronoUnit.MICROS));
        // Le payload est le CONTRAT : il doit ressortir tel qu'il est entre. Le test porte sur la
        // valeur 120.00, parce que le depot a deja paye une perte d'echelle silencieuse sur un
        // montant (CLAUDE.md §5) — et jsonb normalise le JSON qu'on lui donne.
        assertThat(back.payload()).contains("\"amount\": 120.00");
    }

    @Test
    @DisplayName("l'histoire ressort triee par sequence, quel que soit l'ordre d'ecriture")
    void theHistoryComesBackOrderedBySequence() {
        store.append(event("order-1", 3));
        store.append(event("order-1", 1));
        store.append(event("order-1", 2));

        assertThat(store.load("order-1").stream().map(OrderEventRecord::sequence))
                .containsExactly(1L, 2L, 3L);
    }

    @Test
    @DisplayName("reecrire la meme sequence ne fait rien, et n'ecrase pas l'evenement en place")
    void appendingAnExistingSequenceDoesNothing() {
        OrderEventRecord first = event("order-1", 1);
        store.append(first);

        OrderEventRecord intruder = new OrderEventRecord(
                "order-1", 1, "OrderCancelled", UUID.randomUUID(),
                Instant.parse("2026-12-25T11:00:00Z"), "{\"intrus\":true}");

        // WHY un retour booleen et non une exception : au REJEU, reecrire un evenement deja
        // stocke est le cas NORMAL, pas une panne. L'appelant doit pouvoir le distinguer d'un
        // conflit sans lire un message d'erreur.
        assertThat(store.append(intruder)).isFalse();

        List<OrderEventRecord> read = store.load("order-1");
        assertThat(read).hasSize(1);
        assertThat(read.getFirst().eventType()).isEqualTo("OrderPlaced");
        assertThat(read.getFirst().eventId()).isEqualTo(first.eventId());
    }

    @Test
    @DisplayName("deux agregats differents portent les memes numeros de sequence")
    void twoAggregatesShareTheSameSequenceNumbers() {
        // La sequence est locale a l'agregat. Sans cela, l'event store aurait besoin d'un compteur
        // global, donc d'un point de contention entre toutes les commandes.
        assertThat(store.append(event("order-1", 1))).isTrue();
        assertThat(store.append(event("order-2", 1))).isTrue();

        assertThat(store.load("order-1")).hasSize(1);
        assertThat(store.load("order-2")).hasSize(1);
    }

    @Test
    @DisplayName("lastSequence rend 0 pour un agregat inconnu, et le maximum sinon")
    void lastSequenceReportsTheHighestStoredSequence() {
        // 0 et non vide : la prochaine sequence a ecrire est « lastSequence + 1 » dans les deux
        // cas, donc un agregat neuf n'est pas un cas particulier pour l'appelant.
        assertThat(store.lastSequence("jamais-vu")).isZero();

        store.append(event("order-1", 1));
        store.append(event("order-1", 2));

        assertThat(store.lastSequence("order-1")).isEqualTo(2);
    }

    @Test
    @DisplayName("l'histoire d'un agregat inconnu est vide, pas une erreur")
    void loadingAnUnknownAggregateGivesAnEmptyHistory() {
        assertThat(store.load("jamais-vu")).isEmpty();
    }

    @Test
    @DisplayName("un payload qui n'est pas du JSON est refuse par la base")
    void aNonJsonPayloadIsRejected() {
        OrderEventRecord broken = new OrderEventRecord(
                "order-1", 1, "OrderPlaced", UUID.randomUUID(), Instant.now(), "ceci n'est pas du json");

        assertThatThrownBy(() -> store.append(broken)).isInstanceOf(RuntimeException.class);
        assertThat(store.load("order-1")).isEmpty();
    }

    @Test
    @DisplayName("la table n'a QU'UN seul arbitre d'unicite : sa cle primaire")
    void theTableHasExactlyOneUniqueConstraint() {
        // WHY ce test, qui ne ressemble a rien : `on conflict (...) do nothing` ne designe qu'UN
        // arbitre, et une SECONDE contrainte unique sur la table fait LEVER l'instruction — mais
        // seulement sous concurrence (CLAUDE.md §5, paye sur la table `shipment`). Une contrainte
        // ajoutee plus tard « pour etre sur » casserait donc l'ecriture idempotente ci-dessus,
        // sans qu'aucun test sequentiel ne change de couleur.
        List<String> uniques = jdbc.sql("""
                        select indexdef from pg_indexes
                         where tablename = 'order_events'
                           and indexdef like '%UNIQUE%'
                        """)
                .query(String.class).list();

        assertThat(uniques).hasSize(1);
        assertThat(uniques.getFirst()).contains("aggregate_id").contains("sequence");
    }

    @Test
    @DisplayName("sous CONCURRENCE, une seule des deux ecritures de la meme sequence passe")
    void onlyOneOfTwoConcurrentAppendsWins() throws Exception {
        // LE test de cette tache. En sequentiel, la pre-verification de `on conflict` trouve la
        // ligne et ne fait rien : le test passe meme si le schema est faux. En concurrence, les
        // deux insertions passent cette pre-verification — aucune n'est encore commitee — et c'est
        // la contrainte qui arbitre. Un second index unique ferait alors lever la perdante au lieu
        // de lui rendre `false` (CLAUDE.md §5). Seul un test concurrent sur une vraie base le voit.
        int threads = 8;
        CountDownLatch go = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger winners = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();

        for (int i = 0; i < threads; i++) {
            new Thread(() -> {
                try {
                    go.await(5, TimeUnit.SECONDS);
                    if (store.append(event("order-concurrent", 1))) {
                        winners.incrementAndGet();
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                } finally {
                    done.countDown();
                }
            }, "append-" + i).start();
        }

        go.countDown();
        assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();

        // Aucune exception : le perdant doit recevoir `false`, pas une transaction annulee. C'est
        // la difference entre « quelqu'un d'autre a gagne », qui est normal, et un trajet par les
        // etages de retry pour une situation parfaitement ordinaire.
        assertThat(failure.get()).isNull();
        assertThat(winners.get()).isEqualTo(1);
        assertThat(store.load("order-concurrent")).hasSize(1);
    }
}
