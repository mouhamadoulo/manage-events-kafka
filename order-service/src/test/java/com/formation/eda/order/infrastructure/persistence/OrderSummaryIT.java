package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.order.domain.OrderStatus;
import com.formation.eda.order.domain.OrderSummary;
import com.formation.eda.order.domain.OrderSummaryStore;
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
import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * La projection de lecture contre un vrai Postgres (P8-T4).
 *
 * <p>Trois proprietes ne se verifient pas sans la base, et ce sont celles qui justifient la table :
 * que la <b>garde monotone</b> empeche une projection ancienne d'en ecraser une recente — y compris
 * <b>sous concurrence</b>, ou le cas sequentiel passerait meme avec un code faux —, que l'echelle
 * d'un montant traverse la colonne, et que la table n'a qu'<b>un seul</b> arbitre d'unicite.
 */
@DisplayName("Projection order_summary, contre un vrai Postgres")
class OrderSummaryIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("orders")
                    .withUsername("eda")
                    .withPassword("eda");

    private static JdbcClient jdbc;
    private static OrderSummaryStore store;

    @BeforeAll
    static void migrate() {
        POSTGRES.start();
        DataSource dataSource = dataSource();
        Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration/shared", "classpath:db/migration/order")
                .load()
                .migrate();
        jdbc = JdbcClient.create(dataSource);
        store = new JdbcOrderSummaryStore(jdbc);
    }

    private static DataSource dataSource() {
        DriverManagerDataSource source = new DriverManagerDataSource();
        source.setUrl(POSTGRES.getJdbcUrl());
        source.setUsername(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());
        return source;
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
    }

    @BeforeEach
    void clean() {
        jdbc.sql("truncate table order_summary").update();
    }

    private static OrderSummary summary(OrderStatus status, long version) {
        return new OrderSummary("order-1", "customer-7", status,
                new BigDecimal("120.00"), "EUR", 2,
                status == OrderStatus.COMPLETED ? "shipment-9" : null,
                status == OrderStatus.CANCELLED ? "PAYMENT_DECLINED" : null,
                version);
    }

    @Test
    @DisplayName("la migration cree la table order_summary")
    void theMigrationCreatesTheTable() {
        assertThat(jdbc.sql("select to_regclass('public.order_summary')").query(String.class).single())
                .isEqualTo("order_summary");
    }

    @Test
    @DisplayName("la table n'a qu'UN SEUL index unique : la cle primaire")
    void theTableHasExactlyOneUniqueIndex() {
        // Meme invariant que sur order_events, et pour la meme raison : `on conflict (order_id) do
        // update` ne designe qu'UN arbitre, et une seconde contrainte unique ferait lever
        // l'instruction sous concurrence au lieu de la resoudre. Verifie, pas commente.
        List<String> uniques = jdbc.sql("""
                        select indexdef from pg_indexes
                         where tablename = 'order_summary'
                           and indexdef like '%UNIQUE%'
                        """)
                .query(String.class).list();

        assertThat(uniques).hasSize(1);
        assertThat(uniques.getFirst()).contains("order_id");
    }

    @Test
    @DisplayName("une projection neuve est ecrite et se relit a l'identique")
    void aNewSummaryIsWrittenAndReadBack() {
        assertThat(store.save(summary(OrderStatus.PENDING_PAYMENT, 1))).isTrue();

        OrderSummary back = store.find("order-1").orElseThrow();
        assertThat(back.customerId()).isEqualTo("customer-7");
        assertThat(back.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
        assertThat(back.lineCount()).isEqualTo(2);
        assertThat(back.currency()).isEqualTo("EUR");
        assertThat(back.version()).isEqualTo(1);
        // L'echelle traverse la colonne numeric(19,2). isEqualTo, pas isEqualByComparingTo.
        assertThat(back.totalAmount()).isEqualTo(new BigDecimal("120.00"));
    }

    @Test
    @DisplayName("une version PLUS RECENTE remplace la projection en place")
    void aNewerVersionReplacesTheSummary() {
        store.save(summary(OrderStatus.PENDING_PAYMENT, 1));

        assertThat(store.save(summary(OrderStatus.COMPLETED, 2))).isTrue();

        OrderSummary back = store.find("order-1").orElseThrow();
        assertThat(back.status()).isEqualTo(OrderStatus.COMPLETED);
        assertThat(back.shipmentId()).isEqualTo("shipment-9");
        assertThat(back.version()).isEqualTo(2);
    }

    @Test
    @DisplayName("la MEME version ne change rien, et ce n'est pas une erreur")
    void theSameVersionChangesNothing() {
        // La redelivrance est le cas normal de ce depot. Lever ici ferait partir en DLT un
        // evenement parfaitement valide.
        store.save(summary(OrderStatus.COMPLETED, 2));

        assertThat(store.save(summary(OrderStatus.COMPLETED, 2))).isFalse();
        assertThat(store.find("order-1").orElseThrow().version()).isEqualTo(2);
    }

    @Test
    @DisplayName("une version PLUS ANCIENNE ne fait PAS revenir la projection en arriere")
    void anOlderVersionDoesNotMoveTheSummaryBackwards() {
        // LE test de cette tache. Sans la garde monotone, un evenement rejoue hors d'ordre — ce
        // qui arrive des qu'un etage de retry s'en mele — remettrait la commande « en attente de
        // paiement » alors qu'elle est livree. La lecture mentirait, sans une erreur et sans un
        // log, jusqu'au prochain evenement. C'est ce que remplace ici une simple comparaison de
        // versions, et c'est pourquoi aucune table de deduplication n'est necessaire.
        store.save(summary(OrderStatus.COMPLETED, 2));

        assertThat(store.save(summary(OrderStatus.PENDING_PAYMENT, 1))).isFalse();

        OrderSummary back = store.find("order-1").orElseThrow();
        assertThat(back.status()).isEqualTo(OrderStatus.COMPLETED);
        assertThat(back.version()).isEqualTo(2);
    }

    @Test
    @DisplayName("une commande sans projection n'est pas une erreur")
    void anUnprojectedOrderIsSimplyAbsent() {
        assertThat(store.find("order-jamais-projetee")).isEmpty();
    }

    @Test
    @DisplayName("clear() efface toute la projection")
    void clearEmptiesTheProjection() {
        store.save(summary(OrderStatus.COMPLETED, 2));
        store.save(new OrderSummary("order-2", "customer-9", OrderStatus.PENDING_PAYMENT,
                new BigDecimal("7.50"), "EUR", 1, null, null, 1));

        assertThat(store.clear()).isEqualTo(2);
        assertThat(store.find("order-1")).isEmpty();
        assertThat(store.find("order-2")).isEmpty();
    }

    @Test
    @DisplayName("sous CONCURRENCE, la projection finit a la version la plus HAUTE")
    void underConcurrencyTheHighestVersionWins() throws Exception {
        // En sequentiel, la garde monotone passe meme si elle est ecrite a l'envers : il suffit
        // d'appliquer dans l'ordre. Sous concurrence, huit versions arrivent dans un ordre
        // quelconque, et c'est la clause `where ... version < excluded.version` qui doit trancher.
        // Un `do update` sans cette clause laisserait gagner le DERNIER arrive, pas le plus
        // recent — et rien ne le signalerait.
        int threads = 8;
        CountDownLatch go = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger written = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();

        for (int i = 0; i < threads; i++) {
            long version = threads - i; // versions decroissantes : la premiere lancee est la plus haute
            new Thread(() -> {
                try {
                    go.await(5, TimeUnit.SECONDS);
                    if (store.save(summary(
                            version == threads ? OrderStatus.COMPLETED : OrderStatus.PENDING_PAYMENT,
                            version))) {
                        written.incrementAndGet();
                    }
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                } finally {
                    done.countDown();
                }
            }, "save-" + version).start();
        }

        go.countDown();
        assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();

        // Aucune exception : une ecriture ignoree rend `false`, elle n'annule pas la transaction.
        assertThat(failure.get()).isNull();
        assertThat(written.get()).isBetween(1, threads);

        OrderSummary back = store.find("order-1").orElseThrow();
        assertThat(back.version()).isEqualTo(threads);
        assertThat(back.status()).isEqualTo(OrderStatus.COMPLETED);
    }

    @Test
    @DisplayName("updated_at avance quand la projection change, et PAS quand elle est ignoree")
    void updatedAtMovesOnlyOnARealUpdate() {
        // updated_at sert a mesurer le lag de lecture (P8-T9). Le faire avancer sur une ecriture
        // ignoree ferait croire que la projection a suivi un evenement qu'elle n'a pas applique :
        // le lag mesure deviendrait faux, et toujours optimiste.
        store.save(summary(OrderStatus.PENDING_PAYMENT, 1));
        var first = updatedAt();

        assertThat(store.save(summary(OrderStatus.PENDING_PAYMENT, 1))).isFalse();
        assertThat(updatedAt()).isEqualTo(first);

        store.save(summary(OrderStatus.COMPLETED, 2));
        assertThat(updatedAt()).isAfterOrEqualTo(first);
    }

    private java.time.OffsetDateTime updatedAt() {
        return jdbc.sql("select updated_at from order_summary where order_id = ?")
                .param("order-1")
                .query(java.time.OffsetDateTime.class)
                .single();
    }
}
