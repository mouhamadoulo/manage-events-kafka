package com.formation.eda.shipping.infrastructure.persistence;

import com.formation.eda.shipping.domain.OrderScopeProjection;
import com.formation.eda.shipping.domain.ReservationLedger;
import com.formation.eda.shipping.domain.Shipment;
import com.formation.eda.shipping.domain.ShipmentRegistry;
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
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le comptage et le registre d'expedition, contre un vrai Postgres.
 *
 * <p>Ce que ce test cherche ne se voit <b>que</b> sur une vraie base : qu'un article relivre ne
 * fasse pas avancer le compte, et surtout que deux livraisons <b>concurrentes</b> du dernier
 * {@code StockReserved} — deux partitions, deux threads — ne creent qu'un seul colis.
 */
class JdbcShippingIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("shipping")
                    .withUsername("eda")
                    .withPassword("eda");

    private static JdbcClient jdbc;
    private static OrderScopeProjection orders;
    private static ReservationLedger reservations;
    private static ShipmentRegistry shipments;

    @BeforeAll
    static void migrate() {
        POSTGRES.start();
        DataSource dataSource = dataSource();
        // Les MEMES emplacements que l'application : recopier le DDL ici validerait un schema que
        // la production n'a pas.
        Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration/shared", "classpath:db/migration/shipping")
                .load()
                .migrate();
        jdbc = JdbcClient.create(dataSource);
        orders = new JdbcOrderScopeProjection(jdbc);
        reservations = new JdbcReservationLedger(jdbc);
        shipments = new JdbcShipmentRegistry(jdbc);
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
    }

    @BeforeEach
    void clean() {
        jdbc.sql("truncate table shipment").update();
        jdbc.sql("truncate table reserved_line").update();
        jdbc.sql("truncate table expected_line").update();
    }

    private static DataSource dataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setUrl(POSTGRES.getJdbcUrl());
        dataSource.setUsername(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        return dataSource;
    }

    @Test
    @DisplayName("les migrations partagees et locales cohabitent")
    void allMigrationsCoexist() {
        List<String> applied = jdbc
                .sql("select script from flyway_schema_history order by installed_rank")
                .query(String.class).list();

        assertThat(applied).containsExactly(
                "V1__processed_event.sql", "V2__outbox.sql", "V3__outbox_traceparent.sql",
                "V4__outbox_next_attempt.sql",
                "V5__outbox_progress_repair.sql",
                "V100__shipping.sql");
    }

    @Test
    @DisplayName("un article relivre ne cree pas une deuxieme ligne")
    void aRedeliveredArticleIsNotCountedTwice() {
        // LE test de cette tache, cote base. La cle primaire (order_id, sku) est ce qui rend le
        // comptage idempotent par construction : un compteur incremente atteindrait le total avec
        // moins d'articles des qu'un evenement est rejoue, et rien ne le dirait.
        assertThat(reservations.record("order-1", "SKU-A", 2)).isTrue();
        assertThat(reservations.record("order-1", "SKU-A", 2)).isFalse();
        // Meme avec une quantite differente : c'est l'article qui compte, pas la quantite — la
        // decision tout ou rien a deja eu lieu chez inventory-service (§6.3).
        assertThat(reservations.record("order-1", "SKU-A", 99)).isFalse();

        assertThat(reservations.reservedSkus("order-1")).containsExactly("SKU-A");
        assertThat(jdbc.sql("select quantity from reserved_line where order_id = 'order-1'")
                .query(Integer.class).single())
                .as("la premiere quantite fait foi, le relivre ne la reecrit pas")
                .isEqualTo(2);
    }

    @Test
    @DisplayName("la projection des articles attendus ne se reecrit pas")
    void theProjectionIsWrittenOnce() {
        assertThat(orders.remember("order-2", Set.of("SKU-A", "SKU-B"))).isTrue();
        assertThat(orders.remember("order-2", Set.of("SKU-A", "SKU-B"))).isFalse();

        assertThat(orders.expectedSkus("order-2")).containsExactlyInAnyOrder("SKU-A", "SKU-B");
        assertThat(orders.expectedSkus("order-inconnue")).isEmpty();
    }

    @Test
    @DisplayName("la base refuse un numero de suivi vide")
    void theDatabaseRefusesABlankTracking() {
        // Un numero de suivi vide serait communique au client tel quel. Le record le refuse deja ;
        // la base le refuse aussi, parce qu'un INSERT peut venir d'ailleurs que du code applicatif.
        assertThatThrownBy(() -> shipments.claim(
                new Shipment("order-3", "ship-order-3", "COLISSIMO", "   ", Instant.now())))
                .hasMessageContaining("shipment_tracking_not_blank");
    }

    @Test
    @DisplayName("deux colis pour une commande sont impossibles, meme avec un autre shipmentId")
    void twoShipmentsForOneOrderAreImpossible() {
        assertThat(shipments.claim(Shipment.of("order-4", Instant.now()))).isTrue();
        // Deuxieme passage : refuse, et SANS exception — c'est le cas normal au deuxieme passage du
        // dernier StockReserved, pas une panne.
        assertThat(shipments.claim(Shipment.of("order-4", Instant.now()))).isFalse();
        // Et avec un AUTRE shipmentId : c'est la commande qui est unique, pas le colis. Un second
        // identifiant pour la meme commande reste un second colis.
        assertThat(shipments.claim(new Shipment("order-4", "ship-autre-4", "COLISSIMO",
                "TRK-AUTRE-4", Instant.now()))).isFalse();

        assertThat(shipments.find("order-4").orElseThrow().shipmentId())
                .isEqualTo("ship-order-4");
        assertThat(jdbc.sql("select count(*) from shipment where order_id = 'order-4'")
                .query(Long.class).single()).isEqualTo(1L);
    }

    @Test
    @DisplayName("shipment n'a qu'UNE contrainte unique : celle que le on conflict arbitre")
    void shipmentHasExactlyOneUniqueIndex() {
        // GARDE-FOU, et non une verification de style. « on conflict (order_id) do nothing » ne
        // designe qu'UN arbitre : toute autre contrainte unique sur cette table n'est pas couverte,
        // et une insertion qui la viole LEVE au lieu de ne rien faire. Ajouter un « unique » sur
        // shipment_id — ce que la premiere version de la migration faisait — rendait donc
        // twoConcurrentLastArticlesCreateOneShipment franchement rouge. Ce test echouerait avant
        // lui, et il dit pourquoi.
        List<String> uniqueIndexes = jdbc.sql("""
                        select indexname
                          from pg_indexes
                         where tablename = 'shipment'
                           and indexdef like '%UNIQUE%'
                         order by indexname
                        """)
                .query(String.class).list();

        assertThat(uniqueIndexes)
                .as("un second index unique casserait le « do nothing » sous concurrence")
                .containsExactly("shipment_pkey");
    }

    @Test
    @DisplayName("deux livraisons concurrentes du dernier article : un seul colis")
    void twoConcurrentLastArticlesCreateOneShipment() {
        // Scenario reel : le dernier StockReserved est livre deux fois, sur deux partitions, donc
        // traite par deux threads du conteneur en parallele. Les deux lisent « commande complete »
        // — la lecture est juste — et les deux tentent la creation. Sans la cle primaire sur
        // order_id, le client recevrait deux colis.
        orders.remember("order-5", Set.of("SKU-A"));
        reservations.record("order-5", "SKU-A", 1);

        CountDownLatch startLine = new CountDownLatch(1);
        AtomicInteger winners = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();

        Runnable attempt = () -> {
            try {
                startLine.await(10, TimeUnit.SECONDS);
                ShipmentRegistry registry = new JdbcShipmentRegistry(JdbcClient.create(dataSource()));
                if (registry.claim(Shipment.of("order-5", Instant.now()))) {
                    winners.incrementAndGet();
                }
            } catch (Exception e) {
                failure.set(e);
            }
        };

        Thread first = new Thread(attempt, "livraison-1");
        Thread second = new Thread(attempt, "livraison-2");
        first.start();
        second.start();
        startLine.countDown();
        try {
            first.join(15_000);
            second.join(15_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }

        assertThat(failure.get())
                .as("le perdant doit obtenir false, jamais une exception")
                .isNull();
        assertThat(winners.get()).isEqualTo(1);
        assertThat(jdbc.sql("select count(*) from shipment where order_id = 'order-5'")
                .query(Long.class).single()).isEqualTo(1L);
    }

    @Test
    @DisplayName("le numero de suivi retrouve son expedition")
    void theTrackingNumberFindsItsShipment() {
        shipments.claim(Shipment.of("order-6", Instant.now()));

        String orderId = jdbc.sql("select order_id from shipment where tracking_number = ?")
                .param(1, Shipment.trackingNumberFor("order-6"))
                .query(String.class).single();

        assertThat(orderId).isEqualTo("order-6");
    }
}
