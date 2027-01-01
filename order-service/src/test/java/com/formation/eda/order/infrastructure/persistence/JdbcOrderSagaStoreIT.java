package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.order.domain.ExpiredSaga;
import com.formation.eda.order.domain.OrderSaga;
import com.formation.eda.order.domain.OrderSagaStore;
import com.formation.eda.order.domain.OrderStatus;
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
import java.sql.Connection;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * L'etat de la saga contre un vrai Postgres.
 *
 * <p>Ce que ce test cherche ne se voit <b>que</b> sur une vraie base : que deux reponses
 * <b>concurrentes</b> de la saga — deux topics, deux threads du conteneur — ne fassent pas avancer
 * la commande deux fois. Les doublures en memoire d'{@code AdvanceOrderServiceTest} ne peuvent rien
 * en dire : elles n'ont pas de verrou de ligne parce qu'elles n'ont pas de lignes.
 */
class JdbcOrderSagaStoreIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("orders")
                    .withUsername("eda")
                    .withPassword("eda");

    private static JdbcClient jdbc;
    private static OrderSagaStore store;

    @BeforeAll
    static void migrate() {
        POSTGRES.start();
        // Les MEMES emplacements que l'application : recopier le DDL ici validerait un schema que
        // la production n'a pas.
        Flyway.configure()
                .dataSource(dataSource())
                .locations("classpath:db/migration/shared", "classpath:db/migration/order")
                .load()
                .migrate();
        jdbc = JdbcClient.create(dataSource());
        store = new JdbcOrderSagaStore(jdbc);
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
    }

    @BeforeEach
    void clean() {
        jdbc.sql("truncate table order_reservation, order_line, orders").update();
    }

    private static DataSource dataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setUrl(POSTGRES.getJdbcUrl());
        dataSource.setUsername(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        return dataSource;
    }

    /** Pose une commande et ses lignes, comme {@code PlaceOrderService} le fait. */
    private static void givenOrder(String orderId, OrderStatus status, String... skus) {
        jdbc.sql("""
                        insert into orders (order_id, customer_id, status, total_amount,
                                            currency, correlation_id)
                        values (?, ?, ?, 10.00, 'EUR', ?)
                        """)
                .param(1, orderId).param(2, "customer-7").param(3, status.name())
                .param(4, "correlation-" + orderId)
                .update();
        for (int i = 0; i < skus.length; i++) {
            jdbc.sql("""
                            insert into order_line (order_id, line_no, sku, quantity, unit_price)
                            values (?, ?, ?, 1, 10.00)
                            """)
                    .param(1, orderId).param(2, i).param(3, skus[i])
                    .update();
        }
    }

    private static OffsetDateTime statusChangedAt(String orderId) {
        return jdbc.sql("select status_changed_at from orders where order_id = ?")
                .param(1, orderId).query(OffsetDateTime.class).single();
    }

    private static OrderStatus statusOf(String orderId) {
        return OrderStatus.valueOf(
                jdbc.sql("select status from orders where order_id = ?")
                        .param(1, orderId).query(String.class).single());
    }

    @Test
    @DisplayName("les migrations partagees et locales cohabitent")
    void allMigrationsCoexist() {
        List<String> applied = jdbc
                .sql("select script from flyway_schema_history order by installed_rank")
                .query(String.class).list();

        // Liste EXACTE, et non `contains` : c'est ce qui fait que l'ajout d'une migration passe par
        // une decision. V103 (P8-T1) a bien fait echouer ce test, ce qui est son travail — une
        // migration apparue sans qu'on la remarque est exactement ce qu'on ne veut pas.
        // V106 (P12-T8, le catalogue de prix) l'a fait echouer a son tour, et le build
        // complet est le seul endroit ou cela se voit : un IT part d'une base VIERGE, donc
        // la liste appliquee y est exactement celle du depot.
        assertThat(applied).containsExactly(
                "V1__processed_event.sql", "V2__outbox.sql", "V3__outbox_traceparent.sql",
                "V4__outbox_next_attempt.sql",
                "V5__outbox_progress_repair.sql",
                "V100__orders.sql", "V101__order_saga.sql", "V102__order_correlation.sql",
                "V103__order_events.sql", "V104__order_summary.sql",
                "V105__order_snapshot.sql", "V106__product_catalog.sql");
    }

    @Test
    @DisplayName("une commande inconnue n'est pas verrouillee, et ce n'est pas une erreur")
    void anUnknownOrderIsSimplyAbsent() {
        assertThat(store.lock("order-inconnue")).isEmpty();
    }

    @Test
    @DisplayName("la transition exige l'etat attendu, et le dit par son nombre de lignes")
    void theTransitionDemandsTheExpectedState() {
        givenOrder("order-1", OrderStatus.PENDING_PAYMENT, "SKU-A");

        assertThat(store.advance("order-1", OrderStatus.PENDING_PAYMENT, OrderStatus.PENDING_STOCK))
                .isTrue();
        // Rejouee, la MEME transition est refusee : la commande n'est plus dans l'etat attendu.
        // C'est la ceinture qui protege un etat terminal d'un ecrasement en silence.
        assertThat(store.advance("order-1", OrderStatus.PENDING_PAYMENT, OrderStatus.PENDING_STOCK))
                .isFalse();

        assertThat(statusOf("order-1")).isEqualTo(OrderStatus.PENDING_STOCK);
    }

    @Test
    @DisplayName("status_changed_at avance avec l'etat, pas avec la commande")
    void theStatusTimestampFollowsTheState() {
        // WHY cette colonne et pas created_at : P6-T7 cherchera les commandes BLOQUEES. Une
        // commande qui vient de passer en PENDING_STOCK n'est pas en retard parce qu'elle a ete
        // passee il y a longtemps.
        givenOrder("order-2", OrderStatus.PENDING_PAYMENT, "SKU-A");
        // WHY OffsetDateTime et non Instant : le pilote Postgres ne sait pas rendre un timestamptz
        // en Instant par getObject — il connait LocalDateTime, OffsetDateTime, LocalDate, LocalTime.
        OffsetDateTime avant = statusChangedAt("order-2");

        store.advance("order-2", OrderStatus.PENDING_PAYMENT, OrderStatus.PENDING_STOCK);

        assertThat(statusChangedAt("order-2")).isAfter(avant);
    }

    @Test
    @DisplayName("une reservation relivree ne cree pas une deuxieme ligne")
    void aRedeliveredReservationIsNotCountedTwice() {
        // LE piege §6.2, cote base : la cle primaire (order_id, sku) rend le comptage idempotent
        // par construction. Un compteur incremente atteindrait le total avec moins d'articles des
        // qu'un evenement est rejoue, et rien ne le dirait.
        givenOrder("order-3", OrderStatus.PENDING_STOCK, "SKU-A", "SKU-B");

        assertThat(store.recordReservation("order-3", "SKU-A", 2)).isTrue();
        assertThat(store.recordReservation("order-3", "SKU-A", 2)).isFalse();
        // Meme avec une autre quantite : c'est l'article qui compte. La decision tout ou rien a
        // deja eu lieu chez inventory-service (§6.3).
        assertThat(store.recordReservation("order-3", "SKU-A", 99)).isFalse();

        assertThat(store.reservedSkus("order-3")).containsExactly("SKU-A");
        assertThat(store.expectedSkus("order-3")).containsExactly("SKU-A", "SKU-B");
    }

    @Test
    @DisplayName("deux lignes sur le meme article n'attendent qu'une reservation")
    void twoLinesOnTheSameSkuExpectOneReservation() {
        // La cle primaire d'order_line est (order_id, line_no) : les deux lignes EXISTENT, aucune
        // n'est perdue. Mais la question posee a ces lignes porte sur les sku DISTINCTS, parce
        // qu'inventory-service ne publiera qu'un fait pour cet article.
        givenOrder("order-4", OrderStatus.PENDING_STOCK, "SKU-A", "SKU-A");

        assertThat(jdbc.sql("select count(*) from order_line where order_id = 'order-4'")
                .query(Long.class).single()).isEqualTo(2L);
        assertThat(store.expectedSkus("order-4")).containsExactly("SKU-A");
    }

    @Test
    @DisplayName("deux reponses concurrentes : la seconde attend le verrou, puis voit l'etat change")
    void twoConcurrentAnswersAreSerializedByTheRowLock() throws Exception {
        // Scenario reel : le dernier StockReserved et un ShipmentCreated en avance arrivent sur
        // deux topics, donc deux threads du conteneur, en meme temps. Les deux liraient
        // PENDING_STOCK — la lecture serait juste — et les deux feraient avancer l'etat : la
        // commande sauterait a COMPLETED sans etre passee par PENDING_SHIPMENT, et un
        // OrderCompleted partirait pour une commande non servie.
        //
        // WHY ce test ne peut PAS etre unitaire : ce qui est verifie est que le second `lock`
        // BLOQUE jusqu'au commit du premier. Une doublure en memoire n'a aucun moyen de bloquer.
        givenOrder("order-5", OrderStatus.PENDING_STOCK, "SKU-A");

        // Le premier garde le verrou jusqu'a ce que le second soit OBSERVE bloque dessus. Il y
        // avait ici une duree fixe de 600 ms, et deux assertions batiees sur elle : la premiere
        // exigeait que le second ait attendu plus de 300 ms. Les deux mesuraient la machine. Sur
        // un poste charge, le second peut mettre 500 ms a demander son verrou et n'attendre que
        // 100 ms — le test echoue alors sur une propriete parfaitement respectee ; a l'inverse,
        // allonger la duree ne fait que rendre l'echec plus rare, jamais impossible. Postgres
        // publie le fait cherche : un backend bloque porte wait_event_type = 'Lock'.
        CountDownLatch firstHoldsTheLock = new CountDownLatch(1);
        AtomicReference<OrderStatus> seenBySecond = new AtomicReference<>();
        AtomicBoolean secondWasReallyBlocked = new AtomicBoolean();
        AtomicLong secondWaitedMillis = new AtomicLong();
        AtomicInteger advanced = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();

        Runnable premier = () -> {
            try (Connection connection = dataSource().getConnection()) {
                connection.setAutoCommit(false);
                OrderSagaStore locking = new JdbcOrderSagaStore(
                        JdbcClient.create(new SingleConnectionSource(connection)));

                Optional<OrderSaga> saga = locking.lock("order-5");
                assertThat(saga).isPresent();
                firstHoldsTheLock.countDown();

                await().atMost(Duration.ofSeconds(10)).until(() -> backendsBlockedOnALock() >= 1);
                secondWasReallyBlocked.set(true);
                if (locking.advance("order-5", OrderStatus.PENDING_STOCK,
                        OrderStatus.PENDING_SHIPMENT)) {
                    advanced.incrementAndGet();
                }
                connection.commit();
            } catch (Exception e) {
                failure.set(e);
            }
        };

        Runnable second = () -> {
            try (Connection connection = dataSource().getConnection()) {
                connection.setAutoCommit(false);
                OrderSagaStore locking = new JdbcOrderSagaStore(
                        JdbcClient.create(new SingleConnectionSource(connection)));

                firstHoldsTheLock.await(10, TimeUnit.SECONDS);
                long debut = System.nanoTime();
                // Cet appel BLOQUE jusqu'au commit du premier : c'est tout l'objet du test.
                seenBySecond.set(locking.lock("order-5").orElseThrow().status());
                secondWaitedMillis.set((System.nanoTime() - debut) / 1_000_000);

                // Et il voit l'etat DEJA change, donc sa transition est refusee au lieu d'ecraser
                // celle du premier.
                if (locking.advance("order-5", OrderStatus.PENDING_STOCK,
                        OrderStatus.PENDING_SHIPMENT)) {
                    advanced.incrementAndGet();
                }
                connection.commit();
            } catch (Exception e) {
                failure.set(e);
            }
        };

        Thread t1 = new Thread(premier, "reponse-1");
        Thread t2 = new Thread(second, "reponse-2");
        t1.start();
        t2.start();
        t1.join(20_000);
        t2.join(20_000);

        assertThat(failure.get()).isNull();
        assertThat(secondWasReallyBlocked.get())
                .as("le second doit avoir ETE BLOQUE sur le verrou, pas lu un instantane obsolete")
                .isTrue();
        // La duree n'est plus une assertion : elle reste journalisee, parce qu'elle renseigne sur
        // la machine, et sur rien d'autre.
        assertThat(secondWaitedMillis.get()).as("duree d'attente mesuree, a titre indicatif")
                .isNotNegative();
        assertThat(seenBySecond.get())
                .as("il voit l'etat APRES le commit du premier")
                .isEqualTo(OrderStatus.PENDING_SHIPMENT);
        assertThat(advanced.get())
                .as("une seule transition appliquee")
                .isEqualTo(1);
        assertThat(statusOf("order-5")).isEqualTo(OrderStatus.PENDING_SHIPMENT);
    }

    /**
     * Le nombre de backends de cette base qui attendent un verrou, le notre exclu.
     *
     * <p>Une duree d'attente mesure la machine ; {@code pg_stat_activity} mesure le verrou. C'est
     * la difference entre un test qui espere sa premisse et un test qui l'etablit.
     */
    private long backendsBlockedOnALock() {
        return jdbc.sql("""
                        select count(*) from pg_stat_activity
                         where datname = current_database()
                           and pid <> pg_backend_pid()
                           and wait_event_type = 'Lock'
                        """)
                .query(Long.class).single();
    }

    @Test
    @DisplayName("une reservation pour une commande inexistante est refusee par la base")
    void aReservationForAnUnknownOrderIsRefused() {
        // La cle etrangere est une ceinture : le service verifie deja la commande avant d'ecrire.
        // Mais un INSERT peut venir d'ailleurs que de ce chemin de code.
        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> store.recordReservation("order-fantome", "SKU-A", 1))
                .hasMessageContaining("order_reservation_order_id_fkey");
    }

    /**
     * Une {@code DataSource} qui rend toujours la MEME connexion, pour tenir une transaction ouverte
     * pendant qu'un autre thread travaille.
     *
     * <p>WHY pas {@code SingleConnectionDataSource} de Spring : il faudrait lui interdire de fermer
     * la connexion, ce qui se dit en une ligne ici et se comprend mieux.
     */
    // --- P6-T7 : le balayage des commandes expirees ------------------------------------

    /** Vieillit une commande en reculant son horodatage d'etat. */
    private static void aged(String orderId, Duration by) {
        jdbc.sql("update orders set status_changed_at = clock_timestamp() - ?::interval"
                        + " where order_id = ?")
                .param(1, by.toSeconds() + " seconds").param(2, orderId)
                .update();
    }

    @Test
    @DisplayName("seules les commandes non terminales et immobiles sont prises")
    void onlyStuckNonTerminalOrdersAreTaken() {
        givenOrder("order-vieille", OrderStatus.PENDING_PAYMENT, "SKU-A");
        givenOrder("order-fraiche", OrderStatus.PENDING_STOCK, "SKU-A");
        givenOrder("order-finie", OrderStatus.COMPLETED, "SKU-A");
        givenOrder("order-annulee", OrderStatus.CANCELLED, "SKU-A");
        aged("order-vieille", Duration.ofMinutes(20));
        aged("order-finie", Duration.ofHours(5));
        aged("order-annulee", Duration.ofHours(5));

        List<ExpiredSaga> expired = store.lockExpired(Duration.ofMinutes(15), 100);

        // Une commande TERMINEE est immobile pour toujours : c'est normal, et l'annuler serait
        // la pire des regressions — un OrderCompleted suivi d'un OrderCancelled.
        assertThat(expired).extracting(ExpiredSaga::orderId).containsExactly("order-vieille");
    }

    @Test
    @DisplayName("la commande prise rend sa correlation et son age")
    void thetakenOrderCarriesItsCorrelationAndAge() {
        givenOrder("order-1", OrderStatus.PENDING_SHIPMENT, "SKU-A");
        aged("order-1", Duration.ofMinutes(42));

        ExpiredSaga saga = store.lockExpired(Duration.ofMinutes(15), 100).getFirst();

        // La correlation vient de la BASE : c'est la seule chose qui relie l'annulation par
        // expiration aux evenements qui l'ont precedee, et aucune enveloppe n'existe pour la
        // porter.
        assertThat(saga.correlationId()).isEqualTo("correlation-order-1");
        assertThat(saga.customerId()).isEqualTo("customer-7");
        assertThat(saga.status()).isEqualTo(OrderStatus.PENDING_SHIPMENT);
        // extract(epoch ...) rend des secondes : un interval Postgres n'a pas de conversion
        // JDBC vers un nombre, et le lire en double leverait a l'EXECUTION seulement.
        assertThat(saga.stuckFor()).isBetween(Duration.ofMinutes(41), Duration.ofMinutes(43));
    }

    @Test
    @DisplayName("le lot est borne, et prend les plus anciennes d'abord")
    void thebatchIsBoundedAndOldestFirst() {
        givenOrder("order-a", OrderStatus.PENDING_PAYMENT, "SKU-A");
        givenOrder("order-b", OrderStatus.PENDING_PAYMENT, "SKU-A");
        givenOrder("order-c", OrderStatus.PENDING_PAYMENT, "SKU-A");
        aged("order-a", Duration.ofHours(3));
        aged("order-b", Duration.ofHours(2));
        aged("order-c", Duration.ofHours(1));

        assertThat(store.lockExpired(Duration.ofMinutes(15), 2))
                .extracting(ExpiredSaga::orderId)
                .containsExactly("order-a", "order-b");
    }

    @Test
    @DisplayName("une ligne deja verrouillee est SAUTEE, et non attendue")
    void analreadyLockedRowIsSkippedNotAwaited() throws Exception {
        // WHY skip locked ICI alors que lock() ne l'utilise pas : ce sont deux questions
        // opposees. lock() vise une commande NOMMEE par un evenement — la sauter ferait
        // conclure qu'elle n'existe pas. Ici n'importe quelle commande expiree fait l'affaire,
        // et celle qu'une autre instance tient deja sera annulee par elle. Sans skip locked, la
        // seconde instance ATTENDRAIT, et deux balayages se serialiseraient pour rien.
        givenOrder("order-prise", OrderStatus.PENDING_PAYMENT, "SKU-A");
        givenOrder("order-libre", OrderStatus.PENDING_PAYMENT, "SKU-A");
        aged("order-prise", Duration.ofHours(3));
        aged("order-libre", Duration.ofHours(2));

        try (Connection connection = dataSource().getConnection()) {
            connection.setAutoCommit(false);
            // Une « autre instance » tient la plus ancienne.
            JdbcClient.create(new SingleConnectionSource(connection))
                    .sql("select order_id from orders where order_id = 'order-prise' for update")
                    .query(String.class).single();

            long start = System.currentTimeMillis();
            List<ExpiredSaga> expired = store.lockExpired(Duration.ofMinutes(15), 100);
            long waited = System.currentTimeMillis() - start;

            assertThat(expired).extracting(ExpiredSaga::orderId).containsExactly("order-libre");
            // Et sans attendre : la preuve que c'est bien skip locked et non un verrou relache.
            assertThat(waited).isLessThan(1_000);

            connection.rollback();
        }
    }

    private record SingleConnectionSource(Connection connection)
            implements DataSource {

        @Override
        public Connection getConnection() {
            return new NonClosingConnection(connection).proxy();
        }

        @Override
        public Connection getConnection(String username, String password) {
            return getConnection();
        }

        @Override
        public java.io.PrintWriter getLogWriter() {
            return null;
        }

        @Override
        public void setLogWriter(java.io.PrintWriter out) {
        }

        @Override
        public void setLoginTimeout(int seconds) {
        }

        @Override
        public int getLoginTimeout() {
            return 0;
        }

        @Override
        public java.util.logging.Logger getParentLogger() {
            return java.util.logging.Logger.getGlobal();
        }

        @Override
        public <T> T unwrap(Class<T> iface) {
            return iface.cast(this);
        }

        @Override
        public boolean isWrapperFor(Class<?> iface) {
            return iface.isInstance(this);
        }
    }

    /**
     * {@code JdbcClient} ferme la connexion qu'il emprunte apres chaque requete. Ici elle doit
     * survivre : c'est elle qui tient le verrou de ligne jusqu'au commit.
     */
    private record NonClosingConnection(Connection delegate) {

        Connection proxy() {
            return (Connection) java.lang.reflect.Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        if ("close".equals(method.getName())) {
                            return null;
                        }
                        return method.invoke(delegate, args);
                    });
        }
    }
}
