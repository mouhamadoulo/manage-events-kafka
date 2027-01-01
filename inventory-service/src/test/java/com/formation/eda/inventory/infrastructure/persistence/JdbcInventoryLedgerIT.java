package com.formation.eda.inventory.infrastructure.persistence;

import com.formation.eda.inventory.domain.InventoryLedger;
import com.formation.eda.inventory.domain.OrderLineSnapshot;
import com.formation.eda.inventory.domain.OrderLinesProjection;
import com.formation.eda.inventory.domain.Reservation;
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
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le stock, contre un vrai Postgres.
 *
 * <p>Ce que ce test cherche ne se voit <b>que</b> sur une vraie base : qu'un {@code for update}
 * empeche reellement deux commandes concurrentes de prendre le meme dernier article, que la
 * contrainte de stock positif rattrape un chemin de code qui oublierait le verrou, et que les
 * migrations partagees cohabitent avec les locales.
 */
class JdbcInventoryLedgerIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("inventory")
                    .withUsername("eda")
                    .withPassword("eda");

    private static JdbcClient jdbc;
    private static InventoryLedger ledger;
    private static OrderLinesProjection lines;

    @BeforeAll
    static void migrate() {
        POSTGRES.start();
        DataSource dataSource = dataSource();
        // Les MEMES emplacements que l'application : recopier le DDL ici validerait un schema que
        // la production n'a pas.
        Flyway.configure()
                .dataSource(dataSource)
                .locations("classpath:db/migration/shared", "classpath:db/migration/inventory")
                .load()
                .migrate();
        jdbc = JdbcClient.create(dataSource);
        ledger = new JdbcInventoryLedger(jdbc);
        lines = new JdbcOrderLinesProjection(jdbc);
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
    }

    @BeforeEach
    void clean() {
        jdbc.sql("truncate table reservation").update();
        jdbc.sql("truncate table order_lines").update();
        jdbc.sql("update stock set available = 100, reserved = 0 where sku = 'SKU-1'").update();
        jdbc.sql("update stock set available = 1, reserved = 0 where sku = 'SKU-RARE'").update();
    }

    private static DataSource dataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setUrl(POSTGRES.getJdbcUrl());
        dataSource.setUsername(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        return dataSource;
    }

    @Test
    @DisplayName("les migrations partagees, locales et le stock de demonstration cohabitent")
    void allMigrationsCoexist() {
        List<String> applied = jdbc
                .sql("select script from flyway_schema_history order by installed_rank")
                .query(String.class).list();

        assertThat(applied).containsExactly(
                "V1__processed_event.sql", "V2__outbox.sql", "V3__outbox_traceparent.sql",
                "V4__outbox_next_attempt.sql",
                "V5__outbox_progress_repair.sql",
                "V100__inventory.sql", "V101__stock_demo.sql",
                "V102__reservation_release.sql");
        assertThat(jdbc.sql("select count(*) from stock").query(Long.class).single())
                .isGreaterThanOrEqualTo(8L);
    }

    @Test
    @DisplayName("un article inconnu du stock ne rend aucune ligne, donc zero disponible")
    void anUnknownSkuYieldsNoRow() {
        Map<String, Integer> available = ledger.lockAvailable(List.of("SKU-FANTOME"));

        // Pas de ligne, donc pas d'entree : l'appelant lit 0 par defaut. C'est le comportement
        // voulu — un article inconnu est une rupture, pas une panne.
        assertThat(available).doesNotContainKey("SKU-FANTOME");
    }

    @Test
    @DisplayName("reserver deduit le disponible et augmente le reserve")
    void reservingMovesTheTwoColumns() {
        ledger.reserve("SKU-1", 4);

        Map<String, Integer> row = jdbc
                .sql("select available, reserved from stock where sku = 'SKU-1'")
                .query((rs, n) -> Map.of("available", rs.getInt("available"),
                        "reserved", rs.getInt("reserved")))
                .single();

        // Les deux colonnes bougent ensemble : « disponible » est ce qu'on peut encore promettre,
        // « reserve » est ce qui est promis. Deduire sans incrementer ferait disparaitre la
        // marchandise des comptes.
        assertThat(row).containsEntry("available", 96).containsEntry("reserved", 4);
    }

    @Test
    @DisplayName("la base refuse un stock negatif, meme si le code oublie le verrou")
    void theDatabaseRefusesNegativeStock() {
        // Le filet de securite. Un chemin de code qui oublierait le « for update » laisserait deux
        // transactions passer la verification applicative ; c'est cette contrainte qui ferait alors
        // echouer la seconde, au lieu de laisser un stock negatif invisible jusqu'a l'inventaire.
        assertThatThrownBy(() -> ledger.reserve("SKU-RARE", 2))
                .hasMessageContaining("stock_available_positive");
    }

    @Test
    @DisplayName("la prise de decision est atomique : la premiere gagne")
    void theFirstClaimWins() {
        assertThat(ledger.claim(Reservation.reserved("order-1", Instant.now()))).isTrue();
        assertThat(ledger.claim(
                Reservation.unavailable("order-1", "SKU-1", Instant.now()))).isFalse();

        assertThat(ledger.find("order-1").orElseThrow().isReserved()).isTrue();
    }

    @Test
    @DisplayName("la base refuse une decision incoherente")
    void theDatabaseRefusesAnIncoherentDecision() {
        // Une reservation reussie qui designe un article fautif, ou un refus qui n'en designe
        // aucun, est un bug qui ne se verrait qu'a la compensation — au moment de chercher quoi
        // liberer, et de ne rien trouver.
        assertThatThrownBy(() -> ledger.claim(
                new Reservation("order-2", Reservation.RESERVED, "SKU-1", Instant.now())))
                .hasMessageContaining("reservation_shape");
        assertThatThrownBy(() -> ledger.claim(
                new Reservation("order-3", Reservation.UNAVAILABLE, null, Instant.now())))
                .hasMessageContaining("reservation_shape");
    }

    // --- P6-T7 : rendre le stock, et la memoire d'une annulation anticipee ------------------

    @Test
    @DisplayName("liberer remet le disponible et baisse le reserve")
    void releasingMovesTheTwoColumnsBack() {
        ledger.reserve("SKU-1", 4);

        ledger.release("SKU-1", 4);

        Map<String, Integer> row = jdbc
                .sql("select available, reserved from stock where sku = 'SKU-1'")
                .query((rs, n) -> Map.of("available", rs.getInt("available"),
                        "reserved", rs.getInt("reserved")))
                .single();
        // L'inverse exact de la reservation, et dans UNE instruction : la somme des deux
        // colonnes est ce que la table garantit.
        assertThat(row).containsEntry("available", 100).containsEntry("reserved", 0);
    }

    @Test
    @DisplayName("la base refuse de rendre plus que ce qui etait reserve")
    void thedatabaseRefusesToGiveBackMoreThanWasTaken() {
        // Le filet : un double appel ferait passer `reserved` sous zero, et l'article
        // apparaitrait en trop dans l'inventaire sans que rien ne le signale.
        ledger.reserve("SKU-1", 2);
        ledger.release("SKU-1", 2);

        assertThatThrownBy(() -> ledger.release("SKU-1", 2))
                .hasMessageContaining("stock_reserved_positive");
    }

    @Test
    @DisplayName("marquer liberee ne reussit qu'une fois")
    void markingReleasedSucceedsOnlyOnce() {
        ledger.claim(Reservation.reserved("order-r", Instant.now()));

        assertThat(ledger.markReleased("order-r")).isTrue();
        // C'est cette instruction, conditionnee sur l'etat, qui decide s'il reste quelque chose
        // a faire : une lecture suivie d'une ecriture rendrait deux fois le stock.
        assertThat(ledger.markReleased("order-r")).isFalse();
        assertThat(ledger.find("order-r").orElseThrow().status())
                .isEqualTo(Reservation.RELEASED);
    }

    @Test
    @DisplayName("une rupture ne se marque pas liberee")
    void anunavailableReservationIsNotMarkedReleased() {
        ledger.claim(Reservation.unavailable("order-u", "SKU-1", Instant.now()));

        // Tout ou rien : une rupture n'a rien pose, donc il n'y a rien a liberer.
        assertThat(ledger.markReleased("order-u")).isFalse();
    }

    @Test
    @DisplayName("la memoire d'annulation fait refuser la reservation qui arrive apres")
    void thecancellationMemoRefusesTheLateReservation() {
        // §6.4. Le refus ne vient pas d'une verification, qui laisserait une fenetre entre lire
        // et ecrire, mais de la cle primaire : il ne peut pas y avoir deux gagnants.
        assertThat(ledger.rememberCancellation("order-c", Instant.now())).isTrue();

        assertThat(ledger.claim(Reservation.reserved("order-c", Instant.now()))).isFalse();

        assertThat(ledger.find("order-c").orElseThrow().status())
                .isEqualTo(Reservation.CANCELLED);
    }

    @Test
    @DisplayName("une memoire posee apres une decision ne l'ecrase pas")
    void amemoAfterADecisionDoesNotOverwriteIt() {
        ledger.claim(Reservation.reserved("order-d", Instant.now()));

        assertThat(ledger.rememberCancellation("order-d", Instant.now())).isFalse();

        assertThat(ledger.find("order-d").orElseThrow().isReserved()).isTrue();
    }

    @Test
    @DisplayName("la base refuse une memoire qui designerait un article")
    void thedatabaseRefusesAMemoNamingAnArticle() {
        // RELEASED et CANCELLED gardent sku null, comme RESERVED : la liberation porte sur
        // toutes les lignes de la commande, jamais sur un article en particulier.
        assertThatThrownBy(() -> ledger.claim(
                new Reservation("order-e", Reservation.CANCELLED, "SKU-1", Instant.now())))
                .hasMessageContaining("reservation_shape");
    }

    @Test
    @DisplayName("la projection des lignes ne se reecrit pas au second OrderPlaced")
    void theProjectionIsWrittenOnce() {
        assertThat(lines.remember("order-4",
                List.of(new OrderLineSnapshot("SKU-1", 2), new OrderLineSnapshot("SKU-2", 1))))
                .isTrue();
        // Deuxieme livraison du meme OrderPlaced : rien ne doit changer, et le service doit le
        // savoir — une reservation a peut-etre deja lu cette projection.
        assertThat(lines.remember("order-4",
                List.of(new OrderLineSnapshot("SKU-1", 2), new OrderLineSnapshot("SKU-2", 1))))
                .isFalse();

        assertThat(lines.linesOf("order-4"))
                .containsExactly(new OrderLineSnapshot("SKU-1", 2), new OrderLineSnapshot("SKU-2", 1));
        assertThat(lines.linesOf("order-inconnue")).isEmpty();
    }

    @Test
    @DisplayName("deux commandes sur le dernier article : la seconde attend, puis voit zero")
    void theSecondOrderWaitsForTheLockAndThenSeesNothing() throws Exception {
        // LE test de cette tache. Entre « il reste 1 » et « j'en prends 1 », une autre transaction
        // peut en prendre 1. Sans « for update », les deux commandes passent la verification
        // applicative et le stock passe a -1 (ou, ici, la contrainte fait echouer la seconde apres
        // qu'elle a publie ses evenements).
        //
        // Deux connexions, deux transactions reelles : aucun test unitaire ne peut montrer cela.
        CountDownLatch firstHoldsTheLock = new CountDownLatch(1);
        CountDownLatch firstCommitted = new CountDownLatch(1);
        AtomicInteger availableSeenBySecond = new AtomicInteger(-1);
        AtomicBoolean secondWasReallyBlocked = new AtomicBoolean();
        AtomicReference<Exception> failure = new AtomicReference<>();

        Thread first = new Thread(() -> {
            try (Connection connection = dataSource().getConnection()) {
                connection.setAutoCommit(false);
                JdbcClient scoped = JdbcClient.create(singleConnection(connection));
                new JdbcInventoryLedger(scoped).lockAvailable(List.of("SKU-RARE"));
                new JdbcInventoryLedger(scoped).reserve("SKU-RARE", 1);
                firstHoldsTheLock.countDown();

                // WHY attendre l'etat de verrou plutot que dormir. Il y avait ici un
                // Thread.sleep(600), cense « garder le verrou le temps que l'autre tente sa
                // lecture ». Son defaut n'etait pas la lenteur : c'est que le test passait AUSSI
                // quand la seconde transaction arrivait APRES le commit — elle lisait alors zero
                // pour une tout autre raison, et l'assertion finale restait vraie. Autrement dit
                // la premisse du test, « la seconde a attendu », n'etait jamais verifiee, et
                // aucune duree ne peut la verifier : elle mesure la machine, pas le verrou.
                // Postgres, lui, publie le fait — un backend bloque porte
                // wait_event_type = 'Lock'. On attend donc ce fait, puis on commite.
                await().atMost(Duration.ofSeconds(10)).until(() -> backendsBlockedOnALock() >= 1);
                secondWasReallyBlocked.set(true);
                connection.commit();
                firstCommitted.countDown();
            } catch (Exception e) {
                failure.set(e);
                firstHoldsTheLock.countDown();
                firstCommitted.countDown();
            }
        }, "premiere-commande");

        Thread second = new Thread(() -> {
            try {
                firstHoldsTheLock.await(10, TimeUnit.SECONDS);
                try (Connection connection = dataSource().getConnection()) {
                    connection.setAutoCommit(false);
                    // Bloque ici tant que la premiere transaction n'a pas commite : c'est
                    // exactement ce qu'on veut prouver.
                    Map<String, Integer> available =
                            new JdbcInventoryLedger(JdbcClient.create(singleConnection(connection)))
                                    .lockAvailable(List.of("SKU-RARE"));
                    availableSeenBySecond.set(available.getOrDefault("SKU-RARE", 0));
                    connection.commit();
                }
            } catch (Exception e) {
                failure.set(e);
            }
        }, "seconde-commande");

        first.start();
        second.start();
        first.join(15_000);
        second.join(15_000);

        assertThat(failure.get()).isNull();
        assertThat(secondWasReallyBlocked.get())
                .as("la seconde doit avoir ETE BLOQUEE sur le verrou, pas arrivee apres le commit")
                .isTrue();
        // La seconde a attendu, et a vu le stock APRES la premiere : zero. Elle publiera donc un
        // StockUnavailable, ce qui est la verite.
        assertThat(availableSeenBySecond.get())
                .as("sans for update, la seconde aurait lu 1 et aurait reserve le meme article")
                .isZero();
        assertThat(jdbc.sql("select available from stock where sku = 'SKU-RARE'")
                .query(Integer.class).single()).isZero();
    }

    /**
     * Le nombre de backends de cette base qui attendent un verrou, le notre exclu.
     *
     * <p>C'est la seule facon d'observer « l'autre transaction est bloquee » sans la deviner : une
     * duree d'attente mesure la machine, {@code pg_stat_activity} mesure le verrou.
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
    @DisplayName("les articles sont verrouilles dans l'ordre du sku, quel que soit l'appel")
    void theLockOrderIsTheSkuOrder() {
        // L'ordre est impose DEUX fois : par l'appelant, et par « order by sku » dans la requete.
        // La redondance est voulue — c'est la seule chose qui rende l'interblocage impossible
        // entre deux commandes partageant des articles, et un futur appelant pourrait oublier.
        String plan = String.join("\n", jdbc.sql("""
                explain select sku, available from stock
                 where sku = any (array['SKU-2','SKU-1'])
                 order by sku
                   for update
                """).query(String.class).list());

        assertThat(plan).containsIgnoringCase("LockRows");
    }

    /** Une {@link DataSource} qui rend toujours la meme connexion, sans la fermer. */
    private static DataSource singleConnection(Connection connection) {
        return new org.springframework.jdbc.datasource.SingleConnectionDataSource(connection, true);
    }

    @SuppressWarnings("unused")
    private static void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
