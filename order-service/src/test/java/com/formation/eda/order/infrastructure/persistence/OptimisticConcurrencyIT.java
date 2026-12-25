package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.order.domain.AppendOutcome;
import com.formation.eda.order.domain.OptimisticConcurrencyException;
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
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le controle de concurrence optimiste par sequence attendue (P8-T3), contre un vrai Postgres.
 *
 * <p><b>Le mecanisme existait deja : la cle primaire {@code (aggregate_id, sequence)}.</b> Ce que
 * cette tache ajoute n'est pas une protection, c'est une <b>reponse exploitable</b>. {@code append}
 * rend {@code false} pour deux situations que rien ne permet de distinguer, et qui n'appellent pas
 * du tout la meme suite :
 *
 * <ul>
 *   <li>le <b>meme</b> evenement est reecrit — redelivrance, rejeu : il n'y a rien a faire, et
 *       surtout pas a echouer ;</li>
 *   <li>un <b>autre</b> evenement a pris la place — l'etat sur lequel l'appelant a decide est
 *       perime : il faut relire et redecider.</li>
 * </ul>
 *
 * <p>Les confondre coute cher dans les deux sens. Traiter le premier cas comme un conflit fait
 * partir en DLT un evenement parfaitement valide, <b>en se faisant passer pour une panne</b> — le
 * piege que ce depot a deja paye deux fois. Traiter le second comme un doublon fait perdre une
 * decision <b>en silence</b> : la commande continue comme si de rien n'etait.
 */
@DisplayName("Concurrence optimiste par sequence attendue, contre un vrai Postgres")
class OptimisticConcurrencyIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("orders")
                    .withUsername("eda")
                    .withPassword("eda");

    private static JdbcClient jdbc;
    private static OrderEventStore store;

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
        store = new JdbcOrderEventStore(jdbc);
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
        jdbc.sql("truncate table order_events").update();
    }

    private static OrderEventRecord event(String orderId, long sequence) {
        return event(orderId, sequence, UUID.randomUUID());
    }

    private static OrderEventRecord event(String orderId, long sequence, UUID eventId) {
        return new OrderEventRecord(orderId, sequence, "OrderPlaced", eventId,
                Instant.parse("2026-12-25T10:15:30Z"),
                "{\"orderId\":\"" + orderId + "\"}");
    }

    @Test
    @DisplayName("ecrire a la sequence attendue passe")
    void appendingAtTheExpectedSequenceSucceeds() {
        assertThat(store.appendOrConflict(event("order-1", 1))).isEqualTo(AppendOutcome.APPENDED);
        assertThat(store.appendOrConflict(event("order-1", 2))).isEqualTo(AppendOutcome.APPENDED);
        assertThat(store.lastSequence("order-1")).isEqualTo(2);
    }

    @Test
    @DisplayName("reecrire le MEME evenement est un DOUBLON, pas un conflit")
    void reappendingTheSameEventIsADuplicate() {
        // Le cas NORMAL de ce depot : chaque consumer peut relire un evenement deja traite. Lever
        // ici ferait traverser les etages de retry puis la DLT a un evenement sain — le symptome
        // le plus trompeur qui soit, puisque toute la mecanique de fiabilite fonctionnerait comme
        // prevu sur un message parfaitement valide.
        UUID eventId = UUID.randomUUID();
        assertThat(store.appendOrConflict(event("order-1", 1, eventId)))
                .isEqualTo(AppendOutcome.APPENDED);

        assertThat(store.appendOrConflict(event("order-1", 1, eventId)))
                .isEqualTo(AppendOutcome.DUPLICATE);
        assertThat(store.load("order-1")).hasSize(1);
    }

    @Test
    @DisplayName("un AUTRE evenement a la meme sequence est un CONFLIT")
    void anotherEventAtTheSameSequenceIsAConflict() {
        // Ici l'appelant a decide a partir d'un etat perime : quelqu'un d'autre a ecrit entre sa
        // lecture et son ecriture. Rendre « doublon » lui ferait croire que son travail est fait,
        // et la decision serait perdue sans un mot.
        store.appendOrConflict(event("order-1", 1));

        assertThatThrownBy(() -> store.appendOrConflict(event("order-1", 1)))
                .isInstanceOf(OptimisticConcurrencyException.class)
                .hasMessageContaining("order-1")
                .hasMessageContaining("1");
    }

    @Test
    @DisplayName("le conflit porte l'agregat et la sequence disputee")
    void theConflictCarriesWhatTheCallerNeedsToRetry() {
        store.appendOrConflict(event("order-1", 1));

        OptimisticConcurrencyException conflict = (OptimisticConcurrencyException)
                org.assertj.core.api.Assertions.catchThrowable(
                        () -> store.appendOrConflict(event("order-1", 1)));

        assertThat(conflict.aggregateId()).isEqualTo("order-1");
        assertThat(conflict.sequence()).isEqualTo(1);
    }

    @Test
    @DisplayName("un TROU est refuse, et rien n'est ecrit")
    void aGapIsRefusedAndNothingIsWritten() {
        // WHY refuser plutot qu'ecrire : P8-T2 refuse de replier une histoire discontinue. Laisser
        // passer une sequence 3 apres une sequence 1 rendrait l'agregat ILLISIBLE — l'ecriture
        // reussirait, et c'est la prochaine LECTURE qui echouerait, loin d'ici. Le defaut serait
        // alors attribue au repli, qui n'y est pour rien.
        store.appendOrConflict(event("order-1", 1));

        assertThatThrownBy(() -> store.appendOrConflict(event("order-1", 3)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("3");

        assertThat(store.load("order-1")).hasSize(1);
    }

    @Test
    @DisplayName("le premier evenement d'une commande neuve part a la sequence 1")
    void theFirstEventOfANewOrderGoesAtSequenceOne() {
        assertThatThrownBy(() -> store.appendOrConflict(event("order-neuve", 2)))
                .isInstanceOf(IllegalArgumentException.class);

        assertThat(store.appendOrConflict(event("order-neuve", 1)))
                .isEqualTo(AppendOutcome.APPENDED);
    }

    @Test
    @DisplayName("apres un conflit, relire puis reecrire a la nouvelle version passe")
    void afterAConflictReloadingAndRetryingSucceeds() {
        // La boucle complete, qui est tout l'interet du pattern : le conflit n'est pas une panne,
        // c'est une invitation a redecider sur l'etat a jour.
        store.appendOrConflict(event("order-1", 1));
        assertThatThrownBy(() -> store.appendOrConflict(event("order-1", 1)))
                .isInstanceOf(OptimisticConcurrencyException.class);

        long version = store.lastSequence("order-1");
        assertThat(store.appendOrConflict(event("order-1", version + 1)))
                .isEqualTo(AppendOutcome.APPENDED);
        assertThat(store.load("order-1")).hasSize(2);
    }

    @Test
    @DisplayName("sous CONCURRENCE, 8 evenements DIFFERENTS : un seul passe, les autres en conflit")
    void concurrentDifferentEventsGiveOneWinnerAndConflicts() throws Exception {
        // LE test de cette tache, et le seul qui puisse eprouver la lecture de controle. Quand
        // `on conflict do nothing` rend 0 ligne, le store relit l'event_id en place pour decider
        // doublon ou conflit — mais sous concurrence la ligne gagnante peut ne pas encore etre
        // COMMITEE, donc etre invisible a cette relecture. Le store doit alors conclure au conflit
        // et non au doublon : si le gagnant committe, nous avons perdu la course ; s'il annule,
        // notre reessai passera. Conclure au doublon perdrait la decision en silence.
        int threads = 8;
        CountDownLatch go = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        Map<String, AtomicInteger> outcomes = new ConcurrentHashMap<>();
        AtomicReference<Throwable> unexpected = new AtomicReference<>();

        for (int i = 0; i < threads; i++) {
            new Thread(() -> {
                try {
                    go.await(5, TimeUnit.SECONDS);
                    AppendOutcome outcome = store.appendOrConflict(event("order-race", 1));
                    outcomes.computeIfAbsent(outcome.name(), k -> new AtomicInteger())
                            .incrementAndGet();
                } catch (OptimisticConcurrencyException expected) {
                    outcomes.computeIfAbsent("CONFLICT", k -> new AtomicInteger())
                            .incrementAndGet();
                } catch (Throwable t) {
                    unexpected.compareAndSet(null, t);
                } finally {
                    done.countDown();
                }
            }, "concurrent-append-" + i).start();
        }

        go.countDown();
        assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();

        assertThat(unexpected.get()).isNull();
        assertThat(count(outcomes, "APPENDED")).isEqualTo(1);
        assertThat(count(outcomes, "CONFLICT")).isEqualTo(threads - 1);
        // Aucun doublon : les evenements sont tous DIFFERENTS, donc aucun des perdants n'a le droit
        // de croire que son travail etait deja fait.
        assertThat(count(outcomes, "DUPLICATE")).isZero();
        assertThat(store.load("order-race")).hasSize(1);
    }

    @Test
    @DisplayName("sous CONCURRENCE, le MEME evenement 8 fois : un seul passe, aucun n'ecrase")
    void concurrentIdenticalEventsNeverOverwrite() throws Exception {
        // La limite assumee de la lecture de controle, et elle est documentee plutot que cachee :
        // un doublon n'est reconnu comme tel qu'une fois le gagnant COMMITE. Deux redelivrances
        // simultanees du meme evenement peuvent donc etre rapportees en conflit — ce qui est sans
        // danger, le reessai de l'appelant relisant alors une ligne commitee et concluant au
        // doublon. L'invariant qui compte est ailleurs : une seule ligne, jamais ecrasee.
        int threads = 8;
        UUID eventId = UUID.randomUUID();
        CountDownLatch go = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        Map<String, AtomicInteger> outcomes = new ConcurrentHashMap<>();
        AtomicReference<Throwable> unexpected = new AtomicReference<>();

        for (int i = 0; i < threads; i++) {
            new Thread(() -> {
                try {
                    go.await(5, TimeUnit.SECONDS);
                    AppendOutcome outcome = store.appendOrConflict(event("order-same", 1, eventId));
                    outcomes.computeIfAbsent(outcome.name(), k -> new AtomicInteger())
                            .incrementAndGet();
                } catch (OptimisticConcurrencyException concurrentDuplicate) {
                    outcomes.computeIfAbsent("CONFLICT", k -> new AtomicInteger())
                            .incrementAndGet();
                } catch (Throwable t) {
                    unexpected.compareAndSet(null, t);
                } finally {
                    done.countDown();
                }
            }, "same-append-" + i).start();
        }

        go.countDown();
        assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();

        assertThat(unexpected.get()).isNull();
        assertThat(count(outcomes, "APPENDED")).isEqualTo(1);
        assertThat(count(outcomes, "DUPLICATE") + count(outcomes, "CONFLICT")).isEqualTo(threads - 1);

        List<OrderEventRecord> history = store.load("order-same");
        assertThat(history).hasSize(1);
        assertThat(history.getFirst().eventId()).isEqualTo(eventId);
    }

    @Test
    @DisplayName("une ligne gagnante NON COMMITEE fait ATTENDRE l'ecrivain, puis conclure au doublon")
    void anUncommittedWinnerBlocksTheWriterUntilItCommits() throws Exception {
        // Le fait de Postgres dont depend tout le reste, et il ne se devine pas : quand une
        // insertion concurrente NON COMMITEE occupe la cle, `on conflict do nothing` n'echoue pas
        // et ne saute pas — il ATTEND que l'autre transaction se termine, pour savoir si le
        // conflit est reel. Mesure ici : l'appel reste bloque tant que la transaction tient.
        //
        // Consequence pratique, et c'est elle qui compte : le controle « optimiste » ne l'est pas
        // au niveau de la ligne. Deux ecrivains du MEME agregat se serialisent dans la base, et le
        // second attend aussi longtemps que dure la transaction du premier. Le chemin d'ecriture
        // reel etant transactionnel (l'evenement et sa ligne d'outbox ensemble), cette attente est
        // celle d'une transaction metier, pas d'une instruction.
        UUID eventId = UUID.randomUUID();
        try (var holder = dataSource().getConnection()) {
            holder.setAutoCommit(false);
            insertUncommitted(holder, "order-attente", eventId);

            // La ligne existe, n'est pas commitee, et n'est visible de personne d'autre.
            assertThat(store.load("order-attente")).isEmpty();

            AtomicReference<AppendOutcome> outcome = new AtomicReference<>();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            CountDownLatch finished = new CountDownLatch(1);
            Thread writer = new Thread(() -> {
                try {
                    outcome.set(store.appendOrConflict(event("order-attente", 1, eventId)));
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                } finally {
                    finished.countDown();
                }
            }, "writer");
            writer.start();

            // Toujours bloque apres une seconde : c'est l'attente, et non un echec immediat.
            assertThat(finished.await(1, TimeUnit.SECONDS))
                    .as("l'ecrivain doit ATTENDRE la transaction concurrente, pas echouer")
                    .isFalse();

            holder.commit();

            assertThat(finished.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(failure.get()).isNull();
            // Le gagnant a committe : sa ligne est maintenant visible, et c'est le MEME evenement.
            // La relecture de controle peut donc conclure au doublon — jamais au conflit. C'est
            // cette attente qui rend la relecture fiable : au moment ou elle a lieu, plus aucune
            // ecriture concurrente sur cette cle n'est en vol.
            assertThat(outcome.get()).isEqualTo(AppendOutcome.DUPLICATE);
        }

        assertThat(store.load("order-attente")).hasSize(1);
    }

    @Test
    @DisplayName("si la transaction gagnante ANNULE, l'ecrivain en attente obtient la place")
    void aRolledBackWinnerReleasesTheSequence() throws Exception {
        UUID eventId = UUID.randomUUID();
        try (var holder = dataSource().getConnection()) {
            holder.setAutoCommit(false);
            insertUncommitted(holder, "order-annule", UUID.randomUUID());

            AtomicReference<AppendOutcome> outcome = new AtomicReference<>();
            CountDownLatch finished = new CountDownLatch(1);
            new Thread(() -> {
                try {
                    outcome.set(store.appendOrConflict(event("order-annule", 1, eventId)));
                } finally {
                    finished.countDown();
                }
            }, "writer").start();

            assertThat(finished.await(1, TimeUnit.SECONDS)).isFalse();
            holder.rollback();

            assertThat(finished.await(10, TimeUnit.SECONDS)).isTrue();
            // Le conflit n'a jamais existe : la ligne qui le causait a disparu avec la
            // transaction. L'ecrivain ecrit donc normalement, sans avoir rien a reessayer.
            assertThat(outcome.get()).isEqualTo(AppendOutcome.APPENDED);
        }

        List<OrderEventRecord> history = store.load("order-annule");
        assertThat(history).hasSize(1);
        assertThat(history.getFirst().eventId()).isEqualTo(eventId);
    }

    private static void insertUncommitted(java.sql.Connection connection, String orderId, UUID eventId)
            throws Exception {
        try (var insert = connection.prepareStatement("""
                insert into order_events
                       (aggregate_id, sequence, event_type, event_id, occurred_at, payload)
                values (?, ?, ?, ?, ?, ?::jsonb)
                """)) {
            insert.setString(1, orderId);
            insert.setLong(2, 1);
            insert.setString(3, "OrderPlaced");
            insert.setObject(4, eventId);
            insert.setTimestamp(5, java.sql.Timestamp.from(Instant.parse("2026-12-25T10:15:30Z")));
            insert.setString(6, "{\"orderId\":\"" + orderId + "\"}");
            insert.executeUpdate();
        }
    }

    @Test
    @DisplayName("deux commandes n'entrent pas en concurrence")
    void twoOrdersDoNotCompete() {
        // La sequence est portee PAR AGREGAT : c'est ce qui fait que deux commandes sans rapport
        // ne se bloquent jamais. Un compteur global aurait fait le contraire.
        assertThat(store.appendOrConflict(event("order-a", 1))).isEqualTo(AppendOutcome.APPENDED);
        assertThat(store.appendOrConflict(event("order-b", 1))).isEqualTo(AppendOutcome.APPENDED);
    }

    private static int count(Map<String, AtomicInteger> outcomes, String key) {
        AtomicInteger counter = outcomes.get(key);
        return counter == null ? 0 : counter.get();
    }
}
