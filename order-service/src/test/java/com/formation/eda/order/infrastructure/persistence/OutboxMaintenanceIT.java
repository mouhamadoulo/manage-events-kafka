package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.kafka.outbox.JdbcOutboxRepository;
import com.formation.eda.kafka.outbox.OutboxMaintenance;
import com.formation.eda.kafka.outbox.OutboxProperties;
import com.formation.eda.kafka.outbox.OutboxRecord;
import com.formation.eda.kafka.outbox.OutboxRepository;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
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
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Quarantaine, purges et métriques, contre un vrai Postgres.
 *
 * <p>Ce que ces tests prouvent et que les tests unitaires ne peuvent pas : la quarantaine met de
 * côté <b>tout l'agrégat</b> — la condition est dans la requête SQL, pas dans le Java — ; une
 * purge des lignes publiées ne casse pas la borne de contiguïté, parce que celle-ci vit dans une
 * autre table ; et la gauge d'âge lit vraiment l'âge de la plus vieille ligne en attente.
 *
 * <p><b>Pas de contexte Spring ici, délibérément.</b> Les classes sont construites à la main
 * avec une horloge fixe : une purge se vérifie en déplaçant le seuil, et la seule autre façon
 * serait d'attendre sept jours. Le câblage Spring, lui, est vérifié par
 * {@code OrderServiceApplicationTest} et {@code OutboxPublisherIT}.
 *
 * <p>La purge de {@code processed_event} n'est pas ici : cette table appartient au registre
 * d'idempotence de la phase 4, et son SQL est vérifié par {@code JdbcProcessedEventStoreIT},
 * dans {@code notification-service}. Le calcul de son seuil l'est sans base par
 * {@code ProcessedEventMaintenanceTest}.
 */
class OutboxMaintenanceIT {

    /** Horloge fixe : la seule façon de tester une rétention de 7 jours sans attendre 7 jours. */
    private static final Instant NOW = Instant.parse("2026-11-29T12:00:00Z");

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("orders")
                    .withUsername("eda")
                    .withPassword("eda");

    private static JdbcClient jdbc;

    private OutboxRepository repository;
    private OutboxMaintenance maintenance;
    private MeterRegistry meters;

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
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
    }

    @BeforeEach
    void clean() {
        jdbc.sql("truncate table outbox").update();
        jdbc.sql("truncate table outbox_progress").update();

        repository = new JdbcOutboxRepository(jdbc);
        meters = new SimpleMeterRegistry();
        maintenance = new OutboxMaintenance(repository, properties(Duration.ofDays(7)), fixedClock());
        maintenance.registerMetrics(meters);
    }

    @Test
    @DisplayName("une ligne en quarantaine met tout son agregat de cote")
    void aQuarantinedRowSetsItsWholeAggregateAside() {
        long bloquee = insert("order-bloque", 1);
        insert("order-bloque", 2);
        insert("order-sain", 1);

        repository.quarantine(bloquee, "payload hors contrat");

        // Les deux lignes de order-bloque disparaissent des candidats, pas seulement celle qui
        // est en quarantaine : publier la sequence 2 sans la 1 casserait l'ordre de l'agregat,
        // et l'ordre des offsets Kafka ne se corrige pas apres coup.
        List<String> candidats = repository.pendingCandidates(100).stream()
                .map(OutboxRecord::aggregateId)
                .toList();

        assertThat(candidats).containsExactly("order-sain");
        assertThat(repository.quarantinedCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("une ligne reportee disparait des candidats, puis revient a l'echeance")
    void adeferredRowLeavesTheCandidatesThenComesBackWhenDue() {
        long reportee = insert("order-reporte", 1);
        long normale = insert("order-normal", 1);

        // Le report est la contrepartie de « un echec transitoire ne quarantaine jamais » :
        // sans lui la ligne est reessayee a chaque tour de polling tant que dure la panne, soit
        // 7 200 fois par heure a 500 ms le tour, chacune tenant une transaction le temps de son
        // delai d'envoi. Mesure sur une coupure de 60 s : 6 tentatives au lieu de 24.
        repository.recordFailure(reportee, "TimeoutException : Topic non present",
                Instant.now().plus(Duration.ofMinutes(5)));

        assertThat(repository.pendingCandidates(100).stream().map(OutboxRecord::aggregateId))
                .containsExactly("order-normal");

        // A l'echeance la ligne redevient candidate : le report retarde, il n'ecarte pas.
        jdbc.sql("update outbox set next_attempt_at = clock_timestamp() - interval '1 second'"
                + " where id = ?").param(reportee).update();

        assertThat(repository.pendingCandidates(100).stream().map(OutboxRecord::aggregateId))
                .containsExactlyInAnyOrder("order-normal", "order-reporte");
        assertThat(ids()).containsExactlyInAnyOrder(reportee, normale);
    }

    @Test
    @DisplayName("une ligne reportee compte toujours comme en attente pour la sante")
    void adeferredRowStillCountsAsPendingForHealth() {
        long reportee = insert("order-reporte", 1);
        createdAt(reportee, NOW.minus(Duration.ofDays(1)));
        repository.recordFailure(reportee, "TimeoutException", Instant.now().plus(Duration.ofHours(1)));

        // WHY : depuis que le transitoire ne quarantaine plus, l'indicateur de sante et
        // l'alerte EdaOutboxStuck sont les SEULS a pouvoir signaler une ligne qui ne part pas.
        // Si le report la sortait aussi des compteurs, la panne deviendrait invisible —
        // exactement le defaut que cette correction est censee supprimer.
        assertThat(repository.pendingCount()).isEqualTo(1);
        assertThat(repository.oldestPendingAgeSeconds()).isGreaterThan(0);
    }

    @Test
    @DisplayName("une ligne publiee plus vieille que la retention est purgee, la recente reste")
    void aPublishedRowOlderThanTheRetentionIsPurged() {
        long vieille = insert("order-vieux", 1);
        long recente = insert("order-recent", 1);
        publishedAt(vieille, NOW.minus(Duration.ofDays(8)));
        publishedAt(recente, NOW.minus(Duration.ofDays(6)));

        int supprimees = maintenance.purgePublished();

        assertThat(supprimees).isEqualTo(1);
        assertThat(ids()).containsExactly(recente);
    }

    @Test
    @DisplayName("une ligne NON publiee n'est jamais purgee, aussi vieille soit-elle")
    void anUnpublishedRowIsNeverPurged() {
        long jamaisPubliee = insert("order-coince", 1);
        // created_at d'il y a un an, published_at toujours nul : c'est une PANNE, pas un
        // dechet. La purger effacerait l'evenement que l'outbox existe pour ne pas perdre.
        createdAt(jamaisPubliee, NOW.minus(Duration.ofDays(365)));

        assertThat(maintenance.purgePublished()).isZero();
        assertThat(ids()).containsExactly(jamaisPubliee);
    }

    @Test
    @DisplayName("une ligne en quarantaine n'est pas purgee non plus")
    void aQuarantinedRowIsNotPurgedEither() {
        long quarantaine = insert("order-quarantaine", 1);
        createdAt(quarantaine, NOW.minus(Duration.ofDays(365)));
        repository.quarantine(quarantaine, "event_type inconnu");

        // La ligne en quarantaine est la trace de ce qui n'a pas pu partir, avec sa cause dans
        // last_error. C'est le seul endroit ou un operateur peut la lire : la purger
        // supprimerait a la fois l'evenement et le diagnostic.
        assertThat(maintenance.purgePublished()).isZero();
        assertThat(ids()).containsExactly(quarantaine);
    }

    @Test
    @DisplayName("purger ne casse pas la borne de contiguite")
    void purgingDoesNotBreakTheContiguityBound() {
        long premiere = insert("order-1", 1);
        repository.markPublished(premiere, "order-1", 1);
        publishedAt(premiere, NOW.minus(Duration.ofDays(8)));

        maintenance.purgePublished();

        // La ligne publiee n'existe plus, mais outbox_progress a survecu : le publisher sait
        // encore qu'il attend la sequence 2. Si la borne vivait dans `outbox`
        // (max(aggregate_sequence) where published_at is not null), elle serait repartie a
        // vide et l'agregat se bloquerait EN SILENCE sur une sequence 1 qui n'existe plus.
        assertThat(ids()).isEmpty();
        assertThat(repository.lastPublishedSequence("order-1")).hasValue(1L);

        long suivante = insert("order-1", 2);
        assertThat(repository.pendingCandidates(100))
                .extracting(OutboxRecord::id)
                .containsExactly(suivante);
    }

    @Test
    @DisplayName("la purge respecte la borne du lot, elle ne vide pas la table d'un coup")
    void thePurgeHonoursItsBatchBound() {
        // Un lot borne n'est pas un detail de performance : la purge tourne sur le MEME thread
        // que la publication (un seul `outboxScheduler`), donc un delete de plusieurs millions
        // de lignes retarderait tous les evenements d'autant et tiendrait un verrou pendant ce
        // temps.
        //
        // La borne est verifiee au niveau du SQL, avec 2 au lieu des 1 000 de production : un
        // `limit` oublie dans le sous-select se verrait ici et nulle part ailleurs — un test
        // qui lancerait la purge complete passerait aussi bien sans lui.
        for (int i = 1; i <= 3; i++) {
            long id = insert("order-" + i, 1);
            publishedAt(id, NOW.minus(Duration.ofDays(8)));
        }

        int premierPassage = repository.purgePublishedBefore(NOW.minus(Duration.ofDays(7)), 2);

        assertThat(premierPassage).isEqualTo(2);
        assertThat(ids()).hasSize(1);

        // Le passage suivant finit le travail : borner retarde, il ne perd rien.
        assertThat(maintenance.purgePublished()).isEqualTo(1);
        assertThat(ids()).isEmpty();
    }

    @Test
    @DisplayName("la gauge d'age rend l'age de la plus vieille ligne en attente")
    void theAgeGaugeReportsTheAgeOfTheOldestPendingRow() {
        long vieille = insert("order-1", 1);
        insert("order-2", 1);
        // Note : created_at est pose par la base (clock_timestamp()), et l'age est calcule par
        // la base aussi. L'horloge fixe du test ne s'applique donc PAS ici — c'est voulu : la
        // metrique doit mesurer le temps reel, pas celui de l'application.
        createdAt(vieille, Instant.now().minus(Duration.ofMinutes(10)));

        double age = gauge("eda.outbox.oldest.unpublished.age.seconds").value();

        assertThat(age).isCloseTo(600, org.assertj.core.data.Offset.offset(60.0));
        assertThat(gauge("eda.outbox.pending").value()).isEqualTo(2);
        assertThat(gauge("eda.outbox.quarantined").value()).isZero();
    }

    @Test
    @DisplayName("la gauge d'age vaut zero quand la file est vide, elle ne disparait pas")
    void theAgeGaugeReportsZeroOnAnEmptyQueue() {
        // coalesce(..., 0) cote SQL. Sans lui, min(created_at) sur une table vide rend null,
        // la gauge remonte NaN, et un tableau de bord affiche un trou la ou tout va bien —
        // indistinguable d'une metrique en panne.
        assertThat(gauge("eda.outbox.oldest.unpublished.age.seconds").value()).isZero();
        assertThat(gauge("eda.outbox.pending").value()).isZero();
    }

    @Test
    @DisplayName("la gauge survit a la collecte de l'objet qui l'a enregistree")
    void theGaugeKeepsReportingAfterGarbageCollection() {
        MeterRegistry registre = new SimpleMeterRegistry();
        insert("order-1", 1);

        // Ce que ce test attrape : `Gauge.builder(name, obj, ToDoubleFunction)` construit un
        // DefaultGauge dont le champ est un WeakReference (verifie par `javap -p`). L'objet
        // collecte, la gauge remonte NaN SANS UN MOT — une metrique en panne qui se presente
        // comme une mesure, et c'est la metrique d'age qui est censee detecter les pannes.
        OutboxMaintenance jetable =
                new OutboxMaintenance(repository, properties(Duration.ofDays(7)), fixedClock());
        jetable.registerMetrics(registre);

        // Un temoin : sans lui, `System.gc()` n'est qu'une SUGGESTION et ce test passait aussi
        // bien avec la variante a reference faible — donc ne prouvait rien. On ne conclut
        // qu'apres avoir CONSTATE la collecte.
        java.lang.ref.WeakReference<OutboxMaintenance> temoin =
                new java.lang.ref.WeakReference<>(jetable);
        jetable = null;

        assertThat(collect(temoin))
                .as("l'objet mesure doit avoir ete collecte, sinon le test ne prouve rien")
                .isTrue();

        Gauge pending = registre.find("eda.outbox.pending").gauge();
        assertThat(pending).isNotNull();
        assertThat(pending.value()).isNotNaN().isEqualTo(1);
    }

    /** Force la collecte du témoin, ou rend {@code false} au bout de 50 tentatives. */
    @SuppressWarnings("UnusedAssignment")
    private static boolean collect(java.lang.ref.WeakReference<?> temoin) {
        for (int i = 0; i < 50 && temoin.get() != null; i++) {
            // L'allocation compte autant que l'appel : `System.gc()` seul peut etre ignore.
            byte[] pression = new byte[4 * 1024 * 1024];
            pression[0] = 1;
            System.gc();
        }
        return temoin.get() == null;
    }

    // ------------------------------------------------------------------ outillage

    private Gauge gauge(String name) {
        Gauge gauge = meters.find(name).gauge();
        assertThat(gauge).as("gauge %s enregistree", name).isNotNull();
        return gauge;
    }

    private static OutboxProperties properties(Duration retention) {
        return new OutboxProperties(Duration.ofMillis(500), 100, 10, retention,
                Duration.ofSeconds(1), Duration.ofMinutes(1), Duration.ZERO);
    }

    private static Clock fixedClock() {
        return Clock.fixed(NOW, ZoneOffset.UTC);
    }

    private long insert(String aggregateId, long sequence) {
        return repository.insert(new OutboxRecord(0, aggregateId, sequence, "OrderPlaced",
                UUID.randomUUID(), "corr-1", aggregateId, "shop.order.events.v1",
                "{\"a\":1}", 0, null));
    }

    private void publishedAt(long id, Instant instant) {
        jdbc.sql("update outbox set published_at = ? where id = ?")
                .param(java.sql.Timestamp.from(instant)).param(id).update();
    }

    private void createdAt(long id, Instant instant) {
        jdbc.sql("update outbox set created_at = ? where id = ?")
                .param(java.sql.Timestamp.from(instant)).param(id).update();
    }

    private List<Long> ids() {
        return jdbc.sql("select id from outbox order by id").query(Long.class).list();
    }

    private static DataSource dataSource() {
        DriverManagerDataSource dataSource = new DriverManagerDataSource();
        dataSource.setUrl(POSTGRES.getJdbcUrl());
        dataSource.setUsername(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        return dataSource;
    }
}
