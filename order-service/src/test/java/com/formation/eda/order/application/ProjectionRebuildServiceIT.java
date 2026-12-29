package com.formation.eda.order.application;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.order.application.ProjectionRebuildService.RebuildReport;
import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventStore;
import com.formation.eda.order.domain.OrderStatus;
import com.formation.eda.order.domain.OrderSummary;
import com.formation.eda.order.domain.OrderSummaryStore;
import com.formation.eda.order.infrastructure.persistence.JacksonOrderEventDecoder;
import com.formation.eda.order.infrastructure.persistence.JdbcOrderEventStore;
import com.formation.eda.order.infrastructure.persistence.JdbcOrderSnapshotStore;
import com.formation.eda.order.infrastructure.persistence.JdbcOrderSummaryStore;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * La reconstruction complete de la projection (P8-T6), contre un vrai Postgres.
 *
 * <p>La verification demandee par la tache — « supprimer la table de projection, rejouer, retrouver
 * le meme etat » — est le test le plus simple d'ici. Les autres portent sur ce qui la rend utile :
 * qu'elle <b>repare</b> ce que la reprojection ne sait pas reparer, et qu'elle refuse de purger ce
 * qu'elle ne pourrait pas restaurer.
 */
@DisplayName("Reconstruction de la projection, contre un vrai Postgres")
class ProjectionRebuildServiceIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("orders")
                    .withUsername("eda")
                    .withPassword("eda");

    private static final ObjectMapper MAPPER = JsonMapper.builder().build();

    private static JdbcClient jdbc;
    private static OrderEventStore events;
    private static OrderSummaryStore summaries;
    private static ProjectionRebuildService rebuilder;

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
        events = new JdbcOrderEventStore(jdbc);
        summaries = new JdbcOrderSummaryStore(jdbc);
        OrderProjector projector = new OrderProjector(
                new EventSourcedOrders(events, new JacksonOrderEventDecoder(MAPPER),
                        new JdbcOrderSnapshotStore(jdbc, MAPPER)), summaries);
        rebuilder = new ProjectionRebuildService(events, summaries, projector);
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
        jdbc.sql("truncate table order_events, order_summary, order_snapshot").update();
    }

    private static void append(String orderId, DomainEvent event, long sequence) {
        events.append(new OrderEventRecord(orderId, sequence, event.envelope().eventType(),
                event.envelope().eventId(), event.envelope().occurredAt(),
                MAPPER.writeValueAsString(event)));
    }

    /** Une commande livree : deux evenements, donc version 2. */
    private static void completedOrder(String orderId) {
        OrderPlaced placed = OrderPlaced.of(orderId, "customer-7",
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("10.00")),
                        new OrderLine("SKU-2", 1, new BigDecimal("100.00"))), "EUR");
        append(orderId, placed, 1);
        append(orderId, OrderCompleted.causedBy(
                placed.envelope(), orderId, "customer-7", "shipment-" + orderId), 2);
    }

    @Test
    @DisplayName("l'event store sait enumerer ses agregats, tries et bornes")
    void theStoreEnumeratesItsAggregates() {
        completedOrder("order-b");
        completedOrder("order-a");
        completedOrder("order-c");

        assertThat(events.aggregateIds(10)).containsExactly("order-a", "order-b", "order-c");
        assertThat(events.aggregateIds(2)).containsExactly("order-a", "order-b");
        assertThatThrownBy(() -> events.aggregateIds(0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("purger la projection puis reconstruire retrouve EXACTEMENT le meme etat")
    void rebuildingAfterAPurgeGivesTheSameState() {
        // La verification demandee par P8-T6.
        completedOrder("order-a");
        completedOrder("order-b");
        rebuilder.rebuildAll();
        OrderSummary beforeA = summaries.find("order-a").orElseThrow();
        OrderSummary beforeB = summaries.find("order-b").orElseThrow();

        RebuildReport report = rebuilder.rebuildAll();

        assertThat(report.aggregates()).isEqualTo(2);
        assertThat(report.projected()).isEqualTo(2);
        assertThat(report.failed()).isZero();
        assertThat(report.purged()).isEqualTo(2);
        assertThat(summaries.find("order-a").orElseThrow()).isEqualTo(beforeA);
        assertThat(summaries.find("order-b").orElseThrow()).isEqualTo(beforeB);
    }

    @Test
    @DisplayName("la reconstruction REPARE une ligne fausse a la BONNE version — ce que la reprojection ne sait pas faire")
    void theRebuildRepairsAWrongRowAtTheRightVersion() {
        // LE test de cette tache, et la justification de la purge. La garde monotone de P8-T4 est ce
        // qui rend la projection idempotente, et c'est exactement ce qui empeche de reparer sur
        // place : une ligne FAUSSE a la bonne version n'est jamais reecrite. On simule ici ce
        // qu'aurait laisse un bug de projecteur corrige depuis.
        completedOrder("order-a");
        rebuilder.rebuildAll();
        jdbc.sql("update order_summary set status = 'PENDING_PAYMENT', total_amount = 1.00 "
                        + "where order_id = 'order-a'")
                .update();

        // Reprojeter ne repare RIEN : la version en place vaut deja 2, donc la garde refuse
        // l'ecriture. Aucune erreur, aucun log — la lecture continue de mentir.
        assertThat(summaries.save(new OrderSummary("order-a", "customer-7", OrderStatus.COMPLETED,
                new BigDecimal("120.00"), "EUR", 2, "shipment-order-a", null, 2))).isFalse();
        assertThat(summaries.find("order-a").orElseThrow().status())
                .isEqualTo(OrderStatus.PENDING_PAYMENT);

        // La reconstruction, elle, purge d'abord : la garde n'a plus rien a proteger.
        rebuilder.rebuildAll();

        OrderSummary repaired = summaries.find("order-a").orElseThrow();
        assertThat(repaired.status()).isEqualTo(OrderStatus.COMPLETED);
        assertThat(repaired.totalAmount()).isEqualTo(new BigDecimal("120.00"));
        assertThat(repaired.version()).isEqualTo(2);
    }

    @Test
    @DisplayName("une histoire ILLISIBLE n'interrompt pas la reconstruction des autres")
    void anUnreadableHistoryDoesNotStopTheOthers() {
        // L'inverse — tout annuler sur un seul agregat abime — ferait qu'une commande illisible
        // empecherait a jamais de reparer les autres.
        completedOrder("order-a");
        completedOrder("order-c");
        append("order-b", OrderPlaced.of("order-b", "customer-9",
                List.of(new OrderLine("SKU-9", 1, new BigDecimal("7.50"))), "EUR"), 1);
        events.append(new OrderEventRecord("order-b", 2, "OrderTeleported", UUID.randomUUID(),
                java.time.Instant.now(), "{\"orderId\":\"order-b\"}"));

        RebuildReport report = rebuilder.rebuildAll();

        assertThat(report.aggregates()).isEqualTo(3);
        assertThat(report.projected()).isEqualTo(2);
        assertThat(report.failed()).isEqualTo(1);
        assertThat(report.failedIds()).containsExactly("order-b");
        assertThat(summaries.find("order-a")).isPresent();
        assertThat(summaries.find("order-c")).isPresent();
        // Consequence a assumer, et c'est le rapport qui la dit : cette commande n'a plus AUCUNE
        // projection. Un echec silencieux serait pire.
        assertThat(summaries.find("order-b")).isEmpty();
    }

    @Test
    @DisplayName("un event store VIDE face a une projection peuplee : reconstruction REFUSEE")
    void anEmptyStoreAgainstAPopulatedProjectionIsRefused() {
        // Garde-fou ajoute apres revue de securite, et il corrige un vrai defaut que la premiere
        // version de ce test consacrait comme un comportement voulu.
        //
        // La doctrine « la projection ne contient rien qui ne soit derive » rend la purge anodine —
        // SAUF tant que rien n'alimente l'event store, ce qui est le cas aujourd'hui. Purger la
        // projection des commandes de la base de developpement la detruirait pour de bon : la
        // reconstruction n'aurait rien a rejouer. C'est, en l'etat, le seul chemin de perte de
        // donnees de ce service, et il se presentait comme un succes (« aggregates: 0 »).
        summaries.save(new OrderSummary("order-orpheline", "customer-7", OrderStatus.COMPLETED,
                new BigDecimal("120.00"), "EUR", 2, "shipment-1", null, 2));

        assertThatThrownBy(() -> rebuilder.rebuildAll())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("n'a pas ete touchee");

        assertThat(summaries.find("order-orpheline")).isPresent();
    }

    @Test
    @DisplayName("deux fois vide est un succes, et non un refus")
    void anEmptyStoreAndAnEmptyProjectionSucceeds() {
        // Le garde-fou ne doit mordre que sur la destruction. Sans rien a detruire, une
        // reconstruction sur une base vierge est une operation parfaitement normale — un refus ici
        // ferait echouer le premier appel de n'importe quelle installation neuve.
        RebuildReport report = rebuilder.rebuildAll();

        assertThat(report.aggregates()).isZero();
        assertThat(report.purged()).isZero();
    }

    @Test
    @DisplayName("une projection ORPHELINE disparait a la reconstruction")
    void anOrphanSummaryDisappears() {
        // Une ligne dont plus aucun evenement ne rend compte n'a aucune raison d'exister. La purge
        // la supprime sans cas particulier : c'est le benefice secondaire de purger plutot que de
        // reecrire, et aucun `delete` cible n'a a etre ecrit pour cela.
        completedOrder("order-a");
        summaries.save(new OrderSummary("order-fantome", "customer-7", OrderStatus.COMPLETED,
                new BigDecimal("1.00"), "EUR", 1, null, null, 1));

        rebuilder.rebuildAll();

        assertThat(summaries.find("order-a")).isPresent();
        assertThat(summaries.find("order-fantome")).isEmpty();
    }

    @Test
    @DisplayName("au-dela de la borne, la reconstruction est REFUSEE et ne purge RIEN")
    void beyondTheBoundTheRebuildIsRefusedAndPurgesNothing() {
        // Le garde-fou ne doit pas devenir le defaut. Une reconstruction bornee qui purge puis
        // s'arrete a la borne detruirait des projections qu'elle ne sait pas restaurer — le
        // garde-fou se transformerait en mecanisme de perte de donnees. La borne reelle
        // (10 000) est trop grande pour un test : on eprouve la MEME decision a travers
        // l'enumeration, en verifiant qu'un refus laisse la projection intacte.
        completedOrder("order-a");
        rebuilder.rebuildAll();
        OrderSummary before = summaries.find("order-a").orElseThrow();

        ProjectionRebuildService bounded = new ProjectionRebuildService(
                new BoundedStore(events, 0), summaries,
                new OrderProjector(
                        new EventSourcedOrders(events, new JacksonOrderEventDecoder(MAPPER),
                                new JdbcOrderSnapshotStore(jdbc, MAPPER)),
                        summaries));

        assertThatThrownBy(bounded::rebuildAll)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("refusee");

        assertThat(summaries.find("order-a").orElseThrow()).isEqualTo(before);
    }

    /**
     * Un event store qui pretend contenir plus d'agregats que la borne : il rend toujours une
     * unite de plus que ce qu'on lui demande.
     *
     * <p>C'est la seule facon d'eprouver le refus sans ecrire 10 001 commandes — et le refus est
     * precisement ce qu'il faut eprouver, puisqu'il protege contre une perte de donnees.
     */
    private record BoundedStore(OrderEventStore delegate, int ignored) implements OrderEventStore {

        @Override
        public boolean append(OrderEventRecord event) {
            return delegate.append(event);
        }

        @Override
        public com.formation.eda.order.domain.AppendOutcome appendOrConflict(OrderEventRecord event) {
            return delegate.appendOrConflict(event);
        }

        @Override
        public boolean contains(String aggregateId, java.util.UUID eventId) {
            return delegate.contains(aggregateId, eventId);
        }

        @Override
        public List<OrderEventRecord> load(String aggregateId) {
            return delegate.load(aggregateId);
        }

        @Override
        public List<OrderEventRecord> loadFrom(String aggregateId, long afterSequence) {
            return delegate.loadFrom(aggregateId, afterSequence);
        }

        @Override
        public long lastSequence(String aggregateId) {
            return delegate.lastSequence(aggregateId);
        }

        @Override
        public List<String> aggregateIds(int limit) {
            return java.util.stream.IntStream.range(0, limit)
                    .mapToObj(i -> "order-" + i)
                    .toList();
        }
    }
}
