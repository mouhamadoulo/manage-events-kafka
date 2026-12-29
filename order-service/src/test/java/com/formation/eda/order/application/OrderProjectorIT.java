package com.formation.eda.order.application;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.order.domain.CorruptedHistoryException;
import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventStore;
import com.formation.eda.order.domain.OrderStatus;
import com.formation.eda.order.domain.OrderSummary;
import com.formation.eda.order.domain.OrderSummaryStore;
import com.formation.eda.order.domain.ProjectionOutcome;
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
 * La chaine complete du cote lecture (P8-T4) : evenements en base, repli, projection.
 *
 * <p>Ce test est celui qui verra la <b>cohérence a terme</b> en action : la projection n'existe pas
 * tant que personne ne l'a alimentee, et elle ne devient exacte qu'une fois le projecteur passe.
 * C'est la propriete centrale de CQRS, et elle n'est pas un defaut a corriger — c'est le prix de la
 * separation.
 */
@DisplayName("OrderProjector, chaine complete contre un vrai Postgres")
class OrderProjectorIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("orders")
                    .withUsername("eda")
                    .withPassword("eda");

    private static final String ORDER = "order-proj-1";
    private static final String CUSTOMER = "customer-7";
    private static final ObjectMapper MAPPER = JsonMapper.builder().build();

    private static JdbcClient jdbc;
    private static OrderEventStore events;
    private static OrderSummaryStore summaries;
    private static OrderProjector projector;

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
        projector = new OrderProjector(
                new EventSourcedOrders(events, new JacksonOrderEventDecoder(MAPPER),
                        new JdbcOrderSnapshotStore(jdbc, MAPPER)), summaries);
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

    private static void append(DomainEvent event, long sequence) {
        events.append(new OrderEventRecord(ORDER, sequence, event.envelope().eventType(),
                event.envelope().eventId(), event.envelope().occurredAt(),
                MAPPER.writeValueAsString(event)));
    }

    private static OrderPlaced placed() {
        return OrderPlaced.of(ORDER, CUSTOMER, List.of(
                new OrderLine("SKU-1", 2, new BigDecimal("10.00")),
                new OrderLine("SKU-2", 1, new BigDecimal("100.00"))), "EUR");
    }

    @Test
    @DisplayName("tant que le projecteur n'est pas passe, la lecture ne voit RIEN")
    void untilTheProjectorRunsTheReadSideSeesNothing() {
        // LA propriete de CQRS, et ce n'est pas un defaut : l'ecriture est faite, l'histoire est
        // complete, et la lecture ne le sait pas encore. Tout code qui ecrit puis lit en supposant
        // le contraire est faux — et ce test est la pour que la supposition ne s'installe pas.
        append(placed(), 1);

        assertThat(events.load(ORDER)).hasSize(1);
        assertThat(summaries.find(ORDER)).isEmpty();
    }

    @Test
    @DisplayName("projeter une commande neuve ecrit sa projection")
    void projectingANewOrderWritesItsSummary() {
        append(placed(), 1);

        assertThat(projector.project(ORDER)).isEqualTo(ProjectionOutcome.PROJECTED);

        OrderSummary summary = summaries.find(ORDER).orElseThrow();
        assertThat(summary.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
        assertThat(summary.customerId()).isEqualTo(CUSTOMER);
        assertThat(summary.lineCount()).isEqualTo(2);
        assertThat(summary.version()).isEqualTo(1);
        // 2*10,00 + 1*100,00 = 120,00 — le montant exact qui, en phase 6, est parti sur le fil en
        // 1.2E+2. L'echelle traverse donc l'histoire ET la projection.
        assertThat(summary.totalAmount()).isEqualTo(new BigDecimal("120.00"));
    }

    @Test
    @DisplayName("projeter deux fois de suite ne change rien")
    void projectingTwiceChangesNothing() {
        append(placed(), 1);
        projector.project(ORDER);

        assertThat(projector.project(ORDER)).isEqualTo(ProjectionOutcome.UNCHANGED);
        assertThat(summaries.find(ORDER).orElseThrow().version()).isEqualTo(1);
    }

    @Test
    @DisplayName("un nouvel evenement fait avancer la projection")
    void aNewEventMovesTheProjectionForward() {
        OrderPlaced placed = placed();
        append(placed, 1);
        projector.project(ORDER);

        append(OrderCompleted.causedBy(placed.envelope(), ORDER, CUSTOMER, "shipment-42"), 2);
        assertThat(projector.project(ORDER)).isEqualTo(ProjectionOutcome.PROJECTED);

        OrderSummary summary = summaries.find(ORDER).orElseThrow();
        assertThat(summary.status()).isEqualTo(OrderStatus.COMPLETED);
        assertThat(summary.shipmentId()).isEqualTo("shipment-42");
        assertThat(summary.version()).isEqualTo(2);
        // Les donnees de la creation ont survecu : la projection est un repli, pas un remplacement.
        assertThat(summary.totalAmount()).isEqualTo(new BigDecimal("120.00"));
        assertThat(summary.lineCount()).isEqualTo(2);
    }

    @Test
    @DisplayName("une commande sans histoire rend NO_HISTORY, et n'ecrit rien")
    void anOrderWithoutHistoryGivesNoHistory() {
        assertThat(projector.project("order-inconnue")).isEqualTo(ProjectionOutcome.NO_HISTORY);
        assertThat(summaries.find("order-inconnue")).isEmpty();
    }

    @Test
    @DisplayName("une histoire CORROMPUE leve, et laisse la projection en place INTACTE")
    void aCorruptedHistoryThrowsAndLeavesTheSummaryIntact() {
        // Deux proprietes en une. Lever, d'abord : une projection calculee sur une histoire qu'on
        // ne sait pas replier serait plausible et fausse. Ne rien toucher, ensuite : une projection
        // perimee est moins trompeuse qu'une projection effacee — un ecran vide se remarque, un
        // ecran juste en retard se corrige au prochain passage.
        OrderPlaced placed = placed();
        append(placed, 1);
        projector.project(ORDER);
        append(OrderCompleted.causedBy(placed.envelope(), ORDER, CUSTOMER, "shipment-42"), 3);

        assertThatThrownBy(() -> projector.project(ORDER))
                .isInstanceOf(CorruptedHistoryException.class);

        OrderSummary stale = summaries.find(ORDER).orElseThrow();
        assertThat(stale.version()).isEqualTo(1);
        assertThat(stale.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
    }

    @Test
    @DisplayName("purger puis rejouer redonne EXACTEMENT la meme projection")
    void clearingAndReplayingGivesTheSameProjection() {
        // Ce qui fait d'une projection une projection, et ce que P8-T6 industrialisera : elle ne
        // contient aucune information. La jeter ne coute qu'un rejeu.
        OrderPlaced placed = placed();
        append(placed, 1);
        append(OrderCancelled.causedBy(placed.envelope(), ORDER, CUSTOMER,
                OrderCancelled.STOCK_UNAVAILABLE, "SKU-2 en rupture"), 2);
        projector.project(ORDER);
        OrderSummary before = summaries.find(ORDER).orElseThrow();

        assertThat(summaries.clear()).isEqualTo(1);
        assertThat(summaries.find(ORDER)).isEmpty();

        assertThat(projector.project(ORDER)).isEqualTo(ProjectionOutcome.PROJECTED);
        assertThat(summaries.find(ORDER).orElseThrow()).isEqualTo(before);
    }

    @Test
    @DisplayName("projeter a CONTRETEMPS ne fait pas revenir la projection en arriere")
    void projectingOutOfOrderDoesNotMoveTheProjectionBackwards() {
        // Le projecteur replie l'histoire ENTIERE a chaque passage, donc deux passages concurrents
        // calculent le meme etat ou un etat plus avance — jamais un etat plus ancien. Conjugue a la
        // garde monotone de la table, cela rend la projection insensible a l'ordre d'arrivee des
        // evenements. C'est ce qui remplace ici une table de deduplication.
        OrderPlaced placed = placed();
        append(placed, 1);
        append(OrderCompleted.causedBy(placed.envelope(), ORDER, CUSTOMER, "shipment-42"), 2);
        projector.project(ORDER);

        // Une projection « ancienne » qui arriverait en retard, telle qu'un rejeu la calculerait
        // s'il travaillait sur un etat tronque.
        assertThat(summaries.save(new OrderSummary(ORDER, CUSTOMER, OrderStatus.PENDING_PAYMENT,
                new BigDecimal("120.00"), "EUR", 2, null, null, 1))).isFalse();

        OrderSummary summary = summaries.find(ORDER).orElseThrow();
        assertThat(summary.status()).isEqualTo(OrderStatus.COMPLETED);
        assertThat(summary.version()).isEqualTo(2);
    }

    @Test
    @DisplayName("deux commandes se projettent independamment")
    void twoOrdersAreProjectedIndependently() {
        append(placed(), 1);
        OrderPlaced other = OrderPlaced.of("order-proj-2", "customer-9",
                List.of(new OrderLine("SKU-9", 1, new BigDecimal("7.50"))), "EUR");
        events.append(new OrderEventRecord("order-proj-2", 1, other.envelope().eventType(),
                other.envelope().eventId(), other.envelope().occurredAt(),
                MAPPER.writeValueAsString(other)));

        assertThat(projector.project(ORDER)).isEqualTo(ProjectionOutcome.PROJECTED);
        assertThat(projector.project("order-proj-2")).isEqualTo(ProjectionOutcome.PROJECTED);

        assertThat(summaries.find(ORDER).orElseThrow().totalAmount())
                .isEqualTo(new BigDecimal("120.00"));
        assertThat(summaries.find("order-proj-2").orElseThrow().totalAmount())
                .isEqualTo(new BigDecimal("7.50"));
    }

    @Test
    @DisplayName("un type d'evenement inconnu empeche la projection plutot que de la fausser")
    void anUnknownEventTypeStopsTheProjection() {
        append(placed(), 1);
        events.append(new OrderEventRecord(ORDER, 2, "OrderTeleported", UUID.randomUUID(),
                java.time.Instant.now(), "{\"orderId\":\"" + ORDER + "\"}"));

        assertThatThrownBy(() -> projector.project(ORDER))
                .isInstanceOf(CorruptedHistoryException.class)
                .hasMessageContaining("OrderTeleported");
        assertThat(summaries.find(ORDER)).isEmpty();
    }
}
