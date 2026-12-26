package com.formation.eda.order.application;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.order.domain.CorruptedHistoryException;
import com.formation.eda.order.domain.Order;
import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderEventStore;
import com.formation.eda.order.domain.OrderStatus;
import com.formation.eda.order.infrastructure.persistence.JacksonOrderEventDecoder;
import com.formation.eda.order.infrastructure.persistence.JdbcOrderEventStore;
import com.formation.eda.order.infrastructure.persistence.JdbcOrderSnapshotStore;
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
 * La chaine complete de lecture par rejeu (P8-T2) : ecriture dans Postgres, relecture, decodage,
 * repli.
 *
 * <p><b>WHY un test d'integration en plus des tests unitaires.</b> {@code OrderTest} eprouve les
 * regles du repli avec un decodeur de test, et {@code JacksonOrderEventDecoderTest} l'aller-retour
 * Jackson en memoire. Aucun des deux ne verifie ce qui relie les deux couches : que le format
 * ECRIT dans la colonne {@code jsonb} est bien celui que le decodeur sait relire. Deux couches
 * justes separement peuvent ne pas se parler — et la panne serait decouverte au premier rejeu
 * d'une vraie commande, pas au build.
 */
@DisplayName("EventSourcedOrders, chaine complete contre un vrai Postgres")
class EventSourcedOrdersIT {

    @SuppressWarnings("resource")
    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:18-alpine")
                    .withDatabaseName("orders")
                    .withUsername("eda")
                    .withPassword("eda");

    private static final String ORDER = "order-es-1";
    private static final String CUSTOMER = "customer-7";

    private static final ObjectMapper MAPPER = JsonMapper.builder().build();

    private static JdbcClient jdbc;
    private static OrderEventStore store;
    private static EventSourcedOrders orders;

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
        orders = new EventSourcedOrders(store, new JacksonOrderEventDecoder(MAPPER),
                new JdbcOrderSnapshotStore(jdbc, MAPPER));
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
        jdbc.sql("truncate table order_events, order_snapshot").update();
    }

    /** Ecrit un evenement du contrat dans l'event store, comme le fera le chemin d'ecriture. */
    private static void append(DomainEvent event, long sequence) {
        store.append(new OrderEventRecord(
                ORDER,
                sequence,
                event.envelope().eventType(),
                event.envelope().eventId(),
                event.envelope().occurredAt(),
                MAPPER.writeValueAsString(event)));
    }

    private static OrderPlaced placed() {
        return OrderPlaced.of(ORDER, CUSTOMER, List.of(
                new OrderLine("SKU-1", 2, new BigDecimal("10.00")),
                new OrderLine("SKU-2", 1, new BigDecimal("100.00"))), "EUR");
    }

    @Test
    @DisplayName("une commande inconnue n'a pas d'histoire, et ce n'est pas une erreur")
    void anUnknownOrderHasNoHistory() {
        assertThat(orders.find("order-jamais-passee")).isEmpty();
    }

    @Test
    @DisplayName("un OrderPlaced ecrit puis relu donne une commande en attente de paiement")
    void aPlacedOrderIsRebuiltFromPostgres() {
        append(placed(), 1);

        Order order = orders.find(ORDER).orElseThrow();

        assertThat(order.orderId()).isEqualTo(ORDER);
        assertThat(order.customerId()).isEqualTo(CUSTOMER);
        assertThat(order.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
        assertThat(order.lines()).hasSize(2);
        assertThat(order.version()).isEqualTo(1);
        // L'echelle survit a l'aller-retour par la colonne jsonb. 2*10,00 + 1*100,00 = 120,00 —
        // le montant exact qui, en phase 6, est parti sur le fil en 1.2E+2 par une conversion
        // Jackson 2 qui appelait stripTrailingZeros (CLAUDE.md §5). Pour de la monnaie, l'echelle
        // fait partie de l'information : isEqualTo, et non isEqualByComparingTo.
        assertThat(order.totalAmount()).isEqualTo(new BigDecimal("120.00"));
        assertThat(order.currency()).isEqualTo("EUR");
    }

    @Test
    @DisplayName("l'histoire complete d'une commande livree se replie en COMPLETED")
    void aCompletedHistoryIsRebuilt() {
        OrderPlaced placed = placed();
        append(placed, 1);
        append(OrderCompleted.causedBy(placed.envelope(), ORDER, CUSTOMER, "shipment-42"), 2);

        Order order = orders.find(ORDER).orElseThrow();

        assertThat(order.status()).isEqualTo(OrderStatus.COMPLETED);
        assertThat(order.shipmentId()).isEqualTo("shipment-42");
        assertThat(order.version()).isEqualTo(2);
        // Les donnees de la creation ont survecu a la transition : le repli accumule.
        assertThat(order.totalAmount()).isEqualTo(new BigDecimal("120.00"));
        assertThat(order.lines()).hasSize(2);
    }

    @Test
    @DisplayName("l'histoire d'une commande annulee se replie en CANCELLED, motif compris")
    void aCancelledHistoryIsRebuilt() {
        OrderPlaced placed = placed();
        append(placed, 1);
        append(OrderCancelled.causedBy(placed.envelope(), ORDER, CUSTOMER,
                OrderCancelled.STOCK_UNAVAILABLE, "SKU-2 en rupture"), 2);

        Order order = orders.find(ORDER).orElseThrow();

        assertThat(order.status()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(order.cancellationReason()).isEqualTo(OrderCancelled.STOCK_UNAVAILABLE);
        assertThat(order.shipmentId()).isNull();
    }

    @Test
    @DisplayName("l'ordre de LECTURE est celui des sequences, pas celui des ecritures")
    void theReadOrderIsTheSequenceOrder() {
        // Ecrit a l'envers : c'est le `order by sequence` du store qui rend le repli possible.
        // Sans lui le repli refuserait l'histoire — ce qui est deja mieux que de la replier de
        // travers, mais ce test verifie que le cas ne se presente pas.
        OrderPlaced placed = placed();
        append(OrderCompleted.causedBy(placed.envelope(), ORDER, CUSTOMER, "shipment-42"), 2);
        append(placed, 1);

        Order order = orders.find(ORDER).orElseThrow();

        assertThat(order.status()).isEqualTo(OrderStatus.COMPLETED);
        assertThat(order.version()).isEqualTo(2);
    }

    @Test
    @DisplayName("un TROU dans l'histoire stockee fait REFUSER la lecture")
    void aGapInTheStoredHistoryIsRefused() {
        // Le scenario reel : l'evenement de sequence 2 n'a pas ete ecrit. Sans ce refus, la
        // commande s'afficherait « en attente de paiement » alors qu'elle est livree — un etat
        // coherent, plausible, et faux, qu'aucune erreur ne signalerait.
        OrderPlaced placed = placed();
        append(placed, 1);
        append(OrderCompleted.causedBy(placed.envelope(), ORDER, CUSTOMER, "shipment-42"), 3);

        assertThatThrownBy(() -> orders.find(ORDER))
                .isInstanceOf(CorruptedHistoryException.class)
                .hasMessageContaining("discontinue");
    }

    @Test
    @DisplayName("un type d'evenement INCONNU en base fait REFUSER la lecture")
    void anUnknownStoredTypeIsRefused() {
        // Le cas du deploiement en retard : une version plus recente a ecrit un type que celle-ci
        // ne connait pas. Refuser de repondre est la bonne reponse — repondre un etat calcule sans
        // cet evenement serait repondre faux.
        append(placed(), 1);
        store.append(new OrderEventRecord(ORDER, 2, "OrderTeleported", UUID.randomUUID(),
                java.time.Instant.now(), "{\"orderId\":\"" + ORDER + "\"}"));

        assertThatThrownBy(() -> orders.find(ORDER))
                .isInstanceOf(CorruptedHistoryException.class)
                .hasMessageContaining("OrderTeleported");
    }

    @Test
    @DisplayName("deux commandes ont des histoires independantes")
    void twoOrdersHaveIndependentHistories() {
        append(placed(), 1);
        OrderPlaced other = OrderPlaced.of("order-es-2", "customer-9",
                List.of(new OrderLine("SKU-9", 1, new BigDecimal("7.50"))), "EUR");
        store.append(new OrderEventRecord("order-es-2", 1, other.envelope().eventType(),
                other.envelope().eventId(), other.envelope().occurredAt(),
                MAPPER.writeValueAsString(other)));

        assertThat(orders.find(ORDER).orElseThrow().totalAmount())
                .isEqualTo(new BigDecimal("120.00"));
        assertThat(orders.find("order-es-2").orElseThrow().totalAmount())
                .isEqualTo(new BigDecimal("7.50"));
    }
}
