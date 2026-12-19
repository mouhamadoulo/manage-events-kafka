package com.formation.eda.events.order;

import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.shipping.ShipmentCreated;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Contrat de l'evenement qui clot la saga.
 *
 * <p>Ce qui s'y joue : la chaine de causalite complete. {@code OrderCompleted} est le cinquieme
 * maillon — {@code OrderPlaced} puis {@code PaymentAuthorized} puis {@code StockReserved} puis
 * {@code ShipmentCreated} —, et le {@code correlationId} de la racine doit encore y etre, apres
 * quatre services, trois topics et deux changements de cle de partition.
 */
class OrderCompletedTest {

    private final JsonMapper mapper = JsonMapper.builder().build();

    private static OrderPlaced placed() {
        return OrderPlaced.of("order-1", "customer-7",
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("19.99")),
                        new OrderLine("SKU-2", 1, new BigDecimal("5.00"))), "EUR");
    }

    /** Le dernier maillon avant celui-ci : l'expedition qui fait passer la commande a COMPLETED. */
    private static ShipmentCreated shipment(OrderPlaced placed) {
        PaymentAuthorized authorized = PaymentAuthorized.causedBy(placed.envelope(), "order-1",
                "customer-7", placed.totalAmount(), "EUR", "auth-1");
        StockReserved reserved = StockReserved.causedBy(authorized.envelope(), "order-1", "SKU-2", 1);
        return ShipmentCreated.causedBy(reserved.envelope(), "order-1", "ship-order-1",
                "COLISSIMO", "TRK-0001");
    }

    private static OrderCompleted completed() {
        OrderPlaced placed = placed();
        return OrderCompleted.causedBy(shipment(placed).envelope(), "order-1", "customer-7",
                "ship-order-1");
    }

    @Test
    @DisplayName("la correlation de la racine survit a quatre services et deux cles")
    void theRootCorrelationSurvivesTheWholeSaga() {
        OrderPlaced root = placed();
        ShipmentCreated shipment = shipment(root);
        OrderCompleted completed = OrderCompleted.causedBy(shipment.envelope(), "order-1",
                "customer-7", "ship-order-1");

        // Le correlationId est ce qui rend la saga tracable dans Kafka UI (P6-T8) : sans lui, cinq
        // evenements sur trois topics n'ont plus rien qui les relie.
        assertThat(completed.envelope().correlationId())
                .isEqualTo(root.envelope().correlationId());
        // La causalite, elle, ne remonte que d'un cran — et c'est exact ici : UN SEUL evenement
        // declenche cette transition, contrairement a ShipmentCreated qui nait de n reservations.
        assertThat(completed.envelope().causationId())
                .isEqualTo(shipment.envelope().eventId().toString());
    }

    @Test
    @DisplayName("la commande redevient l'agregat, et la cle de partition")
    void theOrderIsTheAggregate() {
        OrderCompleted completed = completed();

        assertThat(completed.partitionKey()).isEqualTo("order-1");
        assertThat(completed.envelope().aggregateId()).isEqualTo("order-1");
        assertThat(completed.envelope().eventType()).isEqualTo("OrderCompleted");
    }

    @Test
    @DisplayName("le JSON publie porte exactement les champs du contrat")
    void theJsonCarriesExactlyTheContractFields() {
        // PIEGE CLAUDE.md §5 : un accesseur derive prefixe is/get deviendrait un champ fantome dans
        // le message publie, et partirait au Schema Registry sans un mot.
        Map<String, Object> json = mapper.convertValue(completed(), Map.class);

        assertThat(json.keySet()).containsExactlyInAnyOrder(
                "envelope", "orderId", "customerId", "shipmentId");
        // Et en particulier : PAS de numero de suivi. Il vit dans ShipmentCreated, que
        // notification-service consomme aussi. Deux representations du meme fait divergent.
        assertThat(json).doesNotContainKey("trackingNumber");
    }

    @Test
    @DisplayName("une commande achevee sans expedition est refusee")
    void aCompletionWithoutAShipmentIsRefused() {
        // Ce que cet evenement affirme, c'est que le colis existe. Sans shipmentId, il affirme
        // quelque chose d'invarifiable.
        assertThatThrownBy(() -> OrderCompleted.causedBy(shipment(placed()).envelope(), "order-1",
                "customer-7", " "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("shipmentId");
    }

    @Test
    @DisplayName("l'evenement se relit tel qu'il a ete ecrit")
    void theEventSurvivesARoundTrip() {
        OrderCompleted completed = completed();

        OrderCompleted relu = mapper.readValue(mapper.writeValueAsString(completed),
                OrderCompleted.class);

        assertThat(relu).isEqualTo(completed);
        assertThat(relu.envelope().occurredAt()).isEqualTo(completed.envelope().occurredAt());
    }
}
