package com.formation.eda.events.shipping;

import com.formation.eda.events.EventEnvelope;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.payment.PaymentAuthorized;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Contrat de l'evenement d'expedition.
 *
 * <p>Ce qui s'y joue : la cle de partition <b>revient</b> a la commande apres le detour par le
 * {@code sku} des evenements de stock. Un evenement d'expedition clé sur un article n'aurait aucun
 * sens — on expedie une commande.
 */
class ShipmentCreatedTest {

    private final JsonMapper mapper = JsonMapper.builder().build();

    private static StockReserved lastReservation() {
        OrderPlaced placed = OrderPlaced.of("order-1", "customer-7",
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("19.99")),
                        new OrderLine("SKU-2", 1, new BigDecimal("5.00"))), "EUR");
        PaymentAuthorized authorized = PaymentAuthorized.causedBy(placed.envelope(), "order-1",
                "customer-7", new BigDecimal("44.98"), "EUR", "auth-1");
        // Le DERNIER des deux StockReserved : c'est lui qui complete la commande, donc lui la cause
        // retenue.
        return StockReserved.causedBy(authorized.envelope(), "order-1", "SKU-2", 1);
    }

    private static ShipmentCreated shipment() {
        return ShipmentCreated.causedBy(lastReservation().envelope(), "order-1",
                "ship-order-1", "COLISSIMO", "TRK-0001");
    }

    @Test
    @DisplayName("l'agregat redevient la commande, apres le detour par le sku")
    void theAggregateIsTheOrderAgain() {
        ShipmentCreated created = shipment();

        // Sa cause est clee sur SKU-2 ; lui est clé sur la commande. La cle suit l'agregat dont
        // l'evenement parle, jamais celui de sa cause.
        assertThat(lastReservation().partitionKey()).isEqualTo("SKU-2");
        assertThat(created.partitionKey()).isEqualTo("order-1");
        assertThat(created.envelope().aggregateId()).isEqualTo("order-1");
    }

    @Test
    @DisplayName("la trace de la saga survit au changement de cle")
    void theSagaTraceSurvivesTheKeyChange() {
        StockReserved cause = lastReservation();
        ShipmentCreated created = ShipmentCreated.causedBy(cause.envelope(), "order-1",
                "ship-order-1", "COLISSIMO", "TRK-0001");

        // Le correlationId traverse quatre services et trois cles de partition differentes
        // (orderId, puis sku, puis orderId). C'est la seule chose qui relie encore ces
        // evenements entre eux.
        assertThat(created.envelope().correlationId()).isEqualTo(cause.envelope().correlationId());
        assertThat(created.envelope().causationId())
                .isEqualTo(cause.envelope().eventId().toString());
    }

    @Test
    @DisplayName("le JSON publie porte exactement les champs du contrat")
    void theJsonCarriesExactlyTheContractFields() {
        // PIEGE CLAUDE.md §5 : un accesseur derive prefixe is/get deviendrait un champ fantome
        // dans le message publie, et partirait au Schema Registry sans un mot. Seule la liste
        // EXACTE des champs le rattrape.
        Map<String, Object> json = mapper.convertValue(shipment(), Map.class);

        assertThat(json.keySet()).containsExactlyInAnyOrder(
                "envelope", "orderId", "shipmentId", "carrier", "trackingNumber");
    }

    @Test
    @DisplayName("une expedition sans numero de suivi est refusee")
    void aShipmentWithoutTrackingIsRefused() {
        // Un numero de suivi vide serait communique au client tel quel. Le refus est au
        // constructeur, donc impossible a contourner par un chemin de code.
        assertThatThrownBy(() -> ShipmentCreated.causedBy(lastReservation().envelope(), "order-1",
                "ship-order-1", "COLISSIMO", "  "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trackingNumber");
    }

    @Test
    @DisplayName("l'expedition se relit telle qu'elle a ete ecrite")
    void theShipmentSurvivesARoundTrip() {
        ShipmentCreated created = shipment();

        ShipmentCreated relu = mapper.readValue(mapper.writeValueAsString(created),
                ShipmentCreated.class);

        assertThat(relu).isEqualTo(created);
        assertThat(relu.envelope().occurredAt()).isEqualTo(created.envelope().occurredAt());
    }

    @Test
    @DisplayName("le shipmentId est stable pour une commande, donc rejouable")
    void theShipmentIdIsStableForAnOrder() {
        // WHY ce test : la creation doit pouvoir etre rejouee sans creer deux expeditions. Si
        // l'identifiant etait tire au hasard a chaque appel, un rejeu depuis la DLT donnerait deux
        // colis pour une commande — et rien dans le message ne permettrait de s'en apercevoir.
        EventEnvelope cause = lastReservation().envelope();

        ShipmentCreated premier = ShipmentCreated.causedBy(cause, "order-1", "ship-order-1",
                "COLISSIMO", "TRK-0001");
        ShipmentCreated second = ShipmentCreated.causedBy(cause, "order-1", "ship-order-1",
                "COLISSIMO", "TRK-0001");

        assertThat(second.shipmentId()).isEqualTo(premier.shipmentId());
        // Seule l'enveloppe differe : eventId neuf, meme causalite.
        assertThat(second.envelope().eventId()).isNotEqualTo(premier.envelope().eventId());
        assertThat(second.envelope().causationId()).isEqualTo(premier.envelope().causationId());
    }
}
