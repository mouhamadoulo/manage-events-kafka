package com.formation.eda.events.inventory;

import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Contrat de la compensation du stock.
 *
 * <p>Ce qui s'y joue : la <b>cle de partition</b>. L'annulation arrive sur la cle de la commande,
 * la liberation repart sur celle de l'article — parce que c'est l'article qui ordonne, et qu'une
 * commande annulee ne doit pas serialiser les mouvements de stock de tout le catalogue.
 */
class StockReleasedTest {

    private final JsonMapper mapper = JsonMapper.builder().build();

    private static OrderCancelled cancelled() {
        OrderPlaced placed = OrderPlaced.of("order-1", "customer-7",
                List.of(new OrderLine("SKU-A", 2, new BigDecimal("10.00"))), "EUR");
        return OrderCancelled.byTimeout(placed.envelope().correlationId(), "order-1", "customer-7",
                "expiree apres 15 minutes en PENDING_SHIPMENT");
    }

    private static StockReleased released() {
        return StockReleased.causedBy(cancelled().envelope(), "order-1", "SKU-A", 2);
    }

    @Test
    @DisplayName("l'article redevient l'agregat et la cle de partition")
    void theSkuIsTheAggregate() {
        StockReleased released = released();

        assertThat(released.partitionKey()).isEqualTo("SKU-A");
        assertThat(released.envelope().aggregateId()).isEqualTo("SKU-A");
        assertThat(released.envelope().eventType()).isEqualTo("StockReleased");
        // La commande reste dans le payload : c'est elle qui relie ce mouvement a l'annulation.
        assertThat(released.orderId()).isEqualTo("order-1");
    }

    @Test
    @DisplayName("la correlation traverse le changement de cle")
    void thecorrelationSurvivesTheKeyChange() {
        OrderCancelled cause = cancelled();
        StockReleased released = StockReleased.causedBy(cause.envelope(), "order-1", "SKU-A", 2);

        assertThat(released.envelope().correlationId())
                .isEqualTo(cause.envelope().correlationId());
        assertThat(released.envelope().causationId())
                .isEqualTo(cause.envelope().eventId().toString());
    }

    @Test
    @DisplayName("le JSON publie porte exactement les champs du contrat")
    void theJsonCarriesExactlyTheContractFields() {
        Map<String, Object> json = mapper.convertValue(released(), Map.class);

        assertThat(json.keySet()).containsExactlyInAnyOrder(
                "envelope", "orderId", "sku", "quantity");
    }

    @Test
    @DisplayName("liberer zero article est refuse")
    void releasingNothingIsRefused() {
        // Une liberation de zero n'est pas une liberation : c'est un bug de calcul qui se lirait
        // comme une compensation reussie.
        assertThatThrownBy(() -> StockReleased.causedBy(cancelled().envelope(), "order-1",
                "SKU-A", 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("quantity");
    }

    @Test
    @DisplayName("l'evenement se relit tel qu'il a ete ecrit")
    void theEventSurvivesARoundTrip() {
        StockReleased released = released();

        assertThat(mapper.readValue(mapper.writeValueAsString(released), StockReleased.class))
                .isEqualTo(released);
    }
}
