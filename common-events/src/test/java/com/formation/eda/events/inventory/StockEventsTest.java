package com.formation.eda.events.inventory;

import com.formation.eda.events.EventEnvelope;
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
 * Contrat des deux evenements de stock.
 *
 * <p>Ces evenements sont les seuls de la saga dont l'agregat n'est <b>pas</b> la commande, et
 * c'est ce que ces tests verrouillent : la cle de partition est le {@code sku}, et l'{@code
 * aggregateId} de l'enveloppe aussi — c'est lui que l'outbox sequence.
 */
class StockEventsTest {

    private final JsonMapper mapper = JsonMapper.builder().build();

    private static EventEnvelope paymentCause() {
        OrderPlaced placed = OrderPlaced.of("order-1", "customer-7",
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("19.99"))), "EUR");
        return PaymentAuthorized.causedBy(placed.envelope(), "order-1", "customer-7",
                new BigDecimal("39.98"), "EUR", "auth-1").envelope();
    }

    @Test
    @DisplayName("l'agregat d'un mouvement de stock est l'article, pas la commande")
    void theAggregateIsTheArticle() {
        StockReserved reserved = StockReserved.causedBy(paymentCause(), "order-1", "SKU-1", 2);

        // Les deux doivent dire « SKU-1 » : partitionKey ordonne sur le fil, aggregateId ordonne
        // dans l'outbox. Les faire diverger publierait dans un ordre et sequencerait dans un
        // autre — et l'incoherence ne se verrait qu'en charge.
        assertThat(reserved.partitionKey()).isEqualTo("SKU-1");
        assertThat(reserved.envelope().aggregateId()).isEqualTo("SKU-1");
        // La commande reste dans le payload : elle est l'information, pas la cle.
        assertThat(reserved.orderId()).isEqualTo("order-1");
    }

    @Test
    @DisplayName("la trace de la saga traverse le stock")
    void theSagaTraceCrossesTheStock() {
        EventEnvelope cause = paymentCause();
        StockReserved reserved = StockReserved.causedBy(cause, "order-1", "SKU-1", 2);

        assertThat(reserved.envelope().correlationId()).isEqualTo(cause.correlationId());
        assertThat(reserved.envelope().causationId()).isEqualTo(cause.eventId().toString());
    }

    @Test
    @DisplayName("aller-retour JSON sans perte, et champs exacts")
    void roundTripsWithExactFields() {
        StockReserved reserved = StockReserved.causedBy(paymentCause(), "order-1", "SKU-1", 2);
        StockUnavailable unavailable =
                StockUnavailable.causedBy(paymentCause(), "order-1", "SKU-2", 5, 1);

        assertThat(mapper.readValue(mapper.writeValueAsString(reserved), StockReserved.class))
                .isEqualTo(reserved);
        assertThat(mapper.readValue(mapper.writeValueAsString(unavailable), StockUnavailable.class))
                .isEqualTo(unavailable);

        @SuppressWarnings("unchecked")
        Map<String, Object> asMap =
                mapper.readValue(mapper.writeValueAsString(unavailable), Map.class);
        assertThat(asMap).containsOnlyKeys(
                "envelope", "orderId", "sku", "requested", "available");
    }

    @Test
    @DisplayName("une rupture dont le disponible couvre le demande est refusee")
    void aNonShortageIsRefused() {
        EventEnvelope cause = paymentCause();

        // WHY: un StockUnavailable dont available >= requested est un bug de calcul qui se lirait
        // comme une rupture. Il ferait annuler une commande servable, et le diagnostic partirait
        // chercher le probleme dans le stock plutot que dans le code qui a publie.
        assertThatThrownBy(() ->
                StockUnavailable.causedBy(cause, "order-1", "SKU-1", 2, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ce n'est pas une rupture");

        // Un disponible a zero reste une rupture parfaitement normale.
        assertThat(StockUnavailable.causedBy(cause, "order-1", "SKU-1", 2, 0).available()).isZero();
    }

    @Test
    @DisplayName("une quantite reservee nulle ou negative est refusee")
    void nonPositiveQuantitiesAreRefused() {
        EventEnvelope cause = paymentCause();

        assertThatThrownBy(() -> StockReserved.causedBy(cause, "order-1", "SKU-1", 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> StockReserved.causedBy(cause, "order-1", "SKU-1", -1))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
