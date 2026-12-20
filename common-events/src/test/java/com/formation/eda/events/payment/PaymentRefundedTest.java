package com.formation.eda.events.payment;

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
 * Contrat de la compensation d'un paiement.
 *
 * <p>Ce qui s'y joue : l'echelle du montant. Un remboursement de 120,00 EUR qui part sur le fil en
 * {@code 1.2E+2} reste valide au regard du schema et lisible par tout parseur JSON — la perte est
 * totalement silencieuse (CLAUDE.md §5). Pour de la monnaie, l'echelle fait partie de
 * l'information.
 */
class PaymentRefundedTest {

    private final JsonMapper mapper = JsonMapper.builder().build();

    private static OrderCancelled cancelled() {
        OrderPlaced placed = OrderPlaced.of("order-1", "customer-7",
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("60.00"))), "EUR");
        return OrderCancelled.causedBy(placed.envelope(), "order-1", "customer-7",
                OrderCancelled.STOCK_UNAVAILABLE, "SKU-1 manquant");
    }

    private static PaymentRefunded refunded() {
        return PaymentRefunded.causedBy(cancelled().envelope(), "order-1", "customer-7",
                new BigDecimal("120.00"), "EUR", "auth-1", "refund-1");
    }

    @Test
    @DisplayName("le remboursement est cause par l'annulation, et garde sa correlation")
    void theRefundIsCausedByTheCancellation() {
        OrderCancelled cause = cancelled();
        PaymentRefunded refunded = PaymentRefunded.causedBy(cause.envelope(), "order-1",
                "customer-7", new BigDecimal("120.00"), "EUR", "auth-1", "refund-1");

        assertThat(refunded.envelope().correlationId())
                .isEqualTo(cause.envelope().correlationId());
        assertThat(refunded.envelope().causationId())
                .isEqualTo(cause.envelope().eventId().toString());
        assertThat(refunded.envelope().eventType()).isEqualTo("PaymentRefunded");
    }

    @Test
    @DisplayName("l'echelle du montant survit a la serialisation")
    void theScaleOfTheAmountSurvives() {
        String json = mapper.writeValueAsString(refunded());

        // 120.00 et non 1.2E+2 : c'est le piege valueToTree de CLAUDE.md §5, cote Jackson 3 cette
        // fois. Un remboursement dont l'echelle est perdue reste juste, mais illisible — et pour
        // de la monnaie, « 1.2E+2 EUR » sur un relevé est un incident de support.
        assertThat(json).contains("\"amount\":120.00");
        assertThat(json).doesNotContain("E+");
    }

    @Test
    @DisplayName("le JSON publie porte exactement les champs du contrat")
    void theJsonCarriesExactlyTheContractFields() {
        Map<String, Object> json = mapper.convertValue(refunded(), Map.class);

        assertThat(json.keySet()).containsExactlyInAnyOrder(
                "envelope", "orderId", "customerId", "amount", "currency", "authorizationId",
                "refundId");
    }

    @Test
    @DisplayName("la reference du remboursement est distincte de celle de l'autorisation")
    void theRefundReferenceIsItsOwn() {
        PaymentRefunded refunded = refunded();

        // Deux references, parce que ce sont deux mouvements. Les confondre rendrait impossible
        // le rapprochement chez le prestataire, qui en connait deux.
        assertThat(refunded.authorizationId()).isNotEqualTo(refunded.refundId());
        assertThat(refunded.partitionKey()).isEqualTo("order-1");
    }

    @Test
    @DisplayName("un remboursement de zero est refuse")
    void aZeroRefundIsRefused() {
        assertThatThrownBy(() -> PaymentRefunded.causedBy(cancelled().envelope(), "order-1",
                "customer-7", BigDecimal.ZERO, "EUR", "auth-1", "refund-1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("amount");
    }

    @Test
    @DisplayName("un remboursement sans autorisation compensee est refuse")
    void aRefundWithoutAnAuthorizationIsRefused() {
        // Sans elle, l'evenement affirme avoir defait quelque chose sans dire quoi.
        assertThatThrownBy(() -> PaymentRefunded.causedBy(cancelled().envelope(), "order-1",
                "customer-7", new BigDecimal("1.00"), "EUR", " ", "refund-1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("authorizationId");
    }

    @Test
    @DisplayName("l'evenement se relit tel qu'il a ete ecrit, echelle comprise")
    void theEventSurvivesARoundTrip() {
        PaymentRefunded refunded = refunded();

        PaymentRefunded relu = mapper.readValue(mapper.writeValueAsString(refunded),
                PaymentRefunded.class);

        assertThat(relu).isEqualTo(refunded);
        assertThat(relu.amount()).isEqualByComparingTo(refunded.amount());
        assertThat(relu.amount().scale()).isEqualTo(2);
    }
}
