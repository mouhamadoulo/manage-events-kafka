package com.formation.eda.events.payment;

import com.formation.eda.events.EventEnvelope;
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
 * Contrat reseau des deux evenements de paiement, teste avant qu'un seul listener existe.
 *
 * <p>Ce qui est verifie ici n'est pas « Jackson sait serialiser un record » mais trois choses
 * dont la saga depend : la liste <b>exacte</b> des champs publies (un champ fantome part dans le
 * Schema Registry et devient le contrat), la propagation du {@code correlationId}, et le
 * chainage par {@code causationId}.
 */
class PaymentEventsJsonTest {

    private final JsonMapper mapper = JsonMapper.builder().build();

    private static OrderPlaced order() {
        return OrderPlaced.of(
                "order-1",
                "customer-7",
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("19.99"))),
                "EUR");
    }

    @Test
    @DisplayName("PaymentAuthorized fait l'aller-retour JSON sans perte")
    void authorizedRoundTripsWithoutLoss() {
        PaymentAuthorized original = PaymentAuthorized.causedBy(
                order().envelope(), "order-1", "customer-7", new BigDecimal("39.98"), "EUR", "auth-42");

        String json = mapper.writeValueAsString(original);
        PaymentAuthorized reread = mapper.readValue(json, PaymentAuthorized.class);

        assertThat(reread).isEqualTo(original);
        // ISO-8601 et non timestamp decimal : le piege Jackson 2 / Jackson 3 de CLAUDE.md §5.
        assertThat(json).contains("\"occurredAt\":\"20");
        assertThat(reread.amount()).isEqualByComparingTo(original.amount());
    }

    @Test
    @DisplayName("PaymentDeclined fait l'aller-retour JSON sans perte")
    void declinedRoundTripsWithoutLoss() {
        PaymentDeclined original = PaymentDeclined.causedBy(
                order().envelope(), "order-1", "customer-7", new BigDecimal("39.98"), "EUR",
                PaymentDeclined.LIMIT_EXCEEDED);

        PaymentDeclined reread = mapper.readValue(mapper.writeValueAsString(original), PaymentDeclined.class);

        assertThat(reread).isEqualTo(original);
        assertThat(reread.reason()).isEqualTo(PaymentDeclined.LIMIT_EXCEEDED);
    }

    @Test
    @DisplayName("le JSON ne contient que les champs declares, enveloppe comprise")
    void jsonCarriesExactlyTheDeclaredFields() {
        PaymentAuthorized event = PaymentAuthorized.causedBy(
                order().envelope(), "order-1", "customer-7", BigDecimal.TEN, "EUR", "auth-42");

        @SuppressWarnings("unchecked")
        Map<String, Object> asMap = mapper.readValue(mapper.writeValueAsString(event), Map.class);
        @SuppressWarnings("unchecked")
        Map<String, Object> envelope = (Map<String, Object>) asMap.get("envelope");

        assertThat(asMap).containsOnlyKeys(
                "envelope", "orderId", "customerId", "amount", "currency", "authorizationId");
        assertThat(envelope).containsOnlyKeys(
                "eventId", "eventType", "occurredAt", "correlationId",
                "causationId", "aggregateId", "version");
    }

    @Test
    @DisplayName("la trace de la saga tient : correlationId recopie, causationId chaine")
    void theSagaTraceHolds() {
        OrderPlaced placed = order();

        PaymentAuthorized authorized = PaymentAuthorized.causedBy(
                placed.envelope(), "order-1", "customer-7", BigDecimal.TEN, "EUR", "auth-42");

        // Meme affaire : c'est ce qui rend P6-T8 possible. Sans cela, la trace est coupee des
        // le deuxieme evenement de la saga.
        assertThat(authorized.envelope().correlationId())
                .isEqualTo(placed.envelope().correlationId());
        // Nouveau chainon : qui a declenche CETTE etape.
        assertThat(authorized.envelope().causationId())
                .isEqualTo(placed.envelope().eventId().toString());
        // Et ce n'est pas un evenement racine, contrairement a OrderPlaced.
        assertThat(authorized.envelope().isRoot()).isFalse();
        assertThat(placed.envelope().isRoot()).isTrue();
    }

    @Test
    @DisplayName("la cle de partition est l'orderId, pas le client")
    void thePartitionKeyIsTheOrder() {
        PaymentAuthorized authorized = PaymentAuthorized.causedBy(
                order().envelope(), "order-1", "customer-7", BigDecimal.TEN, "EUR", "auth-42");

        // WHY ce test : cle sur le client, deux commandes du meme client seraient ordonnees
        // entre elles sans raison, et surtout deux evenements de la MEME commande pourraient
        // partir sur deux partitions si une autre etape changeait de cle.
        assertThat(authorized.partitionKey()).isEqualTo("order-1");
    }

    @Test
    @DisplayName("un montant nul ou negatif est refuse, a la construction comme a la lecture")
    void nonPositiveAmountsAreRefused() {
        EventEnvelope cause = order().envelope();

        assertThatThrownBy(() -> PaymentAuthorized.causedBy(
                cause, "order-1", "customer-7", BigDecimal.ZERO, "EUR", "auth-42"))
                .isInstanceOf(IllegalArgumentException.class);

        String negative = """
                {"envelope":{"eventId":"0b1b8dc7-4e1f-4a65-9e84-1f9a0a0e6f10","eventType":"PaymentAuthorized",\
                "occurredAt":"2026-12-19T10:00:00Z","correlationId":"c-1","causationId":"e-1",\
                "aggregateId":"order-1","version":1},"orderId":"order-1","customerId":"c-1",\
                "amount":-5,"currency":"EUR","authorizationId":"auth-42"}""";

        assertThatThrownBy(() -> mapper.readValue(negative, PaymentAuthorized.class))
                .isInstanceOf(RuntimeException.class);
    }
}
