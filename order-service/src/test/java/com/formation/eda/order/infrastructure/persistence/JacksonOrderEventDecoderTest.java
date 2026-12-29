package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.order.domain.CorruptedHistoryException;
import com.formation.eda.order.domain.OrderEventRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le decodage d'une ligne d'histoire vers un evenement du contrat.
 *
 * <p>Ces tests portent sur l'<b>aller-retour</b> : ce qui est ecrit doit se relire a l'identique.
 * Un event store dont le decodage perd une information est pire qu'un etat stocke — il donne
 * l'illusion de pouvoir tout reconstruire.
 */
@DisplayName("JacksonOrderEventDecoder")
class JacksonOrderEventDecoderTest {

    private final ObjectMapper objectMapper = JsonMapper.builder().build();
    private final JacksonOrderEventDecoder decoder = new JacksonOrderEventDecoder(objectMapper);

    private OrderEventRecord record(DomainEvent event, long sequence) {
        return new OrderEventRecord("order-1", sequence, event.envelope().eventType(),
                event.envelope().eventId(), event.envelope().occurredAt(),
                objectMapper.writeValueAsString(event));
    }

    @Test
    @DisplayName("un OrderPlaced se relit a l'identique, ECHELLE DU MONTANT COMPRISE")
    void anOrderPlacedSurvivesTheRoundTrip() {
        OrderPlaced written = OrderPlaced.of("order-1", "customer-7",
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("10.00"))), "EUR");

        DomainEvent read = decoder.decode(record(written, 1));

        assertThat(read).isInstanceOf(OrderPlaced.class);
        OrderPlaced back = (OrderPlaced) read;
        assertThat(back.orderId()).isEqualTo("order-1");
        assertThat(back.customerId()).isEqualTo("customer-7");
        assertThat(back.lines()).containsExactly(new OrderLine("SKU-1", 2, new BigDecimal("10.00")));
        // isEqualTo et NON isEqualByComparingTo : pour de la monnaie, l'echelle fait partie de
        // l'information, et le depot a deja paye une perte d'echelle silencieuse — un montant de
        // 120,00 EUR parti sur le fil en 1.2E+2, valide au regard du schema et illisible pour un
        // humain (CLAUDE.md §5). Comparer a l'arrondi pres laisserait repasser exactement cela.
        assertThat(back.totalAmount()).isEqualTo(new BigDecimal("20.00"));
        assertThat(back.envelope().eventId()).isEqualTo(written.envelope().eventId());
    }

    @Test
    @DisplayName("un OrderCompleted se relit a l'identique")
    void anOrderCompletedSurvivesTheRoundTrip() {
        OrderPlaced placed = OrderPlaced.of("order-1", "customer-7",
                List.of(new OrderLine("SKU-1", 1, new BigDecimal("5.00"))), "EUR");
        OrderCompleted written =
                OrderCompleted.causedBy(placed.envelope(), "order-1", "customer-7", "shipment-9");

        DomainEvent read = decoder.decode(record(written, 2));

        assertThat(read).isInstanceOf(OrderCompleted.class);
        assertThat(((OrderCompleted) read).shipmentId()).isEqualTo("shipment-9");
        assertThat(read.envelope().causationId()).isEqualTo(placed.envelope().eventId().toString());
    }

    @Test
    @DisplayName("un OrderCancelled se relit a l'identique, motif compris")
    void anOrderCancelledSurvivesTheRoundTrip() {
        OrderCancelled written = OrderCancelled.byTimeout(
                UUID.randomUUID().toString(), "order-1", "customer-7", "expiree apres 15 min");

        DomainEvent read = decoder.decode(record(written, 2));

        assertThat(read).isInstanceOf(OrderCancelled.class);
        assertThat(((OrderCancelled) read).reason()).isEqualTo(OrderCancelled.TIMEOUT);
        // Une annulation par expiration n'a PAS de cause : le temps qui passe n'est pas un fait
        // publie. L'absence doit survivre a l'aller-retour, sinon la trace raconterait une cause
        // qui n'existe pas.
        assertThat(read.envelope().causationId()).isNull();
    }

    @Test
    @DisplayName("un type INCONNU leve, il ne rend pas null")
    void anUnknownTypeThrows() {
        OrderEventRecord unknown = new OrderEventRecord(
                "order-1", 1, "OrderTeleported", UUID.randomUUID(), Instant.now(), "{}");

        assertThatThrownBy(() -> decoder.decode(unknown))
                .isInstanceOf(CorruptedHistoryException.class)
                .hasMessageContaining("OrderTeleported");
    }

    @Test
    @DisplayName("un payload illisible leve une erreur DEFINITIVE, pas une erreur transitoire")
    void anUnreadablePayloadThrowsAPermanentFailure() {
        // Le distinguer d'une panne transitoire compte : relire le meme payload donnera le meme
        // resultat, donc un reessai ne ferait que traverser les etages de retry pour rien.
        // L'enveloppe est VALIDE et a jour : sans cela, l'upcasting refuse le payload plus tot,
        // sur l'absence de version (cf. OrderEventUpcastingTest), et ce test ne dirait plus rien de
        // la deserialisation elle-meme.
        OrderEventRecord broken = new OrderEventRecord(
                "order-1", 1, OrderPlaced.TYPE, UUID.randomUUID(), Instant.now(),
                """
                {"envelope": {"eventId": "11111111-1111-1111-1111-111111111111",
                 "eventType": "OrderPlaced", "occurredAt": "2026-12-01T10:00:00Z",
                 "correlationId": "corr-1", "causationId": null, "aggregateId": "order-1",
                 "version": 2},
                 "orderId": "order-1"}
                """);

        assertThatThrownBy(() -> decoder.decode(broken))
                .isInstanceOf(CorruptedHistoryException.class)
                .hasMessageContaining("illisible");
    }

    @Test
    @DisplayName("le catalogue couvre EXACTEMENT les types que l'agregat sait replier")
    void theCatalogCoversExactlyWhatTheAggregateKnows() {
        // WHY ce test : le catalogue et le switch de Order.apply sont deux listes qui doivent
        // rester egales, et rien dans le compilateur ne les relie. Un type ajoute au contrat sans
        // etre ajoute ici serait refuse au decodage — bruyant, donc sans danger. Mais la liste
        // EXACTE est ce qui rend visible, a la revue, qu'un type a ete ajoute au contrat sans que
        // personne ne decide ce que l'agregat doit en faire.
        for (String type : List.of(OrderPlaced.TYPE, OrderCompleted.TYPE, OrderCancelled.TYPE)) {
            OrderEventRecord probe = new OrderEventRecord(
                    "order-1", 1, type, UUID.randomUUID(), Instant.now(), "{}");
            // La sonde prouve que le type est CONNU : un type inconnu echoue avec un autre message,
            // et c'est celui-la qu'on exclut. Asserter le message d'aval serait fragile — depuis
            // P8-T8, un payload vide d'un type qui a des upcasters echoue plus tot, sur l'absence
            // de version d'enveloppe, ce qui prouve tout aussi bien que le type est connu.
            assertThatThrownBy(() -> decoder.decode(probe))
                    .as("le type %s doit etre CONNU du catalogue (il echoue ici sur le payload vide)", type)
                    .isInstanceOf(CorruptedHistoryException.class)
                    .hasMessageNotContaining("type d'evenement inconnu");
        }
    }
}
