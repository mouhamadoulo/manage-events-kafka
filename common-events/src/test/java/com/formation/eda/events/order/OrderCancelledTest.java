package com.formation.eda.events.order;

import com.formation.eda.events.inventory.StockUnavailable;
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
 * Contrat du declencheur de toutes les compensations.
 *
 * <p>Ce qui s'y joue : un motif <b>enumere</b>, et l'absence deliberee de montant. Les deux
 * decisions sont ce qui fait de cet evenement un fait et non une commande — il dit ce qui est
 * arrive, pas ce que les autres doivent faire.
 */
class OrderCancelledTest {

    private final JsonMapper mapper = JsonMapper.builder().build();

    private static OrderPlaced placed() {
        return OrderPlaced.of("order-1", "customer-7",
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("19.99"))), "EUR");
    }

    /** Le chemin de §5.2 : paiement autorise, puis un article manque. */
    private static StockUnavailable unavailable(OrderPlaced placed) {
        PaymentAuthorized authorized = PaymentAuthorized.causedBy(placed.envelope(), "order-1",
                "customer-7", placed.totalAmount(), "EUR", "auth-1");
        return StockUnavailable.causedBy(authorized.envelope(), "order-1", "SKU-1", 2, 0);
    }

    private static OrderCancelled cancelled() {
        OrderPlaced placed = placed();
        return OrderCancelled.causedBy(unavailable(placed).envelope(), "order-1", "customer-7",
                OrderCancelled.STOCK_UNAVAILABLE, "SKU-1 : 2 demandes, 0 disponibles");
    }

    @Test
    @DisplayName("la correlation de la racine survit jusqu'a l'annulation")
    void theRootCorrelationSurvives() {
        OrderPlaced root = placed();
        StockUnavailable cause = unavailable(root);
        OrderCancelled cancelled = OrderCancelled.causedBy(cause.envelope(), "order-1",
                "customer-7", OrderCancelled.STOCK_UNAVAILABLE, "SKU-1 manquant");

        assertThat(cancelled.envelope().correlationId())
                .isEqualTo(root.envelope().correlationId());
        assertThat(cancelled.envelope().causationId())
                .isEqualTo(cause.envelope().eventId().toString());
    }

    @Test
    @DisplayName("la commande redevient l'agregat et la cle de partition, apres le detour par le sku")
    void theOrderIsTheAggregateAgain() {
        OrderCancelled cancelled = cancelled();

        // La cause etait partitionnee par sku (StockUnavailable) : l'annulation revient sur la
        // cle de la commande, sinon payment-service la lirait dans un ordre sans rapport avec
        // celui des faits de la commande.
        assertThat(cancelled.partitionKey()).isEqualTo("order-1");
        assertThat(cancelled.envelope().aggregateId()).isEqualTo("order-1");
        assertThat(cancelled.envelope().eventType()).isEqualTo("OrderCancelled");
    }

    @Test
    @DisplayName("le JSON publie porte exactement les champs du contrat, sans montant")
    void theJsonCarriesExactlyTheContractFields() {
        Map<String, Object> json = mapper.convertValue(cancelled(), Map.class);

        assertThat(json.keySet()).containsExactlyInAnyOrder(
                "envelope", "orderId", "customerId", "reason", "detail");
        // Deliberement ABSENTS : payment-service a le montant et la reference d'autorisation dans
        // sa propre table. Les mettre ici donnerait au message plus d'autorite qu'a la ligne de
        // base qui dit ce qui a reellement ete engage.
        assertThat(json).doesNotContainKeys("amount", "authorizationId");
    }

    @Test
    @DisplayName("un motif hors de l'enumeration est refuse a la construction")
    void anUnknownReasonIsRefused() {
        // WHY refuser ici et pas seulement au Schema Registry : le motif DECIDE de ce qu'il y a a
        // compenser. Un motif libre ferait d'un consumer qui l'aiguille une bombe a retardement,
        // et l'erreur n'apparaitrait que dans la boucle d'outbox, loin de l'appelant.
        assertThatThrownBy(() -> OrderCancelled.causedBy(unavailable(placed()).envelope(),
                "order-1", "customer-7", "FRAUDE_SUSPECTEE", "peu importe"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("FRAUDE_SUSPECTEE");
    }

    @Test
    @DisplayName("les trois motifs de la saga sont acceptes")
    void theThreeReasonsOfTheSagaAreAccepted() {
        // TIMEOUT n'est produit par personne avant P6-T7, mais il fait partie du CONTRAT des
        // maintenant : un consumer ecrit aujourd'hui doit deja savoir le lire.
        for (String reason : List.of(OrderCancelled.PAYMENT_DECLINED,
                OrderCancelled.STOCK_UNAVAILABLE, OrderCancelled.TIMEOUT)) {
            OrderCancelled cancelled = OrderCancelled.causedBy(unavailable(placed()).envelope(),
                    "order-1", "customer-7", reason, "detail");
            assertThat(cancelled.reason()).isEqualTo(reason);
        }
    }

    @Test
    @DisplayName("une annulation sans detail est refusee")
    void aCancellationWithoutDetailIsRefused() {
        // Le detail n'est jamais lu par une machine, et c'est justement pourquoi il est obligatoire :
        // c'est la seule chose qu'un humain aura pour comprendre une annulation six mois plus tard.
        assertThatThrownBy(() -> OrderCancelled.causedBy(unavailable(placed()).envelope(),
                "order-1", "customer-7", OrderCancelled.TIMEOUT, " "))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("detail");
    }

    @Test
    @DisplayName("l'expiration garde la correlation et n'invente pas de cause")
    void anExpirationKeepsTheCorrelationAndClaimsNoCause() {
        OrderPlaced root = placed();

        OrderCancelled cancelled = OrderCancelled.byTimeout(root.envelope().correlationId(),
                "order-1", "customer-7", "expiree apres 15 minutes en PENDING_PAYMENT");

        // La trace survit : c'est la meme affaire, et c'est sur une saga MORTE qu'elle sert le
        // plus — c'est la seule chose qui relie l'annulation aux evenements qui l'ont precedee.
        assertThat(cancelled.envelope().correlationId())
                .isEqualTo(root.envelope().correlationId());
        // Et le causationId est NUL, ce qui est la verite : rien n'a cause cette annulation.
        // Y mettre l'OrderPlaced designerait comme cause l'evenement qui a lance tout le chemin
        // nominal, celui-la meme qui n'a PAS abouti.
        assertThat(cancelled.envelope().causationId()).isNull();
        assertThat(cancelled.reason()).isEqualTo(OrderCancelled.TIMEOUT);
    }

    @Test
    @DisplayName("l'evenement se relit tel qu'il a ete ecrit")
    void theEventSurvivesARoundTrip() {
        OrderCancelled cancelled = cancelled();

        OrderCancelled relu = mapper.readValue(mapper.writeValueAsString(cancelled),
                OrderCancelled.class);

        assertThat(relu).isEqualTo(cancelled);
    }
}
