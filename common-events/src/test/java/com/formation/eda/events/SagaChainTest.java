package com.formation.eda.events;

import com.formation.eda.events.inventory.StockReleased;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockUnavailable;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.payment.PaymentDeclined;
import com.formation.eda.events.payment.PaymentRefunded;
import com.formation.eda.events.shipping.ShipmentCreated;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * La chaine de correlation et de causation, montee de bout en bout (P6-T8).
 *
 * <p>WHY ce test existe alors que {@link EventEnvelopeTest} couvre deja les trois fabriques :
 * chaque fabrique est correcte <b>prise seule</b>, et c'est leur enchainement qui porte la
 * garantie. Les tests par evenement verifient « {@code causedBy} recopie le correlationId » ;
 * aucun ne verifie que les sept evenements d'une commande reelle n'en portent qu'<b>un</b>.
 * Il suffit qu'un service appelle {@code root()} la ou il devait appeler {@code causedBy()}
 * — ce qui compile, publie un evenement parfaitement valide et passe le schema — pour que la
 * saga se scinde en deux affaires sans qu'aucune assertion existante ne bronche. Le symptome
 * n'apparaitrait qu'au moment de tracer un incident, c'est-a-dire le jour ou la trace est la
 * seule chose dont on dispose.
 *
 * <p>Les trois chemins de {@code docs/saga-commande.md} §5 sont montes ici : le nominal, le
 * refus de paiement, la rupture de stock, plus l'expiration de §6.4.
 */
class SagaChainTest {

    private static final String ORDER = "order-7f3c";
    private static final String CUSTOMER = "customer-42";
    private static final BigDecimal AMOUNT = new BigDecimal("35.00");

    @Test
    @DisplayName("le chemin nominal ne porte qu'un correlationId, du POST au OrderCompleted")
    void theNominalPathCarriesASingleCorrelationId() {
        List<DomainEvent> saga = nominalPath();

        assertThat(saga).hasSize(6);
        assertThat(correlationIds(saga)).hasSize(1);
        assertThat(correlationIds(saga)).containsExactly(saga.getFirst().envelope().eventId().toString());
    }

    @Test
    @DisplayName("un seul evenement est racine, et c'est celui que le client a provoque")
    void exactlyOneEventIsRoot() {
        List<DomainEvent> saga = nominalPath();

        assertThat(saga.stream().filter(e -> e.envelope().isRoot()).toList())
                .singleElement()
                .satisfies(e -> assertThat(e.envelope().eventType()).isEqualTo(OrderPlaced.TYPE));
    }

    /**
     * L'invariant qui fait de la chaine un arbre : tout causationId designe un evenement
     * <b>de la saga</b>. Un causationId qui ne resout pas est pire qu'un causationId absent —
     * il affirme une cause et envoie chercher un evenement qui n'existe pas.
     */
    @Test
    @DisplayName("chaque causationId designe un evenement de la meme saga")
    void everyCausationIdResolvesToAnEventOfTheSaga() {
        List<DomainEvent> saga = nominalPath();
        Map<String, DomainEvent> byId = saga.stream().collect(
                Collectors.toMap(e -> e.envelope().eventId().toString(), Function.identity()));

        for (DomainEvent event : saga) {
            String cause = event.envelope().causationId();
            if (cause != null) {
                assertThat(byId)
                        .as("cause de %s", event.envelope().eventType())
                        .containsKey(cause);
            }
        }
    }

    @Test
    @DisplayName("remonter les causationId depuis le dernier evenement atteint la racine")
    void walkingUpTheCausationChainReachesTheRoot() {
        List<DomainEvent> saga = nominalPath();
        Map<String, DomainEvent> byId = saga.stream().collect(
                Collectors.toMap(e -> e.envelope().eventId().toString(), Function.identity()));

        List<String> walk = new ArrayList<>();
        EventEnvelope current = saga.getLast().envelope();
        while (current != null) {
            walk.add(current.eventType());
            current = current.causationId() == null
                    ? null
                    : byId.get(current.causationId()).envelope();
        }

        // ShipmentCreated est cause par le DERNIER StockReserved, donc un seul des deux faits
        // de stock est sur le chemin : l'arbre n'est pas une liste. Le chemin passe en revanche
        // bien par PaymentAuthorized, parce que c'est LUI qui declenche la reservation.
        assertThat(walk).containsExactly(
                OrderCompleted.TYPE, ShipmentCreated.TYPE, StockReserved.TYPE,
                PaymentAuthorized.TYPE, OrderPlaced.TYPE);
    }

    @Test
    @DisplayName("la branche de refus de paiement reste dans la meme affaire")
    void theDeclinedPaymentBranchStaysInTheSameCorrelation() {
        OrderPlaced placed = orderPlaced();
        PaymentDeclined declined = PaymentDeclined.causedBy(
                placed.envelope(), ORDER, CUSTOMER, AMOUNT, "EUR", "INSUFFICIENT_FUNDS");
        OrderCancelled cancelled = OrderCancelled.causedBy(
                declined.envelope(), ORDER, CUSTOMER, OrderCancelled.PAYMENT_DECLINED, "fonds");

        assertThat(correlationIds(List.of(placed, declined, cancelled))).hasSize(1);
        assertThat(cancelled.envelope().causationId())
                .isEqualTo(declined.envelope().eventId().toString());
    }

    @Test
    @DisplayName("la branche de rupture de stock chaine jusqu'au remboursement")
    void theStockUnavailableBranchChainsDownToTheRefund() {
        OrderPlaced placed = orderPlaced();
        PaymentAuthorized authorized = PaymentAuthorized.causedBy(
                placed.envelope(), ORDER, CUSTOMER, AMOUNT, "EUR", "auth-1");
        StockUnavailable unavailable = StockUnavailable.causedBy(
                placed.envelope(), ORDER, "SKU-2", 3, 1);
        OrderCancelled cancelled = OrderCancelled.causedBy(
                unavailable.envelope(), ORDER, CUSTOMER, OrderCancelled.STOCK_UNAVAILABLE, "SKU-2");
        PaymentRefunded refunded = PaymentRefunded.causedBy(
                cancelled.envelope(), ORDER, CUSTOMER, AMOUNT, "EUR", "auth-1", "refund-1");

        List<DomainEvent> saga = List.of(placed, authorized, unavailable, cancelled, refunded);
        assertThat(correlationIds(saga)).hasSize(1);

        // Le remboursement est cause par l'ANNULATION, pas par la rupture : payment-service
        // n'a jamais lu StockUnavailable. La chaine dit donc qui a parle a qui, et c'est
        // precisement ce qu'on vient verifier dans une chorégraphie.
        assertThat(refunded.envelope().causationId())
                .isEqualTo(cancelled.envelope().eventId().toString());
        assertThat(cancelled.envelope().causationId())
                .isEqualTo(unavailable.envelope().eventId().toString());
    }

    /**
     * L'expiration (P6-T7) est le seul evenement non racine sans cause. Sa place dans la trace
     * est donc particuliere : il appartient a l'affaire, mais rien ne pointe vers lui depuis
     * l'amont.
     */
    @Test
    @DisplayName("une expiration garde l'affaire et ne revendique aucune cause")
    void anExpiryKeepsTheCorrelationAndClaimsNoCause() {
        OrderPlaced placed = orderPlaced();
        String correlation = placed.envelope().correlationId();

        OrderCancelled expired = OrderCancelled.byTimeout(
                correlation, ORDER, CUSTOMER, "expiree apres 15 minutes en PENDING_STOCK");
        StockReleased released = StockReleased.causedBy(expired.envelope(), ORDER, "SKU-1", 2);

        assertThat(expired.envelope().correlationId()).isEqualTo(correlation);
        assertThat(expired.envelope().causationId()).isNull();
        assertThat(expired.envelope().isRoot()).isTrue();

        // Et la compensation qu'elle declenche, elle, a bien une cause.
        assertThat(released.envelope().causationId())
                .isEqualTo(expired.envelope().eventId().toString());
        assertThat(released.envelope().correlationId()).isEqualTo(correlation);
    }

    @Test
    @DisplayName("deux commandes distinctes ne partagent aucun identifiant")
    void twoDistinctOrdersShareNoIdentifier() {
        assertThat(orderPlaced().envelope().correlationId())
                .isNotEqualTo(orderPlaced().envelope().correlationId());
    }

    /** Le chemin nominal de §5.1, dans l'ordre ou les services le produisent. */
    private static List<DomainEvent> nominalPath() {
        OrderPlaced placed = orderPlaced();
        PaymentAuthorized authorized = PaymentAuthorized.causedBy(
                placed.envelope(), ORDER, CUSTOMER, AMOUNT, "EUR", "auth-1");
        // Les deux faits de stock sont causes par le MEME evenement, et c'est PaymentAuthorized
        // et non OrderPlaced : inventory-service projette les lignes a la lecture d'OrderPlaced
        // mais ne reserve qu'au paiement autorise (InventoryEventHandler). Deux freres, donc,
        // et non une suite — le tout-ou-rien est decide une fois, pour toutes les lignes.
        StockReserved first = StockReserved.causedBy(authorized.envelope(), ORDER, "SKU-1", 2);
        StockReserved last = StockReserved.causedBy(authorized.envelope(), ORDER, "SKU-2", 3);
        ShipmentCreated shipped = ShipmentCreated.causedBy(
                last.envelope(), ORDER, "ship-" + ORDER, "DHL", "TRK-1");
        OrderCompleted completed = OrderCompleted.causedBy(
                shipped.envelope(), ORDER, CUSTOMER, shipped.shipmentId());

        return List.of(placed, authorized, first, last, shipped, completed);
    }

    private static OrderPlaced orderPlaced() {
        return OrderPlaced.of(ORDER, CUSTOMER,
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("10.00")),
                        new OrderLine("SKU-2", 3, new BigDecimal("5.00"))),
                "EUR");
    }

    private static List<String> correlationIds(List<DomainEvent> saga) {
        return saga.stream().map(e -> e.envelope().correlationId()).distinct().toList();
    }
}
