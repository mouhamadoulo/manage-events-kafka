package com.formation.eda.order.application;

import com.formation.eda.events.EventEnvelope;
import com.formation.eda.events.Topics;
import com.formation.eda.events.inventory.StockReserved;
import com.formation.eda.events.inventory.StockUnavailable;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.payment.PaymentDeclined;
import com.formation.eda.events.shipping.ShipmentCreated;
import com.formation.eda.kafka.outbox.OutboxRecord;
import com.formation.eda.kafka.outbox.OutboxRepository;
import com.formation.eda.kafka.observability.TracePropagation;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.kafka.reliability.NonRetryableEventException;
import com.formation.eda.kafka.reliability.TransientProcessingException;
import com.formation.eda.order.domain.OrderSaga;
import com.formation.eda.order.domain.OrderSagaStore;
import com.formation.eda.order.domain.OrderStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * La machine a etats de l'agregat {@code Order}, face au desordre.
 *
 * <p>C'est le seul composant du projet qui voie la saga <b>en entier</b>, et tout ce qui est
 * verifie ici vient de §6 de la carte :
 * <ul>
 *   <li>une commande de 3 lignes ne passe a {@code PENDING_SHIPMENT} qu'a la <b>troisieme</b>
 *       reservation, quel que soit l'ordre d'arrivee ;
 *   <li>une reservation relivree ne fait <b>pas</b> avancer le compte ;
 *   <li>un evenement arrive <b>trop tot</b> leve une exception transitoire : il attend dans un
 *       etage de retry, il n'est ni ignore ni applique ;
 *   <li>un evenement arrive <b>trop tard</b> (etat deja depasse) ne fait rien et sort normalement :
 *       son travail est deja fait ;
 *   <li>une commande inconnue est un echec <b>definitif</b>, pas un desordre.
 * </ul>
 */
@ExtendWith(InTransaction.class)
class AdvanceOrderServiceTest {

    private final JsonMapper mapper = JsonMapper.builder().build();
    private final InMemorySagaStore store = new InMemorySagaStore();
    private final RecordingOutboxRepository outboxRepository = new RecordingOutboxRepository();
    private final OutboxWriter outbox = new OutboxWriter(outboxRepository, mapper,
                    TracePropagation.disabled());

    private final InMemoryOrderHistory history = new InMemoryOrderHistory();

    private final AdvanceOrderService service = new AdvanceOrderService(store, outbox, history.appender());

    // --- fabriques d'evenements, avec la causalite reelle de la saga ----------------------

    private static OrderPlaced placed(String orderId, String... skus) {
        List<OrderLine> lines = new ArrayList<>();
        for (String sku : skus) {
            lines.add(new OrderLine(sku, 1, new BigDecimal("10.00")));
        }
        return OrderPlaced.of(orderId, "customer-7", lines, "EUR");
    }

    private static PaymentAuthorized authorized(OrderPlaced placed) {
        return PaymentAuthorized.causedBy(placed.envelope(), placed.orderId(), placed.customerId(),
                placed.totalAmount(), "EUR", "auth-1");
    }

    private static StockReserved reserved(PaymentAuthorized authorized, String sku) {
        return StockReserved.causedBy(authorized.envelope(), authorized.orderId(), sku, 1);
    }

    private static PaymentDeclined declined(OrderPlaced placed) {
        return PaymentDeclined.causedBy(placed.envelope(), placed.orderId(), placed.customerId(),
                placed.totalAmount(), "EUR", "INSUFFICIENT_FUNDS");
    }

    private static StockUnavailable unavailable(PaymentAuthorized authorized, String sku,
                                                int requested, int available) {
        return StockUnavailable.causedBy(authorized.envelope(), authorized.orderId(), sku,
                requested, available);
    }

    private static ShipmentCreated shipped(StockReserved last) {
        return ShipmentCreated.causedBy(last.envelope(), last.orderId(),
                "ship-" + last.orderId(), "COLISSIMO", "TRK-1");
    }

    /** Pose une commande au statut voulu, avec ses lignes, comme {@code PlaceOrderService} le fait. */
    private void givenOrder(String orderId, OrderStatus status, String... skus) {
        store.place(orderId, "customer-7", status, Set.of(skus));
    }

    private List<String> publishedTypes() {
        return outboxRepository.written.stream().map(OutboxRecord::eventType).toList();
    }

    // --- le chemin nominal ----------------------------------------------------------------

    @Test
    @DisplayName("le paiement autorise fait passer la commande en attente de stock")
    void anAuthorizedPaymentMovesToPendingStock() {
        givenOrder("order-1", OrderStatus.PENDING_PAYMENT, "SKU-A");

        assertThat(service.onPaymentAuthorized(authorized(placed("order-1", "SKU-A"))))
                .isEqualTo(AdvanceOrderService.Outcome.ADVANCED);

        assertThat(store.statusOf("order-1")).isEqualTo(OrderStatus.PENDING_STOCK);
        // Aucun evenement : « la commande attend le stock » n'est pas un fait qui interesse
        // quelqu'un d'autre. Seuls COMPLETED et CANCELLED sont publies.
        assertThat(publishedTypes()).isEmpty();
    }

    @Test
    @DisplayName("trois lignes : l'etat n'avance qu'a la troisieme reservation")
    void theStateAdvancesOnlyAtTheLastReservation() {
        givenOrder("order-2", OrderStatus.PENDING_STOCK, "SKU-A", "SKU-B", "SKU-C");
        PaymentAuthorized payment = authorized(placed("order-2", "SKU-A", "SKU-B", "SKU-C"));

        // Les trois arrivent de jusqu'a trois partitions differentes, dans un ordre quelconque.
        assertThat(service.onStockReserved(reserved(payment, "SKU-C")))
                .isEqualTo(AdvanceOrderService.Outcome.WAITING);
        assertThat(service.onStockReserved(reserved(payment, "SKU-A")))
                .isEqualTo(AdvanceOrderService.Outcome.WAITING);
        assertThat(store.statusOf("order-2")).isEqualTo(OrderStatus.PENDING_STOCK);

        assertThat(service.onStockReserved(reserved(payment, "SKU-B")))
                .isEqualTo(AdvanceOrderService.Outcome.ADVANCED);
        assertThat(store.statusOf("order-2")).isEqualTo(OrderStatus.PENDING_SHIPMENT);
    }

    @Test
    @DisplayName("une commande QUI A une histoire la voit grandir : OrderCompleted en sequence 2")
    void thehistoryGrowsWhenTheAggregateHasOne() {
        // Les autres tests de cette classe amorcent l'ETAT sans amorcer l'HISTOIRE : leur
        // evenement terminal est donc ignore par l'appender (SKIPPED_WITHOUT_HISTORY), ce qui est
        // le bon comportement pour une commande d'avant le branchement — mais ne couvre pas
        // l'ecriture. Celui-ci amorce les deux, et c'est le seul qui prouve que la saga alimente
        // bien l'event store.
        givenOrder("order-history", OrderStatus.PENDING_SHIPMENT, "SKU-A");
        OrderPlaced placed = placed("order-history", "SKU-A");
        history.appender().record("order-history", placed);

        ShipmentCreated shipment = shipped(reserved(authorized(placed), "SKU-A"));
        assertThat(service.onShipmentCreated(shipment))
                .isEqualTo(AdvanceOrderService.Outcome.ADVANCED);

        assertThat(history.eventTypesOf("order-history"))
                .containsExactly(OrderPlaced.TYPE, OrderCompleted.TYPE);
        assertThat(history.historyOf("order-history").getLast().sequence()).isEqualTo(2);

        // Et la projection suit dans le meme appel : la lecture voit la commande achevee.
        assertThat(history.summaryOf("order-history")).isPresent().get().satisfies(summary -> {
            assertThat(summary.status()).isEqualTo(OrderStatus.COMPLETED);
            assertThat(summary.version()).isEqualTo(2);
        });
    }

    @Test
    @DisplayName("l'expedition acheve la commande et publie OrderCompleted")
    void theShipmentCompletesTheOrder() {
        givenOrder("order-3", OrderStatus.PENDING_SHIPMENT, "SKU-A");
        PaymentAuthorized payment = authorized(placed("order-3", "SKU-A"));
        ShipmentCreated shipment = shipped(reserved(payment, "SKU-A"));

        assertThat(service.onShipmentCreated(shipment))
                .isEqualTo(AdvanceOrderService.Outcome.ADVANCED);

        assertThat(store.statusOf("order-3")).isEqualTo(OrderStatus.COMPLETED);
        assertThat(publishedTypes()).containsExactly(OrderCompleted.TYPE);

        OutboxRecord written = outboxRepository.written.getFirst();
        assertThat(written.topic()).isEqualTo(Topics.ORDER_EVENTS);
        assertThat(written.partitionKey()).isEqualTo("order-3");

        OrderCompleted completed = mapper.readValue(written.payload(), OrderCompleted.class);
        assertThat(completed.shipmentId()).isEqualTo("ship-order-3");
        assertThat(completed.customerId()).isEqualTo("customer-7");
        // La causalite est exacte : un seul evenement declenche cette transition.
        assertThat(completed.envelope().causationId())
                .isEqualTo(shipment.envelope().eventId().toString());
        assertThat(completed.envelope().correlationId())
                .isEqualTo(shipment.envelope().correlationId());
    }

    // --- le desordre ------------------------------------------------------------------------

    @Test
    @DisplayName("une reservation arrivee avant le paiement attend, elle n'est pas appliquee")
    void aReservationBeforeThePaymentWaits() {
        // Les deux viennent de topics differents : aucune garantie d'ordre (§6.1). Appliquer la
        // reservation ici ferait passer la commande en PENDING_SHIPMENT sans qu'un paiement ait
        // jamais ete autorise.
        givenOrder("order-4", OrderStatus.PENDING_PAYMENT, "SKU-A");
        PaymentAuthorized payment = authorized(placed("order-4", "SKU-A"));

        assertThatThrownBy(() -> service.onStockReserved(reserved(payment, "SKU-A")))
                .isInstanceOf(TransientProcessingException.class)
                .hasMessageContaining("order-4")
                .hasMessageContaining("PENDING_PAYMENT");

        assertThat(store.statusOf("order-4")).isEqualTo(OrderStatus.PENDING_PAYMENT);
        assertThat(publishedTypes()).isEmpty();
    }

    @Test
    @DisplayName("une expedition arrivee avant les reservations attend")
    void aShipmentBeforeTheReservationsWaits() {
        givenOrder("order-5", OrderStatus.PENDING_STOCK, "SKU-A");
        PaymentAuthorized payment = authorized(placed("order-5", "SKU-A"));

        assertThatThrownBy(() -> service.onShipmentCreated(shipped(reserved(payment, "SKU-A"))))
                .isInstanceOf(TransientProcessingException.class)
                .hasMessageContaining("PENDING_STOCK");

        assertThat(store.statusOf("order-5")).isEqualTo(OrderStatus.PENDING_STOCK);
        assertThat(publishedTypes()).isEmpty();
    }

    @Test
    @DisplayName("un paiement relivre apres l'avance de l'etat ne fait rien, et ne leve pas")
    void aRedeliveredPaymentIsANoOp() {
        // Cas NORMAL : rejeu depuis la DLT, rebalancing, ou simplement la livraison « au moins une
        // fois ». Lever ici renverrait un evenement sain dans les etages de retry, puis en DLT, en
        // le faisant passer pour une panne.
        givenOrder("order-6", OrderStatus.PENDING_SHIPMENT, "SKU-A");

        assertThat(service.onPaymentAuthorized(authorized(placed("order-6", "SKU-A"))))
                .isEqualTo(AdvanceOrderService.Outcome.ALREADY_APPLIED);

        assertThat(store.statusOf("order-6")).isEqualTo(OrderStatus.PENDING_SHIPMENT);
        assertThat(publishedTypes()).isEmpty();
    }

    @Test
    @DisplayName("une expedition relivree ne publie pas un second OrderCompleted")
    void aRedeliveredShipmentDoesNotPublishTwice() {
        givenOrder("order-7", OrderStatus.PENDING_SHIPMENT, "SKU-A");
        ShipmentCreated shipment = shipped(reserved(authorized(placed("order-7", "SKU-A")), "SKU-A"));

        assertThat(service.onShipmentCreated(shipment))
                .isEqualTo(AdvanceOrderService.Outcome.ADVANCED);
        assertThat(service.onShipmentCreated(shipment))
                .isEqualTo(AdvanceOrderService.Outcome.ALREADY_APPLIED);

        // UN seul OrderCompleted. Deux feraient croire a notification-service que deux colis
        // partent, et il n'a aucun moyen de savoir lequel est le bon.
        assertThat(publishedTypes()).containsExactly(OrderCompleted.TYPE);
    }

    @Test
    @DisplayName("une reservation relivree ne fait pas avancer le compte")
    void aRedeliveredReservationDoesNotAdvanceTheCount() {
        // LE piege §6.2. Avec un compteur incremente, ces trois appels sur DEUX articles
        // atteindraient 3 et feraient passer la commande en PENDING_SHIPMENT avec une ligne non
        // servie — et rien, nulle part, ne le dirait.
        givenOrder("order-8", OrderStatus.PENDING_STOCK, "SKU-A", "SKU-B", "SKU-C");
        PaymentAuthorized payment = authorized(placed("order-8", "SKU-A", "SKU-B", "SKU-C"));

        service.onStockReserved(reserved(payment, "SKU-A"));
        service.onStockReserved(reserved(payment, "SKU-A"));
        service.onStockReserved(reserved(payment, "SKU-B"));

        assertThat(store.statusOf("order-8")).isEqualTo(OrderStatus.PENDING_STOCK);
        assertThat(store.reservedSkus("order-8")).containsExactlyInAnyOrder("SKU-A", "SKU-B");
    }

    @Test
    @DisplayName("une commande a deux lignes sur le meme article n'attend qu'une reservation")
    void twoLinesOnTheSameSkuExpectOneReservation() {
        // Rien n'interdit deux lignes sur le meme sku. inventory-service decide tout ou rien PAR
        // COMMANDE et publie UN fait par article (§6.3) : il n'arrivera donc qu'un StockReserved
        // pour cet article. Compter les lignes et non les sku distincts rendrait cette commande
        // ineligible pour toujours.
        store.place("order-9", "customer-7", OrderStatus.PENDING_STOCK, Set.of("SKU-A"));
        PaymentAuthorized payment = authorized(placed("order-9", "SKU-A", "SKU-A"));

        assertThat(service.onStockReserved(reserved(payment, "SKU-A")))
                .isEqualTo(AdvanceOrderService.Outcome.ADVANCED);
        assertThat(store.statusOf("order-9")).isEqualTo(OrderStatus.PENDING_SHIPMENT);
    }

    @Test
    @DisplayName("un article hors commande ne bloque pas l'avance")
    void anArticleOutsideTheOrderDoesNotBlock() {
        // Un equals entre ensembles bloquerait la commande pour toujours sur un article parasite.
        // La question posee est « tous les articles ATTENDUS sont-ils la », pas « les deux
        // ensembles sont-ils egaux ».
        givenOrder("order-10", OrderStatus.PENDING_STOCK, "SKU-A");
        PaymentAuthorized payment = authorized(placed("order-10", "SKU-A"));

        service.onStockReserved(reserved(payment, "SKU-INTRUS"));

        assertThat(service.onStockReserved(reserved(payment, "SKU-A")))
                .isEqualTo(AdvanceOrderService.Outcome.ADVANCED);
    }

    // --- les echecs definitifs ----------------------------------------------------------------

    @Test
    @DisplayName("une commande inconnue est un echec definitif, pas un desordre")
    void anUnknownOrderIsNotRetried() {
        // order-service ecrit lui-meme la ligne `orders` AVANT de publier OrderPlaced : une
        // commande inconnue ne peut pas etre un evenement en avance. La reessayer 35 secondes
        // retarderait la partition pour rien.
        PaymentAuthorized payment = authorized(placed("order-inconnue", "SKU-A"));

        assertThatThrownBy(() -> service.onPaymentAuthorized(payment))
                .isInstanceOf(NonRetryableEventException.class)
                .hasMessageContaining("order-inconnue");
    }

    @Test
    @DisplayName("une commande sans ligne ne peut pas etre declaree servie")
    void anOrderWithNoLineIsNeverComplete() {
        // GARDE-FOU : « contient tous les articles attendus » est trivialement VRAI quand il n'y en
        // a aucun. Sans ce test, la commande passerait a PENDING_SHIPMENT des la premiere
        // reservation venue, et un OrderCompleted finirait par partir pour une commande dont rien
        // n'a ete servi. Le cas vise les lignes ANTERIEURES a P6-T5, qui n'ont pas d'order_line.
        store.place("order-12", "customer-7", OrderStatus.PENDING_STOCK, Set.of());
        PaymentAuthorized payment = authorized(placed("order-12", "SKU-A"));

        assertThatThrownBy(() -> service.onStockReserved(reserved(payment, "SKU-A")))
                .isInstanceOf(NonRetryableEventException.class)
                .hasMessageContaining("sans aucune ligne");

        assertThat(store.statusOf("order-12")).isEqualTo(OrderStatus.PENDING_STOCK);
        assertThat(publishedTypes()).isEmpty();
    }

    @Test
    @DisplayName("une reponse arrivee apres une annulation ne ressuscite pas la commande")
    void aLateAnswerAfterCancellationDoesNotReopen() {
        // §6.4 : ni ignorer (le client a ete debite et personne ne le sait), ni rouvrir (un etat
        // terminal qui se rouvre n'est plus terminal). La compensation est declenchee par
        // OrderCancelled, en P6-T6. En attendant, l'evenement part en DLT : visible et rejouable,
        // plutot que perdu en silence.
        givenOrder("order-11", OrderStatus.CANCELLED, "SKU-A");

        assertThatThrownBy(() ->
                service.onPaymentAuthorized(authorized(placed("order-11", "SKU-A"))))
                .isInstanceOf(NonRetryableEventException.class)
                .hasMessageContaining("CANCELLED");

        assertThat(store.statusOf("order-11")).isEqualTo(OrderStatus.CANCELLED);
        assertThat(publishedTypes()).isEmpty();
    }

    // --- la branche de compensation (P6-T6) -------------------------------------------------

    @Test
    @DisplayName("un paiement refuse annule la commande et publie OrderCancelled")
    void aDeclinedPaymentCancelsTheOrder() {
        givenOrder("order-20", OrderStatus.PENDING_PAYMENT, "SKU-A");
        OrderPlaced order = placed("order-20", "SKU-A");
        PaymentDeclined declined = declined(order);

        assertThat(service.onPaymentDeclined(declined))
                .isEqualTo(AdvanceOrderService.Outcome.ADVANCED);

        assertThat(store.statusOf("order-20")).isEqualTo(OrderStatus.CANCELLED);
        assertThat(publishedTypes()).containsExactly(OrderCancelled.TYPE);

        OutboxRecord written = outboxRepository.written.getFirst();
        assertThat(written.topic()).isEqualTo(Topics.ORDER_EVENTS);
        // L'annulation revient sur la cle de la COMMANDE : c'est elle que les participants
        // rapprochent de ce qu'ils ont engage.
        assertThat(written.partitionKey()).isEqualTo("order-20");

        OrderCancelled cancelled = mapper.readValue(written.payload(), OrderCancelled.class);
        assertThat(cancelled.reason()).isEqualTo(OrderCancelled.PAYMENT_DECLINED);
        // Le motif du prestataire voyage dans le detail, pas dans le motif d'annulation : les deux
        // enumerations sont independantes, et payment-service peut en ajouter un sans toucher au
        // contrat de la commande.
        assertThat(cancelled.detail()).contains("INSUFFICIENT_FUNDS");
        assertThat(cancelled.envelope().causationId())
                .isEqualTo(declined.envelope().eventId().toString());
        assertThat(cancelled.envelope().correlationId())
                .isEqualTo(order.envelope().correlationId());
    }

    @Test
    @DisplayName("une rupture de stock annule la commande et dit ce qui manquait")
    void anUnavailableStockCancelsTheOrder() {
        givenOrder("order-21", OrderStatus.PENDING_STOCK, "SKU-A", "SKU-B");
        OrderPlaced order = placed("order-21", "SKU-A", "SKU-B");

        assertThat(service.onStockUnavailable(unavailable(authorized(order), "SKU-B", 5, 2)))
                .isEqualTo(AdvanceOrderService.Outcome.ADVANCED);

        assertThat(store.statusOf("order-21")).isEqualTo(OrderStatus.CANCELLED);

        OrderCancelled cancelled = mapper.readValue(
                outboxRepository.written.getFirst().payload(), OrderCancelled.class);
        assertThat(cancelled.reason()).isEqualTo(OrderCancelled.STOCK_UNAVAILABLE);
        // Le quoi ET le combien : sans le disponible, le lecteur sait qu'on a echoue mais pas de
        // combien, et ne peut ni proposer un reliquat ni diagnostiquer un stock negatif.
        assertThat(cancelled.detail()).contains("SKU-B").contains("5").contains("2");
    }

    @Test
    @DisplayName("deux articles manquants ne publient qu'UNE annulation")
    void twoMissingArticlesCancelOnlyOnce() {
        // Le cas normal d'une commande a plusieurs lignes : inventory-service publie un
        // StockUnavailable PAR article, et il n'y a qu'une commande a annuler. Sans ce test,
        // chaque article manquant produirait son OrderCancelled, donc n remboursements demandes
        // pour un seul paiement.
        givenOrder("order-22", OrderStatus.PENDING_STOCK, "SKU-A", "SKU-B");
        PaymentAuthorized payment = authorized(placed("order-22", "SKU-A", "SKU-B"));

        assertThat(service.onStockUnavailable(unavailable(payment, "SKU-A", 1, 0)))
                .isEqualTo(AdvanceOrderService.Outcome.ADVANCED);
        assertThat(service.onStockUnavailable(unavailable(payment, "SKU-B", 1, 0)))
                .isEqualTo(AdvanceOrderService.Outcome.ALREADY_APPLIED);

        assertThat(publishedTypes()).containsExactly(OrderCancelled.TYPE);
        assertThat(store.statusOf("order-22")).isEqualTo(OrderStatus.CANCELLED);
    }

    @Test
    @DisplayName("une annulation relivree ne publie pas un second OrderCancelled")
    void aRedeliveredCancellationPublishesNothing() {
        givenOrder("order-23", OrderStatus.CANCELLED, "SKU-A");

        assertThat(service.onPaymentDeclined(declined(placed("order-23", "SKU-A"))))
                .isEqualTo(AdvanceOrderService.Outcome.ALREADY_APPLIED);

        // Un second OrderCancelled serait un DOUBLON METIER — un autre eventId, que l'idempotence
        // des consumers ne saurait pas reconnaitre comme deja vu.
        assertThat(publishedTypes()).isEmpty();
    }

    @Test
    @DisplayName("une rupture arrivee avant le paiement attend, elle n'annule pas")
    void anUnavailableStockBeforeThePaymentWaits() {
        // Le desordre vaut aussi pour la branche d'echec : annuler ici ferait une commande annulee
        // dont le paiement serait autorise une seconde plus tard, et plus rien ne le rembourserait
        // (payment-service n'aurait jamais vu d'autorisation a defaire au moment de l'annulation).
        givenOrder("order-24", OrderStatus.PENDING_PAYMENT, "SKU-A");

        assertThatThrownBy(() -> service.onStockUnavailable(
                unavailable(authorized(placed("order-24", "SKU-A")), "SKU-A", 1, 0)))
                .isInstanceOf(TransientProcessingException.class)
                .hasMessageContaining("PENDING_STOCK");

        assertThat(store.statusOf("order-24")).isEqualTo(OrderStatus.PENDING_PAYMENT);
        assertThat(publishedTypes()).isEmpty();
    }

    @Test
    @DisplayName("un refus de paiement sur une commande deja payee est une contradiction")
    void aDeclineAfterAnAuthorizationIsAContradiction() {
        // payment-service ne prend qu'UNE decision par commande (PaymentLedger#claim) : voir les
        // deux est impossible, donc reessayer ne le rendra pas coherent. DLT, et bruyamment.
        givenOrder("order-25", OrderStatus.PENDING_STOCK, "SKU-A");

        assertThatThrownBy(() -> service.onPaymentDeclined(declined(placed("order-25", "SKU-A"))))
                .isInstanceOf(NonRetryableEventException.class)
                .hasMessageContaining("PENDING_STOCK");

        assertThat(store.statusOf("order-25")).isEqualTo(OrderStatus.PENDING_STOCK);
        assertThat(publishedTypes()).isEmpty();
    }

    @Test
    @DisplayName("une commande achevee ne s'annule pas")
    void aCompletedOrderIsNotCancelled() {
        // Le colis est parti. Un etat terminal ne se rouvre jamais — et surtout pas pour une
        // rupture de stock d'un article qui a ete servi.
        givenOrder("order-26", OrderStatus.COMPLETED, "SKU-A");

        assertThatThrownBy(() -> service.onStockUnavailable(
                unavailable(authorized(placed("order-26", "SKU-A")), "SKU-A", 1, 0)))
                .isInstanceOf(NonRetryableEventException.class)
                .hasMessageContaining("COMPLETED");

        assertThat(store.statusOf("order-26")).isEqualTo(OrderStatus.COMPLETED);
        assertThat(publishedTypes()).isEmpty();
    }

    @Test
    @DisplayName("annuler une commande inconnue est un echec definitif")
    void cancellingAnUnknownOrderIsFinal() {
        assertThatThrownBy(() -> service.onPaymentDeclined(declined(placed("order-27", "SKU-A"))))
                .isInstanceOf(NonRetryableEventException.class)
                .hasMessageContaining("inconnue");

        assertThat(publishedTypes()).isEmpty();
    }

    // --- doublures en memoire -------------------------------------------------------------

    /**
     * WHY une doublure et non un mock : ce qui est teste est un <b>comptage</b>, et une doublure qui
     * se souvient le rend observable. Un mock verifierait les appels, pas le resultat.
     */
    private static final class InMemorySagaStore implements OrderSagaStore {

        private final Map<String, OrderSaga> orders = new TreeMap<>();
        private final Map<String, Set<String>> expected = new TreeMap<>();
        private final Map<String, Set<String>> reserved = new TreeMap<>();

        void place(String orderId, String customerId, OrderStatus status, Set<String> skus) {
            orders.put(orderId, new OrderSaga(orderId, customerId, status));
            expected.put(orderId, new LinkedHashSet<>(skus));
        }

        OrderStatus statusOf(String orderId) {
            return orders.get(orderId).status();
        }

        @Override
        public Optional<OrderSaga> lock(String orderId) {
            return Optional.ofNullable(orders.get(orderId));
        }

        @Override
        public boolean advance(String orderId, OrderStatus expectedStatus, OrderStatus next) {
            OrderSaga saga = orders.get(orderId);
            if (saga == null || saga.status() != expectedStatus) {
                return false;
            }
            orders.put(orderId, new OrderSaga(orderId, saga.customerId(), next));
            return true;
        }

        @Override
        public boolean recordReservation(String orderId, String sku, int quantity) {
            return reserved.computeIfAbsent(orderId, key -> new LinkedHashSet<>()).add(sku);
        }

        @Override
        public java.util.List<com.formation.eda.order.domain.ExpiredSaga> lockExpired(
                java.time.Duration timeout, int limit) {
            // Hors sujet pour la machine a etats : le balayage a son propre test.
            return java.util.List.of();
        }

        @Override
        public Set<String> expectedSkus(String orderId) {
            return expected.getOrDefault(orderId, Set.of());
        }

        @Override
        public Set<String> reservedSkus(String orderId) {
            return reserved.getOrDefault(orderId, Set.of());
        }
    }

    private static final class RecordingOutboxRepository implements OutboxRepository {

        private final List<OutboxRecord> written = new ArrayList<>();
        private final Map<String, Long> sequences = new LinkedHashMap<>();

        @Override
        public long nextSequenceFor(String aggregateId) {
            return sequences.merge(aggregateId, 1L, Long::sum);
        }

        @Override
        public long insert(OutboxRecord record) {
            written.add(record);
            return written.size();
        }

        @Override
        public OptionalLong lastPublishedSequence(String aggregateId) {
            return OptionalLong.empty();
        }

        @Override
        public List<OutboxRecord> pendingCandidates(int limit) {
            return List.of();
        }
    }
}
