package com.formation.eda.order.domain;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Le repli de l'histoire en agregat (P8-T2).
 *
 * <p>Tests de domaine purs : ni base, ni Jackson, ni Spring. Le repli est une fonction de la suite
 * d'evenements vers un etat, et c'est tout ce qui est teste ici — la lecture depuis Postgres et la
 * deserialisation sont des couches en dessous, qui ont leurs propres tests.
 *
 * <p><b>Ce que ces tests gardent surtout, ce sont les REFUS.</b> Un repli qui accepte tout produit
 * un etat <b>plausible et faux</b>, et aucune exception ne vient le signaler : la commande s'affiche
 * simplement avec le mauvais statut. C'est le mode de panne propre a l'event sourcing, et il n'a
 * pas d'equivalent dans un modele qui stocke un etat.
 */
@DisplayName("Order, replie sur son histoire")
class OrderTest {

    private static final String ORDER = "order-1";
    private static final String CUSTOMER = "customer-7";

    /** Un decodeur de test : les evenements sont deja construits, indexes par leur sequence. */
    private record FakeDecoder(Map<Long, DomainEvent> events) implements OrderEventDecoder {
        @Override
        public DomainEvent decode(OrderEventRecord record) {
            DomainEvent event = events.get(record.sequence());
            if (event == null) {
                throw new IllegalStateException("aucun evenement de test pour " + record.sequence());
            }
            return event;
        }
    }

    /** Construit l'histoire : des lignes de store, et le decodeur qui va avec. */
    private static final class History {
        private final List<OrderEventRecord> records = new java.util.ArrayList<>();
        private final Map<Long, DomainEvent> events = new HashMap<>();
        private long next = 1;

        History add(DomainEvent event) {
            return addAt(next++, event);
        }

        History addAt(long sequence, DomainEvent event) {
            records.add(new OrderEventRecord(ORDER, sequence, event.envelope().eventType(),
                    UUID.randomUUID(), Instant.parse("2026-12-25T10:00:00Z"), "{}"));
            events.put(sequence, event);
            next = Math.max(next, sequence + 1);
            return this;
        }

        Optional<Order> rebuild() {
            return Order.rebuild(records, new FakeDecoder(events));
        }
    }

    private static OrderPlaced placed() {
        return OrderPlaced.of(ORDER, CUSTOMER,
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("10.00"))), "EUR");
    }

    private static OrderCompleted completed(OrderPlaced cause) {
        return OrderCompleted.causedBy(cause.envelope(), ORDER, CUSTOMER, "shipment-1");
    }

    private static OrderCancelled cancelled(OrderPlaced cause) {
        return OrderCancelled.causedBy(cause.envelope(), ORDER, CUSTOMER,
                OrderCancelled.PAYMENT_DECLINED, "carte refusee");
    }

    @Test
    @DisplayName("une histoire vide ne donne AUCUN agregat, et non un agregat vide")
    void anEmptyHistoryGivesNoAggregate() {
        // WHY ce test : rendre un Order aux champs nuls ferait exister une commande que personne
        // n'a passee. « Cette commande n'existe pas » et « cette commande est vide » sont deux
        // reponses differentes, et seule la premiere est vraie.
        assertThat(Order.rebuild(List.of(), new FakeDecoder(Map.of()))).isEmpty();
    }

    @Test
    @DisplayName("un OrderPlaced seul donne une commande en attente de paiement")
    void aSinglePlacedEventGivesAPendingOrder() {
        Order order = new History().add(placed()).rebuild().orElseThrow();

        assertThat(order.orderId()).isEqualTo(ORDER);
        assertThat(order.customerId()).isEqualTo(CUSTOMER);
        assertThat(order.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
        assertThat(order.totalAmount()).isEqualByComparingTo("20.00");
        assertThat(order.currency()).isEqualTo("EUR");
        assertThat(order.lines()).hasSize(1);
        assertThat(order.version()).isEqualTo(1);
    }

    @Test
    @DisplayName("OrderPlaced puis OrderCompleted donne une commande terminee")
    void placedThenCompletedGivesACompletedOrder() {
        OrderPlaced placed = placed();
        Order order = new History().add(placed).add(completed(placed)).rebuild().orElseThrow();

        assertThat(order.status()).isEqualTo(OrderStatus.COMPLETED);
        assertThat(order.shipmentId()).isEqualTo("shipment-1");
        assertThat(order.version()).isEqualTo(2);
        // Les donnees de l'OrderPlaced survivent : le repli ACCUMULE, il ne remplace pas.
        assertThat(order.totalAmount()).isEqualByComparingTo("20.00");
    }

    @Test
    @DisplayName("OrderPlaced puis OrderCancelled donne une commande annulee, avec son motif")
    void placedThenCancelledGivesACancelledOrder() {
        OrderPlaced placed = placed();
        Order order = new History().add(placed).add(cancelled(placed)).rebuild().orElseThrow();

        assertThat(order.status()).isEqualTo(OrderStatus.CANCELLED);
        assertThat(order.cancellationReason()).isEqualTo(OrderCancelled.PAYMENT_DECLINED);
        assertThat(order.shipmentId()).isNull();
    }

    @Test
    @DisplayName("la version de l'agregat est la sequence du DERNIER evenement applique")
    void theVersionIsTheSequenceOfTheLastEvent() {
        // Ce champ est ce dont P8-T3 se servira : « j'ai lu la version n, j'ecris en n+1 ». Le
        // deduire de la taille de la liste serait faux des qu'une histoire commence ailleurs qu'a 1.
        OrderPlaced placed = placed();
        Order order = new History().add(placed).add(completed(placed)).rebuild().orElseThrow();

        assertThat(order.version()).isEqualTo(2);
    }

    @Test
    @DisplayName("un TROU dans les sequences est refuse")
    void aGapInTheSequencesIsRejected() {
        // LE test de cette tache. Un evenement manquant ne se voit pas : le repli produit un etat
        // parfaitement coherent, simplement faux — la commande apparait « en attente de paiement »
        // alors qu'elle est annulee depuis une heure. Rien ne leve, rien ne journalise. La
        // contiguite est donc verifiee ici, parce qu'elle ne peut l'etre nulle part ailleurs.
        OrderPlaced placed = placed();
        History history = new History().addAt(1, placed).addAt(3, completed(placed));

        assertThatThrownBy(history::rebuild)
                .isInstanceOf(CorruptedHistoryException.class)
                .hasMessageContaining("2");
    }

    @Test
    @DisplayName("une histoire qui ne commence pas a 1 est refusee")
    void aHistoryNotStartingAtOneIsRejected() {
        // Meme defaut que le trou, a l'autre bout : si la lecture a manque le debut, l'agregat est
        // reconstruit sans ce qui l'a cree.
        OrderPlaced placed = placed();
        History history = new History().addAt(2, placed);

        assertThatThrownBy(history::rebuild).isInstanceOf(CorruptedHistoryException.class);
    }

    @Test
    @DisplayName("une histoire qui ne commence pas par OrderPlaced est refusee")
    void aHistoryNotStartingWithOrderPlacedIsRejected() {
        OrderPlaced placed = placed();
        History history = new History().add(completed(placed));

        assertThatThrownBy(history::rebuild)
                .isInstanceOf(CorruptedHistoryException.class)
                .hasMessageContaining("OrderPlaced");
    }

    @Test
    @DisplayName("un evenement apres un etat TERMINAL est refuse")
    void anEventAfterATerminalStateIsRejected() {
        // Un etat terminal ne se rouvre jamais (docs/saga-commande.md §6.4). Si l'histoire en
        // contient un quand meme, c'est l'ECRITURE qui a eu tort : replier en silence reviendrait
        // a reparer la corruption en la cachant, et l'etat affiche ne correspondrait plus a aucune
        // decision prise.
        OrderPlaced placed = placed();
        History history = new History().add(placed).add(completed(placed)).add(cancelled(placed));

        assertThatThrownBy(history::rebuild)
                .isInstanceOf(CorruptedHistoryException.class)
                .hasMessageContaining("terminal");
    }

    @Test
    @DisplayName("deux OrderPlaced dans la meme histoire sont refuses")
    void twoPlacedEventsAreRejected() {
        History history = new History().add(placed()).add(placed());

        assertThatThrownBy(history::rebuild).isInstanceOf(CorruptedHistoryException.class);
    }

    @Test
    @DisplayName("un type d'evenement INCONNU est refuse, et surtout pas ignore")
    void anUnknownEventTypeIsRejected() {
        // WHY c'est le piege central du pattern : un repli qui saute ce qu'il ne connait pas rend
        // un etat qui a l'air normal. Un deploiement plus ancien lisant une histoire ecrite par un
        // plus recent afficherait des commandes « en attente de paiement » qui sont livrees depuis
        // longtemps — sans une erreur, sans un log. Mieux vaut ne pas repondre que repondre faux.
        OrderPlaced placed = placed();
        History history = new History().add(placed);
        history.records.add(new OrderEventRecord(ORDER, 2, "OrderTeleported",
                UUID.randomUUID(), Instant.parse("2026-12-25T10:00:00Z"), "{}"));
        history.events.put(2L, new UnknownEvent());

        assertThatThrownBy(history::rebuild)
                .isInstanceOf(CorruptedHistoryException.class)
                .hasMessageContaining("OrderTeleported");
    }

    /** Un evenement d'un type que l'agregat ne connait pas. */
    private record UnknownEvent() implements DomainEvent {
        @Override
        public com.formation.eda.events.EventEnvelope envelope() {
            return com.formation.eda.events.EventEnvelope.root("OrderTeleported", ORDER, 1);
        }

        @Override
        public String partitionKey() {
            return ORDER;
        }
    }
}
