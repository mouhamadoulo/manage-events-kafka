package com.formation.eda.order.application;

import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.events.order.OrderCompleted;
import com.formation.eda.events.order.OrderLine;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.order.domain.CorruptedHistoryException;
import com.formation.eda.order.domain.OrderEventRecord;
import com.formation.eda.order.domain.OrderStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * L'ecriture de l'histoire se teste sans base : les trois ports sont des doublures.
 *
 * <p>Ce que ce test ne peut PAS prouver, et qui est l'objet de {@code SingleTransactionIT} : que
 * l'histoire, l'etat et la ligne d'outbox partagent reellement une transaction. {@link InTransaction}
 * pose le drapeau « une transaction est active », il n'en ouvre aucune.
 */
@ExtendWith(InTransaction.class)
class OrderEventAppenderTest {

    private final InMemoryOrderHistory history = new InMemoryOrderHistory();
    private final OrderEventAppender appender = history.appender();

    @Test
    @DisplayName("un agregat neuf demarre a la sequence 1")
    void afreshAggregateStartsAtSequenceOne() {
        OrderPlaced placed = placed("order-1");

        assertThat(appender.record("order-1", placed)).isEqualTo(HistoryOutcome.RECORDED);

        assertThat(history.historyOf("order-1")).singleElement().satisfies(row -> {
            assertThat(row.sequence()).isEqualTo(1);
            assertThat(row.eventType()).isEqualTo("OrderPlaced");
            // L'identite vient de l'enveloppe, pas d'un tirage local : c'est elle qui rend la
            // deduplication possible, et c'est elle que porte le message publie.
            assertThat(row.eventId()).isEqualTo(placed.envelope().eventId());
            assertThat(row.occurredAt()).isEqualTo(placed.envelope().occurredAt());
        });
    }

    @Test
    @DisplayName("l'evenement suivant prend la sequence d'apres")
    void thenextEventTakesTheFollowingSequence() {
        OrderPlaced placed = placed("order-1");
        appender.record("order-1", placed);

        appender.record("order-1", completed(placed, "shipment-1"));

        assertThat(history.historyOf("order-1"))
                .extracting(OrderEventRecord::sequence).containsExactly(1L, 2L);
        assertThat(history.eventTypesOf("order-1"))
                .containsExactly("OrderPlaced", "OrderCompleted");
    }

    @Test
    @DisplayName("la projection est a jour apres l'ecriture, dans le meme appel")
    void theProjectionIsUpToDateAfterTheWrite() {
        appender.record("order-1", placed("order-1"));

        assertThat(history.summaryOf("order-1")).isPresent().get().satisfies(summary -> {
            assertThat(summary.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
            assertThat(summary.version()).isEqualTo(1);
        });
    }

    @Test
    @DisplayName("REJEU : le meme eventId n'ajoute pas une seconde copie")
    void areplayDoesNotAppendASecondCopy() {
        OrderPlaced placed = placed("order-1");
        appender.record("order-1", placed);

        // Le meme evenement, tel qu'un listener le reverrait apres un rebalancement.
        assertThat(appender.record("order-1", placed)).isEqualTo(HistoryOutcome.ALREADY_RECORDED);

        // LE point du test. Une sequence calculee par « derniere + 1 » SANS la garde sur l'eventId
        // ecrirait une seconde copie a la sequence 2 : l'append reussirait, la cle primaire ne
        // voyant qu'un couple (agregat, sequence) libre. Rien n'echouerait a l'ecriture, et c'est
        // le REPLI qui refuserait ensuite, pour toujours, sur « un second OrderPlaced en sequence
        // 2 ». Autrement dit la commande deviendrait illisible APRES avoir ete ecrite sans erreur.
        assertThat(history.historyOf("order-1")).hasSize(1);
    }

    @Test
    @DisplayName("un rejeu reprojette quand meme : c'est peut-etre la projection qui avait manque")
    void areplayStillRefreshesTheProjection() {
        OrderPlaced placed = placed("order-1");
        appender.record("order-1", placed);
        history.forgetProjections();

        appender.record("order-1", placed);

        // Sortir en DUPLICATE sans reprojeter laisserait la lecture vide alors que l'histoire est
        // complete. Et cela ne se repare jamais tout seul : la garde monotone n'ecrit que sur une
        // version PLUS HAUTE, donc plus aucun evenement de cet agregat ne reviendrait la remplir.
        assertThat(history.summaryOf("order-1")).isPresent();
    }

    @Test
    @DisplayName("ecrire hors transaction est REFUSE, avant toute ecriture")
    void anappendOutsideATransactionIsRefused() {
        TransactionSynchronizationManager.clear();

        assertThatThrownBy(() -> appender.record("order-1", placed("order-1")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("hors transaction");

        assertThat(history.totalEvents()).isZero();
    }

    @Test
    @DisplayName("l'echelle monetaire survit a l'encodage du payload")
    void themonetaryScaleSurvivesTheEncoding() {
        appender.record("order-1", placed("order-1"));

        // 60.00 et non 60.0 ni 6E+1 : pour de la monnaie, l'echelle fait partie de l'information,
        // et le depot a deja paye deux fois sa perte silencieuse — une fois sur valueToTree, une
        // fois sur le passage par un arbre JSON a l'upcasting.
        assertThat(history.historyOf("order-1").getFirst().payload())
                .contains("\"unitPrice\":60.00");

        assertThat(history.summaryOf("order-1")).isPresent().get().satisfies(summary ->
                assertThat(summary.totalAmount()).isEqualTo(new BigDecimal("120.00")));
    }

    @Test
    @DisplayName("une histoire que l'agregat refuse fait lever, et n'est pas avalee")
    void arefusedHistoryThrows() {
        OrderPlaced placed = placed("order-1");
        appender.record("order-1", placed);
        appender.record("order-1", completed(placed, "shipment-1"));

        // Un second OrderCompleted apres l'etat terminal : c'est l'ECRITURE qui a eu tort, et le
        // repli le dit. Avaler cette exception laisserait une histoire corrompue en base avec une
        // projection d'avant, donc deux versions de la verite, et aucune trace de la bifurcation.
        assertThatThrownBy(() -> appender.record("order-1", completed(placed, "shipment-2")))
                .isInstanceOf(CorruptedHistoryException.class);
    }

    @Test
    @DisplayName("une commande SANS histoire : l'evenement terminal n'est pas ecrit")
    void aterminalEventOnAnEmptyHistoryIsNotWritten() {
        // Une commande d'avant le branchement : son etat existe, son histoire non.
        OrderPlaced never = placed("order-legacy");

        assertThat(appender.record("order-legacy", completed(never, "shipment-9")))
                .isEqualTo(HistoryOutcome.SKIPPED_WITHOUT_HISTORY);

        // Rien d'ecrit, et SURTOUT pas en sequence 1 : l'histoire dirait que la commande a
        // commence par s'achever, le repli refuserait l'agregat pour toujours, et cet evenement
        // parfaitement valide partirait en DLT en se faisant passer pour une panne.
        assertThat(history.historyOf("order-legacy")).isEmpty();
        assertThat(history.summaryOf("order-legacy")).isEmpty();
    }

    @Test
    @DisplayName("mais un OrderPlaced, lui, COMMENCE une histoire")
    void anorderPlacedDoesStartAHistory() {
        // Le pendant du test precedent : la regle porte sur « cet evenement peut-il commencer une
        // histoire », pas sur « l'histoire est vide ». Les confondre empecherait toute creation.
        assertThat(appender.record("order-new", placed("order-new")))
                .isEqualTo(HistoryOutcome.RECORDED);

        assertThat(history.historyOf("order-new")).hasSize(1);
    }

    private static OrderPlaced placed(String orderId) {
        return OrderPlaced.of(orderId, "customer-7",
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("60.00"))),
                "EUR", OrderChannel.WEB);
    }

    private static OrderCompleted completed(OrderPlaced placed, String shipmentId) {
        return OrderCompleted.causedBy(
                placed.envelope(), placed.orderId(), "customer-7", shipmentId);
    }
}
