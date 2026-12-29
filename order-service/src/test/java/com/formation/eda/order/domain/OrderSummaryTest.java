package com.formation.eda.order.domain;

import com.formation.eda.events.order.OrderChannel;
import com.formation.eda.events.order.OrderLine;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * L'aplatissement d'un agregat en projection (P8-T4).
 *
 * <p>Fonction pure : ces tests n'ont ni base ni Spring. C'est elle qui definit ce que la lecture
 * verra, et elle doit pouvoir etre eprouvee sans Postgres.
 */
@DisplayName("OrderSummary, l'agregat aplati pour la lecture")
class OrderSummaryTest {

    private static Order order(OrderStatus status, long version, String shipmentId, String reason) {
        return new Order("order-1", "customer-7", status,
                List.of(new OrderLine("SKU-1", 2, new BigDecimal("10.00")),
                        new OrderLine("SKU-2", 1, new BigDecimal("100.00"))),
                new BigDecimal("120.00"), "EUR", shipmentId, reason, OrderChannel.WEB, version);
    }

    @Test
    @DisplayName("la projection porte le COMPTE des lignes, pas les lignes")
    void theProjectionCarriesTheLineCountNotTheLines() {
        // WHY ce choix : une projection porte ce que la lecture demande. Le detail des lignes se
        // lit dans l'histoire, qui l'a deja — l'y dupliquer donnerait deux representations du meme
        // fait, et deux representations du meme fait divergent toujours.
        OrderSummary summary = OrderSummary.of(order(OrderStatus.PENDING_PAYMENT, 1, null, null));

        assertThat(summary.lineCount()).isEqualTo(2);
        assertThat(summary.orderId()).isEqualTo("order-1");
        assertThat(summary.customerId()).isEqualTo("customer-7");
        assertThat(summary.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
        assertThat(summary.currency()).isEqualTo("EUR");
    }

    @Test
    @DisplayName("l'echelle du montant traverse l'aplatissement")
    void theAmountScaleSurvivesTheFlattening() {
        // isEqualTo et non isEqualByComparingTo : pour de la monnaie, l'echelle fait partie de
        // l'information (CLAUDE.md §5).
        assertThat(OrderSummary.of(order(OrderStatus.PENDING_PAYMENT, 1, null, null)).totalAmount())
                .isEqualTo(new BigDecimal("120.00"));
    }

    @Test
    @DisplayName("la version de la projection est celle de l'agregat")
    void theProjectionVersionIsTheAggregateVersion() {
        // Ce champ est la GARDE MONOTONE de l'ecriture : s'il ne suivait pas l'agregat, une
        // projection ancienne pourrait en ecraser une recente, et le modele de lecture reviendrait
        // en arriere sans qu'aucune erreur ne le signale.
        assertThat(OrderSummary.of(order(OrderStatus.COMPLETED, 7, "shipment-1", null)).version())
                .isEqualTo(7);
    }

    @Test
    @DisplayName("une commande livree porte son expedition, une annulee son motif")
    void terminalStatesCarryTheirOwnField() {
        OrderSummary completed = OrderSummary.of(order(OrderStatus.COMPLETED, 2, "shipment-9", null));
        assertThat(completed.shipmentId()).isEqualTo("shipment-9");
        assertThat(completed.cancellationReason()).isNull();

        OrderSummary cancelled = OrderSummary.of(
                order(OrderStatus.CANCELLED, 2, null, "PAYMENT_DECLINED"));
        assertThat(cancelled.cancellationReason()).isEqualTo("PAYMENT_DECLINED");
        assertThat(cancelled.shipmentId()).isNull();
    }

    @Test
    @DisplayName("une version inferieure a 1 est refusee")
    void aVersionBelowOneIsRejected() {
        // Une projection reflete au moins le premier evenement. La version 0 designerait une
        // projection qui ne reflete rien — ce qui s'ecrit par l'absence de ligne, pas par une
        // ligne vide.
        assertThatThrownBy(() -> new OrderSummary("order-1", "customer-7",
                OrderStatus.PENDING_PAYMENT, BigDecimal.ONE, "EUR", 1, null, null, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
