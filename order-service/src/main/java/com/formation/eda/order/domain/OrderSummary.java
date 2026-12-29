package com.formation.eda.order.domain;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * La projection de lecture d'une commande (P8-T4) : l'agregat, aplati pour etre lu.
 *
 * <p><b>Elle ne contient aucune information.</b> Tout ce qu'elle porte est derive de
 * {@code order_events} et peut etre jete puis reconstruit (P8-T6). C'est ce qui la distingue de
 * l'etat de la saga : perdre cette projection coute un rejeu, perdre l'histoire coute l'histoire.
 *
 * <p><b>Pourquoi un type distinct de {@link Order}</b>, alors qu'il en derive directement : les deux
 * repondent a des questions differentes et evolueront separement. L'agregat porte ce qu'il faut
 * pour <b>decider</b> — ses lignes, pour verifier ce qui est servi ; la projection porte ce qu'il
 * faut pour <b>afficher</b>, et c'est pourquoi elle compte les lignes au lieu de les garder. Les
 * fondre en un seul type ferait porter au chemin d'ecriture le poids de l'affichage, et
 * reciproquement : exactement ce que CQRS existe pour separer.
 *
 * @param version la version de l'agregat que cette projection reflete, c'est-a-dire la sequence du
 *                dernier evenement replie. C'est la <b>garde monotone</b> de l'ecriture : une
 *                projection plus ancienne n'ecrase jamais une plus recente, ce qui rend le
 *                projecteur idempotent sans table de deduplication
 */
public record OrderSummary(
        String orderId,
        String customerId,
        OrderStatus status,
        BigDecimal totalAmount,
        String currency,
        int lineCount,
        String shipmentId,
        String cancellationReason,
        long version) {

    public OrderSummary {
        Objects.requireNonNull(orderId, "orderId");
        Objects.requireNonNull(customerId, "customerId");
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(totalAmount, "totalAmount");
        Objects.requireNonNull(currency, "currency");
        if (version < 1) {
            throw new IllegalArgumentException(
                    "une projection reflete au moins le premier evenement : version " + version);
        }
    }

    /**
     * Aplatit un agregat en projection.
     *
     * <p>Une fonction pure, et volontairement sans aucun acces a la base : c'est elle qui definit
     * ce que la lecture verra, et elle doit pouvoir etre eprouvee sans Postgres.
     */
    public static OrderSummary of(Order order) {
        return new OrderSummary(
                order.orderId(),
                order.customerId(),
                order.status(),
                order.totalAmount(),
                order.currency(),
                order.lines().size(),
                order.shipmentId(),
                order.cancellationReason(),
                order.version());
    }
}
