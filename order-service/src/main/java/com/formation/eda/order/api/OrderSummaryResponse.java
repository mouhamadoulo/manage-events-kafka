package com.formation.eda.order.api;

import com.formation.eda.order.domain.OrderSummary;

import java.math.BigDecimal;

/**
 * Reponse de {@code GET /orders/{id}} (P8-T5) : la projection, telle qu'elle est.
 *
 * <p><b>WHY un type d'API distinct de {@code OrderSummary}</b> alors qu'il en est la copie presque
 * exacte : la projection est libre de changer avec le domaine, le contrat HTTP ne l'est pas. Serir
 * directement le record du domaine ferait de chaque champ ajoute une modification silencieuse de
 * l'API publique — et d'un champ renomme une rupture pour tous les clients, sans qu'une ligne de la
 * couche API ne change. C'est le meme raisonnement que « jamais d'entite JPA dans un topic »
 * (CLAUDE.md §4), applique a HTTP.
 *
 * <p><b>{@code version} est expose, {@code updated_at} ne l'est pas.</b> La version dit au client
 * combien d'evenements cette reponse reflete : c'est un fait du domaine, et c'est ce sur quoi il
 * peut raisonner (« j'ai deja vu la version 3, celle-ci est plus ancienne »). L'horodatage de la
 * projection, lui, dit quand le projecteur est passe — une information d'exploitation, qui mesure
 * le lag de lecture (P8-T9) et a sa place dans les metriques, pas dans la reponse d'un client qui
 * n'en peut rien faire.
 *
 * <p>Le detail des lignes n'est pas rendu : la projection ne l'a pas (P8-T4). L'exposer supposerait
 * de relire l'histoire, donc de faire du chemin de lecture un chemin de rejeu.
 */
public record OrderSummaryResponse(
        String orderId,
        String customerId,
        String status,
        BigDecimal totalAmount,
        String currency,
        int lineCount,
        String shipmentId,
        String cancellationReason,
        long version) {

    public static OrderSummaryResponse from(OrderSummary summary) {
        return new OrderSummaryResponse(
                summary.orderId(),
                summary.customerId(),
                summary.status().name(),
                summary.totalAmount(),
                summary.currency(),
                summary.lineCount(),
                summary.shipmentId(),
                summary.cancellationReason(),
                summary.version());
    }
}
