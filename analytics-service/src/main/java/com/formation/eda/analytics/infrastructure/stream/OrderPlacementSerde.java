package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.OrderPlacement;

/**
 * Serde de la commande re-clee par client, pour le topic de repartition de la detection.
 *
 * <p>Le detail du choix est dans {@link InternalJsonSerde}.
 */
public final class OrderPlacementSerde extends InternalJsonSerde<OrderPlacement> {

    public OrderPlacementSerde() {
        super(OrderPlacement.class, "commande re-clee par client");
    }
}
