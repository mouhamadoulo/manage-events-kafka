package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.OrderLineDemand;

/**
 * Serde de la demande d'une ligne de commande, pour le topic de repartition par SKU.
 *
 * <p>Le detail du choix est dans {@link InternalJsonSerde}. Seul serde de cette famille a servir
 * un topic de <b>repartition</b> plutot qu'un changelog : la forme en est la meme, mais la duree
 * de vie non — un topic de repartition est relu puis efface, un changelog porte l'etat.
 */
public final class OrderLineDemandSerde extends InternalJsonSerde<OrderLineDemand> {

    public OrderLineDemandSerde() {
        super(OrderLineDemand.class, "demande de ligne de commande");
    }
}
