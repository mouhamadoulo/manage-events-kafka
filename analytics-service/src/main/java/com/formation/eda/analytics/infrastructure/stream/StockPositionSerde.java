package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.StockPosition;

/**
 * Serde de la position de stock, pour le changelog de son state store.
 *
 * <p>Le detail du choix est dans {@link InternalJsonSerde}. Pas de
 * {@code WRITE_BIGDECIMAL_AS_PLAIN} ici : cette position ne porte que des entiers. Un stock est
 * un comptage d'unites, pas une grandeur continue — et c'est aussi pourquoi un {@code int}
 * convient la ou un montant exige un {@code BigDecimal}.
 */
public final class StockPositionSerde extends InternalJsonSerde<StockPosition> {

    public StockPositionSerde() {
        super(StockPosition.class, "position de stock");
    }
}
