package com.formation.eda.analytics.infrastructure.stream;

import com.formation.eda.analytics.domain.StockLevel;

/**
 * Serde du stock absolu, pour le store de la table d'etats (P9-T10).
 *
 * <p>Le detail du choix est dans {@link InternalJsonSerde}. Que des entiers et un instant, donc
 * le mapper par defaut suffit — comme pour {@link StockPositionSerde}, et pour la meme raison :
 * un stock est un comptage d'unites, pas une grandeur continue.
 */
public final class StockLevelSerde extends InternalJsonSerde<StockLevel> {

    public StockLevelSerde() {
        super(StockLevel.class, "stock absolu");
    }
}
