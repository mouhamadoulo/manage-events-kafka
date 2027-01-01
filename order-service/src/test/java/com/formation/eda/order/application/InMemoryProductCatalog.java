package com.formation.eda.order.application;

import com.formation.eda.order.domain.ProductCatalog;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * Catalogue en memoire pour les tests.
 *
 * <p>Il ne connait QUE les articles qu'on y met : c'est deliberé, et c'est ce qui fait que
 * « article inconnu » est un cas par defaut plutot qu'un cas a construire. Un faux qui
 * inventerait un prix pour tout article rendrait le test de refus impossible a ecrire, et le
 * depot a deja paye un faux qui ne reproduisait qu'une partie d'une contrainte de table (P9-T10).
 */
final class InMemoryProductCatalog implements ProductCatalog {

    private final Map<String, CatalogPrice> prices = new LinkedHashMap<>();

    InMemoryProductCatalog withProduct(String sku, String unitPrice, String currency) {
        prices.put(sku, new CatalogPrice(sku, new BigDecimal(unitPrice), currency));
        return this;
    }

    /** Un article retire de la vente : present en base, absent de ce que le port rend. */
    InMemoryProductCatalog withRetiredProduct(String sku) {
        prices.remove(sku);
        return this;
    }

    @Override
    public Optional<CatalogPrice> priceOf(String sku) {
        return Optional.ofNullable(prices.get(sku));
    }
}
