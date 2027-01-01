package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.order.domain.ProductCatalog;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Optional;

/**
 * Le catalogue, lu en base.
 *
 * <p>La requete porte {@code and active} : un article retire de la vente est <b>absent</b> du
 * resultat, au meme titre qu'un article inconnu. Filtrer dans la requete plutot que cote Java
 * n'est pas un detail de style — c'est ce qui rend impossible d'oublier le filtre sur un second
 * appelant, et l'oubli serait silencieux (un article retire reprendrait un prix et se vendrait).
 */
@Repository
public class JdbcProductCatalog implements ProductCatalog {

    private static final String FIND = """
            select sku, unit_price, currency
              from product
             where sku = ?
               and active
            """;

    private final JdbcClient jdbc;

    public JdbcProductCatalog(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public Optional<CatalogPrice> priceOf(String sku) {
        return jdbc.sql(FIND)
                .param(sku)
                .query((rs, row) -> new CatalogPrice(
                        rs.getString("sku"),
                        // getBigDecimal, et non getDouble : l'echelle FAIT PARTIE du prix. Le
                        // depot a deja paye la perte d'echelle d'un montant (120,00 parti sur le
                        // fil en 1.2E+2, piege consigne en §5).
                        rs.getBigDecimal("unit_price"),
                        rs.getString("currency").trim()))
                .optional();
    }
}
