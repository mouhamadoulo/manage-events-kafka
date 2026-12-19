package com.formation.eda.shipping.infrastructure.persistence;

import com.formation.eda.shipping.domain.OrderScopeProjection;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.util.LinkedHashSet;
import java.util.Set;

/** La projection des articles attendus, sur Postgres. */
public class JdbcOrderScopeProjection implements OrderScopeProjection {

    /**
     * WHY {@code on conflict do nothing} et non un {@code upsert} : un {@code OrderPlaced} relivre
     * porte les memes articles, et une expedition a peut-etre deja lu cette projection. La
     * reecrire ne changerait rien au mieux, et ferait diverger « attendu » de « expedie » au pire.
     */
    private static final String REMEMBER = """
            insert into expected_line (order_id, sku)
            values (?, ?)
            on conflict (order_id, sku) do nothing
            """;

    private static final String EXPECTED = """
            select sku
              from expected_line
             where order_id = ?
             order by sku
            """;

    private final JdbcClient jdbcClient;

    public JdbcOrderScopeProjection(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public boolean remember(String orderId, Set<String> skus) {
        int written = 0;
        for (String sku : skus) {
            written += jdbcClient.sql(REMEMBER).param(1, orderId).param(2, sku).update();
        }
        // Vrai seulement si TOUS les articles viennent d'etre ecrits : un resultat partiel signifie
        // que cette commande etait deja connue, et le journal doit le dire ainsi.
        return written == skus.size();
    }

    @Override
    public Set<String> expectedSkus(String orderId) {
        return new LinkedHashSet<>(
                jdbcClient.sql(EXPECTED).param(1, orderId).query(String.class).list());
    }
}
