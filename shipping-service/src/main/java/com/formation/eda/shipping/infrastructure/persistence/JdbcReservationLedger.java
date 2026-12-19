package com.formation.eda.shipping.infrastructure.persistence;

import com.formation.eda.shipping.domain.ReservationLedger;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Le journal des articles reserves, sur Postgres.
 *
 * <p>Tout le comptage idempotent tient dans la cle primaire {@code (order_id, sku)} et dans le
 * {@code on conflict do nothing} : reinserer le meme article ne change rien, et « combien » se lit
 * en comptant des lignes distinctes. Aucun compteur n'est jamais incremente — c'est le piege §6.2.
 */
public class JdbcReservationLedger implements ReservationLedger {

    private static final String RECORD = """
            insert into reserved_line (order_id, sku, quantity)
            values (?, ?, ?)
            on conflict (order_id, sku) do nothing
            """;

    private static final String RESERVED = """
            select sku
              from reserved_line
             where order_id = ?
             order by sku
            """;

    private final JdbcClient jdbcClient;

    public JdbcReservationLedger(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public boolean record(String orderId, String sku, int quantity) {
        return jdbcClient.sql(RECORD)
                .param(1, orderId)
                .param(2, sku)
                .param(3, quantity)
                .update() == 1;
    }

    @Override
    public Set<String> reservedSkus(String orderId) {
        return new LinkedHashSet<>(
                jdbcClient.sql(RESERVED).param(1, orderId).query(String.class).list());
    }
}
