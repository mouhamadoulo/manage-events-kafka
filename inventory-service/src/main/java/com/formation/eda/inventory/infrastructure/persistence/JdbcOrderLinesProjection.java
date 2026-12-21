package com.formation.eda.inventory.infrastructure.persistence;

import com.formation.eda.inventory.domain.OrderLineSnapshot;
import com.formation.eda.inventory.domain.OrderLinesProjection;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.sql.ResultSet;
import java.util.List;

/**
 * La projection locale des lignes de commande, sur Postgres.
 *
 * <p>Alimentee par {@code OrderPlaced}, lue par la reservation. C'est la seule chose que ce service
 * retient des commandes.
 */
public class JdbcOrderLinesProjection implements OrderLinesProjection {

    /**
     * WHY {@code on conflict do nothing} et non un {@code upsert} : un {@code OrderPlaced} relivre
     * porte les memes lignes, et une reservation a peut-etre deja lu la projection. La reecrire ne
     * changerait rien dans le meilleur des cas, et dans le pire ferait diverger ce qui a ete
     * reserve de ce qui est ecrit.
     */
    private static final String REMEMBER = """
            insert into order_lines (order_id, sku, quantity)
            values (?, ?, ?)
            on conflict (order_id, sku) do nothing
            """;

    private static final String LINES_OF = """
            select sku, quantity
              from order_lines
             where order_id = ?
             order by sku
            """;

    private final JdbcClient jdbcClient;

    public JdbcOrderLinesProjection(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public boolean remember(String orderId, List<OrderLineSnapshot> lines) {
        int written = 0;
        for (OrderLineSnapshot line : lines) {
            written += jdbcClient.sql(REMEMBER)
                    .param(1, orderId)
                    .param(2, line.sku())
                    .param(3, line.quantity())
                    .update();
        }
        // Vrai seulement si TOUTES les lignes viennent d'etre ecrites : un resultat partiel
        // signifie que cette commande etait deja connue, et le journal doit le dire ainsi.
        return written == lines.size();
    }

    @Override
    public List<OrderLineSnapshot> linesOf(String orderId) {
        return jdbcClient.sql(LINES_OF)
                .param(1, orderId)
                .query((ResultSet rs, int rowNum) ->
                        new OrderLineSnapshot(rs.getString("sku"), rs.getInt("quantity")))
                .list();
    }
}
