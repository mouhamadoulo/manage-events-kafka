package com.formation.eda.order.infrastructure.persistence;

import com.formation.eda.order.domain.OrderStatus;
import com.formation.eda.order.domain.OrderSummary;
import com.formation.eda.order.domain.OrderSummaryStore;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.sql.ResultSet;
import java.util.Optional;

/**
 * La projection de lecture sur Postgres.
 *
 * <p>Tout l'interet de ce fichier tient dans la clause {@code where} du {@code on conflict do
 * update} : c'est elle, et rien d'autre, qui rend le projecteur idempotent.
 */
public class JdbcOrderSummaryStore implements OrderSummaryStore {

    /**
     * L'ecriture de la projection, avec sa <b>garde monotone</b>.
     *
     * <p>WHY {@code where order_summary.version < excluded.version} : sans cette clause, un
     * {@code do update} laisse gagner le <b>dernier arrive</b>, et non le plus recent. Un evenement
     * rejoue hors d'ordre — ce qui arrive des qu'un etage de retry s'en mele — remettrait alors la
     * commande « en attente de paiement » alors qu'elle est livree, <b>sans une erreur et sans un
     * log</b>, jusqu'au prochain evenement. La comparaison de versions remplace a elle seule une
     * table de deduplication, qui serait ici une seconde source de verite a tenir a jour.
     *
     * <p>PIEGE de syntaxe : {@code version} seul dans ce {@code where} designerait la colonne de la
     * ligne EXISTANTE, et {@code excluded.version} la ligne proposee. Les deux se ressemblent assez
     * pour qu'on les inverse, et une garde inversee ne ferait rien d'autre que... toujours ecraser.
     * Qualifier les deux cotes ote la question.
     *
     * <p>{@code updated_at} n'est pose que dans le {@code do update} et par le {@code default} de la
     * colonne a l'insertion : une ecriture <b>ignoree</b> ne doit pas le faire avancer, sinon le lag
     * de lecture (P8-T9) se mesurerait sur un evenement jamais applique, et serait toujours
     * optimiste.
     */
    private static final String SAVE = """
            insert into order_summary
                   (order_id, customer_id, status, total_amount, currency,
                    line_count, shipment_id, cancellation_reason, version)
            values (?, ?, ?, ?, ?, ?, ?, ?, ?)
            on conflict (order_id) do update
               set customer_id         = excluded.customer_id,
                   status              = excluded.status,
                   total_amount        = excluded.total_amount,
                   currency            = excluded.currency,
                   line_count          = excluded.line_count,
                   shipment_id         = excluded.shipment_id,
                   cancellation_reason = excluded.cancellation_reason,
                   version             = excluded.version,
                   updated_at          = now()
             where order_summary.version < excluded.version
            """;

    private static final String FIND = """
            select order_id, customer_id, status, total_amount, currency,
                   line_count, shipment_id, cancellation_reason, version
              from order_summary
             where order_id = ?
            """;

    private static final String CLEAR = "delete from order_summary";

    private static final String COUNT = "select count(*) from order_summary";

    private final JdbcClient jdbc;

    public JdbcOrderSummaryStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public boolean save(OrderSummary summary) {
        return jdbc.sql(SAVE)
                .param(summary.orderId())
                .param(summary.customerId())
                .param(summary.status().name())
                .param(summary.totalAmount())
                .param(summary.currency())
                .param(summary.lineCount())
                .param(summary.shipmentId())
                .param(summary.cancellationReason())
                .param(summary.version())
                .update() == 1;
    }

    @Override
    public Optional<OrderSummary> find(String orderId) {
        return jdbc.sql(FIND)
                .param(orderId)
                .query(JdbcOrderSummaryStore::toSummary)
                .optional();
    }

    @Override
    public int clear() {
        return jdbc.sql(CLEAR).update();
    }

    @Override
    public int count() {
        return jdbc.sql(COUNT).query(Integer.class).single();
    }

    private static OrderSummary toSummary(ResultSet rs, int rowNum) throws java.sql.SQLException {
        return new OrderSummary(
                rs.getString("order_id"),
                rs.getString("customer_id"),
                OrderStatus.valueOf(rs.getString("status")),
                rs.getBigDecimal("total_amount"),
                rs.getString("currency"),
                rs.getInt("line_count"),
                rs.getString("shipment_id"),
                rs.getString("cancellation_reason"),
                rs.getLong("version"));
    }
}
