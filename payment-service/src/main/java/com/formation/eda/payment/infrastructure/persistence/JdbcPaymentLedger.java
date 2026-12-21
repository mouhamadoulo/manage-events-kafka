package com.formation.eda.payment.infrastructure.persistence;

import com.formation.eda.payment.domain.PaymentLedger;
import com.formation.eda.payment.domain.PaymentRecord;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Optional;

/**
 * Le registre des paiements, sur Postgres.
 *
 * <p>Deux requetes, et la premiere porte tout le raisonnement de ce service.
 */
public class JdbcPaymentLedger implements PaymentLedger {

    /**
     * La prise de decision, en une seule instruction.
     *
     * <p>WHY {@code on conflict (order_id) do nothing} plutot qu'un {@code select} suivi d'un
     * {@code insert} : entre les deux, une autre instance du meme groupe — ou le meme evenement
     * revenu par un etage de retry — peut inserer. Les deux lectures verraient « rien en base »,
     * les deux autoriseraient, et le client serait debite deux fois. Ici, c'est Postgres qui
     * tranche, sur l'index unique de la cle primaire, et il ne peut pas y avoir deux gagnants.
     *
     * <p>WHY pas {@code do update} : une decision ne se revise pas. Le remboursement de P6-T6
     * ajoutera une colonne a cette ligne, il ne reecrira pas le statut d'autorisation — l'histoire
     * de ce qui a ete engage doit rester lisible.
     */
    private static final String CLAIM = """
            insert into payment (
                order_id, customer_id, status, amount, currency,
                authorization_id, decline_reason, decided_at)
            values (?, ?, ?, ?, ?, ?, ?, ?)
            on conflict (order_id) do nothing
            """;

    /**
     * Le remboursement, en une seule instruction.
     *
     * <p>Les deux conditions de la clause {@code where} portent chacune un refus distinct, et
     * l'appelant ne peut pas les distinguer — c'est voulu : dans les deux cas, il n'y a rien a
     * faire et rien a publier.
     * <ul>
     *   <li>{@code status = 'AUTHORIZED'} : un refus n'a rien engage, il n'y a rien a defaire ;
     *   <li>{@code refund_id is null} : quelqu'un a deja rembourse. C'est le cas <b>normal</b>
     *       d'un {@code OrderCancelled} relivre, et c'est ce qui rend la compensation idempotente.
     * </ul>
     */
    private static final String REFUND = """
            update payment
               set refund_id = ?, refunded_at = ?
             where order_id = ?
               and status = 'AUTHORIZED'
               and refund_id is null
            """;

    private static final String FIND = """
            select order_id, customer_id, status, amount, currency,
                   authorization_id, decline_reason, decided_at
              from payment
             where order_id = ?
            """;

    private final JdbcClient jdbcClient;

    public JdbcPaymentLedger(JdbcClient jdbcClient) {
        this.jdbcClient = jdbcClient;
    }

    @Override
    public boolean claim(PaymentRecord record) {
        // update() rend le nombre de lignes ecrites : 1 si la prise est a nous, 0 si la commande
        // avait deja une decision. C'est le resultat de cette methode, et rien d'autre ne le dit.
        return jdbcClient.sql(CLAIM)
                .param(1, record.orderId())
                .param(2, record.customerId())
                .param(3, record.status())
                .param(4, record.amount())
                .param(5, record.currency())
                .param(6, record.authorizationId())
                .param(7, record.declineReason())
                .param(8, java.sql.Timestamp.from(record.decidedAt()))
                .update() == 1;
    }

    @Override
    public boolean refund(String orderId, String refundId, Instant refundedAt) {
        return jdbcClient.sql(REFUND)
                .param(1, refundId)
                .param(2, java.sql.Timestamp.from(refundedAt))
                .param(3, orderId)
                .update() == 1;
    }

    @Override
    public Optional<PaymentRecord> find(String orderId) {
        return jdbcClient.sql(FIND)
                .param(1, orderId)
                .query(JdbcPaymentLedger::mapRow)
                .optional();
    }

    private static PaymentRecord mapRow(ResultSet rs, int rowNum) throws SQLException {
        BigDecimal amount = rs.getBigDecimal("amount");
        return new PaymentRecord(
                rs.getString("order_id"),
                rs.getString("customer_id"),
                rs.getString("status"),
                amount,
                rs.getString("currency"),
                rs.getString("authorization_id"),
                rs.getString("decline_reason"),
                rs.getTimestamp("decided_at").toInstant());
    }
}
