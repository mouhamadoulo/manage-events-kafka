package com.formation.eda.payment.application;

import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.payment.domain.AuthorizationPolicy;
import com.formation.eda.payment.domain.PaymentLedger;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.math.BigDecimal;
import java.time.Clock;
import java.util.UUID;

/**
 * Cablage du metier du paiement.
 *
 * <p>WHY des beans declares et non des {@code @Service} annotes : {@link AuthorizePaymentService}
 * et {@link AuthorizationPolicy} n'ont aucune dependance a Spring, et c'est ce qui les rend
 * testables sans contexte. Les annoter les y attacherait pour rien.
 */
@Configuration(proxyBeanMethods = false)
public class PaymentConfiguration {

    /**
     * @param limit plafond d'autorisation. Reglable par variable d'environnement : promener la
     *              saga sur son chemin d'echec ne doit pas demander de recompiler.
     */
    @Bean
    AuthorizationPolicy authorizationPolicy(
            @Value("${eda.payment.authorization-limit:500.00}") BigDecimal limit) {
        return new AuthorizationPolicy(limit);
    }

    @Bean
    AuthorizePaymentService authorizePaymentService(PaymentLedger ledger,
                                                    AuthorizationPolicy policy,
                                                    OutboxWriter outbox) {
        return new AuthorizePaymentService(
                ledger,
                policy,
                outbox,
                Clock.systemUTC(),
                // Un vrai prestataire rendrait cette reference ; ici elle est generee localement.
                // Le format importe peu, son unicite oui : c'est elle qu'un remboursement annule.
                () -> "auth-" + UUID.randomUUID());
    }

    @Bean
    RefundPaymentService refundPaymentService(PaymentLedger ledger, OutboxWriter outbox) {
        return new RefundPaymentService(
                ledger,
                outbox,
                Clock.systemUTC(),
                // Reference distincte de celle de l'autorisation, et le prefixe le dit : ce sont
                // deux mouvements, et le prestataire en connait deux.
                () -> "refund-" + UUID.randomUUID());
    }
}
