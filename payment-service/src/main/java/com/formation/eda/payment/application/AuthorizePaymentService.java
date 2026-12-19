package com.formation.eda.payment.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderPlaced;
import com.formation.eda.events.payment.PaymentAuthorized;
import com.formation.eda.events.payment.PaymentDeclined;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.payment.domain.AuthorizationPolicy;
import com.formation.eda.payment.domain.PaymentDecision;
import com.formation.eda.payment.domain.PaymentLedger;
import com.formation.eda.payment.domain.PaymentRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.time.Instant;
import java.util.function.Supplier;

/**
 * Cas d'usage « autoriser le paiement d'une commande ».
 *
 * <p>La forme exacte de la participation a une saga choregraphiee : un evenement entrant, une
 * decision locale, un etat local, un evenement sortant. Ce service ne connait ni order-service ni
 * inventory-service, n'appelle personne et n'attend personne.
 *
 * <p><b>Les deux ecritures sont une seule transaction</b> : la decision et l'evenement qui
 * l'annonce. C'est la lecon de la phase 5, et elle vaut ici autant que pour {@code POST /orders} —
 * si la ligne de paiement etait ecrite sans son evenement, la commande resterait en attente d'un
 * paiement deja decide, et <b>rien dans le systeme ne le saurait</b> : la saga n'a pas
 * d'orchestrateur pour s'en apercevoir.
 *
 * <p>WHY {@code @Transactional} public : Spring ignore cette annotation <b>en silence</b> sur une
 * methode non publique ({@code publicMethodsOnly} vaut {@code true} par defaut).
 */
public class AuthorizePaymentService {

    /** Ce qui s'est reellement passe. Rendu au listener, qui le journalise. */
    public enum Outcome {
        /** Paiement autorise, {@code PaymentAuthorized} ecrit dans l'outbox. */
        AUTHORIZED,
        /** Paiement refuse, {@code PaymentDeclined} ecrit dans l'outbox. */
        DECLINED,
        /**
         * Cette commande avait deja une decision : rien n'a ete ecrit, rien n'a ete publie.
         *
         * <p>Ce n'est pas une erreur : c'est le cas <b>normal</b> au deuxieme passage du meme
         * evenement, et le retry etage de la phase 4 garantit qu'il arrive.
         */
        ALREADY_DECIDED
    }

    private static final Logger log = LoggerFactory.getLogger(AuthorizePaymentService.class);

    private final PaymentLedger ledger;
    private final AuthorizationPolicy policy;
    private final OutboxWriter outbox;
    private final Clock clock;
    private final Supplier<String> authorizationIds;

    /**
     * @param authorizationIds generateur de references d'autorisation. Injecte pour que le test
     *                         n'ait pas a deviner un UUID — pas pour en changer un jour.
     */
    public AuthorizePaymentService(PaymentLedger ledger,
                                   AuthorizationPolicy policy,
                                   OutboxWriter outbox,
                                   Clock clock,
                                   Supplier<String> authorizationIds) {
        this.ledger = ledger;
        this.policy = policy;
        this.outbox = outbox;
        this.clock = clock;
        this.authorizationIds = authorizationIds;
    }

    @Transactional
    public Outcome authorize(OrderPlaced order) {
        PaymentDecision decision = policy.decide(order.customerId(), order.totalAmount());

        // La decision est calculee AVANT la prise, et la prise decide qui publie. Un seul aller
        // en base, et aucune fenetre entre « verifier » et « ecrire » (cf. PaymentLedger#claim).
        String authorizationId = decision.approved() ? authorizationIds.get() : null;
        Instant decidedAt = clock.instant();

        boolean mine = ledger.claim(new PaymentRecord(
                order.orderId(),
                order.customerId(),
                decision.approved() ? PaymentRecord.AUTHORIZED : PaymentRecord.DECLINED,
                order.totalAmount(),
                order.currency(),
                authorizationId,
                decision.declineReason(),
                decidedAt));

        if (!mine) {
            // WHY on ne republie PAS l'evenement de la decision existante : il a deja ete ecrit
            // dans l'outbox par le passage qui l'a prise, donc il est deja publie ou le sera.
            // Republier ajouterait un doublon METIER — un second PaymentAuthorized avec un autre
            // eventId, que l'idempotence des consumers ne saurait pas reconnaitre.
            log.info("commande {} deja decidee, rien a faire", order.orderId());
            return Outcome.ALREADY_DECIDED;
        }

        if (decision.approved()) {
            outbox.write(Topics.PAYMENT_EVENTS, PaymentAuthorized.causedBy(
                    order.envelope(),
                    order.orderId(),
                    order.customerId(),
                    order.totalAmount(),
                    order.currency(),
                    authorizationId));
            log.info("paiement autorise commande={} montant={} {} autorisation={}",
                    order.orderId(), order.totalAmount(), order.currency(), authorizationId);
            return Outcome.AUTHORIZED;
        }

        outbox.write(Topics.PAYMENT_EVENTS, PaymentDeclined.causedBy(
                order.envelope(),
                order.orderId(),
                order.customerId(),
                order.totalAmount(),
                order.currency(),
                decision.declineReason()));
        // En WARN et non en ERROR : un refus est un resultat metier normal. Le mettre en ERROR
        // apprendrait a l'exploitation a ignorer les ERROR.
        log.warn("paiement refuse commande={} montant={} {} motif={}",
                order.orderId(), order.totalAmount(), order.currency(), decision.declineReason());
        return Outcome.DECLINED;
    }
}
