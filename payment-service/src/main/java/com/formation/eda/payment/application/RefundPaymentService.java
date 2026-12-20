package com.formation.eda.payment.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.payment.PaymentRefunded;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.kafka.reliability.NonRetryableEventException;
import com.formation.eda.payment.domain.PaymentLedger;
import com.formation.eda.payment.domain.PaymentRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.annotation.Transactional;

import java.time.Clock;
import java.util.function.Supplier;

/**
 * Cas d'usage « compenser le paiement d'une commande annulee ».
 *
 * <p><b>Ce service decide seul de ce qu'il a a defaire.</b> L'{@code OrderCancelled} qui le
 * declenche ne porte ni montant, ni reference d'autorisation, ni ordre : il dit qu'une commande
 * est annulee, et c'est tout. Ce qui a ete engage, c'est <b>cette</b> base qui le sait — et c'est
 * precisement ce qui distingue une choregraphie d'un orchestrateur, qui devrait tenir a jour une
 * copie de l'etat de chaque participant pour savoir quoi leur demander.
 *
 * <p><b>Une compensation n'est pas un rollback.</b> Le debit a eu lieu ; il reste dans l'historique
 * du client, et un second mouvement le compense. La ligne de {@code payment} garde donc son statut
 * {@code AUTHORIZED} et gagne une reference de remboursement : ecraser le statut effacerait le
 * premier mouvement, que le releve bancaire du client, lui, portera toujours.
 *
 * <p><b>Idempotente par construction</b> ({@code docs/saga-commande.md} §5.3) : c'est
 * {@link PaymentLedger#refund} — une seule instruction SQL — qui decide s'il reste quelque chose a
 * faire, et non une lecture suivie d'une ecriture. Un {@code OrderCancelled} relivre, ou arrive
 * par un etage de retry, ne credite pas le client deux fois.
 */
public class RefundPaymentService {

    /** Ce qui s'est reellement passe. Rendu au listener, qui le journalise. */
    public enum Outcome {
        /** Autorisation compensee, {@code PaymentRefunded} ecrit dans l'outbox. */
        REFUNDED,
        /**
         * Le paiement avait ete <b>refuse</b> : aucune ressource engagee, donc rien a defaire
         * (§5.1). Ce n'est pas une erreur, c'est le chemin le plus frequent des annulations.
         */
        NOTHING_TO_REFUND,
        /**
         * La ligne portait deja un remboursement : relivraison de l'{@code OrderCancelled}. Rien
         * n'a ete ecrit, rien n'a ete publie.
         */
        ALREADY_REFUNDED
    }

    private static final Logger log = LoggerFactory.getLogger(RefundPaymentService.class);

    private final PaymentLedger ledger;
    private final OutboxWriter outbox;
    private final Clock clock;
    private final Supplier<String> refundIds;

    public RefundPaymentService(PaymentLedger ledger,
                                OutboxWriter outbox,
                                Clock clock,
                                Supplier<String> refundIds) {
        this.ledger = ledger;
        this.outbox = outbox;
        this.clock = clock;
        this.refundIds = refundIds;
    }

    @Transactional
    public Outcome refund(OrderCancelled cancelled) {
        String orderId = cancelled.orderId();

        PaymentRecord payment = ledger.find(orderId).orElseThrow(() -> new NonRetryableEventException(
                "commande " + orderId + " annulee (" + cancelled.reason() + ") alors que ce"
                        + " service n'a jamais pris de decision pour elle. Les deux motifs"
                        + " existants supposent une decision ; seule une annulation par EXPIRATION"
                        + " peut devancer le paiement, et sa memoire est P6-T7. En DLT en"
                        + " attendant : visible et rejouable"));

        if (!payment.isAuthorized()) {
            // §5.1 : le paiement avait ete refuse. Rien n'a ete engage, donc rien a defaire — et
            // la sortie normale est correcte, le travail de ce record (verifier) etant fait.
            log.info("commande {} annulee ({}) : paiement {} , rien a rembourser",
                    orderId, cancelled.reason(), payment.status());
            return Outcome.NOTHING_TO_REFUND;
        }

        String refundId = refundIds.get();
        if (!ledger.refund(orderId, refundId, clock.instant())) {
            // La ligne portait deja un remboursement. Ne PAS republier : un second
            // PaymentRefunded serait un doublon metier, avec un autre eventId que l'idempotence
            // des consumers ne reconnaitrait pas.
            log.info("commande {} deja remboursee, rien a faire", orderId);
            return Outcome.ALREADY_REFUNDED;
        }

        // Meme transaction que l'inscription du remboursement : un credit dont l'evenement
        // manquerait serait une compensation que personne ne pourrait constater — ni le client,
        // ni notification-service, ni order-service.
        outbox.write(Topics.PAYMENT_EVENTS, PaymentRefunded.causedBy(
                cancelled.envelope(),
                orderId,
                payment.customerId(),
                payment.amount(),
                payment.currency(),
                payment.authorizationId(),
                refundId));

        // WARN et non INFO : un remboursement est un mouvement d'argent. Il est normal, mais il
        // doit se voir dans la trace sans avoir a la filtrer.
        log.warn("commande {} annulee ({}) : autorisation {} compensee par {} — {} {}",
                orderId, cancelled.reason(), payment.authorizationId(), refundId,
                payment.amount(), payment.currency());
        return Outcome.REFUNDED;
    }
}
