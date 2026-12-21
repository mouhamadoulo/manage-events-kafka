package com.formation.eda.payment.application;

import com.formation.eda.events.Topics;
import com.formation.eda.events.order.OrderCancelled;
import com.formation.eda.events.payment.PaymentRefunded;
import com.formation.eda.kafka.outbox.OutboxWriter;
import com.formation.eda.kafka.reliability.TransientProcessingException;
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
        ALREADY_REFUNDED,
        /**
         * Aucune decision n'avait ete prise pour cette commande : l'annulation a devance la
         * demande d'autorisation (§6.4). Rien a rembourser, mais la memoire est posee — et c'est
         * elle qui fera refuser l'autorisation quand elle arrivera.
         */
        CANCELLATION_REMEMBERED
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

        PaymentRecord payment = ledger.find(orderId).orElse(null);

        if (payment == null) {
            return remember(cancelled, orderId);
        }

        if (payment.isCancelled()) {
            // La memoire etait deja posee : relivraison de l'OrderCancelled. Rien a faire.
            log.info("commande {} deja connue comme annulee, rien a faire", orderId);
            return Outcome.CANCELLATION_REMEMBERED;
        }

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

    /**
     * L'annulation a devance la demande d'autorisation (§6.4).
     *
     * <p>Arrive quand une commande expire pendant que son {@code OrderPlaced} est bloque dans un
     * etage de retry : l'annulation part du topic principal et le double. Les trois reponses
     * possibles sont pesees en §6.4 — ignorer est faux (on autoriserait ensuite), rouvrir la
     * commande est faux (annuler est definitif), se souvenir est juste.
     */
    private Outcome remember(OrderCancelled cancelled, String orderId) {
        if (!ledger.rememberCancellation(orderId, cancelled.customerId(), clock.instant())) {
            // Une decision est tombee entre la lecture et l'ecriture — la fenetre que cette
            // conception rend etroite, pas inexistante. Le prochain passage lira cette decision
            // et remboursera s'il le faut : c'est exactement ce que les etages de retry servent
            // a faire. Lever est donc la bonne reponse, et sortir normalement perdrait
            // l'evenement en silence (la marque d'idempotence est deja posee).
            throw new TransientProcessingException(
                    "une decision de paiement est arrivee pour la commande " + orderId
                            + " pendant la prise en compte de son annulation : on reessaiera");
        }

        // WARN : ce chemin ne devrait rien avoir de courant, et il signale toujours que quelque
        // chose a pris trop de temps quelque part dans la saga.
        log.warn("commande {} annulee ({}) avant toute decision de paiement : memorisee,"
                        + " l'autorisation qui arriverait sera refusee",
                orderId, cancelled.reason());
        return Outcome.CANCELLATION_REMEMBERED;
    }
}
