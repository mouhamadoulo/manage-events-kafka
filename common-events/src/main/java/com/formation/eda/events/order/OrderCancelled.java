package com.formation.eda.events.order;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;

import java.util.Objects;
import java.util.Set;

/**
 * La saga a echoue : la commande est annulee, definitivement.
 *
 * <p><b>C'est le declencheur de TOUTES les compensations</b> ({@code docs/saga-commande.md} §5, et
 * ADR-004). Les trois chemins d'echec — paiement refuse, stock indisponible, expiration — se
 * rejoignent ici, et chaque participant decide seul de ce qu'il a a defaire : {@code
 * payment-service} rembourse s'il a autorise, {@code inventory-service} libere s'il a reserve.
 *
 * <p><b>WHY un FAIT et non une commande {@code RefundPayment}.</b> Une commande nommerait son
 * destinataire, donc recreerait le couplage que la choregraphie supprime — et obligerait
 * {@code order-service} a savoir <b>qui</b> a engage quoi, c'est-a-dire a dupliquer l'etat des
 * autres services. Ici il dit seulement « cette commande est annulee » ; qui a quelque chose a
 * defaire le sait deja.
 *
 * <p><b>Il ne porte ni montant ni reference d'autorisation.</b> {@code payment-service} les a dans
 * sa propre table : les recopier ici donnerait deux representations du meme fait, et la saga
 * accorderait au message plus d'autorite qu'a la ligne de la base — alors que c'est la base qui
 * dit ce qui a ete engage.
 *
 * @param reason motif, <b>enumere</b>. Un consumer qui aiguille sur du texte libre casse a la
 *               premiere reformulation ; et le motif decide de ce qu'il y a a compenser.
 * @param detail precision lisible par un humain : le motif de refus, l'article manquant, le delai
 *               depasse. Jamais utilise pour une decision — c'est ce qui permet de le changer sans
 *               casser personne.
 */
public record OrderCancelled(
        EventEnvelope envelope,
        String orderId,
        String customerId,
        String reason,
        String detail) implements DomainEvent {

    public static final int VERSION = 1;
    public static final String TYPE = "OrderCancelled";

    /** Le paiement a ete refuse : aucune ressource engagee, donc rien a compenser (§5.1). */
    public static final String PAYMENT_DECLINED = "PAYMENT_DECLINED";

    /** Un article manque : le paiement est a rembourser (§5.2). */
    public static final String STOCK_UNAVAILABLE = "STOCK_UNAVAILABLE";

    /** La commande a expire : tout ce qui a ete engage est a defaire (§5.3, P6-T7). */
    public static final String TIMEOUT = "TIMEOUT";

    private static final Set<String> REASONS = Set.of(PAYMENT_DECLINED, STOCK_UNAVAILABLE, TIMEOUT);

    public OrderCancelled {
        Objects.requireNonNull(envelope, "envelope");
        requireText(orderId, "orderId");
        requireText(customerId, "customerId");
        requireText(detail, "detail");
        // WHY valider ici et pas seulement dans le schema : le schema protege le FIL, ce
        // constructeur protege l'appelant. Un motif inconnu partirait sinon jusqu'au Schema
        // Registry pour revenir en erreur de serialisation depuis la boucle d'outbox, loin du
        // code qui l'a compose.
        if (!REASONS.contains(reason)) {
            throw new IllegalArgumentException(
                    "motif d'annulation inconnu : " + reason + " (attendu : " + REASONS + ")");
        }
    }

    /**
     * @param cause l'enveloppe de l'evenement qui a provoque l'annulation : le {@code
     *              PaymentDeclined}, le {@code StockUnavailable}, ou — a l'expiration — aucune,
     *              auquel cas P6-T7 partira de l'enveloppe de l'{@code OrderPlaced}. La saga n'a
     *              pas d'evenement « le temps a passe ».
     */
    public static OrderCancelled causedBy(EventEnvelope cause,
                                          String orderId,
                                          String customerId,
                                          String reason,
                                          String detail) {
        return new OrderCancelled(
                EventEnvelope.causedBy(TYPE, orderId, VERSION, cause),
                orderId,
                customerId,
                reason,
                detail);
    }

    /**
     * L'annulation par <b>expiration</b> (§5.3), qu'aucun evenement n'a causee.
     *
     * <p>WHY une fabrique distincte : il n'y a pas d'enveloppe d'ou partir — le temps qui passe
     * n'est pas un fait publie. Passer celle de l'{@code OrderPlaced} a {@link #causedBy}
     * designerait comme cause l'evenement qui a lance tout le chemin nominal, ce qui est faux.
     * La correlation, elle, est conservee : c'est la meme affaire, et c'est sur une saga morte
     * que la trace sert le plus.
     *
     * @param correlationId celui de l'affaire, tel que l'agregat l'a garde depuis sa creation.
     */
    public static OrderCancelled byTimeout(String correlationId,
                                           String orderId,
                                           String customerId,
                                           String detail) {
        return new OrderCancelled(
                EventEnvelope.continuing(TYPE, orderId, VERSION, correlationId),
                orderId,
                customerId,
                TIMEOUT,
                detail);
    }

    @Override
    public String partitionKey() {
        return orderId;
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " ne peut pas etre vide");
        }
    }
}
