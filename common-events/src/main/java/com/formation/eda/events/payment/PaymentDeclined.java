package com.formation.eda.events.payment;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Le paiement d'une commande a ete refuse.
 *
 * <p><b>Ce n'est pas une erreur technique.</b> Un refus est un resultat metier normal : il ne
 * part pas en DLT, il ne se reessaie pas, il se publie. La distinction est celle de toute la
 * phase 4 — une panne se reessaie, un refus se raconte. Confondre les deux ferait reessayer dix
 * fois une carte sans provision, puis mettre la commande en DLT ou personne ne la verra.
 *
 * <p>C'est le chemin d'echec le moins cher de la saga : aucune ressource n'a ete engagee, donc
 * il n'y a <b>rien a compenser</b> (cf. {@code docs/saga-commande.md} §5.1). C'est pour cette
 * raison que la saga paie avant de reserver le stock, et non l'inverse.
 *
 * @param reason motif, destine a un humain et a un aiguillage. Volontairement un nombre fini de
 *               valeurs connues ({@link #INSUFFICIENT_FUNDS}, {@link #LIMIT_EXCEEDED},
 *               {@link #CARD_REFUSED}) : un consumer qui route sur du texte libre casse au
 *               premier changement de formulation.
 */
public record PaymentDeclined(
        EventEnvelope envelope,
        String orderId,
        String customerId,
        BigDecimal amount,
        String currency,
        String reason) implements DomainEvent {

    public static final int VERSION = 1;
    public static final String TYPE = "PaymentDeclined";

    /** Le compte ou la carte ne couvre pas le montant. */
    public static final String INSUFFICIENT_FUNDS = "INSUFFICIENT_FUNDS";

    /** Montant au-dela du plafond autorise sans verification supplementaire. */
    public static final String LIMIT_EXCEEDED = "LIMIT_EXCEEDED";

    /** Refus de l'emetteur, sans motif exploitable. */
    public static final String CARD_REFUSED = "CARD_REFUSED";

    public PaymentDeclined {
        Objects.requireNonNull(envelope, "envelope");
        requireText(orderId, "orderId");
        requireText(customerId, "customerId");
        requireText(currency, "currency");
        requireText(reason, "reason");
        Objects.requireNonNull(amount, "amount");
        if (amount.signum() <= 0) {
            throw new IllegalArgumentException("amount doit etre > 0, recu : " + amount);
        }
    }

    /** @param cause l'enveloppe de l'{@code OrderPlaced} qui a provoque ce refus. */
    public static PaymentDeclined causedBy(EventEnvelope cause,
                                           String orderId,
                                           String customerId,
                                           BigDecimal amount,
                                           String currency,
                                           String reason) {
        return new PaymentDeclined(
                EventEnvelope.causedBy(TYPE, orderId, VERSION, cause),
                orderId,
                customerId,
                amount,
                currency,
                reason);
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
