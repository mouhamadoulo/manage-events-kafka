package com.formation.eda.events.payment;

import com.formation.eda.events.DomainEvent;
import com.formation.eda.events.EventEnvelope;

import java.math.BigDecimal;
import java.util.Objects;

/**
 * Le paiement d'une commande a ete autorise.
 *
 * <p>« Autorise » et non « encaisse » : dans un vrai systeme, l'autorisation reserve le montant
 * chez l'emetteur de la carte, la capture vient a l'expedition. Le mot compte ici parce que
 * c'est lui qui rend la <b>compensation</b> possible — on ne rembourse pas un encaissement qui
 * n'a pas eu lieu, on annule une autorisation. La saga ne garde qu'une etape (autorisation),
 * mais garde le mot juste.
 *
 * <p>Cle de partition : {@code orderId}, comme tous les evenements de la saga sauf ceux du
 * stock. Deux evenements de paiement de la MEME commande (autorisation puis remboursement)
 * doivent arriver dans cet ordre, et c'est la cle qui le garantit.
 *
 * <p><b>Ce que cet evenement ne dit pas</b> : qui doit reagir. {@code inventory-service} reserve
 * le stock en le lisant, {@code order-service} fait avancer l'agregat, et
 * {@code payment-service} ne connait ni l'un ni l'autre.
 */
public record PaymentAuthorized(
        EventEnvelope envelope,
        String orderId,
        String customerId,
        BigDecimal amount,
        String currency,
        String authorizationId) implements DomainEvent {

    public static final int VERSION = 1;
    public static final String TYPE = "PaymentAuthorized";

    public PaymentAuthorized {
        Objects.requireNonNull(envelope, "envelope");
        requireText(orderId, "orderId");
        requireText(customerId, "customerId");
        requireText(currency, "currency");
        requireText(authorizationId, "authorizationId");
        Objects.requireNonNull(amount, "amount");
        if (amount.signum() <= 0) {
            throw new IllegalArgumentException("amount doit etre > 0, recu : " + amount);
        }
    }

    /**
     * Evenement <b>consecutif</b> : construit a partir de l'enveloppe de la cause.
     *
     * <p>WHY {@code causedBy} et non {@code root} : le {@code correlationId} de la commande doit
     * traverser toute la saga, sinon la trace de bout en bout (P6-T8) est coupee des le deuxieme
     * evenement. Et {@code causationId} prend l'{@code eventId} de la cause, ce qui permet de
     * remonter l'arbre — « quelle affaire » d'un cote, « qui a declenche cette etape » de
     * l'autre.
     *
     * @param cause l'enveloppe de l'{@code OrderPlaced} qui a provoque cette autorisation
     */
    public static PaymentAuthorized causedBy(EventEnvelope cause,
                                             String orderId,
                                             String customerId,
                                             BigDecimal amount,
                                             String currency,
                                             String authorizationId) {
        return new PaymentAuthorized(
                EventEnvelope.causedBy(TYPE, orderId, VERSION, cause),
                orderId,
                customerId,
                amount,
                currency,
                authorizationId);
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
